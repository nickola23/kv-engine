package lsm

// compaction.go implements both compaction strategies required by the spec:
//
//   Size-tiered (base requirement, section 1.4):
//     When level Ci accumulates MaxTablesPerLevel SSTables, ALL of them are
//     merged into one new SSTable placed on Ci+1. Compaction on Ci can chain
//     into Ci+1 (cascade). Advantage: low write amplification. Disadvantage:
//     higher read and space amplification (slides p.10).
//
//   Leveled (DZ1 requirement, section 1.4[DZ1]):
//     Each level Ci has a size budget of BaseLevelSizeMB * multiplier^i bytes.
//     When Ci exceeds its budget, ONE SSTable is selected and merged only with
//     the overlapping SSTables on Ci+1, keeping non-overlapping key ranges per
//     level. L0 uses a fixed count threshold (4). Advantage: low read and space
//     amplification. Disadvantage: high write amplification (slides p.11).
//
// The Compactor interface matches the one in the project's interfaces.go:
//   type Compactor interface {
//       ShouldCompact(level *Level) bool
//       Compact(tree *Tree, level int) error
//   }

import (
	"KVengine-NASP/pkg/types"
	"fmt"
)

// Compactor is the strategy interface. It matches the declaration in
// the project's interfaces.go (which uses *Level and *Tree from this package).
type Compactor interface {
	ShouldCompact(level *Level) bool
	Compact(tree *Tree, level int) error
}

// ─── Size-Tiered ─────────────────────────────────────────────────────────────

// SizeTieredCompactor implements size-tiered compaction.
type SizeTieredCompactor struct {
	maxTablesPerLevel int
}

// NewSizeTieredCompactor returns a size-tiered compactor.
func NewSizeTieredCompactor(maxTablesPerLevel int) *SizeTieredCompactor {
	return &SizeTieredCompactor{maxTablesPerLevel: maxTablesPerLevel}
}

// ShouldCompact returns true when the level holds at least maxTablesPerLevel SSTables.
func (c *SizeTieredCompactor) ShouldCompact(l *Level) bool {
	return l.Count() >= c.maxTablesPerLevel
}

// Compact merges all SSTables on level li into one on level li+1, then
// cascades if the next level also needs compaction.
func (c *SizeTieredCompactor) Compact(t *Tree, li int) error {
	if li >= len(t.levels)-1 {
		return nil // already at the last level
	}

	cur := t.levels[li]
	next := t.levels[li+1]
	isDeepest := li+1 == len(t.levels)-1

	tables := cur.tables
	if len(tables) == 0 {
		return nil
	}

	// Merge all tables on this level into a sorted, de-duplicated slice.
	merged, err := mergeTables(t.bm, t.blockSize, tables, isDeepest, t.ps)
	if err != nil {
		return types.New(types.ErrCompaction, "SizeTieredCompactor.Compact",
			fmt.Errorf("merge level %d: %w", li, err))
	}

	// Remove old tables from disk and from the level.
	for _, h := range tables {
		removeSSTable(h)
	}
	cur.removeAt(allIndices(len(tables)))

	if len(merged) == 0 {
		return nil // all records were tombstones or expired
	}

	// Write the merged SSTable onto the next level.
	path := t.nextPath(li + 1)
	handle, err := writeSSTable(t.bm, merged, li+1, path, t.cfg)
	if err != nil {
		return types.New(types.ErrCompaction, "SizeTieredCompactor.Compact",
			fmt.Errorf("write merged SSTable at level %d: %w", li+1, err))
	}
	next.add(handle)

	// Cascade: check if next level now also needs compaction.
	if c.ShouldCompact(next) {
		if err := c.Compact(t, li+1); err != nil {
			// Log but do not fail the primary compaction.
			// fmt.Printf("[lsm] size-tiered cascade warning at level %d: %v\n", li+1, err)
		}
	}
	return nil
}

// ─── Leveled ──────────────────────────────────────────────────────────────────

// levelSizeMultiplier is the fixed L0 count threshold used by leveled compaction.
const l0CountThreshold = 4

// LeveledCompactor implements leveled compaction.
type LeveledCompactor struct {
	baseSizeMB  int
	multiplier  int
}

// NewLeveledCompactor returns a leveled compactor.
func NewLeveledCompactor(baseSizeMB, multiplier int) *LeveledCompactor {
	return &LeveledCompactor{baseSizeMB: baseSizeMB, multiplier: multiplier}
}

// maxBytes returns the size budget for level li.
func (c *LeveledCompactor) maxBytes(li int) int64 {
	size := int64(c.baseSizeMB) * 1024 * 1024
	for i := 0; i < li; i++ {
		size *= int64(c.multiplier)
	}
	return size
}

// ShouldCompact returns true when the level exceeds its size budget.
// L0 uses a count threshold because its files may have overlapping key ranges.
func (c *LeveledCompactor) ShouldCompact(l *Level) bool {
	if l.Index == 0 {
		return l.Count() >= l0CountThreshold
	}
	return l.TotalBytes() > c.maxBytes(l.Index)
}

// Compact selects one SSTable from level li, finds all overlapping SSTables
// in level li+1, merges them together, and writes the result into li+1.
// For L0, all tables are selected (they may have overlapping key ranges).
func (c *LeveledCompactor) Compact(t *Tree, li int) error {
	if li >= len(t.levels)-1 {
		return nil
	}

	cur := t.levels[li]
	next := t.levels[li+1]
	isDeepest := li+1 == len(t.levels)-1

	curTables := cur.tables
	if len(curTables) == 0 {
		return nil
	}

	// For L0: compact all (they may overlap).
	// For Lk (k>0): pick the one with the smallest minKey.
	var selected []*Handle
	var selectedIdx []int

	if li == 0 {
		selected = curTables
		selectedIdx = allIndices(len(curTables))
	} else {
		best := 0
		for i := 1; i < len(curTables); i++ {
			if curTables[i].minKey < curTables[best].minKey {
				best = i
			}
		}
		selected = []*Handle{curTables[best]}
		selectedIdx = []int{best}
	}

	rangeMin, rangeMax := keyRange(selected)

	// Find all tables in next level whose key range overlaps [rangeMin, rangeMax].
	nextTables := next.tables
	var overlap []*Handle
	var overlapIdx []int
	for i, h := range nextTables {
		if h.maxKey < rangeMin || h.minKey > rangeMax {
			continue
		}
		overlap = append(overlap, h)
		overlapIdx = append(overlapIdx, i)
	}

	inputs := append(selected, overlap...)
	merged, err := mergeTables(t.bm, t.blockSize, inputs, isDeepest, t.ps)
	if err != nil {
		return types.New(types.ErrCompaction, "LeveledCompactor.Compact",
			fmt.Errorf("merge level %d: %w", li, err))
	}

	// Remove old tables from disk and from their levels.
	for _, h := range inputs {
		removeSSTable(h)
	}
	cur.removeAt(selectedIdx)
	next.removeAt(overlapIdx)

	if len(merged) == 0 {
		return nil
	}

	path := t.nextPath(li + 1)
	handle, err := writeSSTable(t.bm, merged, li+1, path, t.cfg)
	if err != nil {
		return types.New(types.ErrCompaction, "LeveledCompactor.Compact",
			fmt.Errorf("write merged SSTable at level %d: %w", li+1, err))
	}
	next.add(handle)

	// Cascade.
	if c.ShouldCompact(next) {
		if err := c.Compact(t, li+1); err != nil {
			// fmt.Printf("[lsm] leveled cascade warning at level %d: %v\n", li+1, err)
		}
	}
	return nil
}