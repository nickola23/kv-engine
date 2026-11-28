package lsm

import (
	"KVengine-NASP/internal/scan"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/pkg/types"
	"fmt"
	"sort"
	"time"
)

// Compactor is the strategy interface.
type Compactor interface {
	ShouldCompact(t *Tree, level int) bool
	Compact(t *Tree, level int) error
}

// compactInto merges inputs into new tables on targetLevel.
//
//   - Only the newest version of every key survives (inputs are ordered by
//     precedence: shallower level first, then newer seq first).
//   - A tombstone or an expired record is dropped only when no table outside
//     the compaction could still hold an older version of the key; otherwise it
//     is kept (an expired record becomes a tombstone) so the old value cannot
//     reappear.
//   - New tables are fully written before the inputs are removed, so a crash
//     never loses data.
//
// splitBytes > 0 starts a new output table once the current one reaches that size.
func (t *Tree) compactInto(inputs []*Handle, targetLevel int, splitBytes uint64) error {
	if len(inputs) == 0 {
		return nil
	}
	inputs = append([]*Handle(nil), inputs...)
	sort.Slice(inputs, func(i, j int) bool {
		if inputs[i].level != inputs[j].level {
			return inputs[i].level < inputs[j].level
		}
		return inputs[i].seq > inputs[j].seq
	})

	isInput := make(map[*Handle]bool, len(inputs))
	minLevel := inputs[0].level
	expected := 0
	for _, h := range inputs {
		isInput[h] = true
		expected += int(h.table.RecordCount())
	}
	// Tables that may hold older versions of keys in this compaction.
	var older []*Handle
	for li := minLevel; li < len(t.levels); li++ {
		for _, h := range t.levels[li] {
			if !isInput[h] {
				older = append(older, h)
			}
		}
	}
	canDrop := func(key string) bool {
		for _, h := range older {
			if h.mayContain(key) {
				return false
			}
		}
		return true
	}

	sources := make([]scan.Source, len(inputs))
	for i, h := range inputs {
		sources[i] = tableSource{it: h.table.NewIterator("")}
	}
	merged := scan.NewMergeIterator(sources)
	defer merged.Close()

	var outputs []*Handle
	cleanup := func() {
		for _, h := range outputs {
			_ = h.table.Delete()
		}
	}

	var (
		writer *sstable.Writer
		wPath  string
		wSeq   uint64
	)

	now := time.Now().UnixNano()
	for {
		rec, ok, err := merged.Next()
		if err != nil {
			if writer != nil {
				writer.Abort()
			}
			cleanup()
			return err
		}
		if !ok {
			break
		}
		if rec.Tombstone || scan.IsExpired(rec, now) {
			if canDrop(rec.Key) {
				continue
			}
			rec = types.Record{Key: rec.Key, Tombstone: true, Timestamp: rec.Timestamp}
		}
		if writer == nil {
			nw, p, s, err := t.newWriter(targetLevel, expected)
			if err != nil {
				cleanup()
				return err
			}
			writer, wPath, wSeq = nw, p, s
		}
		if err := writer.Add(rec); err != nil {
			writer.Abort()
			cleanup()
			return err
		}
		if splitBytes > 0 && writer.ApproxSize() >= splitBytes {
			h, err := t.finishWriter(writer, wPath, targetLevel, wSeq)
			if err != nil {
				cleanup()
				return err
			}
			outputs = append(outputs, h)
			writer = nil
		}
	}
	if writer != nil {
		h, err := t.finishWriter(writer, wPath, targetLevel, wSeq)
		if err != nil {
			cleanup()
			return err
		}
		outputs = append(outputs, h)
	}

	// Publish the outputs, then retire the inputs.
	t.levels[targetLevel] = append(t.levels[targetLevel], outputs...)
	t.sortLevel(targetLevel)
	t.removeTables(inputs)
	return nil
}

// ─── Size-Tiered ─────────────────────────────────────────────────────────────

// SizeTieredCompactor implements size-tiered compaction.
type SizeTieredCompactor struct {
	maxTablesPerLevel int
}

// NewSizeTieredCompactor returns a size-tiered compactor.
func NewSizeTieredCompactor(maxTablesPerLevel int) *SizeTieredCompactor {
	if maxTablesPerLevel < 2 {
		maxTablesPerLevel = 2
	}
	return &SizeTieredCompactor{maxTablesPerLevel: maxTablesPerLevel}
}

// ShouldCompact returns true when the level holds at least maxTablesPerLevel tables.
func (c *SizeTieredCompactor) ShouldCompact(t *Tree, li int) bool {
	return len(t.levels[li]) >= c.maxTablesPerLevel
}

// Compact merges all tables of level li into one table on level li+1
// (the last level is merged in place).
func (c *SizeTieredCompactor) Compact(t *Tree, li int) error {
	target := li + 1
	if li == t.lastLevel() {
		target = li
	}
	if err := t.compactInto(t.levels[li], target, 0); err != nil {
		return types.New(types.ErrCompaction, "SizeTieredCompactor.Compact",
			fmt.Errorf("level %d -> %d: %w", li, target, err))
	}
	return nil
}

// ─── Leveled ──────────────────────────────────────────────────────────────────

// l0CountThreshold is the number of (possibly overlapping) level-0 tables that
// triggers a level-0 compaction under the leveled strategy.
const l0CountThreshold = 4

// LeveledCompactor implements leveled compaction.
type LeveledCompactor struct {
	baseSizeMB int
	multiplier int
}

// NewLeveledCompactor returns a leveled compactor.
func NewLeveledCompactor(baseSizeMB, multiplier int) *LeveledCompactor {
	if baseSizeMB < 1 {
		baseSizeMB = 1
	}
	if multiplier < 2 {
		multiplier = 2
	}
	return &LeveledCompactor{baseSizeMB: baseSizeMB, multiplier: multiplier}
}

// maxBytes returns the size budget of level li (li >= 1).
func (c *LeveledCompactor) maxBytes(li int) int64 {
	size := int64(c.baseSizeMB) * 1024 * 1024
	for i := 1; i < li; i++ {
		size *= int64(c.multiplier)
	}
	return size
}

// targetTableBytes is the size at which compaction output is split.
func (c *LeveledCompactor) targetTableBytes() uint64 {
	size := uint64(c.baseSizeMB) * 1024 * 1024 / 10
	if size < 64*1024 {
		size = 64 * 1024
	}
	return size
}

func levelBytes(level []*Handle) int64 {
	var total int64
	for _, h := range level {
		total += h.sizeB
	}
	return total
}

// ShouldCompact: level 0 by table count, deeper levels by byte budget.
func (c *LeveledCompactor) ShouldCompact(t *Tree, li int) bool {
	if li == t.lastLevel() {
		return false
	}
	if li == 0 {
		return len(t.levels[0]) >= l0CountThreshold
	}
	return levelBytes(t.levels[li]) > c.maxBytes(li)
}

// Compact merges the selected table(s) of level li with the overlapping tables
// of level li+1. Level 0 tables may overlap each other, so all are selected.
func (c *LeveledCompactor) Compact(t *Tree, li int) error {
	if li >= t.lastLevel() || len(t.levels[li]) == 0 {
		return nil
	}

	var selected []*Handle
	if li == 0 {
		selected = append(selected, t.levels[0]...)
	} else {
		best := t.levels[li][0]
		for _, h := range t.levels[li][1:] {
			if h.minKey < best.minKey {
				best = h
			}
		}
		selected = []*Handle{best}
	}

	rangeMin, rangeMax := selected[0].minKey, selected[0].maxKey
	for _, h := range selected[1:] {
		if h.minKey < rangeMin {
			rangeMin = h.minKey
		}
		if h.maxKey > rangeMax {
			rangeMax = h.maxKey
		}
	}

	inputs := selected
	for _, h := range t.levels[li+1] {
		if h.overlaps(rangeMin, rangeMax) {
			inputs = append(inputs, h)
		}
	}

	if err := t.compactInto(inputs, li+1, c.targetTableBytes()); err != nil {
		return types.New(types.ErrCompaction, "LeveledCompactor.Compact",
			fmt.Errorf("level %d -> %d: %w", li, li+1, err))
	}
	return nil
}
