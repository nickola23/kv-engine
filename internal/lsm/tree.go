// Package lsm implements a Log-Structured Merge Tree (LSM Tree).
//
// Architecture (from the project spec, section 1.4 and the LSM presentation):
//
//   Level 0 (C0) = Memtable (in memory, managed by the engine, NOT by this package)
//   Level 1 (C1) … Ck = SSTables on disk, organised in levels
//
//   When the Memtable fills up, the engine calls Insert() with the new SSTable
//   handle (level 0 in the LSM sense = the freshest disk level).
//
//   Search proceeds from lower-indexed levels (newer) to higher (older),
//   as described in the presentation: "How we search from lower to higher levels".
//
//   Two compaction strategies are supported:
//     "size-tiered" – merge MaxTablesPerLevel tables per level into Ci+1.
//     "leveled"     – merge selected table(s) with overlapping tables on Ci+1,
//                     keeping non-overlapping key ranges per level.
//
// All file reads go through the BlockManager (spec section 1.6).
// All errors use pkg/types/errors.go error types.
package lsm

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/pkg/types"
	"KVengine-NASP/internal/block"
	"fmt"
	"os"
	"path/filepath"
	"strings"
			"time"
)

// Tree is the LSM tree. It is safe for concurrent use.
// Tree is exported because the Compactor interface (interfaces.go) references *Tree.
type Tree struct {
	levels    []*Level
	comp      Compactor
	cfg       config.Config
	bm        *block.FileBlockManager
	blockSize int
	ps        *probabilistic.ProbabilisticStore
	counter   uint64
}

// NewTree creates a fully initialised LSM Tree using the provided BlockManager
// and configuration, then reloads any SSTables persisted from a previous run.
func NewTree(cfg config.Config, bm *block.FileBlockManager, ps *probabilistic.ProbabilisticStore) (*Tree, error) {
	maxLevels := cfg.LSM.MaxLevels
	if maxLevels < 1 {
		maxLevels = 5
	}

	levels := make([]*Level, maxLevels)
	for i := range levels {
		levels[i] = newLevel(i)
	}

	var comp Compactor
	switch cfg.LSM.Compaction.Strategy {
	case "leveled":
		comp = NewLeveledCompactor(
			cfg.LSM.Compaction.Leveled.BaseLevelSizeMB,
			cfg.LSM.Compaction.Leveled.LevelSizeMultiplier,
		)
	default: // "size-tiered"
		comp = NewSizeTieredCompactor(cfg.LSM.Compaction.SizeTiered.MaxTablesPerLevel)
	}

	t := &Tree{
		levels:    levels,
		comp:      comp,
		cfg:       cfg,
		bm:        bm,
		blockSize: cfg.Block.BlockSizeKB * 1024,
		ps:        ps,
	}

	if err := t.loadFromDisk(); err != nil {
		return nil, types.New(types.ErrInternal, "lsm.NewTree",
			fmt.Errorf("reload persisted SSTables: %w", err))
	}

	return t, nil
}

// ─── engine.LSMTree interface ─────────────────────────────────────────────────

// Insert adds a new SSTable handle to the appropriate level.
// The parameter uses an anonymous interface with the same method set as
// engine.SSTableHandle — structurally identical, so *Tree satisfies
// engine.LSMTree without an import cycle.
func (t *Tree) Insert(table interface {
	Level() int
	Path() string
	MinKey() string
	MaxKey() string
}) error {
	li := table.Level()
	if li < 0 || li >= len(t.levels) {
		li = 0
	}

	singleFile := t.cfg.SSTable.SingleFile
	var dataSuffix string
	if singleFile {
		dataSuffix = ".sst.data_section"
	} else {
		dataSuffix = ".data"
	}

	var sizeB int64
	if info, err := os.Stat(table.Path() + dataSuffix); err == nil {
		sizeB = info.Size()
	}

	h := newHandle(li, table.Path(), table.MinKey(), table.MaxKey(), sizeB, singleFile)
	t.levels[li].add(h)
	return nil
}

// Search looks up key in the LSM tree.
// Levels are searched from L0 (newest) upward, newest-first within each level.
// Returns the first (most recent) record found, or (_, false, nil) if absent.
func (t *Tree) Search(key string) (types.Record, bool, error) {
	for _, l := range t.levels {
		tables := l.tables
		// Search newest-first within each level (last added = newest insert).
		for i := len(tables) - 1; i >= 0; i-- {
			rec, found, err := searchTable(t.bm, t.blockSize, tables[i], key)
			if err != nil {
				return types.Record{}, false, types.New(types.ErrSSTable, "lsm.Search",
					fmt.Errorf("search table %s: %w", tables[i].path, err))
			}
			if found {
				return rec, true, nil
			}
		}
	}
	return types.Record{}, false, nil
}

// PrefixScan returns all live records whose key starts with prefix,
// merged across all levels (newest version of each key wins).
func (t *Tree) PrefixScan(prefix string) ([]types.Record, error) {
	return t.collectMerged(func(h *Handle) ([]types.Record, error) {
		return prefixScanTable(t.bm, t.blockSize, h, prefix)
	})
}

// RangeScan returns all live records with keys in [min, max].
func (t *Tree) RangeScan(min, max string) ([]types.Record, error) {
	return t.collectMerged(func(h *Handle) ([]types.Record, error) {
		return rangeScanTable(t.bm, t.blockSize, h, min, max)
	})
}

// Compact checks every level and runs the configured compaction strategy
// wherever the trigger condition is met. Cascade compaction is handled
// inside each compactor's Compact() method.
func (t *Tree) Compact() error {
	for i, l := range t.levels {
		if i == len(t.levels)-1 {
			break // cannot compact the last level further
		}
		if t.comp.ShouldCompact(l) {
			if err := t.comp.Compact(t, i); err != nil {
				return types.New(types.ErrCompaction, "lsm.Compact",
					fmt.Errorf("compact level %d: %w", i, err))
			}
		}
	}
	return nil
}

// ─── Internal helpers ─────────────────────────────────────────────────────────

// collectMerged fans scanFn out over all SSTables, merges by newest timestamp,
// and filters out tombstones and expired TTL records.
func (t *Tree) collectMerged(scanFn func(*Handle) ([]types.Record, error)) ([]types.Record, error) {
	best := make(map[string]types.Record)

	for _, l := range t.levels {
		for _, h := range l.tables {
			recs, err := scanFn(h)
			if err != nil {
				return nil, err
			}
			for _, rec := range recs {
				if ex, ok := best[rec.Key]; !ok || rec.Timestamp > ex.Timestamp {
					best[rec.Key] = rec
				}
			}
		}
	}

	now := time.Now().UnixNano()
	out := make([]types.Record, 0, len(best))
	for _, rec := range best {
		if rec.Tombstone {
			continue
		}
		if rec.TTL > 0 && now > rec.Timestamp+rec.TTL {
			continue
		}
		out = append(out, rec)
	}
	return out, nil
}

// nextPath generates a unique file-path prefix for a new SSTable on level li.
// Format: <SSTableDir>/sstable_<li>_<timestamp>_<counter>
// Matches the sstable_<level>_<timestamp> pattern that loadFromDisk parses,
// so both flush-produced and compaction-produced SSTables are reloaded correctly.
func (t *Tree) nextPath(li int) string {
	t.counter++
	id := t.counter
	ts := time.Now().UnixNano()
	dir := t.cfg.Paths.SSTableDir
	_ = os.MkdirAll(dir, 0755)
	return filepath.Join(dir, fmt.Sprintf("sstable_%d_%d_%d", li, ts, id))
}

// loadFromDisk scans SSTableDir for SSTable data files and registers their
// handles so the tree reflects persisted state after a restart.
//
// File naming from sstable.Flush:
//   SingleFile=true  -> basePath + ".sst.data_section" (sentinel)
//   SingleFile=false -> basePath + ".data"             (sentinel)
//
// basePath format: "sstable_<level>_<timestamp>"
// Level is the first numeric segment after the first underscore.
func (t *Tree) loadFromDisk() error {
	dir := t.cfg.Paths.SSTableDir
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil // first run
	}
	if err != nil {
		return types.New(types.ErrIO, "lsm.loadFromDisk",
			fmt.Errorf("read SSTable dir %s: %w", dir, err))
	}

	singleFile := t.cfg.SSTable.SingleFile

	// Choose the sentinel suffix that identifies one SSTable on disk.
	var sentinel string
	if singleFile {
		sentinel = ".sst.data_section"
	} else {
		sentinel = ".data"
	}

	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), sentinel) {
			continue
		}

		// base = e.g. "sstable_1_1771267826870877100.sst" (singleFile)
		//          or "sstable_1_1771267826870877100"      (multiFile)
		base := strings.TrimSuffix(e.Name(), sentinel)
		fullPath := filepath.Join(dir, base)

		// Parse level from "sstable_<level>_<timestamp>[.sst]"
		// Split on "_", second token is the level number.
		li := 0
		parts := strings.SplitN(base, "_", 3)
		if len(parts) >= 2 {
			fmt.Sscanf(parts[1], "%d", &li)
		}
		if li < 0 || li >= len(t.levels) {
			li = 0
		}

		// Build a temporary handle just to get the correct index path.
		tmp := newHandle(li, fullPath, "", "", 0, singleFile)
		min, max := indexKeyRange(t.bm, tmp.IndexPath())

		var sizeB int64
		if info, err := os.Stat(tmp.DataPath()); err == nil {
			sizeB = info.Size()
		}

		t.levels[li].add(newHandle(li, fullPath, min, max, sizeB, singleFile))
	}
	return nil
}

// ─── Accessors used by Compactor implementations ──────────────────────────────

// Levels returns the slice of levels (needed by Compactor.Compact).
func (t *Tree) Levels() []*Level { return t.levels }