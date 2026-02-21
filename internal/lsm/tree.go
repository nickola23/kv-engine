// Package lsm implements a Log-Structured Merge Tree (LSM Tree).
//
// Architecture (spec section 1.4 and LSM presentation):
//
//   Level 0 (C0) = Memtable (in memory, managed by the engine, NOT this package)
//   Level 1 (C1) … Ck = SSTables on disk, organised in levels
//
//   When the Memtable fills up, the engine calls Insert() with the new SSTable
//   handle (level 0 in the LSM sense = the freshest disk level).
//
//   Search proceeds from lower-indexed levels (newer) to higher (older).
//
//   Two compaction strategies are supported:
//     "size-tiered" – merge MaxTablesPerLevel tables per level into Ci+1.
//     "leveled"     – merge selected table(s) with overlapping tables on Ci+1.
//
// All file reads go through the BlockManager (spec section 1.6).
package lsm

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Tree is the LSM tree. It is safe for concurrent use.
// Exported because the Compactor interface (interfaces.go) references *Tree.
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
		dataSuffix = ".sst.data"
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
func (t *Tree) Search(key string) (types.Record, bool, error) {
	for _, l := range t.levels {
		// Search newest-first within each level.
		for i := len(l.tables) - 1; i >= 0; i-- {
			rec, found, err := searchTable(t.bm, t.blockSize, l.tables[i], key)
			if err != nil {
				return types.Record{}, false, types.New(types.ErrSSTable, "lsm.Search",
					fmt.Errorf("search table %s: %w", l.tables[i].path, err))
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

// Compact checks every level and runs the configured compaction strategy.
func (t *Tree) Compact() error {
	for i, l := range t.levels {
		if i == len(t.levels)-1 {
			break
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

// nextPath generates a unique file-path prefix for a new SSTable.
// Format: <SSTableDir>/sstable_<level>_<timestamp>_<counter>
//
// loadFromDisk parses the level from parts[1] when splitting on "_",
// so the "sstable" prefix + level must always be the first two "_"-separated
// tokens. The timestamp and counter follow.
func (t *Tree) nextPath(li int) string {
	t.counter++
	ts := time.Now().UnixNano()
	dir := t.cfg.Paths.SSTableDir
	_ = os.MkdirAll(dir, 0755)
	return filepath.Join(dir, fmt.Sprintf("sstable_%d_%d_%d", li, ts, t.counter))
}

// loadFromDisk scans SSTableDir for SSTable data files and registers their
// handles so the tree reflects persisted state after a restart.
//
// Sentinel suffix (identifies exactly one SSTable file on disk):
//   singleFile=true  → ".sst.data"
//   singleFile=false → ".data"
//
// After stripping the sentinel from the filename we get the clean base name,
// e.g. "sstable_0_1234567890_1" (no ".sst" leftover). The full base path is
// then filepath.Join(dir, baseName).
//
// Level is parsed from baseName: "sstable_<level>_<timestamp>_<counter>"
// → SplitN on "_" gives ["sstable", "<level>", ...] → parts[1].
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

	// The sentinel is the complete suffix we look for and strip.
	// singleFile=true:  "sstable_0_123_1.sst.data"  → strip ".sst.data"  → "sstable_0_123_1"
	// singleFile=false: "sstable_0_123_1.data"       → strip ".data"      → "sstable_0_123_1"
	var sentinel string
	if singleFile {
		sentinel = ".sst.data"
	} else {
		sentinel = ".data"
	}

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, sentinel) {
			continue
		}

		// Clean base name, e.g. "sstable_0_1234567890_1"
		baseName := strings.TrimSuffix(name, sentinel)
		fullPath := filepath.Join(dir, baseName)

		// Parse level: "sstable_<level>_<timestamp>_<counter>"
		// SplitN limit=3 gives ["sstable", "<level>", "<rest>"]
		li := 0
		parts := strings.SplitN(baseName, "_", 3)
		if len(parts) >= 2 {
			fmt.Sscanf(parts[1], "%d", &li)
		}
		if li < 0 || li >= len(t.levels) {
			li = 0
		}

		// Build a temporary handle to get the correct index path.
		tmp := newHandle(li, fullPath, "", "", 0, singleFile)
		min, max := indexKeyRange(t.bm, tmp.IndexPath())

		var sizeB int64
		if info, err := os.Stat(tmp.DataPath()); err == nil {
			sizeB = info.Size()
		}

		t.levels[li].add(newHandle(li, fullPath, min, max, sizeB, singleFile))
		// fmt.Printf("[lsm] loaded SSTable level=%d path=%s min=%q max=%q\n", li, fullPath, min, max)
	}
	return nil
}

// Levels returns the slice of levels (needed by Compactor.Compact).
func (t *Tree) Levels() []*Level { return t.levels }