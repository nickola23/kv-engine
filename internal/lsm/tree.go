// Package lsm implements the Log-Structured Merge Tree that organises SSTables
// into levels.
//
//	Memtables (managed by the engine) are flushed into level 0.
//	Level i holds data that is newer than level i+1. Inside a level, a table
//	with a larger sequence number is newer.
//
// Two compaction strategies are supported:
//
//	"size-tiered" – when a level holds MaxTablesPerLevel tables they are all
//	                merged into one table on the next level (the last level
//	                is merged in place).
//	"leveled"     – level 0 is compacted when it holds 4 tables; level i>0 has a
//	                byte budget of BaseLevelSizeMB·multiplier^(i-1). When it is
//	                exceeded one table is merged with the overlapping tables of
//	                level i+1, keeping key ranges inside a level disjoint.
//
// All file I/O goes through the Block Manager.
package lsm

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/scan"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Tree is the LSM tree. The engine serialises access to it.
type Tree struct {
	levels  [][]*Handle // each level sorted by seq ascending (oldest first)
	comp    Compactor
	cfg     config.Config
	bm      *block.FileBlockManager
	nextSeq uint64

	openIters     int       // live iterators that may still read table files
	pendingDelete []*Handle // tables removed from the tree while iterators were open
}

// NewTree creates the tree and reloads every SSTable persisted on disk.
func NewTree(cfg config.Config, bm *block.FileBlockManager) (*Tree, error) {
	maxLevels := cfg.LSM.MaxLevels
	if maxLevels < 1 {
		maxLevels = 1
	}

	var comp Compactor
	switch cfg.LSM.Compaction.Strategy {
	case "leveled":
		comp = NewLeveledCompactor(cfg.LSM.Compaction.Leveled.BaseLevelSizeMB, cfg.LSM.Compaction.Leveled.LevelSizeMultiplier)
	default:
		comp = NewSizeTieredCompactor(cfg.LSM.Compaction.SizeTiered.MaxTablesPerLevel)
	}

	t := &Tree{
		levels:  make([][]*Handle, maxLevels),
		comp:    comp,
		cfg:     cfg,
		bm:      bm,
		nextSeq: 1,
	}
	if err := os.MkdirAll(cfg.Paths.SSTableDir, 0755); err != nil {
		return nil, types.New(types.ErrIO, "lsm.NewTree", err)
	}
	if err := t.loadFromDisk(); err != nil {
		return nil, err
	}
	return t, nil
}

func (t *Tree) lastLevel() int { return len(t.levels) - 1 }

func (t *Tree) tablePath(level int, seq uint64) string {
	return filepath.Join(t.cfg.Paths.SSTableDir, fmt.Sprintf("sstable_%d_%020d", level, seq))
}

// parseTableName extracts level and seq from "sstable_<level>_<seq>".
func parseTableName(base string) (int, uint64, bool) {
	parts := strings.Split(base, "_")
	if len(parts) != 3 || parts[0] != "sstable" {
		return 0, 0, false
	}
	level, err1 := strconv.Atoi(parts[1])
	seq, err2 := strconv.ParseUint(parts[2], 10, 64)
	if err1 != nil || err2 != nil || level < 0 {
		return 0, 0, false
	}
	return level, seq, true
}

// loadFromDisk registers every complete SSTable found in SSTableDir.
func (t *Tree) loadFromDisk() error {
	dir := t.cfg.Paths.SSTableDir
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return types.New(types.ErrIO, "lsm.loadFromDisk", err)
	}

	seen := map[string]bool{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		var base string
		switch {
		case strings.HasSuffix(name, sstable.SingleFileSuffix):
			base = strings.TrimSuffix(name, sstable.SingleFileSuffix)
		case strings.HasSuffix(name, sstable.MetaSuffix):
			base = strings.TrimSuffix(name, sstable.MetaSuffix)
		default:
			continue
		}
		level, seq, ok := parseTableName(base)
		if !ok || seen[base] {
			continue
		}
		seen[base] = true

		path := filepath.Join(dir, base)
		if _, err := sstable.OpenTable(t.bm, path); err != nil {
			if types.HasCode(err, types.ErrInvalidConfig) {
				return err
			}
			// No valid header: the table was never completed (crash during a
			// flush or compaction whose inputs were kept). Remove the leftover.
			fmt.Printf("WARNING: removing incomplete SSTable %s: %v\n", path, err)
			_ = sstable.DeleteTableFiles(t.bm, path)
			continue
		}
		h, err := t.openHandle(path, level, seq)
		if err != nil {
			// A complete table whose metadata is damaged: keep the files for
			// inspection but do not serve it.
			fmt.Printf("WARNING: skipping damaged SSTable %s: %v\n", path, err)
			if seq >= t.nextSeq {
				t.nextSeq = seq + 1
			}
			continue
		}
		if seq >= t.nextSeq {
			t.nextSeq = seq + 1
		}
		if h.level > t.lastLevel() {
			h.level = t.lastLevel()
		}
		t.levels[h.level] = append(t.levels[h.level], h)
	}
	for i := range t.levels {
		t.sortLevel(i)
	}
	return nil
}

func (t *Tree) openHandle(path string, level int, seq uint64) (*Handle, error) {
	tbl, err := sstable.OpenTable(t.bm, path)
	if err != nil {
		return nil, err
	}
	minKey, maxKey, err := tbl.KeyRange()
	if err != nil {
		return nil, err
	}
	return &Handle{
		level:  level,
		seq:    seq,
		path:   path,
		minKey: minKey,
		maxKey: maxKey,
		sizeB:  tbl.DiskSize(),
		table:  tbl,
	}, nil
}

func (t *Tree) sortLevel(i int) {
	sort.Slice(t.levels[i], func(a, b int) bool { return t.levels[i][a].seq < t.levels[i][b].seq })
}

// newWriter starts a new table at level and returns it with its path and seq.
func (t *Tree) newWriter(level int, expected int) (*sstable.Writer, string, uint64, error) {
	seq := t.nextSeq
	t.nextSeq++
	path := t.tablePath(level, seq)
	opts := sstable.OptionsFromConfig(t.cfg.SSTable)
	opts.ExpectedRecords = expected
	w, err := sstable.NewWriter(t.bm, path, opts)
	return w, path, seq, err
}

func (t *Tree) finishWriter(w *sstable.Writer, path string, level int, seq uint64) (*Handle, error) {
	if _, err := w.Finish(); err != nil {
		w.Abort()
		return nil, err
	}
	h, err := t.openHandle(path, level, seq)
	if err != nil {
		_ = sstable.DeleteTableFiles(t.bm, path)
		return nil, err
	}
	return h, nil
}

// WriteTable writes sorted, unique records into a new table at the given level.
// The table is not visible until it is passed to Insert.
func (t *Tree) WriteTable(records []types.Record, level int) (*Handle, error) {
	if len(records) == 0 {
		return nil, types.New(types.ErrSSTable, "lsm.WriteTable", fmt.Errorf("no records to write"))
	}
	if level < 0 || level > t.lastLevel() {
		level = 0
	}
	w, path, seq, err := t.newWriter(level, len(records))
	if err != nil {
		return nil, err
	}
	for _, rec := range records {
		if err := w.Add(rec); err != nil {
			w.Abort()
			return nil, err
		}
	}
	return t.finishWriter(w, path, level, seq)
}

// Insert registers a table produced by WriteTable.
func (t *Tree) Insert(table interface {
	Level() int
	Path() string
	MinKey() string
	MaxKey() string
}) error {
	h, ok := table.(*Handle)
	if !ok {
		var err error
		if _, exists := sstable.TableExists(table.Path()); !exists {
			return types.New(types.ErrSSTable, "lsm.Insert", fmt.Errorf("no SSTable at %s", table.Path()))
		}
		seq := t.nextSeq
		t.nextSeq++
		h, err = t.openHandle(table.Path(), table.Level(), seq)
		if err != nil {
			return err
		}
	}
	if h.level < 0 || h.level > t.lastLevel() {
		h.level = 0
	}
	t.levels[h.level] = append(t.levels[h.level], h)
	t.sortLevel(h.level)
	return nil
}

// ordered returns all tables newest first: level 0 (newest seq first), then level 1, …
func (t *Tree) ordered() []*Handle {
	var out []*Handle
	for _, level := range t.levels {
		for i := len(level) - 1; i >= 0; i-- {
			out = append(out, level[i])
		}
	}
	return out
}

// Search returns the newest version of key (tombstones included).
func (t *Tree) Search(key string) (types.Record, bool, error) {
	for _, h := range t.ordered() {
		if !h.mayContain(key) {
			continue
		}
		rec, found, err := h.table.Get(key)
		if err != nil {
			return types.Record{}, false, types.New(types.ErrSSTable, "lsm.Search",
				fmt.Errorf("search %s: %w", h.path, err))
		}
		if found {
			return rec, true, nil
		}
	}
	return types.Record{}, false, nil
}

type tableSource struct{ it *sstable.Iterator }

func (s tableSource) Next() (types.Record, bool, error) { return s.it.Next() }
func (s tableSource) Close()                            { s.it.Close() }

// Sources returns one ordered source per table (newest first) starting at key
// start. While the sources are in use the caller must hold an iterator
// reference (AcquireIterator/ReleaseIterator) so compaction cannot delete files.
func (t *Tree) Sources(start string) []scan.Source {
	var out []scan.Source
	for _, h := range t.ordered() {
		if h.maxKey < start {
			continue
		}
		out = append(out, tableSource{it: h.table.NewIterator(start)})
	}
	return out
}

// AcquireIterator pins the current table files until ReleaseIterator.
func (t *Tree) AcquireIterator() { t.openIters++ }

// ReleaseIterator unpins table files and deletes tables compacted meanwhile.
func (t *Tree) ReleaseIterator() {
	if t.openIters > 0 {
		t.openIters--
	}
	if t.openIters == 0 && len(t.pendingDelete) > 0 {
		deleteOldestFirst(t.pendingDelete)
		t.pendingDelete = nil
	}
}

func (t *Tree) liveScan(start string, bounds scan.Bounds) ([]types.Record, error) {
	t.AcquireIterator()
	it := scan.NewLiveIterator(scan.NewMergeIterator(t.Sources(start)), bounds, nil, t.ReleaseIterator)
	defer it.Close()
	var out []types.Record
	for {
		rec, ok, err := it.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return out, nil
		}
		out = append(out, rec)
	}
}

// PrefixScan returns the live records (newest version, no tombstones/expired)
// whose key starts with prefix, in ascending key order.
func (t *Tree) PrefixScan(prefix string) ([]types.Record, error) {
	return t.liveScan(prefix, scan.Bounds{Prefix: prefix})
}

// RangeScan returns the live records with keys in [min, max], ascending.
func (t *Tree) RangeScan(min, max string) ([]types.Record, error) {
	if min > max {
		return nil, nil
	}
	return t.liveScan(min, scan.Bounds{Max: max, HasMax: true})
}

// Compact runs the configured strategy until no level needs compaction.
func (t *Tree) Compact() error {
	for round := 0; round < 10000; round++ {
		did := false
		for li := range t.levels {
			if t.comp.ShouldCompact(t, li) {
				if err := t.comp.Compact(t, li); err != nil {
					return types.New(types.ErrCompaction, "lsm.Compact",
						fmt.Errorf("compact level %d: %w", li, err))
				}
				did = true
				break
			}
		}
		if !did {
			return nil
		}
	}
	return types.New(types.ErrCompaction, "lsm.Compact", fmt.Errorf("compaction did not converge"))
}

// removeTables unregisters tables and deletes their files (deferred while iterators are open).
func (t *Tree) removeTables(hs []*Handle) {
	drop := make(map[*Handle]bool, len(hs))
	for _, h := range hs {
		drop[h] = true
	}
	for li := range t.levels {
		kept := t.levels[li][:0]
		for _, h := range t.levels[li] {
			if !drop[h] {
				kept = append(kept, h)
			}
		}
		t.levels[li] = kept
	}
	if t.openIters > 0 {
		t.pendingDelete = append(t.pendingDelete, hs...)
		return
	}
	deleteOldestFirst(hs)
}

// deleteOldestFirst deletes tables from the oldest (deepest level, lowest seq)
// to the newest. If the process stops midway, the tables left behind are the
// newest ones, which still shadow everything correctly (an older value can
// never outlive the newer tombstone that hid it).
func deleteOldestFirst(hs []*Handle) {
	hs = append([]*Handle(nil), hs...)
	sort.Slice(hs, func(i, j int) bool {
		if hs[i].level != hs[j].level {
			return hs[i].level > hs[j].level
		}
		return hs[i].seq < hs[j].seq
	})
	for _, h := range hs {
		if err := h.table.Delete(); err != nil {
			fmt.Printf("WARNING: failed to delete SSTable %s: %v\n", h.path, err)
		}
	}
}

// Handles returns all registered tables, newest first.
func (t *Tree) Handles() []*Handle { return t.ordered() }

// LevelInfo summarises one level.
type LevelInfo struct {
	Level   int
	Tables  int
	Bytes   int64
	Records uint64
}

// LevelStats returns per-level statistics.
func (t *Tree) LevelStats() []LevelInfo {
	out := make([]LevelInfo, len(t.levels))
	for i, level := range t.levels {
		out[i].Level = i
		out[i].Tables = len(level)
		for _, h := range level {
			out[i].Bytes += h.sizeB
			out[i].Records += h.table.RecordCount()
		}
	}
	return out
}
