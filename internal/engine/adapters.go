// internal/engine/adapters.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/lsm"
	"KVengine-NASP/internal/rate"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// ─── LSM tree adapter ────────────────────────────────────────────────────────

// LSMTreeAdapter wraps lsm.Tree and adapts it to the engine.LSMTree interface.
type LSMTreeAdapter struct {
	tree *lsm.Tree
}

func (a *LSMTreeAdapter) Insert(table SSTableHandle) error              { return a.tree.Insert(table) }
func (a *LSMTreeAdapter) Search(key string) (types.Record, bool, error) { return a.tree.Search(key) }
func (a *LSMTreeAdapter) PrefixScan(prefix string) ([]types.Record, error) {
	return a.tree.PrefixScan(prefix)
}
func (a *LSMTreeAdapter) RangeScan(min, max string) ([]types.Record, error) {
	return a.tree.RangeScan(min, max)
}
func (a *LSMTreeAdapter) Compact() error { return a.tree.Compact() }

// ─── SSTable adapters ────────────────────────────────────────────────────────

// EngineSSTableWriter writes flushed memtables as new level-0 SSTables.
type EngineSSTableWriter struct {
	tree *lsm.Tree
}

// Write stores records (sorted by key, unique) in a new SSTable.
func (w *EngineSSTableWriter) Write(records []types.Record) (SSTableHandle, error) {
	if len(records) == 0 {
		return nil, types.New(types.ErrSSTable, "EngineSSTableWriter.Write", fmt.Errorf("no records to write"))
	}
	return w.tree.WriteTable(records, 0)
}

// EngineSSTableReader exposes SSTable reads outside the normal read path.
type EngineSSTableReader struct {
	tree     *lsm.Tree
	blockMgr *block.FileBlockManager
}

func (r *EngineSSTableReader) Get(key string) (types.Record, bool, error) { return r.tree.Search(key) }
func (r *EngineSSTableReader) PrefixScan(prefix string) ([]types.Record, error) {
	return r.tree.PrefixScan(prefix)
}
func (r *EngineSSTableReader) RangeScan(min, max string) ([]types.Record, error) {
	return r.tree.RangeScan(min, max)
}

// ValidateMerkle validates the SSTable rooted at basePath against its Merkle tree.
// The layout (single or multi file) is detected from the files on disk.
func (r *EngineSSTableReader) ValidateMerkle(basePath string, _ bool) (bool, int, error) {
	tbl, err := sstable.OpenTable(r.blockMgr, basePath)
	if err != nil {
		return false, -1, err
	}
	return tbl.ValidateMerkle()
}

// ─── Accessors ───────────────────────────────────────────────────────────────

func (e *KVEngine) GetBlockManager() *block.FileBlockManager  { return e.blockMgr }
func (e *KVEngine) GetCache() Cache                           { return e.cache }
func (e *KVEngine) GetRateLimiter() RateLimiter               { return e.rateLimiter }
func (e *KVEngine) GetWAL() *wal.WAL                          { return e.wal }
func (e *KVEngine) GetActiveMemtable() Memtable               { return e.activeMemtable }
func (e *KVEngine) GetImmutableMemtables() []Memtable         { return e.immutableMemtables }
func (e *KVEngine) GetProbabilisticStore() ProbabilisticStore { return e.probabilisticStore }

// SetRateLimiter replaces the rate limiter (nil disables it).
func (e *KVEngine) SetRateLimiter(limiter RateLimiter) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rateLimiter = limiter
}

// DisableRateLimit disables rate limiting.
func (e *KVEngine) DisableRateLimit() { e.SetRateLimiter(nil) }

// EnableRateLimit enables rate limiting with the given parameters.
func (e *KVEngine) EnableRateLimit(tokens int, refillInterval time.Duration) {
	e.SetRateLimiter(rate.NewTokenBucket(tokens, refillInterval))
}

// ─── Statistics ──────────────────────────────────────────────────────────────

// MemtableStats returns statistics about memtables.
type MemtableStats struct {
	ActiveSize     int
	ActiveIsFull   bool
	ImmutableCount int
	ImmutableSizes []int
	TotalRecords   int
	Implementation string
}

// GetMemtableStats returns statistics about memtables.
func (e *KVEngine) GetMemtableStats() MemtableStats {
	e.mu.Lock()
	defer e.mu.Unlock()

	stats := MemtableStats{
		ActiveSize:     e.activeMemtable.Size(),
		ActiveIsFull:   e.activeMemtable.IsFull(),
		ImmutableCount: len(e.immutableMemtables),
		ImmutableSizes: make([]int, len(e.immutableMemtables)),
		Implementation: e.config.Memtable.Implementation,
	}
	stats.TotalRecords = stats.ActiveSize
	for i, m := range e.immutableMemtables {
		stats.ImmutableSizes[i] = m.Size()
		stats.TotalRecords += m.Size()
	}
	return stats
}

// WALStats returns statistics about the WAL.
type WALStats struct {
	SegmentCount    int
	ActiveSegmentID int
	TotalBlocks     int
	Records         uint64
}

// GetWALStats returns statistics about the WAL.
func (e *KVEngine) GetWALStats() WALStats {
	e.mu.Lock()
	defer e.mu.Unlock()

	stats := WALStats{SegmentCount: len(e.wal.Segments())}
	if seg := e.wal.ActiveSeg(); seg != nil {
		stats.ActiveSegmentID = seg.ID()
	}
	for _, seg := range e.wal.Segments() {
		stats.TotalBlocks += int(seg.CurBlocks())
		stats.Records += seg.RecordCount()
	}
	return stats
}

// GetLSMStats returns per-level SSTable statistics.
func (e *KVEngine) GetLSMStats() []lsm.LevelInfo {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tree.LevelStats()
}

// SyncWAL is a no-op kept for compatibility: every WAL write is already
// fsynced before the operation is acknowledged.
func (e *KVEngine) SyncWAL() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checkOpen("SyncWAL")
}

// TableValidation is the Merkle validation result of one SSTable.
type TableValidation struct {
	Path     string
	Level    int
	OK       bool
	BadBlock int
	Err      error
}

// ValidateSSTables checks every SSTable's data blocks against its Merkle tree.
func (e *KVEngine) ValidateSSTables() ([]TableValidation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("ValidateSSTables"); err != nil {
		return nil, err
	}
	var out []TableValidation
	for _, h := range e.tree.Handles() {
		ok, bad, err := e.sstableReader.ValidateMerkle(h.Path(), h.Table().SingleFile())
		out = append(out, TableValidation{Path: h.Path(), Level: h.Level(), OK: ok && err == nil, BadBlock: bad, Err: err})
	}
	return out, nil
}
