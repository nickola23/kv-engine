// internal/engine/sstable_adapters.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// EngineSSTableWriter implements SSTableWriter by delegating to sstable.Flush.
type EngineSSTableWriter struct {
	config  *config.Config
	blockMgr *block.FileBlockManager
	counter *int // pointer to engine's monotonic SSTable counter
}

// NewEngineSSTableWriter creates a new SSTable writer adapter.
func NewEngineSSTableWriter(cfg *config.Config, blockMgr *block.FileBlockManager, counter *int) SSTableWriter {
	return &EngineSSTableWriter{
		config:   cfg,
		blockMgr: blockMgr,
		counter:  counter,
	}
}

// Write flushes sorted records to a new SSTable and returns a handle.
// Records must be sorted by key by the caller (engine flush path sorts the memtable).
func (w *EngineSSTableWriter) Write(records []types.Record) (SSTableHandle, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf("no records to write")
	}

	fc := sstable.FlushConfig{
		Records:   records,
		Config:    *w.config,
		BlockMgr:  w.blockMgr,
		SSTableID: *w.counter,
		Level: 0,
	}
	*w.counter++

	handle, err := sstable.Flush(fc)
	if err != nil {
		return nil, fmt.Errorf("sstable flush: %w", err)
	}

	return &EngineSSTableHandle{
		basePath:   handle.BasePath,
		minKey:     handle.MinKey,
		maxKey:     handle.MaxKey,
		timestamp:  handle.Timestamp,
		singleFile: handle.SingleFile,
		level:      0, // new SSTables always enter at L0
	}, nil
}

// -----------------------------------------------------------------------

// EngineSSTableHandle implements the SSTableHandle interface.
type EngineSSTableHandle struct {
	basePath   string
	minKey     string
	maxKey     string
	timestamp  int64
	singleFile bool
	level      int
}

func (h *EngineSSTableHandle) Level() int    { return h.level }
func (h *EngineSSTableHandle) Path() string  { return h.basePath }
func (h *EngineSSTableHandle) MinKey() string { return h.minKey }
func (h *EngineSSTableHandle) MaxKey() string { return h.maxKey }

// -----------------------------------------------------------------------

// EngineSSTableReader implements SSTableReader by creating per-table readers.
type EngineSSTableReader struct {
	config   *config.Config
	blockMgr *block.FileBlockManager
}

// NewEngineSSTableReader creates a new SSTable reader adapter.
func NewEngineSSTableReader(cfg *config.Config, blockMgr *block.FileBlockManager) SSTableReader {
	return &EngineSSTableReader{
		config:   cfg,
		blockMgr: blockMgr,
	}
}

// readerFor opens an SSTableReader for the given base path.
func (r *EngineSSTableReader) readerFor(basePath string, singleFile bool) (*sstable.SSTableReader, error) {
	return sstable.NewSSTableReader(basePath, singleFile, r.blockMgr)
}

// Get is a convenience method used outside the LSM tree (e.g. direct lookups).
// In the normal read path, Get is called through the LSMTree which manages
// which SSTable to search; this method delegates to one specific table.
func (r *EngineSSTableReader) Get(key string) (types.Record, bool, error) {
	return types.Record{}, false, fmt.Errorf("Get must be called through the LSMTree, not directly on EngineSSTableReader")
}

// PrefixScan returns all records with the given prefix (called through LSMTree).
func (r *EngineSSTableReader) PrefixScan(prefix string) ([]types.Record, error) {
	return nil, fmt.Errorf("PrefixScan must be called through the LSMTree")
}

// RangeScan returns all records in [min, max] (called through LSMTree).
func (r *EngineSSTableReader) RangeScan(min string, max string) ([]types.Record, error) {
	return nil, fmt.Errorf("RangeScan must be called through the LSMTree")
}

// ValidateMerkle validates the data integrity of the SSTable at basePath.
func (r *EngineSSTableReader) ValidateMerkle(basePath string, singleFile bool) (bool, int, error) {
	reader, err := r.readerFor(basePath, singleFile)
	if err != nil {
		return false, -1, fmt.Errorf("failed to open SSTable reader: %w", err)
	}
	return reader.ValidateMerkle()
}