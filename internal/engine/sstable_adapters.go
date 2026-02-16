// internal/engine/sstable_adapters.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// EngineSSTableWriter implements SSTableWriter interface
type EngineSSTableWriter struct {
	config   *config.Config
	blockMgr *block.FileBlockManager
	counter  *int // Pointer to engine's counter
}

// NewEngineSSTableWriter creates a new SSTable writer
func NewEngineSSTableWriter(cfg *config.Config, blockMgr *block.FileBlockManager, counter *int) SSTableWriter {
	return &EngineSSTableWriter{
		config:   cfg,
		blockMgr: blockMgr,
		counter:  counter,
	}
}

// Write writes records to a new SSTable using sstable.Flush
func (w *EngineSSTableWriter) Write(records []types.Record) (SSTableHandle, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf("no records to write")
	}

	// Use sstable.Flush to create the SSTable
	fc := sstable.FlushConfig{
		Records:   records,
		Config:    *w.config,
		BlockMgr:  w.blockMgr,
		SSTableID: *w.counter,
	}
	*w.counter++

	handle, err := sstable.Flush(fc)
	if err != nil {
		return nil, err
	}

	// Wrap in engine handle that implements the interface
	return &EngineSSTableHandle{
		basePath:   handle.BasePath,
		minKey:     handle.MinKey,
		maxKey:     handle.MaxKey,
		timestamp:  handle.Timestamp,
		singleFile: handle.SingleFile,
		level:      0, // Always insert at L0
	}, nil
}

// EngineSSTableHandle implements SSTableHandle interface
type EngineSSTableHandle struct {
	basePath   string
	minKey     string
	maxKey     string
	timestamp  int64
	singleFile bool
	level      int
}

func (h *EngineSSTableHandle) Level() int {
	return h.level
}

func (h *EngineSSTableHandle) Path() string {
	return h.basePath
}

func (h *EngineSSTableHandle) MinKey() string {
	return h.minKey
}

func (h *EngineSSTableHandle) MaxKey() string {
	return h.maxKey
}

// EngineSSTableReader implements SSTableReader interface
type EngineSSTableReader struct {
	config   *config.Config
	blockMgr *block.FileBlockManager
}

// NewEngineSSTableReader creates a new SSTable reader
func NewEngineSSTableReader(cfg *config.Config, blockMgr *block.FileBlockManager) SSTableReader {
	return &EngineSSTableReader{
		config:   cfg,
		blockMgr: blockMgr,
	}
}

// Get retrieves a record from an SSTable (called through LSMTree)
func (r *EngineSSTableReader) Get(key string) (types.Record, bool, error) {
	return types.Record{}, false, fmt.Errorf("Get should be called through LSMTree")
}

// PrefixScan scans records with given prefix (called through LSMTree)
func (r *EngineSSTableReader) PrefixScan(prefix string) ([]types.Record, error) {
	return nil, fmt.Errorf("PrefixScan should be called through LSMTree")
}

// RangeScan scans records in range (called through LSMTree)
func (r *EngineSSTableReader) RangeScan(min string, max string) ([]types.Record, error) {
	return nil, fmt.Errorf("RangeScan should be called through LSMTree")
}

// ValidateMerkle validates the merkle tree
func (r *EngineSSTableReader) ValidateMerkle() error {
	return fmt.Errorf("not implemented")
}
