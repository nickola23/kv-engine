// internal/engine/initialization.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/cache"
	"KVengine-NASP/internal/lsm"
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/rate"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"time"
)

// initialize sets up all engine components
func (e *KVEngine) initialize() error {
	// Ensure data directories exist
	if err := e.ensureDirectories(); err != nil {
		return types.New(types.ErrIO, "initialize", fmt.Errorf("failed to create directories: %w", err))
	}

	// Initialize BlockManager
	blockSizeBytes := uint64(e.config.Block.BlockSizeKB * 1024)
	blockCacheCapacity := e.config.BlockCache.MaxBlocks

	var err error
	e.blockMgr, err = block.NewFileBlockManager(blockSizeBytes, blockCacheCapacity)
	if err != nil {
		return types.New(types.ErrInvalidConfig, "initialize", fmt.Errorf("failed to create block manager: %w", err))
	}

	// Initialize Cache (if enabled)
	if e.config.Cache.Enabled {
		e.cache = cache.NewLRUCache(e.config.Cache.MaxEntries)
	}

	// Initialize WAL
	walBlockManager, err := block.NewFileBlockManager(uint64(e.config.WAL.SegmentBlockSize), blockCacheCapacity)
	if err != nil {
		return types.New(types.ErrInvalidConfig, "initialize", fmt.Errorf("failed to create wal block manager: %w", err))
	}
	e.wal, err = wal.NewWAL(
		e.config.Paths.WALDir,
		uint64(e.config.WAL.SegmentBlockSize),
		uint64(e.config.WAL.SegmentMaxRecords),
		walBlockManager,
	)
	if err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to create WAL: %w", err))
	}

	// Initialize Memtable
	e.activeMemtable = memtable.New(e.config.Memtable)

	// Initialize ProbabilisticStore
	hashSeed := uint64(12345)
	e.probabilisticStore = probabilistic.NewProbabilisticStore(hashSeed)

	// Initialize LSM Tree with real lsm package
	lsmTree, err := lsm.NewTree(*e.config, e.blockMgr, e.probabilisticStore)
	if err != nil {
		return types.New(types.ErrInternal, "initialize", fmt.Errorf("failed to create LSM tree: %w", err))
	}
	e.lsmTree = &LSMTreeAdapter{tree: lsmTree}

	// Initialize SSTable Writer/Reader
	e.sstableWriter = NewEngineSSTableWriter(e.config, e.blockMgr, &e.sstableCounter)
	e.sstableReader = NewEngineSSTableReader(e.config, e.blockMgr)

	// Initialize RateLimiter (if enabled)
	if e.config.RateLimit.Enabled {
		e.rateLimiter = rate.NewTokenBucket(
			e.config.RateLimit.Tokens,
			time.Duration(e.config.RateLimit.RefillIntervalMs)*time.Millisecond,
		)
	}

	// Replay WAL to restore state
	if err := e.replayWAL(); err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to replay WAL: %w", err))
	}

	return nil
}

// ensureDirectories creates all necessary data directories
func (e *KVEngine) ensureDirectories() error {
	dirs := []string{
		e.config.Paths.DataDir,
		e.config.Paths.WALDir,
		e.config.Paths.SSTableDir,
		e.config.Paths.BackupDir,
		e.config.Paths.CheckpointDir,
	}

	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}

	return nil
}

// replayWAL replays the write-ahead log to restore memtable state
func (e *KVEngine) replayWAL() error {
	records, err := e.wal.Replay()
	if err != nil {
		return types.New(types.ErrWAL, "replayWAL", err)
	}

	for _, walRecord := range records {
		tombstone := len(walRecord.Value) == 0
		ttl := int64(0)

		if err := e.activeMemtable.Put(walRecord.Key, walRecord.Value, tombstone, ttl); err != nil {
			return types.New(types.ErrMemtable, "replayWAL", fmt.Errorf("failed to replay record %s: %w", walRecord.Key, err))
		}
	}

	return nil
}
