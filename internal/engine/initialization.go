// internal/engine/initialization.go
package engine

import (
	"KVengine-NASP/internal/backup"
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
	"path/filepath"
	"time"
)

// initialize sets up (or, after a restore, re-creates) all engine components
// from the files on disk.
func (e *KVEngine) initialize() error {
	cfg := e.config
	if err := e.ensureDirectories(); err != nil {
		return types.New(types.ErrIO, "initialize", fmt.Errorf("failed to create directories: %w", err))
	}

	var err error
	e.blockMgr, err = block.NewFileBlockManager(uint64(cfg.Block.BlockSizeKB*1024), cfg.BlockCache.MaxBlocks)
	if err != nil {
		return err
	}

	e.cache = nil
	if cfg.Cache.Enabled {
		e.cache = cache.NewLRUCache(cfg.Cache.MaxEntries)
	}

	// The WAL gets its own block manager because its block size is configured
	// separately. The WAL fsyncs every record before it is acknowledged.
	e.walBM, err = block.NewFileBlockManager(uint64(cfg.WAL.SegmentBlockSize), cfg.BlockCache.MaxBlocks)
	if err != nil {
		return err
	}
	e.wal, err = wal.OpenWAL(cfg.Paths.WALDir, uint64(cfg.WAL.SegmentBlockSize), uint64(cfg.WAL.SegmentMaxRecords), e.walBM)
	if err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to open WAL: %w", err))
	}

	e.activeMemtable = memtable.New(cfg.Memtable)
	e.activeFirstSeg = -1
	e.immutableMemtables = nil
	e.immutableFirstSegs = nil
	e.applyFloor = -1

	e.probabilisticStore = probabilistic.NewProbabilisticStore(12345)

	e.tree, err = lsm.NewTree(*cfg, e.blockMgr)
	if err != nil {
		return types.New(types.ErrInternal, "initialize", fmt.Errorf("failed to create LSM tree: %w", err))
	}
	e.lsmTree = &LSMTreeAdapter{tree: e.tree}
	e.sstableWriter = &EngineSSTableWriter{tree: e.tree}
	e.sstableReader = &EngineSSTableReader{tree: e.tree, blockMgr: e.blockMgr}

	if e.snapshotMgr == nil { // in-memory snapshots survive a restore
		e.snapshotMgr = backup.NewSnapshotManager(&snapshotSource{e: e})
	}
	e.checkpointMgr = backup.NewCheckpointManager(cfg.Paths.SSTableDir, cfg.Paths.CheckpointDir, cfg.Paths.WALDir)
	e.fullBackupMgr = backup.NewBackupManager(cfg.Paths.SSTableDir, cfg.Paths.WALDir, filepath.Join(cfg.Paths.BackupDir, "full"))
	e.incrementalMgr = backup.NewIncrementalBackupManager(cfg.Paths.SSTableDir, cfg.Paths.WALDir, filepath.Join(cfg.Paths.BackupDir, "incremental"))

	// Restore the memtables from the previous session.
	if err := e.replayWAL(); err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to replay WAL: %w", err))
	}

	e.loadTokenBucket()
	return nil
}

// ensureDirectories creates all required directories.
func (e *KVEngine) ensureDirectories() error {
	p := e.config.Paths
	for _, dir := range []string{p.DataDir, p.WALDir, p.SSTableDir, p.BackupDir, p.CheckpointDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return err
		}
	}
	return nil
}

// replayWAL re-applies every record still in the WAL to the memtables,
// preserving the original timestamps, TTLs and tombstones.
func (e *KVEngine) replayWAL() error {
	logged, err := e.wal.ReplayWithSegments()
	if err != nil {
		return types.New(types.ErrWAL, "replayWAL", err)
	}
	for _, lr := range logged {
		if err := e.applyRecords([]types.Record{lr.Record}, lr.SegmentID); err != nil {
			return types.New(types.ErrMemtable, "replayWAL",
				fmt.Errorf("failed to replay record %q: %w", lr.Record.Key, err))
		}
	}
	return nil
}

// loadTokenBucket restores the persisted rate-limiter state (or starts a full bucket).
func (e *KVEngine) loadTokenBucket() {
	cfg := e.config.RateLimit
	if !cfg.Enabled {
		e.rateLimiter = nil
		return
	}
	interval := time.Duration(cfg.RefillIntervalMs) * time.Millisecond

	data, found, err := e.internalGet(tokenBucketKey)
	if err == nil && found {
		tb := &rate.TokenBucket{}
		if derr := tb.Deserialize(data); derr == nil {
			tb.SetRefillInterval(interval)
			tb.SetCapacity(cfg.Tokens)
			e.rateLimiter = tb
			return
		} else {
			fmt.Printf("WARNING: token bucket state corrupted, starting fresh: %v\n", derr)
		}
	}
	e.rateLimiter = rate.NewTokenBucket(cfg.Tokens, interval)
}

// saveTokenBucket stores the bucket state as a hidden system record. It goes
// through the normal WAL + memtable path but bypasses the rate limiter.
func (e *KVEngine) saveTokenBucket() error {
	tb, ok := e.rateLimiter.(*rate.TokenBucket)
	if !ok {
		return nil // custom limiter: unknown serialization
	}
	data, err := tb.Serialize()
	if err != nil {
		return err
	}
	return e.logAndApply(wal.NewRecord(tokenBucketKey, data, false, e.nextTimestamp(), 0))
}
