package config

import (
	"KVengine-NASP/pkg/types"
	"errors"
)

func validBlockKB(kb int) bool {
	return kb == 4 || kb == 8 || kb == 16
}

// Validate checks the configuration for correctness and returns an error if invalid
func (c Config) Validate() error {
	op := "config.validate"
	fail := func(msg string) error {
		return types.New(types.ErrInvalidConfig, op, errors.New(msg))
	}

	if c.Paths.DataDir == "" {
		return fail("Paths.DataDir must not be empty")
	}
	if c.Paths.WALDir == "" {
		return fail("Paths.WALDir must not be empty")
	}
	if c.Paths.SSTableDir == "" {
		return fail("Paths.SSTableDir must not be empty")
	}
	if c.Paths.BackupDir == "" {
		return fail("Paths.BackupDir must not be empty")
	}
	if c.Paths.CheckpointDir == "" {
		return fail("Paths.CheckpointDir must not be empty")
	}

	// SegmentMaxRecords is the fixed segment size expressed in blocks.
	if c.WAL.SegmentMaxRecords <= 0 {
		return fail("WAL.SegmentMaxRecords (segment size in blocks) must be > 0")
	}
	if c.WAL.SegmentBlockSize != 4096 && c.WAL.SegmentBlockSize != 8192 && c.WAL.SegmentBlockSize != 16384 {
		return fail("WAL.SegmentBlockSize must be 4096, 8192 or 16384")
	}

	switch c.Memtable.Implementation {
	case "hashmap", "skiplist", "btree":
	default:
		return fail("Memtable.Implementation must be hashmap, skiplist, or btree")
	}

	if c.Memtable.TableCount <= 0 {
		return fail("Memtable.TableCount must be >= 1")
	}
	if c.Memtable.MaxEntries <= 0 && c.Memtable.MaxSizeKB <= 0 {
		return fail("Memtable must define MaxEntries or MaxSizeKB")
	}

	if c.SSTable.BlockSizeKB <= 0 {
		return fail("SSTable.BlockSizeKB must be > 0")
	}
	if c.SSTable.SummaryStep <= 0 {
		return fail("SSTable.SummaryStep must be >= 1")
	}

	if c.LSM.MaxLevels <= 0 {
		return fail("LSM.MaxLevels must be >= 1")
	}

	switch c.LSM.Compaction.Strategy {
	case "size-tiered":
		if c.LSM.Compaction.SizeTiered.MaxTablesPerLevel <= 1 {
			return fail("SizeTiered.MaxTablesPerLevel must be > 1")
		}
	case "leveled":
		if c.LSM.Compaction.Leveled.LevelSizeMultiplier <= 1 {
			return fail("Leveled.LevelSizeMultiplier must be > 1")
		}
		if c.LSM.Compaction.Leveled.BaseLevelSizeMB <= 0 {
			return fail("Leveled.BaseLevelSizeMB must be > 0")
		}
	default:
		return fail("LSM.Compaction.Strategy must be size-tiered or leveled")
	}

	if c.Cache.Enabled && c.Cache.MaxEntries <= 0 {
		return fail("Cache.MaxEntries must be > 0 when cache is enabled")
	}

	if !validBlockKB(c.Block.PageSizeKB) {
		return fail("Block.PageSizeKB must be 4, 8, or 16")
	}
	if !validBlockKB(c.Block.BlockSizeKB) {
		return fail("Block.BlockSizeKB must be 4, 8, or 16")
	}
	if c.Block.BlockSizeKB < c.Block.PageSizeKB {
		return fail("Block.BlockSizeKB must be >= PageSizeKB")
	}
	if c.Block.BlockSizeKB%c.Block.PageSizeKB != 0 {
		return fail("Block.BlockSizeKB must be multiple of PageSizeKB")
	}

	if c.BlockCache.MaxBlocks <= 0 {
		return fail("BlockCache.MaxBlocks must be > 0")
	}

	if c.RateLimit.Enabled {
		if c.RateLimit.Tokens <= 0 {
			return fail("RateLimit.Tokens must be > 0")
		}
		if c.RateLimit.RefillIntervalMs <= 0 {
			return fail("RateLimit.RefillIntervalMs must be > 0")
		}
	}

	if c.Scan.DefaultPageSize <= 0 {
		return fail("Scan.DefaultPageSize must be > 0")
	}

	return nil
}
