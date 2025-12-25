package config

import (
	"errors"
	"KVengine-NASP/pkg/types"
)

// Validate checks the configuration for correctness and returns an error if invalid.
func (c Config) Validate() error {
	op := "config.validate"

	if c.Paths.DataDir == "" {
		return types.New(types.ErrInvalidConfig, op, errors.New("Paths.DataDir must not be empty"))
	}
	if c.Paths.WALDir == "" {
		return types.New(types.ErrInvalidConfig, op, errors.New("Paths.WALDir must not be empty"))
	}
	if c.Paths.SSTableDir == "" {
		return types.New(types.ErrInvalidConfig, op, errors.New("Paths.SSTableDir must not be empty"))
	}

	if c.WAL.SegmentMaxRecords <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("WAL.SegmentMaxRecords must be > 0"))
	}
	if c.WAL.SegmentBlockSize <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("WAL.SegmentBlockSize must be > 0"))
	}

	switch c.Memtable.Implementation {
	case "hashmap", "skiplist", "btree":
	default:
		return types.New(types.ErrInvalidConfig, op, errors.New("Memtable.Implementation must be hashmap, skiplist, or btree"))
	}

	if c.Memtable.TableCount <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("Memtable.TableCount must be >= 1"))
	}
	if c.Memtable.MaxEntries <= 0 && c.Memtable.MaxSizeKB <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("Memtable must define MaxEntries or MaxSizeKB"))
	}

	if c.SSTable.BlockSizeKB <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("SSTable.BlockSizeKB must be > 0"))
	}
	if c.SSTable.SummaryStep <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("SSTable.SummaryStep must be >= 1"))
	}

	if c.LSM.MaxLevels <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("LSM.MaxLevels must be >= 1"))
	}

	switch c.LSM.Compaction.Strategy {
	case "size-tiered":
		if c.LSM.Compaction.SizeTiered.MaxTablesPerLevel <= 1 {
			return types.New(types.ErrInvalidConfig, op, errors.New("SizeTiered.MaxTablesPerLevel must be > 1"))
		}
	case "leveled":
		if c.LSM.Compaction.Leveled.LevelSizeMultiplier <= 1 {
			return types.New(types.ErrInvalidConfig, op, errors.New("Leveled.LevelSizeMultiplier must be > 1"))
		}
		if c.LSM.Compaction.Leveled.BaseLevelSizeMB <= 0 {
			return types.New(types.ErrInvalidConfig, op, errors.New("Leveled.BaseLevelSizeMB must be > 0"))
		}
	default:
		return types.New(types.ErrInvalidConfig, op, errors.New("LSM.Compaction.Strategy must be size-tiered or leveled"))
	}

	if c.Cache.Enabled && c.Cache.MaxEntries <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("Cache.MaxEntries must be > 0 when cache is enabled"))
	}

	if c.Block.PageSizeKB != 4 && c.Block.PageSizeKB != 8 && c.Block.PageSizeKB != 16 {
		return types.New(types.ErrInvalidConfig, op, errors.New("Block.PageSizeKB must be 4, 8, or 16"))
	}
	if c.Block.BlockSizeKB < c.Block.PageSizeKB {
		return types.New(types.ErrInvalidConfig, op, errors.New("Block.BlockSizeKB must be >= PageSizeKB"))
	}
	if c.Block.BlockSizeKB%c.Block.PageSizeKB != 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("Block.BlockSizeKB must be multiple of PageSizeKB"))
	}

	if c.BlockCache.MaxBlocks <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("BlockCache.MaxBlocks must be > 0"))
	}

	if c.RateLimit.Enabled {
		if c.RateLimit.Tokens <= 0 {
			return types.New(types.ErrInvalidConfig, op, errors.New("RateLimit.Tokens must be > 0"))
		}
		if c.RateLimit.RefillIntervalMs <= 0 {
			return types.New(types.ErrInvalidConfig, op, errors.New("RateLimit.RefillIntervalMs must be > 0"))
		}
	}

	if c.Scan.DefaultPageSize <= 0 {
		return types.New(types.ErrInvalidConfig, op, errors.New("Scan.DefaultPageSize must be > 0"))
	}

	return nil
}
