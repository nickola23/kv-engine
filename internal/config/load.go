package config

import (
	"encoding/json"
	"os"
)

// Default configuration values for development and testing
// Recommendation: EDIT CONFIG.JSON FILE that overrides these defaults
func Default() Config {
	return Config{
		Paths: PathsConfig{
			DataDir:       "data",
			WALDir:        "data/wal",
			SSTableDir:    "data/sstables",
			BackupDir:     "data/backups",
			CheckpointDir: "data/checkpoints",
		},
		WAL: WALConfig{
			SegmentMaxRecords: 1024,
			SegmentBlockSize:  4096,
			EnableCRC:         true,
		},
		Memtable: MemtableConfig{
			Implementation: "hashmap",
			MaxEntries:     100000,
			MaxSizeKB:      10240,
			TableCount:     1,
		},
		SSTable: SSTableConfig{
			BlockSizeKB:        4,
			SummaryStep:        5,
			SingleFile:         true,
			CompressionEnabled: false,
			DeltaEncoding:      true,
			VarintEncoding:     true,
		},
		LSM: LSMConfig{
			MaxLevels: 5,
			Compaction: CompactionConfig{
				Strategy: "size-tiered",
				SizeTiered: SizeTieredConfig{
					MaxTablesPerLevel: 4,
				},
				Leveled: LeveledConfig{
					LevelSizeMultiplier: 10,
					BaseLevelSizeMB:     10,
				},
			},
		},
		Cache: CacheConfig{
			Enabled:    true,
			MaxEntries: 10000,
		},
		Block: BlockConfig{
			PageSizeKB:  4,
			BlockSizeKB: 4,
		},
		BlockCache: BlockCacheConfig{
			MaxBlocks: 1024,
		},
		RateLimit: RateLimitConfig{
			Enabled:          false,
			Tokens:           100,
			RefillIntervalMs: 1000,
		},
		Backup: BackupConfig{
			Enabled: false,
		},
		Snapshots: SnapshotConfig{
			Enabled: false,
		},
		Scan: ScanConfig{
			DefaultPageSize: 100,
		},
		Probabilistic: ProbabilisticConfig{
			Enabled: false,
		},
	}
}

// Load configuration from a JSON file at the given path.
// If the path is empty, return the default configuration.
func Load(path string) (Config, error) {
	cfg := Default()

	// If no path provided, return default config
	if path == "" {
		return cfg, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}

	err = json.Unmarshal(data, &cfg)
	if err != nil {
		return cfg, err
	}

	// If everything works return loaded config
	return cfg, nil
}
