package config

// Main configuration struct containing all sub-configurations
type Config struct {
	Paths         PathsConfig
	WAL           WALConfig
	Memtable      MemtableConfig
	SSTable       SSTableConfig
	LSM           LSMConfig
	Cache         CacheConfig
	Block         BlockConfig
	BlockCache    BlockCacheConfig
	RateLimit     RateLimitConfig
	Backup        BackupConfig
	Snapshots     SnapshotConfig
	Scan          ScanConfig
	Probabilistic ProbabilisticConfig
}

type PathsConfig struct {
	DataDir       string
	WALDir        string
	SSTableDir    string
	BackupDir     string
	CheckpointDir string
}

type WALConfig struct {
	SegmentMaxRecords int
	SegmentBlockSize  int
	EnableCRC         bool
}

type MemtableConfig struct {
	Implementation string
	MaxEntries     int
	MaxSizeKB      int
	TableCount     int
}

type SSTableConfig struct {
	BlockSizeKB        int
	SummaryStep        int
	SingleFile         bool
	CompressionEnabled bool
	DeltaEncoding      bool
	VarintEncoding     bool
}

type LSMConfig struct {
	MaxLevels  int
	Compaction CompactionConfig
}

type CompactionConfig struct {
	Strategy   string
	SizeTiered SizeTieredConfig
	Leveled    LeveledConfig
}

type SizeTieredConfig struct {
	MaxTablesPerLevel int
}

type LeveledConfig struct {
	LevelSizeMultiplier int
	BaseLevelSizeMB     int
}

type CacheConfig struct {
	Enabled    bool
	MaxEntries int
}

type BlockConfig struct {
	PageSizeKB  int
	BlockSizeKB int
}

type BlockCacheConfig struct {
	MaxBlocks int
}

type RateLimitConfig struct {
	Enabled          bool
	Tokens           int
	RefillIntervalMs int
}

type BackupConfig struct {
	Enabled bool
}

type SnapshotConfig struct {
	Enabled bool
}

type ScanConfig struct {
	DefaultPageSize int
}

type ProbabilisticConfig struct {
	Enabled bool
}
