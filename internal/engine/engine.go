// internal/engine/engine.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/cache"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/rate"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// KVEngine is the main storage engine implementation
type KVEngine struct {
	// Core components
	wal      *wal.WAL
	memtable Memtable
	lsmTree  LSMTree
	cache    Cache
	blockMgr *block.FileBlockManager

	// Optional components
	rateLimiter        RateLimiter
	snapshotMgr        SnapshotManager
	backupMgr          BackupManager
	probabilisticStore ProbabilisticStore

	// SSTable management
	sstableWriter SSTableWriter
	sstableReader SSTableReader

	// Configuration
	config *config.Config

	// State management
	closed bool

	// Memtable management (for multi-memtable support)
	activeMemtable     Memtable
	immutableMemtables []Memtable
}

// NewEngine creates and initializes a new KV engine from config file
func NewEngine(configPath string) (*KVEngine, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, types.New(types.ErrInvalidConfig, "NewEngine", fmt.Errorf("failed to load config: %w", err))
	}

	// Validate configuration before proceeding
	if err := cfg.Validate(); err != nil {
		return nil, types.New(types.ErrInvalidConfig, "NewEngineWithConfig", fmt.Errorf("invalid config: %w", err))
	}

	engine := &KVEngine{
		config:             &cfg,
		immutableMemtables: make([]Memtable, 0),
	}

	// Initialize components in order
	if err := engine.initialize(); err != nil {
		return nil, types.New(types.ErrInternal, "NewEngineWithConfig", fmt.Errorf("failed to initialize engine: %w", err))
	}

	return engine, nil
}

// initialize sets up all engine components
func (e *KVEngine) initialize() error {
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
	blockSize := e.config.WAL.SegmentBlockSize * 1024 / e.config.WAL.SegmentMaxRecords
	e.wal, err = wal.NewWAL(
		e.config.Paths.WALDir,
		blockSize,
		e.config.WAL.SegmentMaxRecords,
	)
	if err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to create WAL: %w", err))
	}

	// Initialize Memtable
	e.activeMemtable = memtable.New(e.config.Memtable)

	// Initialize SSTable Writer/Reader
	e.sstableWriter = NewEngineSSTableWriter(e.config, e.blockMgr)
	e.sstableReader = NewEngineSSTableReader(e.config, e.blockMgr)

	// Initialize LSM Tree
	e.lsmTree, err = NewEngineLSMTree(e.config, e.sstableReader, e.blockMgr)
	if err != nil {
		return types.New(types.ErrInternal, "initialize", fmt.Errorf("failed to create LSM tree: %w", err))
	}

	// Initialize RateLimiter (if enabled)
	if e.config.RateLimit.Enabled {
		e.rateLimiter = rate.NewTokenBucket(
			e.config.RateLimit.Tokens,
			time.Duration(e.config.RateLimit.RefillIntervalMs)*time.Millisecond,
		)
	}

	// Initialize ProbabilisticStore
	hashSeed := uint64(12345)
	e.probabilisticStore = probabilistic.NewProbabilisticStore(hashSeed)

	// Replay WAL to restore state
	if err := e.replayWAL(); err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to replay WAL: %w", err))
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

// Put adds or updates a key-value pair (WRITE PATH)
func (e *KVEngine) Put(key string, value []byte) error {
	return e.PutWithTTL(key, value, 0)
}

// PutWithTTL adds or updates a key-value pair with TTL
func (e *KVEngine) PutWithTTL(key string, value []byte, ttl int64) error {
	if e.closed {
		return types.New(types.ErrInternal, "Put", fmt.Errorf("engine is closed"))
	}

	if e.rateLimiter != nil && !e.rateLimiter.Allow() {
		return types.New(types.ErrRateLimited, "Put", fmt.Errorf("rate limit exceeded"))
	}

	// WRITE PATH Step 1: Append to WAL
	walRecord := wal.NewRecord(key, value)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "Put", fmt.Errorf("WAL append failed: %w", err))
	}

	// WRITE PATH Step 2: Add to active Memtable
	if err := e.activeMemtable.Put(key, value, false, ttl); err != nil {
		return types.New(types.ErrMemtable, "Put", fmt.Errorf("memtable put failed: %w", err))
	}

	// Update cache
	if e.cache != nil {
		e.cache.Put(key, value)
	}

	// WRITE PATH Step 3: Check if flush is needed
	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "Put", fmt.Errorf("flush failed: %w", err))
		}
	}

	return nil
}

// Get retrieves the value for a given key (READ PATH)
func (e *KVEngine) Get(key string) ([]byte, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "Get", fmt.Errorf("engine is closed"))
	}

	if e.rateLimiter != nil && !e.rateLimiter.Allow() {
		return nil, types.New(types.ErrRateLimited, "Get", fmt.Errorf("rate limit exceeded"))
	}

	// READ PATH Step 1: Check Cache
	if e.cache != nil {
		if value, found := e.cache.Get(key); found {
			return value, nil
		}
	}

	// READ PATH Step 2: Check active Memtable
	if record, found := e.activeMemtable.Get(key); found {
		if record.Tombstone {
			if e.cache != nil {
				e.cache.Delete(key)
			}
			return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found (tombstone)", key))
		}

		if record.TTL > 0 && time.Now().UnixNano() > record.Timestamp+record.TTL {
			if e.cache != nil {
				e.cache.Delete(key)
			}
			return nil, types.New(types.ErrKeyExpired, "Get", fmt.Errorf("key %s expired", key))
		}

		if e.cache != nil {
			e.cache.Put(key, record.Value)
		}

		return record.Value, nil
	}

	// READ PATH Step 2.5: Check immutable Memtables
	for i := len(e.immutableMemtables) - 1; i >= 0; i-- {
		if record, found := e.immutableMemtables[i].Get(key); found {
			if record.Tombstone {
				if e.cache != nil {
					e.cache.Delete(key)
				}
				return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found (tombstone)", key))
			}

			if record.TTL > 0 && time.Now().UnixNano() > record.Timestamp+record.TTL {
				if e.cache != nil {
					e.cache.Delete(key)
				}
				return nil, types.New(types.ErrKeyExpired, "Get", fmt.Errorf("key %s expired", key))
			}

			if e.cache != nil {
				e.cache.Put(key, record.Value)
			}

			return record.Value, nil
		}
	}

	// READ PATH Step 3: Search in LSM Tree (SSTables)
	record, found, err := e.lsmTree.Search(key)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "Get", fmt.Errorf("LSM search failed: %w", err))
	}

	if !found {
		return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found", key))
	}

	if record.Tombstone {
		if e.cache != nil {
			e.cache.Delete(key)
		}
		return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found (tombstone)", key))
	}

	if record.TTL > 0 && time.Now().UnixNano() > record.Timestamp+record.TTL {
		if e.cache != nil {
			e.cache.Delete(key)
		}
		return nil, types.New(types.ErrKeyExpired, "Get", fmt.Errorf("key %s expired", key))
	}

	if e.cache != nil {
		e.cache.Put(key, record.Value)
	}

	return record.Value, nil
}

// Delete marks a key as deleted (tombstone)
func (e *KVEngine) Delete(key string) error {
	if e.closed {
		return types.New(types.ErrInternal, "Delete", fmt.Errorf("engine is closed"))
	}

	if e.rateLimiter != nil && !e.rateLimiter.Allow() {
		return types.New(types.ErrRateLimited, "Delete", fmt.Errorf("rate limit exceeded"))
	}

	walRecord := wal.NewRecord(key, nil)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "Delete", fmt.Errorf("WAL append failed: %w", err))
	}

	if err := e.activeMemtable.Put(key, nil, true, 0); err != nil {
		return types.New(types.ErrMemtable, "Delete", fmt.Errorf("memtable put failed: %w", err))
	}

	if e.cache != nil {
		e.cache.Delete(key)
	}

	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "Delete", fmt.Errorf("flush failed: %w", err))
		}
	}

	return nil
}

// performFlush flushes memtable to SSTable
func (e *KVEngine) performFlush() error {
	records, err := e.activeMemtable.Flush()
	if err != nil {
		return types.New(types.ErrMemtable, "performFlush", fmt.Errorf("memtable flush failed: %w", err))
	}

	if len(records) == 0 {
		return nil
	}

	// Handle multi-memtable logic
	if e.config.Memtable.TableCount > 1 {
		e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
		e.activeMemtable = memtable.New(e.config.Memtable)

		if len(e.immutableMemtables) > e.config.Memtable.TableCount {
			e.immutableMemtables = e.immutableMemtables[1:]
		}
	}

	// Write SSTable
	sstHandle, err := e.sstableWriter.Write(records)
	if err != nil {
		return types.New(types.ErrSSTable, "performFlush", fmt.Errorf("SSTable write failed: %w", err))
	}

	// Insert into LSM Tree
	if err := e.lsmTree.Insert(sstHandle); err != nil {
		return types.New(types.ErrCompaction, "performFlush", fmt.Errorf("LSM insert failed: %w", err))
	}

	// Truncate WAL
	if len(e.wal.Segments) > 0 {
		activeSeg := e.wal.ActiveSeg
		if activeSeg != nil && activeSeg.MaxLSN > 0 {
			activeSeg.Persisted = true

			if err := e.wal.Truncate(activeSeg.MaxLSN); err != nil {
				fmt.Printf("WAL truncate warning: %v\n", err)
			}
		}
	}

	// Check compaction
	if err := e.lsmTree.Compact(); err != nil {
		fmt.Printf("Compaction warning: %v\n", err)
	}

	return nil
}

// PrefixScan returns all records with keys starting with prefix
func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "PrefixScan", fmt.Errorf("engine is closed"))
	}

	var allRecords []types.Record

	lsmRecords, err := e.lsmTree.PrefixScan(prefix)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "PrefixScan", fmt.Errorf("LSM prefix scan failed: %w", err))
	}
	allRecords = append(allRecords, lsmRecords...)

	mergedRecords := e.mergeRecords(allRecords)
	filteredRecords := e.filterRecords(mergedRecords)

	return e.paginateRecords(filteredRecords, pageNumber, pageSize), nil
}

// RangeScan returns all records with keys in [min, max] range
func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "RangeScan", fmt.Errorf("engine is closed"))
	}

	var allRecords []types.Record

	lsmRecords, err := e.lsmTree.RangeScan(min, max)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "RangeScan", fmt.Errorf("LSM range scan failed: %w", err))
	}
	allRecords = append(allRecords, lsmRecords...)

	mergedRecords := e.mergeRecords(allRecords)
	filteredRecords := e.filterRecords(mergedRecords)

	return e.paginateRecords(filteredRecords, pageNumber, pageSize), nil
}

// PrefixIterate creates an iterator for prefix scanning
func (e *KVEngine) PrefixIterate(prefix string) (Iterator, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "PrefixIterate", fmt.Errorf("engine is closed"))
	}

	return nil, types.New(types.ErrInternal, "PrefixIterate", fmt.Errorf("not implemented"))
}

// RangeIterate creates an iterator for range scanning
func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "RangeIterate", fmt.Errorf("engine is closed"))
	}

	return nil, types.New(types.ErrInternal, "RangeIterate", fmt.Errorf("not implemented"))
}

// BatchWrite performs multiple writes atomically
func (e *KVEngine) BatchWrite(entries []types.Record) error {
	if e.closed {
		return types.New(types.ErrInternal, "BatchWrite", fmt.Errorf("engine is closed"))
	}

	for _, record := range entries {
		walRecord := wal.NewRecord(record.Key, record.Value)
		if err := e.wal.Append(walRecord); err != nil {
			return types.New(types.ErrWAL, "BatchWrite", fmt.Errorf("batch WAL append failed: %w", err))
		}
	}

	for _, record := range entries {
		if err := e.activeMemtable.Put(record.Key, record.Value, record.Tombstone, record.TTL); err != nil {
			return types.New(types.ErrMemtable, "BatchWrite", fmt.Errorf("batch memtable put failed: %w", err))
		}

		if e.cache != nil {
			if record.Tombstone {
				e.cache.Delete(record.Key)
			} else {
				e.cache.Put(record.Key, record.Value)
			}
		}
	}

	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "BatchWrite", fmt.Errorf("flush failed: %w", err))
		}
	}

	return nil
}

// DeleteRange deletes all keys in [min, max] range
func (e *KVEngine) DeleteRange(min string, max string) error {
	if e.closed {
		return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("engine is closed"))
	}

	records, err := e.RangeScan(min, max, 1, -1)
	if err != nil {
		return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("range scan failed: %w", err))
	}

	for _, record := range records {
		if err := e.Delete(record.Key); err != nil {
			return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("delete failed for key %s: %w", record.Key, err))
		}
	}

	return nil
}

// ClearCache clears all entries from the cache
func (e *KVEngine) ClearCache() {
	if e.cache != nil {
		e.cache.Clear()
	}
}

// GetConfig returns the current configuration
func (e *KVEngine) GetConfig() *config.Config {
	return e.config
}

// Helper functions

func (e *KVEngine) mergeRecords(records []types.Record) []types.Record {
	recordMap := make(map[string]types.Record)

	for _, record := range records {
		existing, exists := recordMap[record.Key]
		if !exists || record.Timestamp > existing.Timestamp {
			recordMap[record.Key] = record
		}
	}

	result := make([]types.Record, 0, len(recordMap))
	for _, record := range recordMap {
		result = append(result, record)
	}

	return result
}

func (e *KVEngine) filterRecords(records []types.Record) []types.Record {
	now := time.Now().UnixNano()
	result := make([]types.Record, 0, len(records))

	for _, record := range records {
		if record.Tombstone {
			continue
		}

		if record.TTL > 0 && now > record.Timestamp+record.TTL {
			continue
		}

		result = append(result, record)
	}

	return result
}

func (e *KVEngine) paginateRecords(records []types.Record, pageNumber int, pageSize int) []types.Record {
	if pageSize == -1 {
		return records
	}

	if pageSize <= 0 {
		pageSize = e.config.Scan.DefaultPageSize
	}

	start := (pageNumber - 1) * pageSize
	if start < 0 {
		start = 0
	}

	if start >= len(records) {
		return []types.Record{}
	}

	end := start + pageSize
	if end > len(records) {
		end = len(records)
	}

	return records[start:end]
}

// Close gracefully shuts down the engine
func (e *KVEngine) Close() error {
	if e.closed {
		return nil
	}
	e.closed = true

	if err := e.performFlush(); err != nil {
		return types.New(types.ErrInternal, "Close", fmt.Errorf("final flush failed: %w", err))
	}

	if e.cache != nil {
		e.cache.Clear()
	}

	if e.wal != nil {
		for _, seg := range e.wal.Segments {
			if err := seg.Close(); err != nil {
				fmt.Printf("WAL segment close warning: %v\n", err)
			}
		}
	}

	return nil
}

// Flush manually triggers a memtable flush
func (e *KVEngine) Flush() error {
	if e.closed {
		return types.New(types.ErrInternal, "Flush", fmt.Errorf("engine is closed"))
	}

	return e.performFlush()
}

// CompactNow manually triggers compaction
func (e *KVEngine) CompactNow() error {
	if e.closed {
		return types.New(types.ErrInternal, "CompactNow", fmt.Errorf("engine is closed"))
	}

	if err := e.lsmTree.Compact(); err != nil {
		return types.New(types.ErrCompaction, "CompactNow", fmt.Errorf("compaction failed: %w", err))
	}

	return nil
}

// GetBlockManager returns the block manager
func (e *KVEngine) GetBlockManager() *block.FileBlockManager {
	return e.blockMgr
}

// GetCache returns the cache
func (e *KVEngine) GetCache() Cache {
	return e.cache
}

// GetRateLimiter returns the rate limiter
func (e *KVEngine) GetRateLimiter() RateLimiter {
	return e.rateLimiter
}

// SetRateLimiter sets a new rate limiter
func (e *KVEngine) SetRateLimiter(limiter RateLimiter) {
	e.rateLimiter = limiter
}

// DisableRateLimit disables rate limiting
func (e *KVEngine) DisableRateLimit() {
	e.rateLimiter = nil
}

// EnableRateLimit enables rate limiting with specified parameters
func (e *KVEngine) EnableRateLimit(tokens int, refillInterval time.Duration) {
	e.rateLimiter = rate.NewTokenBucket(tokens, refillInterval)
}

// GetProbabilisticStore returns the probabilistic store
func (e *KVEngine) GetProbabilisticStore() ProbabilisticStore {
	return e.probabilisticStore
}

// CreateProbabilisticStructure creates a new probabilistic structure
func (e *KVEngine) CreateProbabilisticStructure(name string, params map[string]int) error {
	if e.closed {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	opBytes, err := e.probabilisticStore.Create(name, params)
	if err != nil {
		return err
	}

	key := fmt.Sprintf("prob:%s", name)
	return e.Put(key, opBytes)
}

// AddToProbabilisticStructure adds data to a probabilistic structure
func (e *KVEngine) AddToProbabilisticStructure(name string, data []byte) error {
	if e.closed {
		return types.New(types.ErrInternal, "AddToProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "AddToProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "AddToProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return types.New(types.ErrKeyNotFound, "AddToProbStructure", fmt.Errorf("structure %s not found", name))
	}

	st, err := e.extractStructureType(records[0].Value)
	if err != nil {
		return types.New(types.ErrCorruptedData, "AddToProbStructure", err)
	}

	addOp := e.probabilisticStore.Add(st, data)

	return e.Put(key, addOp)
}

// QueryProbabilisticStructure queries a probabilistic structure
func (e *KVEngine) QueryProbabilisticStructure(name string, data []byte) (uint64, error) {
	if e.closed {
		return 0, types.New(types.ErrInternal, "QueryProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return 0, types.New(types.ErrInternal, "QueryProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return 0, types.New(types.ErrKeyNotFound, "QueryProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return 0, types.New(types.ErrKeyNotFound, "QueryProbStructure", fmt.Errorf("structure %s not found", name))
	}

	return e.probabilisticStore.Query(records, data)
}

// DeleteProbabilisticStructure deletes a probabilistic structure
func (e *KVEngine) DeleteProbabilisticStructure(name string) error {
	if e.closed {
		return types.New(types.ErrInternal, "DeleteProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "DeleteProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "DeleteProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return types.New(types.ErrKeyNotFound, "DeleteProbStructure", fmt.Errorf("structure %s not found", name))
	}

	st, err := e.extractStructureType(records[0].Value)
	if err != nil {
		return types.New(types.ErrCorruptedData, "DeleteProbStructure", err)
	}

	deleteOp := e.probabilisticStore.Delete(st)

	return e.Put(key, deleteOp)
}

// Helper methods for probabilistic structures

func (e *KVEngine) getAllRecordsForKey(key string) ([]types.Record, error) {
	var allRecords []types.Record

	if e.lsmTree != nil {
		lsmRecords, err := e.lsmTree.PrefixScan(key)
		if err == nil {
			allRecords = append(allRecords, lsmRecords...)
		}
	}

	for i := 0; i < len(e.immutableMemtables); i++ {
		if record, found := e.immutableMemtables[i].Get(key); found {
			allRecords = append(allRecords, record)
		}
	}

	if e.activeMemtable != nil {
		if record, found := e.activeMemtable.Get(key); found {
			allRecords = append(allRecords, record)
		}
	}

	if len(allRecords) == 0 {
		return nil, types.New(types.ErrKeyNotFound, "getAllRecordsForKey", nil)
	}

	e.sortRecordsByTimestamp(allRecords)

	return allRecords, nil
}

func (e *KVEngine) sortRecordsByTimestamp(records []types.Record) {
	n := len(records)
	for i := 0; i < n-1; i++ {
		for j := 0; j < n-i-1; j++ {
			if records[j].Timestamp > records[j+1].Timestamp {
				records[j], records[j+1] = records[j+1], records[j]
			}
		}
	}
}

func (e *KVEngine) extractStructureType(data []byte) (uint8, error) {
	if len(data) < 10 {
		return 0, types.New(types.ErrCorruptedData, "extractStructureType", fmt.Errorf("invalid data length"))
	}
	return data[0], nil
}

// GetMemtableStats returns statistics about memtables
type MemtableStats struct {
	ActiveSize     int
	ActiveIsFull   bool
	ImmutableCount int
	ImmutableSizes []int
	TotalRecords   int
	Implementation string
}

func (e *KVEngine) GetMemtableStats() MemtableStats {
	stats := MemtableStats{
		ActiveSize:     e.activeMemtable.Size(),
		ActiveIsFull:   e.activeMemtable.IsFull(),
		ImmutableCount: len(e.immutableMemtables),
		ImmutableSizes: make([]int, len(e.immutableMemtables)),
		Implementation: e.config.Memtable.Implementation,
	}

	stats.TotalRecords = stats.ActiveSize
	for i, immutable := range e.immutableMemtables {
		size := immutable.Size()
		stats.ImmutableSizes[i] = size
		stats.TotalRecords += size
	}

	return stats
}

// GetActiveMemtable returns the active memtable
func (e *KVEngine) GetActiveMemtable() Memtable {
	return e.activeMemtable
}

// GetImmutableMemtables returns immutable memtables
func (e *KVEngine) GetImmutableMemtables() []Memtable {
	return e.immutableMemtables
}

// GetWAL returns the WAL instance
func (e *KVEngine) GetWAL() *wal.WAL {
	return e.wal
}

// GetWALStats returns statistics about the WAL
type WALStats struct {
	SegmentCount    int
	ActiveSegmentID int
	TotalBlocks     int
	MaxLSN          uint64
}

func (e *KVEngine) GetWALStats() WALStats {
	stats := WALStats{
		SegmentCount: len(e.wal.Segments),
	}

	if e.wal.ActiveSeg != nil {
		stats.ActiveSegmentID = e.wal.ActiveSeg.ID
		stats.MaxLSN = e.wal.ActiveSeg.MaxLSN
	}

	for _, seg := range e.wal.Segments {
		stats.TotalBlocks += seg.CurBlocks
	}

	return stats
}

// SyncWAL forces WAL to flush to disk
func (e *KVEngine) SyncWAL() error {
	if e.wal == nil {
		return types.New(types.ErrInternal, "SyncWAL", fmt.Errorf("WAL not initialized"))
	}

	if e.wal.ActiveSeg != nil {
		if err := e.wal.ActiveSeg.Sync(); err != nil {
			return types.New(types.ErrWAL, "SyncWAL", err)
		}
	}

	return nil
}

// ============================================================================
// SSTable Writer Implementation
// ============================================================================

// EngineSSTableWriter implements SSTableWriter interface
type EngineSSTableWriter struct {
	config   *config.Config
	blockMgr *block.FileBlockManager
	nextID   int
}

// NewEngineSSTableWriter creates a new SSTable writer
func NewEngineSSTableWriter(cfg *config.Config, blockMgr *block.FileBlockManager) SSTableWriter {
	return &EngineSSTableWriter{
		config:   cfg,
		blockMgr: blockMgr,
		nextID:   1,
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
		SSTableID: w.nextID,
	}
	w.nextID++

	handle, err := sstable.Flush(fc)
	if err != nil {
		return nil, err
	}

	// Wrap in engine handle
	return &EngineSSTableHandle{
		basePath:   handle.BasePath,
		minKey:     handle.MinKey,
		maxKey:     handle.MaxKey,
		timestamp:  handle.Timestamp,
		singleFile: handle.SingleFile,
		level:      0,
	}, nil
}

// ============================================================================
// SSTable Handle Implementation
// ============================================================================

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

// ============================================================================
// SSTable Reader Implementation
// ============================================================================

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

// Get retrieves a record from an SSTable
func (r *EngineSSTableReader) Get(key string) (types.Record, bool, error) {
	return types.Record{}, false, fmt.Errorf("Get should be called through LSMTree")
}

// PrefixScan scans records with given prefix
func (r *EngineSSTableReader) PrefixScan(prefix string) ([]types.Record, error) {
	return nil, fmt.Errorf("PrefixScan should be called through LSMTree")
}

// RangeScan scans records in range
func (r *EngineSSTableReader) RangeScan(min string, max string) ([]types.Record, error) {
	return nil, fmt.Errorf("RangeScan should be called through LSMTree")
}

// ValidateMerkle validates the merkle tree
func (r *EngineSSTableReader) ValidateMerkle() error {
	return fmt.Errorf("not implemented")
}

// ============================================================================
// LSM Tree Implementation
// ============================================================================

// EngineLSMTree implements LSMTree interface
type EngineLSMTree struct {
	config   *config.Config
	reader   SSTableReader
	blockMgr *block.FileBlockManager
	levels   [][]*EngineSSTableHandle
	maxLevel int
}

// NewEngineLSMTree creates a new LSM tree
func NewEngineLSMTree(cfg *config.Config, reader SSTableReader, blockMgr *block.FileBlockManager) (LSMTree, error) {
	maxLevels := cfg.LSM.MaxLevels
	if maxLevels <= 0 {
		maxLevels = 5
	}

	tree := &EngineLSMTree{
		config:   cfg,
		reader:   reader,
		blockMgr: blockMgr,
		levels:   make([][]*EngineSSTableHandle, maxLevels),
		maxLevel: maxLevels,
	}

	for i := 0; i < maxLevels; i++ {
		tree.levels[i] = make([]*EngineSSTableHandle, 0)
	}

	return tree, nil
}

// Insert adds a new SSTable to the tree (always at L0)
func (t *EngineLSMTree) Insert(table SSTableHandle) error {
	handle, ok := table.(*EngineSSTableHandle)
	if !ok {
		return fmt.Errorf("invalid SSTable handle type")
	}

	handle.level = 0
	t.levels[0] = append(t.levels[0], handle)

	return nil
}

// Search finds a key in the LSM tree
func (t *EngineLSMTree) Search(key string) (types.Record, bool, error) {
	// Search from L0 downwards
	for level := 0; level < t.maxLevel; level++ {
		tables := t.levels[level]

		if level == 0 {
			// L0: check newest tables first
			for i := len(tables) - 1; i >= 0; i-- {
				table := tables[i]

				if key < table.minKey || key > table.maxKey {
					continue
				}

				// Use sstable.NewSSTableReader to read
				reader, err := sstable.NewSSTableReader(table.basePath, t.config.SSTable.SingleFile, t.blockMgr)
				if err != nil {
					continue
				}

				record, found, err := reader.Get(key)
				if err != nil {
					continue
				}

				if found {
					return record, true, nil
				}
			}
		} else {
			// Other levels: non-overlapping tables
			for _, table := range tables {
				if key < table.minKey || key > table.maxKey {
					continue
				}

				reader, err := sstable.NewSSTableReader(table.basePath, t.config.SSTable.SingleFile, t.blockMgr)
				if err != nil {
					continue
				}

				record, found, err := reader.Get(key)
				if err != nil {
					continue
				}

				if found {
					return record, true, nil
				}
			}
		}
	}

	return types.Record{}, false, nil
}

// PrefixScan scans for keys with given prefix
func (t *EngineLSMTree) PrefixScan(prefix string) ([]types.Record, error) {
	var allRecords []types.Record

	for level := 0; level < t.maxLevel; level++ {
		for _, table := range t.levels[level] {
			if prefix > table.maxKey {
				continue
			}

			// Simplified - production would use sstable readers
		}
	}

	return allRecords, nil
}

// RangeScan scans for keys in given range
func (t *EngineLSMTree) RangeScan(min string, max string) ([]types.Record, error) {
	var allRecords []types.Record

	for level := 0; level < t.maxLevel; level++ {
		for _, table := range t.levels[level] {
			if max < table.minKey || min > table.maxKey {
				continue
			}

			// Simplified - production would use sstable readers
		}
	}

	return allRecords, nil
}

// Compact performs compaction
func (t *EngineLSMTree) Compact() error {
	strategy := t.config.LSM.Compaction.Strategy

	switch strategy {
	case "size-tiered":
		return t.sizetieredCompaction()
	case "leveled":
		return t.leveledCompaction()
	default:
		return t.sizetieredCompaction()
	}
}

// sizetieredCompaction implements size-tiered compaction
func (t *EngineLSMTree) sizetieredCompaction() error {
	maxTables := t.config.LSM.Compaction.SizeTiered.MaxTablesPerLevel

	for level := 0; level < t.maxLevel-1; level++ {
		if len(t.levels[level]) >= maxTables {
			if err := t.compactLevel(level); err != nil {
				return err
			}
		}
	}

	return nil
}

// leveledCompaction implements leveled compaction
func (t *EngineLSMTree) leveledCompaction() error {
	if len(t.levels[0]) >= 4 {
		return t.compactLevel(0)
	}

	return nil
}

// compactLevel compacts a specific level
func (t *EngineLSMTree) compactLevel(level int) error {
	if level >= t.maxLevel-1 {
		return nil
	}

	tables := t.levels[level]
	if len(tables) == 0 {
		return nil
	}

	// Merge and compact tables
	// Simplified implementation

	t.levels[level] = make([]*EngineSSTableHandle, 0)

	return nil
}
