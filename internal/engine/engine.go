// internal/engine/engine.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/cache"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/rate"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// KVEngine is the main storage engine implementation
type KVEngine struct {
	// Core components
	wal       *wal.WAL
	memtable  Memtable
	lsmTree   LSMTree
	cache     Cache
	blockMgr  *block.FileBlockManager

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

	// TODO: Initialize SSTable Writer/Reader
	// e.sstableWriter = sstable.NewWriter(e.config, e.blockMgr)
	// e.sstableReader = sstable.NewReader(e.config, e.blockMgr)

	// TODO: Initialize LSM Tree
	// e.lsmTree = lsm.NewTree(e.config.LSM, e.sstableReader)

	// Initialize RateLimiter (if enabled)
	if e.config.RateLimit.Enabled {
		e.rateLimiter = rate.NewTokenBucket(
			e.config.RateLimit.Tokens,
			time.Duration(e.config.RateLimit.RefillIntervalMs)*time.Millisecond,
		)
	}

	// Initialize ProbabilisticStore
	// Hash seed can be derived from configuration or use a default
	// For consistency across restarts, we use a fixed seed
	hashSeed := uint64(12345) // TODO: Make this configurable
	e.probabilisticStore = probabilistic.NewProbabilisticStore(hashSeed)

	// TODO: Initialize Snapshot Manager (if enabled)
	// if e.config.Snapshots.Enabled {
	//     e.snapshotMgr = backup.NewSnapshotManager()
	// }

	// TODO: Initialize Backup Manager (if enabled)
	// if e.config.Backup.Enabled {
	//     e.backupMgr = backup.NewBackupManager(e.config)
	// }

	// Replay WAL to restore state
	if err := e.replayWAL(); err != nil {
		return types.New(types.ErrWAL, "initialize", fmt.Errorf("failed to replay WAL: %w", err))
	}

	return nil
}

// replayWAL replays the write-ahead log to restore memtable state
func (e *KVEngine) replayWAL() error {
	// Replay all records from WAL
	records, err := e.wal.Replay()
	if err != nil {
		return types.New(types.ErrWAL, "replayWAL", err)
	}

	// Restore each record into the active memtable
	for _, walRecord := range records {
		// Convert WAL record to engine record format
		// WAL record has: Key, Value, Timestamp, CRC
		// Engine needs: Key, Value, Tombstone, Timestamp, TTL
		
		// Determine if this is a tombstone (value is nil or empty)
		tombstone := len(walRecord.Value) == 0
		
		// WAL doesn't store TTL, so we use 0 (no expiration) during replay
		// If TTL support is needed during replay, it would need to be encoded in WAL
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

	// Check rate limiter
	if e.rateLimiter != nil && !e.rateLimiter.Allow() {
		return types.New(types.ErrRateLimited, "Put", fmt.Errorf("rate limit exceeded"))
	}

	// WRITE PATH Step 1: Append to WAL
	// Create WAL record (WAL doesn't support TTL/Tombstone, stores only Key/Value)
	walRecord := wal.NewRecord(key, value)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "Put", fmt.Errorf("WAL append failed: %w", err))
	}

	// WRITE PATH Step 2: Add to active Memtable
	if err := e.activeMemtable.Put(key, value, false, ttl); err != nil {
		return types.New(types.ErrMemtable, "Put", fmt.Errorf("memtable put failed: %w", err))
	}

	// Update cache with new value
	if e.cache != nil {
		e.cache.Put(key, value)
	}

	// WRITE PATH Step 3: Check if flush is needed and trigger it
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

	// Check rate limiter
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
		// Check if tombstone
		if record.Tombstone {
			// Update cache with tombstone marker (store nil to indicate deleted)
			if e.cache != nil {
				e.cache.Delete(key)
			}
			return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found (tombstone)", key))
		}

		// Check TTL
		if record.TTL > 0 && time.Now().UnixNano() > record.Timestamp+record.TTL {
			// Key expired
			if e.cache != nil {
				e.cache.Delete(key)
			}
			return nil, types.New(types.ErrKeyExpired, "Get", fmt.Errorf("key %s expired", key))
		}

		// Add to cache before returning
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

			// Add to cache before returning
			if e.cache != nil {
				e.cache.Put(key, record.Value)
			}

			return record.Value, nil
		}
	}

	// READ PATH Step 3: Search in LSM Tree (SSTables)
	// This step includes:
	// - Bloom Filter check (inside LSM Tree Search)
	// - Summary check (via BlockManager)
	// - Index lookup (via BlockManager)
	// - Data read (via BlockManager)
	record, found, err := e.lsmTree.Search(key)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "Get", fmt.Errorf("LSM search failed: %w", err))
	}

	if !found {
		return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found", key))
	}

	// Check if tombstone
	if record.Tombstone {
		if e.cache != nil {
			e.cache.Delete(key)
		}
		return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %s not found (tombstone)", key))
	}

	// Check TTL
	if record.TTL > 0 && time.Now().UnixNano() > record.Timestamp+record.TTL {
		if e.cache != nil {
			e.cache.Delete(key)
		}
		return nil, types.New(types.ErrKeyExpired, "Get", fmt.Errorf("key %s expired", key))
	}

	// Add to cache before returning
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

	// Check rate limiter
	if e.rateLimiter != nil && !e.rateLimiter.Allow() {
		return types.New(types.ErrRateLimited, "Delete", fmt.Errorf("rate limit exceeded"))
	}

	// Append tombstone to WAL (empty value indicates deletion)
	walRecord := wal.NewRecord(key, nil)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "Delete", fmt.Errorf("WAL append failed: %w", err))
	}

	// Add tombstone to Memtable
	if err := e.activeMemtable.Put(key, nil, true, 0); err != nil {
		return types.New(types.ErrMemtable, "Delete", fmt.Errorf("memtable put failed: %w", err))
	}

	// Remove from cache
	if e.cache != nil {
		e.cache.Delete(key)
	}

	// Check if flush is needed
	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "Delete", fmt.Errorf("flush failed: %w", err))
		}
	}

	return nil
}

// performFlush flushes memtable to SSTable
func (e *KVEngine) performFlush() error {
	// Get records from active memtable
	records, err := e.activeMemtable.Flush()
	if err != nil {
		return types.New(types.ErrMemtable, "performFlush", fmt.Errorf("memtable flush failed: %w", err))
	}

	if len(records) == 0 {
		return nil // Nothing to flush
	}

	// Handle multi-memtable logic
	if e.config.Memtable.TableCount > 1 {
		// Move current active to immutable list
		// Note: The active memtable is already flushed (empty), but we keep reference
		// in case there are concurrent reads during flush
		e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)

		// Create new active memtable
		e.activeMemtable = memtable.New(e.config.Memtable)

		// If we have too many immutable memtables, remove the oldest one
		// after we successfully write to SSTable
		if len(e.immutableMemtables) > e.config.Memtable.TableCount {
			// Keep only the last TableCount immutable memtables
			e.immutableMemtables = e.immutableMemtables[1:]
		}
	}

	// Write SSTable to disk (using BlockManager internally)
	sstHandle, err := e.sstableWriter.Write(records)
	if err != nil {
		return types.New(types.ErrSSTable, "performFlush", fmt.Errorf("SSTable write failed: %w", err))
	}

	// Insert SSTable into LSM Tree
	if err := e.lsmTree.Insert(sstHandle); err != nil {
		return types.New(types.ErrCompaction, "performFlush", fmt.Errorf("LSM insert failed: %w", err))
	}

	// Truncate WAL after successful flush
	// Get the MaxLSN from active segment (all records up to this point are now in SSTable)
	if len(e.wal.Segments) > 0 {
		activeSeg := e.wal.ActiveSeg
		if activeSeg != nil && activeSeg.MaxLSN > 0 {
			// Mark the segment as persisted before truncating
			activeSeg.Persisted = true
			
			// Truncate all segments up to current LSN
			if err := e.wal.Truncate(activeSeg.MaxLSN); err != nil {
				// Log warning but don't fail flush - WAL will be cleaned up eventually
				fmt.Printf("WAL truncate warning: %v\n", err)
			}
		}
	}

	// For single memtable mode, we already flushed above
	// For multi-memtable mode, immutable tables are cleaned up above

	// Check if compaction is needed after flush
	if err := e.lsmTree.Compact(); err != nil {
		// Log error but don't fail flush
		// Compaction can be retried later
		fmt.Printf("Compaction warning: %v\n", err)
	}

	return nil
}

// PrefixScan returns all records with keys starting with prefix
func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "PrefixScan", fmt.Errorf("engine is closed"))
	}

	// Collect records from all sources
	var allRecords []types.Record

	// TODO: Scan active memtable
	// For now, we'll primarily rely on LSM tree scan
	// memRecords, err := e.activeMemtable.PrefixScan(prefix)
	// if err != nil {
	//     return nil, types.New(types.ErrMemtable, "PrefixScan", err)
	// }
	// allRecords = append(allRecords, memRecords...)

	// TODO: Scan immutable memtables
	// for i := len(e.immutableMemtables) - 1; i >= 0; i-- {
	//     immRecords, err := e.immutableMemtables[i].PrefixScan(prefix)
	//     if err != nil {
	//         return nil, types.New(types.ErrMemtable, "PrefixScan", err)
	//     }
	//     allRecords = append(allRecords, immRecords...)
	// }

	// Scan LSM tree (includes all SSTables via BlockManager)
	lsmRecords, err := e.lsmTree.PrefixScan(prefix)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "PrefixScan", fmt.Errorf("LSM prefix scan failed: %w", err))
	}
	allRecords = append(allRecords, lsmRecords...)

	// Merge and deduplicate records (keep latest version by timestamp)
	mergedRecords := e.mergeRecords(allRecords)

	// Filter out tombstones and expired TTL
	filteredRecords := e.filterRecords(mergedRecords)

	// Apply pagination
	return e.paginateRecords(filteredRecords, pageNumber, pageSize), nil
}

// RangeScan returns all records with keys in [min, max] range
func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "RangeScan", fmt.Errorf("engine is closed"))
	}

	// Collect records from all sources
	var allRecords []types.Record

	// TODO: Scan memtables
	// Similar to PrefixScan

	// Scan LSM tree (via BlockManager)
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

	// TODO: Implement iterator
	// This will be implemented in scan/iterator.go
	return nil, types.New(types.ErrInternal, "PrefixIterate", fmt.Errorf("not implemented"))
}

// RangeIterate creates an iterator for range scanning
func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "RangeIterate", fmt.Errorf("engine is closed"))
	}

	// TODO: Implement iterator
	// This will be implemented in scan/iterator.go
	return nil, types.New(types.ErrInternal, "RangeIterate", fmt.Errorf("not implemented"))
}

// BatchWrite performs multiple writes atomically
func (e *KVEngine) BatchWrite(entries []types.Record) error {
	if e.closed {
		return types.New(types.ErrInternal, "BatchWrite", fmt.Errorf("engine is closed"))
	}

	// Write all to WAL first (atomic batch)
	for _, record := range entries {
		// Convert types.Record to wal.Record
		walRecord := wal.NewRecord(record.Key, record.Value)
		if err := e.wal.Append(walRecord); err != nil {
			return types.New(types.ErrWAL, "BatchWrite", fmt.Errorf("batch WAL append failed: %w", err))
		}
	}

	// Then write to memtable
	for _, record := range entries {
		if err := e.activeMemtable.Put(record.Key, record.Value, record.Tombstone, record.TTL); err != nil {
			return types.New(types.ErrMemtable, "BatchWrite", fmt.Errorf("batch memtable put failed: %w", err))
		}

		// Update cache for each entry
		if e.cache != nil {
			if record.Tombstone {
				e.cache.Delete(record.Key)
			} else {
				e.cache.Put(record.Key, record.Value)
			}
		}
	}

	// Check if flush is needed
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

	// Scan range to get all keys
	records, err := e.RangeScan(min, max, 1, -1) // Get all records (pageSize -1 means all)
	if err != nil {
		return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("range scan failed: %w", err))
	}

	// Delete each key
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

// mergeRecords merges records from multiple sources, keeping latest version
func (e *KVEngine) mergeRecords(records []types.Record) []types.Record {
	recordMap := make(map[string]types.Record)

	// Keep the record with the highest timestamp for each key
	for _, record := range records {
		existing, exists := recordMap[record.Key]
		if !exists || record.Timestamp > existing.Timestamp {
			recordMap[record.Key] = record
		}
	}

	// Convert map back to slice
	result := make([]types.Record, 0, len(recordMap))
	for _, record := range recordMap {
		result = append(result, record)
	}

	return result
}

// filterRecords removes tombstones and expired TTL entries
func (e *KVEngine) filterRecords(records []types.Record) []types.Record {
	now := time.Now().UnixNano()
	result := make([]types.Record, 0, len(records))

	for _, record := range records {
		// Skip tombstones
		if record.Tombstone {
			continue
		}

		// Skip expired TTL
		if record.TTL > 0 && now > record.Timestamp+record.TTL {
			continue
		}

		result = append(result, record)
	}

	return result
}

// paginateRecords applies pagination to records
func (e *KVEngine) paginateRecords(records []types.Record, pageNumber int, pageSize int) []types.Record {
	// If pageSize is -1, return all records
	if pageSize == -1 {
		return records
	}

	// Use default page size if not specified
	if pageSize <= 0 {
		pageSize = e.config.Scan.DefaultPageSize
	}

	// Calculate start index
	start := (pageNumber - 1) * pageSize
	if start < 0 {
		start = 0
	}

	if start >= len(records) {
		return []types.Record{}
	}

	// Calculate end index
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

	// Final flush to persist any remaining data
	if err := e.performFlush(); err != nil {
		return types.New(types.ErrInternal, "Close", fmt.Errorf("final flush failed: %w", err))
	}

	// Clear cache on shutdown
	if e.cache != nil {
		e.cache.Clear()
	}

	// Close WAL segments
	if e.wal != nil {
		for _, seg := range e.wal.Segments {
			if err := seg.Close(); err != nil {
				// Log error but continue closing other segments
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

// GetBlockManager returns the block manager (useful for testing or debugging)
func (e *KVEngine) GetBlockManager() *block.FileBlockManager {
	return e.blockMgr
}

// GetCache returns the cache (useful for testing or debugging)
func (e *KVEngine) GetCache() Cache {
	return e.cache
}

// GetRateLimiter returns the rate limiter (useful for testing or debugging)
func (e *KVEngine) GetRateLimiter() RateLimiter {
	return e.rateLimiter
}

// SetRateLimiter sets a new rate limiter (useful for runtime configuration changes)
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

// GetProbabilisticStore returns the probabilistic store for creating and querying
// probabilistic data structures (Bloom Filter, Count-Min Sketch, HyperLogLog, SimHash)
func (e *KVEngine) GetProbabilisticStore() ProbabilisticStore {
	return e.probabilisticStore
}

// CreateProbabilisticStructure creates a new probabilistic structure
// Supported types (via params["type"]):
//   1 - Bloom Filter (requires: expected, false_positive)
//   2 - Count-Min Sketch (requires: epsilon, delta)
//   3 - HyperLogLog (requires: p - precision 4-16)
//   4 - SimHash (optional: bits - default 64)
func (e *KVEngine) CreateProbabilisticStructure(name string, params map[string]int) error {
	if e.closed {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	// Build the CREATE operation using the store
	opBytes, err := e.probabilisticStore.Create(name, params)
	if err != nil {
		return err
	}

	// Store the operation with prob: prefix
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

	// Get all existing records to determine structure type
	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "AddToProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return types.New(types.ErrKeyNotFound, "AddToProbStructure", fmt.Errorf("structure %s not found", name))
	}

	// Extract structure type from first record
	st, err := e.extractStructureType(records[0].Value)
	if err != nil {
		return types.New(types.ErrCorruptedData, "AddToProbStructure", err)
	}

	// Build ADD operation
	addOp := e.probabilisticStore.Add(st, data)

	// Store the ADD operation
	return e.Put(key, addOp)
}

// QueryProbabilisticStructure queries a probabilistic structure
// Return value meaning depends on structure type:
//   - Bloom Filter: 1 if might contain, 0 if definitely doesn't
//   - Count-Min Sketch: estimated frequency
//   - HyperLogLog: estimated cardinality
//   - SimHash: Hamming distance
func (e *KVEngine) QueryProbabilisticStructure(name string, data []byte) (uint64, error) {
	if e.closed {
		return 0, types.New(types.ErrInternal, "QueryProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return 0, types.New(types.ErrInternal, "QueryProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	// Get ALL records for this structure
	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return 0, types.New(types.ErrKeyNotFound, "QueryProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return 0, types.New(types.ErrKeyNotFound, "QueryProbStructure", fmt.Errorf("structure %s not found", name))
	}

	// Use store's Query method which reconstructs and queries the structure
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

	// Get existing records to determine structure type
	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "DeleteProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return types.New(types.ErrKeyNotFound, "DeleteProbStructure", fmt.Errorf("structure %s not found", name))
	}

	// Extract structure type
	st, err := e.extractStructureType(records[0].Value)
	if err != nil {
		return types.New(types.ErrCorruptedData, "DeleteProbStructure", err)
	}

	// Build DELETE operation
	deleteOp := e.probabilisticStore.Delete(st)

	// Store the DELETE operation
	return e.Put(key, deleteOp)
}

// Helper methods for probabilistic structures

// getAllRecordsForKey retrieves all records for a given key from all storage levels
// Records are returned in chronological order (oldest first) for proper reconstruction
func (e *KVEngine) getAllRecordsForKey(key string) ([]types.Record, error) {
	var allRecords []types.Record

	// Collect from LSM tree first (oldest data)
	if e.lsmTree != nil {
		lsmRecords, err := e.lsmTree.PrefixScan(key)
		if err == nil {
			allRecords = append(allRecords, lsmRecords...)
		}
	}

	// Collect from immutable memtables (newer data)
	for i := 0; i < len(e.immutableMemtables); i++ {
		if record, found := e.immutableMemtables[i].Get(key); found {
			allRecords = append(allRecords, record)
		}
	}

	// Collect from active memtable (newest data)
	if e.activeMemtable != nil {
		if record, found := e.activeMemtable.Get(key); found {
			allRecords = append(allRecords, record)
		}
	}

	if len(allRecords) == 0 {
		return nil, types.New(types.ErrKeyNotFound, "getAllRecordsForKey", nil)
	}

	// Sort by timestamp to ensure chronological order (oldest first)
	e.sortRecordsByTimestamp(allRecords)

	return allRecords, nil
}

// sortRecordsByTimestamp sorts records by timestamp in ascending order (oldest first)
func (e *KVEngine) sortRecordsByTimestamp(records []types.Record) {
	// Simple bubble sort - good enough for small number of operations per structure
	n := len(records)
	for i := 0; i < n-1; i++ {
		for j := 0; j < n-i-1; j++ {
			if records[j].Timestamp > records[j+1].Timestamp {
				records[j], records[j+1] = records[j+1], records[j]
			}
		}
	}
}

// extractStructureType extracts the structure type from a wrapped operation
func (e *KVEngine) extractStructureType(data []byte) (uint8, error) {
	if len(data) < 10 {
		return 0, types.New(types.ErrCorruptedData, "extractStructureType", fmt.Errorf("invalid data length"))
	}
	return data[0], nil
}

// GetMemtableStats returns statistics about memtables (useful for debugging)
type MemtableStats struct {
	ActiveSize       int
	ActiveIsFull     bool
	ImmutableCount   int
	ImmutableSizes   []int
	TotalRecords     int
	Implementation   string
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

// GetActiveMemtable returns the active memtable (for testing/debugging)
func (e *KVEngine) GetActiveMemtable() Memtable {
	return e.activeMemtable
}

// GetImmutableMemtables returns immutable memtables (for testing/debugging)
func (e *KVEngine) GetImmutableMemtables() []Memtable {
	return e.immutableMemtables
}

// GetWAL returns the WAL instance (for testing/debugging)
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