// internal/engine/engine.go
package engine

import (
	"KVengine-NASP/internal/backup"
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/lsm"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/scan"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Reserved key prefixes.
const (
	systemKeyPrefix   = "__sys::"   // internal records, invisible to users
	probDataKeyPrefix = "prob:"     // probabilistic structure state
	probMetaKeyPrefix = "probmeta:" // probabilistic structure metadata
	tokenBucketKey    = systemKeyPrefix + "rate_limiter__"
)

// isSystemKey reports keys that are hidden from every public operation.
func isSystemKey(key string) bool { return strings.HasPrefix(key, systemKeyPrefix) }

// isProbabilisticKey reports keys that hold probabilistic structures; they are
// readable like regular records but can only be modified through merge operators.
func isProbabilisticKey(key string) bool {
	return strings.HasPrefix(key, probDataKeyPrefix) || strings.HasPrefix(key, probMetaKeyPrefix)
}

// KVEngine is the main storage engine implementation. All public methods are
// safe for concurrent use (they are serialised by mu).
type KVEngine struct {
	mu sync.Mutex

	// Core components
	wal      *wal.WAL
	walBM    *block.FileBlockManager
	tree     *lsm.Tree
	lsmTree  LSMTree
	cache    Cache
	blockMgr *block.FileBlockManager

	// Optional components
	rateLimiter        RateLimiter
	snapshotMgr        *backup.SnapshotManager
	checkpointMgr      *backup.CheckpointManager
	fullBackupMgr      *backup.BackupManager
	incrementalMgr     *backup.IncrementalBackupManager
	probabilisticStore *probabilistic.ProbabilisticStore

	// SSTable management
	sstableWriter SSTableWriter
	sstableReader SSTableReader

	// Configuration
	config *config.Config

	// State management
	closed        bool
	lastTimestamp int64
	openIterators int

	// Memtables: one read-write table plus up to TableCount-1 read-only tables
	// waiting to be flushed (oldest first). For each table we remember the
	// first WAL segment that holds one of its records; segments older than all
	// of them are fully persisted and may be deleted (low-water mark).
	activeMemtable     Memtable
	activeFirstSeg     int
	immutableMemtables []Memtable
	immutableFirstSegs []int

	// applyFloor is the WAL segment of the record currently being applied
	// (-1 when idle). It keeps that segment alive while a batch or the WAL
	// replay is only partially applied to the memtables.
	applyFloor int
}

// NewEngine creates and initializes a new KV engine from a config file.
func NewEngine(configPath string) (*KVEngine, error) {
	cfg, err := config.Load(configPath)
	if err != nil {
		return nil, types.New(types.ErrInvalidConfig, "NewEngine", fmt.Errorf("failed to load config: %w", err))
	}
	return NewEngineWithConfig(cfg)
}

// NewEngineWithConfig creates and initializes a new KV engine from a config value.
func NewEngineWithConfig(cfg config.Config) (*KVEngine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, types.New(types.ErrInvalidConfig, "NewEngine", fmt.Errorf("invalid config: %w", err))
	}
	e := &KVEngine{config: &cfg}
	if err := e.initialize(); err != nil {
		return nil, types.New(types.ErrInternal, "NewEngine", fmt.Errorf("failed to initialize engine: %w", err))
	}
	return e, nil
}

func (e *KVEngine) checkOpen(op string) error {
	if e.closed {
		return types.New(types.ErrInternal, op, fmt.Errorf("engine is closed"))
	}
	return nil
}

// validateWriteKey checks a key supplied to a public write operation.
func validateWriteKey(op, key string) error {
	if key == "" {
		return types.New(types.ErrInvalidArg, op, fmt.Errorf("key must not be empty"))
	}
	if isSystemKey(key) {
		return types.New(types.ErrReservedKey, op, fmt.Errorf("key %q is reserved for internal use", key))
	}
	if isProbabilisticKey(key) {
		return types.New(types.ErrReservedKey, op,
			fmt.Errorf("key %q belongs to a probabilistic structure and can only be changed through its operations", key))
	}
	return nil
}

// nextTimestamp returns a strictly increasing unix-nanosecond timestamp.
func (e *KVEngine) nextTimestamp() int64 {
	now := time.Now().UnixNano()
	if now <= e.lastTimestamp {
		now = e.lastTimestamp + 1
	}
	e.lastTimestamp = now
	return now
}

// allow consumes one rate-limiter token and persists the bucket state as an
// internal system record.
func (e *KVEngine) allow(op string) error {
	if e.rateLimiter == nil {
		return nil
	}
	if !e.rateLimiter.Allow() {
		return types.New(types.ErrRateLimited, op, fmt.Errorf("rate limit exceeded, try again later"))
	}
	if err := e.saveTokenBucket(); err != nil {
		fmt.Printf("WARNING: failed to persist token bucket state: %v\n", err)
	}
	return nil
}

// ─── Write path ──────────────────────────────────────────────────────────────

// Put adds or updates a key-value pair (WRITE PATH).
func (e *KVEngine) Put(key string, value []byte) error {
	return e.PutWithTTL(key, value, 0)
}

// PutWithTTL adds or updates a key-value pair that expires ttl nanoseconds
// after it is written (ttl <= 0 means no expiry).
func (e *KVEngine) PutWithTTL(key string, value []byte, ttl int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("Put"); err != nil {
		return err
	}
	if err := validateWriteKey("Put", key); err != nil {
		return err
	}
	if ttl < 0 {
		ttl = 0
	}
	if err := e.allow("Put"); err != nil {
		return err
	}
	return e.logAndApply(wal.NewRecord(key, copyBytes(value), false, e.nextTimestamp(), ttl))
}

// Delete marks a key as deleted (tombstone).
func (e *KVEngine) Delete(key string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("Delete"); err != nil {
		return err
	}
	if err := validateWriteKey("Delete", key); err != nil {
		return err
	}
	if err := e.allow("Delete"); err != nil {
		return err
	}
	return e.logAndApply(wal.NewRecord(key, nil, true, e.nextTimestamp(), 0))
}

// logAndApply appends a record to the WAL (durably) and only then applies it
// to the memtables.
func (e *KVEngine) logAndApply(rec *wal.Record) error {
	seg, err := e.wal.Append(rec)
	if err != nil {
		return types.New(types.ErrWAL, "logAndApply", fmt.Errorf("WAL append failed: %w", err))
	}
	return e.applyRecords(rec.Records(), seg)
}

// applyRecords inserts records (already in the WAL segment seg) into the
// active memtable, rotating and flushing memtables as they fill up.
func (e *KVEngine) applyRecords(records []types.Record, seg int) error {
	e.applyFloor = seg
	defer func() { e.applyFloor = -1 }()

	for _, rec := range records {
		if e.activeMemtable.IsFull() {
			if _, exists := e.activeMemtable.Get(rec.Key); !exists {
				if err := e.rotateMemtable(); err != nil {
					return err
				}
			}
		}
		if e.activeFirstSeg < 0 {
			e.activeFirstSeg = seg
		}
		if err := e.activeMemtable.PutRecord(rec); err != nil {
			return types.New(types.ErrMemtable, "applyRecords", err)
		}
		if rec.Timestamp > e.lastTimestamp {
			e.lastTimestamp = rec.Timestamp
		}
		e.updateCache(rec)

		// When the memtable reaches its threshold it is frozen (and flushed
		// once all configured memtables are full).
		if e.activeMemtable.IsFull() {
			if err := e.rotateMemtable(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *KVEngine) updateCache(rec types.Record) {
	if e.cache == nil || isSystemKey(rec.Key) {
		return
	}
	if rec.Tombstone || rec.TTL > 0 {
		e.cache.Delete(rec.Key)
		return
	}
	e.cache.Put(rec.Key, rec.Value)
}

// ─── Read path ───────────────────────────────────────────────────────────────

// Get retrieves the value for a given key (READ PATH):
// cache → active memtable → read-only memtables → SSTables by level.
func (e *KVEngine) Get(key string) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("Get"); err != nil {
		return nil, err
	}
	if key == "" {
		return nil, types.New(types.ErrInvalidArg, "Get", fmt.Errorf("key must not be empty"))
	}
	if isSystemKey(key) {
		return nil, types.New(types.ErrReservedKey, "Get", fmt.Errorf("key %q is reserved for internal use", key))
	}
	if err := e.allow("Get"); err != nil {
		return nil, err
	}

	if e.cache != nil {
		if value, found := e.cache.Get(key); found {
			return copyBytes(value), nil
		}
	}

	record, found, err := e.lookup(key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %q not found", key))
	}
	return e.resolveRecord(record, key)
}

// lookup returns the newest version of key (tombstones included) without
// touching the cache or the rate limiter.
func (e *KVEngine) lookup(key string) (types.Record, bool, error) {
	if record, found := e.activeMemtable.Get(key); found {
		return record, true, nil
	}
	for i := len(e.immutableMemtables) - 1; i >= 0; i-- {
		if record, found := e.immutableMemtables[i].Get(key); found {
			return record, true, nil
		}
	}
	record, found, err := e.lsmTree.Search(key)
	if err != nil {
		return types.Record{}, false, types.New(types.ErrSSTable, "lookup", fmt.Errorf("LSM search failed: %w", err))
	}
	return record, found, nil
}

// resolveRecord checks tombstone and TTL, updates the cache and returns the value.
func (e *KVEngine) resolveRecord(record types.Record, key string) ([]byte, error) {
	if record.Tombstone {
		return nil, types.New(types.ErrKeyNotFound, "Get", fmt.Errorf("key %q not found", key))
	}
	if scan.IsExpired(record, time.Now().UnixNano()) {
		return nil, types.New(types.ErrKeyExpired, "Get", fmt.Errorf("key %q expired", key))
	}
	if e.cache != nil && record.TTL == 0 {
		e.cache.Put(key, record.Value)
	}
	return copyBytes(record.Value), nil
}

// internalGet reads a live value bypassing cache, rate limiter and key checks.
func (e *KVEngine) internalGet(key string) ([]byte, bool, error) {
	record, found, err := e.lookup(key)
	if err != nil || !found || record.Tombstone || scan.IsExpired(record, time.Now().UnixNano()) {
		return nil, false, err
	}
	return record.Value, true, nil
}

// ─── Lifecycle ───────────────────────────────────────────────────────────────

// Close flushes every memtable to disk and shuts the engine down.
func (e *KVEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil
	}
	if err := e.flushAll(); err != nil {
		return types.New(types.ErrInternal, "Close", fmt.Errorf("final flush failed: %w", err))
	}
	e.closed = true
	if e.cache != nil {
		e.cache.Clear()
	}
	return e.wal.Close()
}

// Flush writes all memtables (full or not) to SSTables.
func (e *KVEngine) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("Flush"); err != nil {
		return err
	}
	return e.flushAll()
}

// CompactNow runs compaction until no level needs it.
func (e *KVEngine) CompactNow() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("CompactNow"); err != nil {
		return err
	}
	if err := e.lsmTree.Compact(); err != nil {
		return types.New(types.ErrCompaction, "CompactNow", fmt.Errorf("compaction failed: %w", err))
	}
	return nil
}

// ClearCache clears all entries from the cache.
func (e *KVEngine) ClearCache() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cache != nil {
		e.cache.Clear()
	}
}

// GetConfig returns the current configuration.
func (e *KVEngine) GetConfig() *config.Config {
	return e.config
}

func copyBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
