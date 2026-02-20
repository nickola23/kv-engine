// internal/engine/engine.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// KVEngine is the main storage engine implementation
type KVEngine struct {
	// Core components
	wal      *wal.WAL
	lsmTree  LSMTree
	cache    Cache
	blockMgr *block.FileBlockManager

	// Optional components
	rateLimiter        RateLimiter
	snapshotMgr        SnapshotManager
	backupMgr          BackupManager
	probabilisticStore *probabilistic.ProbabilisticStore

	// SSTable management
	sstableWriter SSTableWriter
	sstableReader SSTableReader

	// Configuration
	config *config.Config

	// State management
	closed bool

	// Memtable management (for multi-memtable support)
	// activeMemtable  — jedina read-write tabela
	// immutableMemtables — read-only tabele čekaju flush na disk
	activeMemtable     Memtable
	immutableMemtables []Memtable

	// SSTable ID counter
	sstableCounter int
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
		sstableCounter:     1,
	}

	// Initialize components in order
	if err := engine.initialize(); err != nil {
		return nil, types.New(types.ErrInternal, "NewEngineWithConfig", fmt.Errorf("failed to initialize engine: %w", err))
	}

	return engine, nil
}

// Put adds or updates a key-value pair (WRITE PATH)
func (e *KVEngine) Put(key string, value []byte) error {
	if isSystemKey(key) {
		return types.New(types.ErrInternal, "Put", fmt.Errorf("key %q is reserved for internal use", key))
	}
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
	walRecord := wal.NewRecord(key, value, false)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "Put", fmt.Errorf("WAL append failed: %w", err))
	}

	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "Put", fmt.Errorf("flush failed: %w", err))
		}
	}

	// WRITE PATH Step 2: Add to active Memtable
	if err := e.activeMemtable.Put(key, value, false, ttl); err != nil {
		return types.New(types.ErrMemtable, "Put", fmt.Errorf("memtable put failed: %w", err))
	}

	// Update cache
	if e.cache != nil {
		e.cache.Put(key, value)
	}

	// WRITE PATH Step 3: Kada se aktiva popuni, rotiramo i eventualno flushujemo.
	// performFlush() interno odlučuje da li je vreme za flush na disk
	// (tek kada se popuni svih N tabela).
	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "Put", fmt.Errorf("flush failed: %w", err))
		}
	}

	if err := e.saveTokenBucket(); err != nil {
		// Non-fatal — logujemo ali ne prekidamo
		fmt.Printf("WARNING: failed to persist token bucket state: %v\n", err)
	}

	return nil
}

// Get retrieves the value for a given key (READ PATH)
func (e *KVEngine) Get(key string) ([]byte, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "Get", fmt.Errorf("engine is closed"))
	}

	if isSystemKey(key) {
		return nil, types.New(types.ErrInternal, "Get", fmt.Errorf("key %q is reserved for internal use", key))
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
		return e.resolveRecord(record, key)
	}

	// READ PATH Step 2.5: Check immutable Memtables (od najnovije ka najstarijoj)
	for i := len(e.immutableMemtables) - 1; i >= 0; i-- {
		if record, found := e.immutableMemtables[i].Get(key); found {
			return e.resolveRecord(record, key)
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

	if err := e.saveTokenBucket(); err != nil {
		// Non-fatal — logujemo ali ne prekidamo
		fmt.Printf("WARNING: failed to persist token bucket state: %v\n", err)
	}

	return e.resolveRecord(record, key)
}

// resolveRecord proverava tombstone i TTL, ažurira cache i vraća vrednost.
func (e *KVEngine) resolveRecord(record types.Record, key string) ([]byte, error) {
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

	if isSystemKey(key) {
		return types.New(types.ErrInternal, "Delete", fmt.Errorf("key %q is reserved for internal use", key))
	}

	if e.rateLimiter != nil && !e.rateLimiter.Allow() {
		return types.New(types.ErrRateLimited, "Delete", fmt.Errorf("rate limit exceeded"))
	}

	walRecord := wal.NewRecord(key, nil, true)
	if err := e.wal.Append(walRecord); err != nil {
		return types.New(types.ErrWAL, "Delete", fmt.Errorf("WAL append failed: %w", err))
	}

	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "Put", fmt.Errorf("flush failed: %w", err))
		}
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

	if err := e.saveTokenBucket(); err != nil {
		// Non-fatal — logujemo ali ne prekidamo
		fmt.Printf("WARNING: failed to persist token bucket state: %v\n", err)
	}

	return nil
}

// Close gracefully shuts down the engine
func (e *KVEngine) Close() error {
	if e.closed {
		return nil
	}
	e.closed = true

	// performFinalFlush flushuje aktivnu + sve preostale immutable tabele,
	// bez obzira na to jesu li sve N tabele pune
	if err := e.performFinalFlush(); err != nil {
		return types.New(types.ErrInternal, "Close", fmt.Errorf("final flush failed: %w", err))
	}

	if e.cache != nil {
		e.cache.Clear()
	}

	if e.wal != nil {
		for _, seg := range e.wal.Segments() {
			if err := seg.Close(); err != nil {
				fmt.Printf("WAL segment close warning: %v\n", err)
			}
		}
	}

	return nil
}

// Flush manually triggers a flush of all pending memtables to disk,
// bez obzira na to jesu li sve N tabele pune.
func (e *KVEngine) Flush() error {
	if e.closed {
		return types.New(types.ErrInternal, "Flush", fmt.Errorf("engine is closed"))
	}

	return e.performFinalFlush()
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