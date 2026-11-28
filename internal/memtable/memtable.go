package memtable

import "KVengine-NASP/pkg/types"

// MemTable interface aligned with engine expectations.
//
// A memtable never rejects a write: the engine checks IsFull and rotates the
// table before it overflows. Records keep the timestamp they were given so that
// TTLs survive WAL replay.
type MemTable interface {
	Put(key string, value []byte, tombstone bool, ttl int64) error
	PutRecord(rec types.Record) error
	Get(key string) (types.Record, bool)
	Size() int
	Flush() ([]types.Record, error) // all records sorted by key (data is NOT removed)
	Clear()
	IsFull() bool
}

// recordOverhead approximates the per-record bookkeeping cost in bytes.
const recordOverhead = 32

func recordBytes(rec types.Record) int {
	return len(rec.Key) + len(rec.Value) + recordOverhead
}

// capacity tracks the entry-count and byte-size limits of one memtable.
type capacity struct {
	maxEntries int // <= 0 means unlimited
	maxBytes   int // <= 0 means unlimited
	entries    int
	bytes      int
}

func newCapacity(maxEntries, maxSizeKB int) capacity {
	return capacity{maxEntries: maxEntries, maxBytes: maxSizeKB * 1024}
}

func (c *capacity) isFull() bool {
	if c.maxEntries > 0 && c.entries >= c.maxEntries {
		return true
	}
	if c.maxBytes > 0 && c.bytes >= c.maxBytes {
		return true
	}
	return false
}

func (c *capacity) inserted(rec types.Record) {
	c.entries++
	c.bytes += recordBytes(rec)
}

func (c *capacity) replaced(old, rec types.Record) {
	c.bytes += recordBytes(rec) - recordBytes(old)
}

func (c *capacity) reset() {
	c.entries = 0
	c.bytes = 0
}

func newRecord(key string, value []byte, tombstone bool, ttl int64) types.Record {
	if tombstone {
		value = nil
		ttl = 0
	}
	return types.Record{Key: key, Value: value, Tombstone: tombstone, Timestamp: nowNano(), TTL: ttl}
}
