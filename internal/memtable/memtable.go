package memtable

import "KVengine-NASP/pkg/types"

// MemTable interface aligned with engine expectations
type MemTable interface {
	Put(key string, value []byte, tombstone bool, ttl int64) error
	Get(key string) (types.Record, bool)
	Size() int
	Flush() ([]types.Record, error)
	Clear()
	IsFull() bool
}