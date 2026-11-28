// Provides interfaces for the engine components
// Currently predefined at the start of the project and COULD contain small errors
// Can be modified if needed while implementing components
// If changing, notify ALL team members and update trello
// DO NOT DELETE INTERFACES THAT ARE ALREADY DEFINED AND USED IN THE PROJECT
package engine

import (
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
)

type Engine interface {
	Put(key string, value []byte) error
	Get(key string) ([]byte, error)
	Delete(key string) error

	PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error)
	RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error)

	PrefixIterate(prefix string) (Iterator, error)
	RangeIterate(min string, max string) (Iterator, error)

	BatchWrite(entries []types.Record) error
	DeleteRange(min string, max string) error
}

type Iterator interface {
	Next() (types.Record, error)
	Stop() error
}

type WAL interface {
	Append(record wal.Record) error
	Replay() ([]types.Record, error)
	Truncate(uptoLSN uint64) error
}

type Memtable interface {
	Put(key string, value []byte, tombstone bool, ttl int64) error
	PutRecord(rec types.Record) error
	Get(key string) (types.Record, bool)
	Size() int
	Flush() ([]types.Record, error)
	Clear()
	IsFull() bool
}

type SSTableWriter interface {
	Write([]types.Record) (SSTableHandle, error)
}

type SSTableReader interface {
	Get(key string) (types.Record, bool, error)
	PrefixScan(prefix string) ([]types.Record, error)
	RangeScan(min string, max string) ([]types.Record, error)
	ValidateMerkle(string, bool) (bool, int, error)
}

type SSTableHandle interface {
	Level() int
	Path() string
	MinKey() string
	MaxKey() string
}

type LSMTree interface {
	Insert(table SSTableHandle) error
	Search(key string) (types.Record, bool, error)
	PrefixScan(prefix string) ([]types.Record, error)
	RangeScan(min string, max string) ([]types.Record, error)
	Compact() error
}

type Cache interface {
	Get(key string) ([]byte, bool)
	Put(key string, value []byte)
	Delete(key string)
	Clear()
}

type BlockManager interface {
	ReadBlock(path string, block uint64) ([]byte, error)
	WriteBlock(path string, block uint64, data []byte) error
}

type RateLimiter interface {
	Allow() bool
}

type SnapshotManager interface {
	Create() uint64
	Get(snapshotID uint64, key string) ([]byte, error)
}

type BackupManager interface {
	Checkpoint() error
	Backup() error
	IncrementalBackup() error
	Restore(path string) error
}

type ProbabilisticStore interface {
	Create(name string, params map[string]int) ([]byte, error)
	Add(st uint8, payload []byte) []byte
	Delete(st uint8) []byte
	Query(records []types.Record, data []byte) (uint64, error)
}
