package memtable

import (
	"KVengine-NASP/internal/config"
	"time"
)

func nowNano() int64 { return time.Now().UnixNano() }

func New(cfg config.MemtableConfig) MemTable {
	switch cfg.Implementation {
	case "skiplist":
		return NewSkipListMemTable(cfg.MaxEntries, cfg.MaxSizeKB)
	case "btree":
		return NewBTreeMemTable(cfg.MaxEntries, cfg.MaxSizeKB)
	default:
		return NewHashMapMemTable(cfg.MaxEntries, cfg.MaxSizeKB)
	}
}
