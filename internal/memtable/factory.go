package memtable

import "KVengine-NASP/internal/config"

func New(cfg config.MemtableConfig) MemTable {
	switch cfg.Implementation {
	case "skiplist":
		return NewSkipListMemTable()
	case "btree":
		return NewBTreeMemTable()
	default:
		return NewHashMapMemTable()
	}
}
