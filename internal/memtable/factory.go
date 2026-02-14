package memtable

import "KVengine-NASP/internal/config"

func New(cfg config.MemtableConfig) MemTable {
	switch cfg.Implementation {
	case "skiplist":
		return NewSkipListMemTable(cfg.MaxEntries)
	case "btree":
		return NewBTreeMemTable(cfg.MaxEntries)
	default:
		return NewHashMapMemTable(cfg.MaxEntries)
	}
}
