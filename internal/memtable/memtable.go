package memtable

import "KVengine-NASP/pkg/types"

type MemTable interface {
	Put(key string, value []byte)
	Get(key string) (types.Record, bool)
	Delete(key string)
	All() []types.Record
}
