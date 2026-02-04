package memtable

import (
	"KVengine-NASP/pkg/types"
	"sort"
)

type HashMapMemTable struct {
	data map[string]types.Record
}

func NewHashMapMemTable() *HashMapMemTable {
	return &HashMapMemTable{
		data: make(map[string]types.Record),
	}
}

func (m *HashMapMemTable) Put(key string, value []byte) {
	m.data[key] = types.Record{
		Key:   key,
		Value: value,
	}
}

func (m *HashMapMemTable) Get(key string) (types.Record, bool) {
	rec, ok := m.data[key]
	return rec, ok
}

func (m *HashMapMemTable) Delete(key string) {
	delete(m.data, key)
}

func (h *HashMapMemTable) All() []types.Record {
	var records []types.Record

	for _, rec := range h.data {
		records = append(records, rec)
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].Key < records[j].Key
	})

	return records
}
