package memtable

import (
	"KVengine-NASP/pkg/types"
	"sort"
)

type HashMapMemTable struct {
	data map[string]types.Record
	capacity
}

func NewHashMapMemTable(maxEntries, maxSizeKB int) *HashMapMemTable {
	return &HashMapMemTable{
		data:     make(map[string]types.Record),
		capacity: newCapacity(maxEntries, maxSizeKB),
	}
}

func (m *HashMapMemTable) Put(key string, value []byte, tombstone bool, ttl int64) error {
	return m.PutRecord(newRecord(key, value, tombstone, ttl))
}

func (m *HashMapMemTable) PutRecord(rec types.Record) error {
	if old, exists := m.data[rec.Key]; exists {
		m.replaced(old, rec)
	} else {
		m.inserted(rec)
	}
	m.data[rec.Key] = rec
	return nil
}

func (m *HashMapMemTable) Get(key string) (types.Record, bool) {
	rec, ok := m.data[key]
	return rec, ok
}

func (m *HashMapMemTable) Size() int    { return m.entries }
func (m *HashMapMemTable) IsFull() bool { return m.isFull() }

// Flush returns all records sorted by key without removing them.
func (m *HashMapMemTable) Flush() ([]types.Record, error) {
	records := make([]types.Record, 0, len(m.data))
	for _, rec := range m.data {
		records = append(records, rec)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Key < records[j].Key })
	return records, nil
}

func (m *HashMapMemTable) Clear() {
	m.data = make(map[string]types.Record)
	m.reset()
}
