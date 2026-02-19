package memtable

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"sort"
	"time"
)

type HashMapMemTable struct {
	data        map[string]types.Record
	size        int
	maxCapacity int
}

func NewHashMapMemTable(maxCapacity int) *HashMapMemTable {
	return &HashMapMemTable{
		data:        make(map[string]types.Record),
		size:        0,
		maxCapacity: maxCapacity,
	}
}

func (m *HashMapMemTable) Put(key string, value []byte, tombstone bool, ttl int64) error {
	// Check if key already exists (update case)
	if _, exists := m.data[key]; exists {
		m.data[key] = types.Record{
			Key:       key,
			Value:     value,
			Tombstone: tombstone,
			Timestamp: time.Now().UnixNano(),
			TTL:       ttl,
		}
		return nil
	}

	// Check capacity before adding new entry
	if m.size >= m.maxCapacity {
		return types.New(types.ErrMemtable, "memtable.put", fmt.Errorf("memtable is full (capacity: %d)", m.maxCapacity))
	}

	m.data[key] = types.Record{
		Key:       key,
		Value:     value,
		Tombstone: tombstone,
		Timestamp: time.Now().UnixNano(),
		TTL:       ttl,
	}
	m.size++
	return nil
}

func (m *HashMapMemTable) Get(key string) (types.Record, bool) {
	rec, ok := m.data[key]
	return rec, ok
}

func (m *HashMapMemTable) Size() int {
	return m.size
}

func (m *HashMapMemTable) IsFull() bool {
	return m.size >= m.maxCapacity
}

// Flush vraća sve zapise sortirane po ključu, ali NE briše podatke iz tabele.
// Podaci ostaju dostupni za čitanje sve dok se ne pozove Clear().
func (m *HashMapMemTable) Flush() ([]types.Record, error) {
	var records []types.Record

	for _, rec := range m.data {
		records = append(records, rec)
	}

	// Sort by key for SSTable ordering
	sort.Slice(records, func(i, j int) bool {
		return records[i].Key < records[j].Key
	})

	return records, nil
}

func (m *HashMapMemTable) Clear() {
	m.data = make(map[string]types.Record)
	m.size = 0
}