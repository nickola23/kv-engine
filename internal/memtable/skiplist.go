package memtable

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"math/rand"
	"time"
)

const (
	maxLevel    = 16
	probability = 0.5
)

type skipNode struct {
	record types.Record
	next   []*skipNode
}

type SkipListMemTable struct {
	head        *skipNode
	level       int
	size        int
	maxCapacity int
}

func init() {
	rand.Seed(time.Now().UnixNano())
}

func NewSkipListMemTable(maxCapacity int) *SkipListMemTable {
	head := &skipNode{
		next: make([]*skipNode, maxLevel),
	}

	return &SkipListMemTable{
		head:        head,
		level:       1,
		size:        0,
		maxCapacity: maxCapacity,
	}
}

func randomLevel() int {
	level := 1
	for rand.Float64() < probability && level < maxLevel {
		level++
	}
	return level
}

func (s *SkipListMemTable) Get(key string) (types.Record, bool) {
	current := s.head

	for i := s.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].record.Key < key {
			current = current.next[i]
		}
	}

	current = current.next[0]
	if current != nil && current.record.Key == key {
		return current.record, true
	}

	return types.Record{}, false
}

func (s *SkipListMemTable) Put(key string, value []byte, tombstone bool, ttl int64) error {
	update := make([]*skipNode, maxLevel)
	current := s.head

	for i := s.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].record.Key < key {
			current = current.next[i]
		}
		update[i] = current
	}

	current = current.next[0]

	// If key exists, update it
	if current != nil && current.record.Key == key {
		current.record = types.Record{
			Key:       key,
			Value:     value,
			Tombstone: tombstone,
			Timestamp: time.Now().UnixNano(),
			TTL:       ttl,
		}
		return nil
	}

	// Check if we're at capacity before adding new entry
	if s.size >= s.maxCapacity {
		return fmt.Errorf("memtable is full (capacity: %d)", s.maxCapacity)
	}

	lvl := randomLevel()
	if lvl > s.level {
		for i := s.level; i < lvl; i++ {
			update[i] = s.head
		}
		s.level = lvl
	}

	newNode := &skipNode{
		record: types.Record{
			Key:       key,
			Value:     value,
			Tombstone: tombstone,
			Timestamp: time.Now().UnixNano(),
			TTL:       ttl,
		},
		next: make([]*skipNode, lvl),
	}

	for i := 0; i < lvl; i++ {
		newNode.next[i] = update[i].next[i]
		update[i].next[i] = newNode
	}

	s.size++
	return nil
}

func (s *SkipListMemTable) Size() int {
	return s.size
}

func (s *SkipListMemTable) IsFull() bool {
	return s.size >= s.maxCapacity
}

// Flush vraća sve zapise sortirane po ključu (skip lista je već sortirana),
// ali NE briše podatke iz tabele.
// Podaci ostaju dostupni za čitanje sve dok se ne pozove Clear().
func (s *SkipListMemTable) Flush() ([]types.Record, error) {
	var records []types.Record
	current := s.head.next[0]

	for current != nil {
		records = append(records, current.record)
		current = current.next[0]
	}

	return records, nil
}

// Clear briše sve podatke iz tabele. Poziva se nakon što su podaci
// sigurno zapisani u SSTable.
func (s *SkipListMemTable) Clear() {
	s.head = &skipNode{
		next: make([]*skipNode, maxLevel),
	}
	s.level = 1
	s.size = 0
}