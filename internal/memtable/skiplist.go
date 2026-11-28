package memtable

import (
	"KVengine-NASP/pkg/types"
	"math/rand"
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
	head  *skipNode
	level int
	capacity
}

func NewSkipListMemTable(maxEntries, maxSizeKB int) *SkipListMemTable {
	return &SkipListMemTable{
		head:     &skipNode{next: make([]*skipNode, maxLevel)},
		level:    1,
		capacity: newCapacity(maxEntries, maxSizeKB),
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
	return s.PutRecord(newRecord(key, value, tombstone, ttl))
}

func (s *SkipListMemTable) PutRecord(rec types.Record) error {
	update := make([]*skipNode, maxLevel)
	current := s.head
	for i := s.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].record.Key < rec.Key {
			current = current.next[i]
		}
		update[i] = current
	}

	current = current.next[0]
	if current != nil && current.record.Key == rec.Key {
		s.replaced(current.record, rec)
		current.record = rec
		return nil
	}

	lvl := randomLevel()
	if lvl > s.level {
		for i := s.level; i < lvl; i++ {
			update[i] = s.head
		}
		s.level = lvl
	}

	node := &skipNode{record: rec, next: make([]*skipNode, lvl)}
	for i := 0; i < lvl; i++ {
		node.next[i] = update[i].next[i]
		update[i].next[i] = node
	}
	s.inserted(rec)
	return nil
}

func (s *SkipListMemTable) Size() int    { return s.entries }
func (s *SkipListMemTable) IsFull() bool { return s.isFull() }

// Flush returns all records (already sorted) without removing them.
func (s *SkipListMemTable) Flush() ([]types.Record, error) {
	records := make([]types.Record, 0, s.entries)
	for current := s.head.next[0]; current != nil; current = current.next[0] {
		records = append(records, current.record)
	}
	return records, nil
}

func (s *SkipListMemTable) Clear() {
	s.head = &skipNode{next: make([]*skipNode, maxLevel)}
	s.level = 1
	s.reset()
}
