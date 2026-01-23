package memtable

import (
	"KVengine-NASP/pkg/types"
	"math/rand"
	"time"
)

const (
	maxLevel    = 16
	probability = 0.5
)

type skipNode struct {
	key   string
	value []byte
	next  []*skipNode
}

type SkipListMemTable struct {
	head  *skipNode
	level int
	size  int
}

func init() {
	rand.Seed(time.Now().UnixNano())
}

func NewSkipListMemTable() *SkipListMemTable {
	head := &skipNode{
		next: make([]*skipNode, maxLevel),
	}

	return &SkipListMemTable{
		head:  head,
		level: 1,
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
		for current.next[i] != nil && current.next[i].key < key {
			current = current.next[i]
		}
	}

	current = current.next[0]
	if current != nil && current.key == key {
		return types.Record{Key: key, Value: current.value}, true
	}

	return types.Record{}, false
}

func (s *SkipListMemTable) Put(key string, value []byte) {
	update := make([]*skipNode, maxLevel)
	current := s.head

	for i := s.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].key < key {
			current = current.next[i]
		}
		update[i] = current
	}

	current = current.next[0]
	if current != nil && current.key == key {
		current.value = value
		return
	}

	lvl := randomLevel()
	if lvl > s.level {
		for i := s.level; i < lvl; i++ {
			update[i] = s.head
		}
		s.level = lvl
	}

	newNode := &skipNode{
		key:   key,
		value: value,
		next:  make([]*skipNode, lvl),
	}

	for i := 0; i < lvl; i++ {
		newNode.next[i] = update[i].next[i]
		update[i].next[i] = newNode
	}

	s.size++
}

func (s *SkipListMemTable) Delete(key string) {
	update := make([]*skipNode, maxLevel)
	current := s.head

	for i := s.level - 1; i >= 0; i-- {
		for current.next[i] != nil && current.next[i].key < key {
			current = current.next[i]
		}
		update[i] = current
	}

	current = current.next[0]
	if current == nil || current.key != key {
		return
	}

	for i := 0; i < s.level; i++ {
		if update[i].next[i] != current {
			break
		}
		update[i].next[i] = current.next[i]
	}

	for s.level > 1 && s.head.next[s.level-1] == nil {
		s.level--
	}

	s.size--
}

func (s *SkipListMemTable) All() []types.Record {
	var records []types.Record
	current := s.head.next[0]

	for current != nil {
		records = append(records, types.Record{
			Key:   current.key,
			Value: current.value,
		})
		current = current.next[0]
	}

	return records
}
