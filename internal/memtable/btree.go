package memtable

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

const btreeOrder = 4

type btreeNode struct {
	leaf     bool
	records  []types.Record
	children []*btreeNode
}

type BTreeMemTable struct {
	root        *btreeNode
	size        int
	maxCapacity int
}

func NewBTreeMemTable(maxCapacity int) *BTreeMemTable {
	return &BTreeMemTable{
		root: &btreeNode{
			leaf: true,
		},
		size:        0,
		maxCapacity: maxCapacity,
	}
}

func (b *BTreeMemTable) Get(key string) (types.Record, bool) {
	return b.search(b.root, key)
}

func (b *BTreeMemTable) search(node *btreeNode, key string) (types.Record, bool) {
	i := 0
	for i < len(node.records) && key > node.records[i].Key {
		i++
	}

	if i < len(node.records) && key == node.records[i].Key {
		return node.records[i], true
	}

	if node.leaf {
		return types.Record{}, false
	}

	return b.search(node.children[i], key)
}

func (b *BTreeMemTable) Put(key string, value []byte, tombstone bool, ttl int64) error {
	// Check if key already exists (update case)
	if _, found := b.Get(key); found {
		// Update existing record
		b.updateRecord(b.root, key, value, tombstone, ttl)
		return nil
	}

	// Check capacity before adding new entry
	if b.size >= b.maxCapacity {
		return fmt.Errorf("memtable is full (capacity: %d)", b.maxCapacity)
	}

	root := b.root

	if len(root.records) == btreeOrder-1 {
		newRoot := &btreeNode{
			leaf:     false,
			children: []*btreeNode{root},
		}
		b.splitChild(newRoot, 0)
		b.root = newRoot
	}

	record := types.Record{
		Key:       key,
		Value:     value,
		Tombstone: tombstone,
		Timestamp: time.Now().UnixNano(),
		TTL:       ttl,
	}

	b.insertNonFull(b.root, record)
	b.size++
	return nil
}

func (b *BTreeMemTable) updateRecord(node *btreeNode, key string, value []byte, tombstone bool, ttl int64) {
	i := 0
	for i < len(node.records) && key > node.records[i].Key {
		i++
	}

	if i < len(node.records) && key == node.records[i].Key {
		node.records[i] = types.Record{
			Key:       key,
			Value:     value,
			Tombstone: tombstone,
			Timestamp: time.Now().UnixNano(),
			TTL:       ttl,
		}
		return
	}

	if !node.leaf {
		b.updateRecord(node.children[i], key, value, tombstone, ttl)
	}
}

func (b *BTreeMemTable) insertNonFull(node *btreeNode, record types.Record) {
	i := len(node.records) - 1

	if node.leaf {
		node.records = append(node.records, types.Record{})

		for i >= 0 && record.Key < node.records[i].Key {
			node.records[i+1] = node.records[i]
			i--
		}

		node.records[i+1] = record
		return
	}

	for i >= 0 && record.Key < node.records[i].Key {
		i--
	}
	i++

	if len(node.children[i].records) == btreeOrder-1 {
		b.splitChild(node, i)
		if record.Key > node.records[i].Key {
			i++
		}
	}

	b.insertNonFull(node.children[i], record)
}

func (b *BTreeMemTable) splitChild(parent *btreeNode, index int) {
	full := parent.children[index]
	mid := (btreeOrder - 1) / 2

	right := &btreeNode{
		leaf:    full.leaf,
		records: append([]types.Record{}, full.records[mid+1:]...),
	}

	if !full.leaf {
		right.children = append([]*btreeNode{}, full.children[mid+1:]...)
		full.children = full.children[:mid+1]
	}

	parent.records = append(parent.records, types.Record{})
	parent.children = append(parent.children, nil)

	copy(parent.records[index+1:], parent.records[index:])
	copy(parent.children[index+2:], parent.children[index+1:])

	parent.records[index] = full.records[mid]
	parent.children[index+1] = right

	full.records = full.records[:mid]
}

func (b *BTreeMemTable) Size() int {
	return b.size
}

func (b *BTreeMemTable) IsFull() bool {
	return b.size >= b.maxCapacity
}

// Flush vraća sve zapise sortirane po ključu (in-order obilazak B stabla),
// ali NE briše podatke iz tabele.
// Podaci ostaju dostupni za čitanje sve dok se ne pozove Clear().
func (b *BTreeMemTable) Flush() ([]types.Record, error) {
	var records []types.Record
	b.inOrder(b.root, &records)
	return records, nil
}

// Clear briše sve podatke iz tabele. Poziva se nakon što su podaci
// sigurno zapisani u SSTable.
func (b *BTreeMemTable) Clear() {
	b.root = &btreeNode{
		leaf: true,
	}
	b.size = 0
}

func (b *BTreeMemTable) inOrder(node *btreeNode, records *[]types.Record) {
	for i := 0; i < len(node.records); i++ {
		if !node.leaf {
			b.inOrder(node.children[i], records)
		}
		*records = append(*records, node.records[i])
	}
	if !node.leaf {
		b.inOrder(node.children[len(node.records)], records)
	}
}