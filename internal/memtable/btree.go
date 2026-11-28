package memtable

import (
	"KVengine-NASP/pkg/types"
)

// btreeOrder is the maximum number of children of a node (CLRS minimum degree t=2).
const btreeOrder = 4

type btreeNode struct {
	leaf     bool
	records  []types.Record
	children []*btreeNode
}

type BTreeMemTable struct {
	root *btreeNode
	capacity
}

func NewBTreeMemTable(maxEntries, maxSizeKB int) *BTreeMemTable {
	return &BTreeMemTable{
		root:     &btreeNode{leaf: true},
		capacity: newCapacity(maxEntries, maxSizeKB),
	}
}

// find returns the node and index holding key, or nil if absent.
func (b *BTreeMemTable) find(key string) (*btreeNode, int) {
	node := b.root
	for node != nil {
		i := 0
		for i < len(node.records) && key > node.records[i].Key {
			i++
		}
		if i < len(node.records) && key == node.records[i].Key {
			return node, i
		}
		if node.leaf {
			return nil, 0
		}
		node = node.children[i]
	}
	return nil, 0
}

func (b *BTreeMemTable) Get(key string) (types.Record, bool) {
	node, i := b.find(key)
	if node == nil {
		return types.Record{}, false
	}
	return node.records[i], true
}

func (b *BTreeMemTable) Put(key string, value []byte, tombstone bool, ttl int64) error {
	return b.PutRecord(newRecord(key, value, tombstone, ttl))
}

func (b *BTreeMemTable) PutRecord(rec types.Record) error {
	if node, i := b.find(rec.Key); node != nil {
		b.replaced(node.records[i], rec)
		node.records[i] = rec
		return nil
	}

	if len(b.root.records) == btreeOrder-1 {
		newRoot := &btreeNode{leaf: false, children: []*btreeNode{b.root}}
		b.splitChild(newRoot, 0)
		b.root = newRoot
	}
	b.insertNonFull(b.root, rec)
	b.inserted(rec)
	return nil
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

func (b *BTreeMemTable) Size() int    { return b.entries }
func (b *BTreeMemTable) IsFull() bool { return b.isFull() }

// Flush returns all records sorted by key (in-order traversal) without removing them.
func (b *BTreeMemTable) Flush() ([]types.Record, error) {
	records := make([]types.Record, 0, b.entries)
	b.inOrder(b.root, &records)
	return records, nil
}

// Clear removes all data; called after the records are safely in an SSTable.
func (b *BTreeMemTable) Clear() {
	b.root = &btreeNode{leaf: true}
	b.reset()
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
