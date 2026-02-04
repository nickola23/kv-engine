package memtable

import "KVengine-NASP/pkg/types"

const btreeOrder = 4

type btreeNode struct {
	leaf     bool
	keys     []string
	values   [][]byte
	children []*btreeNode
}

type BTreeMemTable struct {
	root *btreeNode
}

func NewBTreeMemTable() *BTreeMemTable {
	return &BTreeMemTable{
		root: &btreeNode{
			leaf: true,
		},
	}
}

func (b *BTreeMemTable) Get(key string) (types.Record, bool) {
	return b.search(b.root, key)
}

func (b *BTreeMemTable) search(node *btreeNode, key string) (types.Record, bool) {
	i := 0
	for i < len(node.keys) && key > node.keys[i] {
		i++
	}

	if i < len(node.keys) && key == node.keys[i] {
		return types.Record{Key: key, Value: node.values[i]}, true
	}

	if node.leaf {
		return types.Record{}, false
	}

	return b.search(node.children[i], key)
}

func (b *BTreeMemTable) Put(key string, value []byte) {
	root := b.root

	if len(root.keys) == btreeOrder-1 {
		newRoot := &btreeNode{
			leaf:     false,
			children: []*btreeNode{root},
		}
		b.splitChild(newRoot, 0)
		b.root = newRoot
	}

	b.insertNonFull(b.root, key, value)
}

func (b *BTreeMemTable) insertNonFull(node *btreeNode, key string, value []byte) {
	i := len(node.keys) - 1

	if node.leaf {
		node.keys = append(node.keys, "")
		node.values = append(node.values, nil)

		for i >= 0 && key < node.keys[i] {
			node.keys[i+1] = node.keys[i]
			node.values[i+1] = node.values[i]
			i--
		}

		node.keys[i+1] = key
		node.values[i+1] = value
		return
	}

	for i >= 0 && key < node.keys[i] {
		i--
	}
	i++

	if len(node.children[i].keys) == btreeOrder-1 {
		b.splitChild(node, i)
		if key > node.keys[i] {
			i++
		}
	}

	b.insertNonFull(node.children[i], key, value)
}

func (b *BTreeMemTable) splitChild(parent *btreeNode, index int) {
	full := parent.children[index]
	mid := (btreeOrder - 1) / 2

	right := &btreeNode{
		leaf:     full.leaf,
		keys:     append([]string{}, full.keys[mid+1:]...),
		values:   append([][]byte{}, full.values[mid+1:]...),
		children: nil,
	}

	if !full.leaf {
		right.children = append([]*btreeNode{}, full.children[mid+1:]...)
		full.children = full.children[:mid+1]
	}

	parent.keys = append(parent.keys, "")
	parent.values = append(parent.values, nil)
	parent.children = append(parent.children, nil)

	copy(parent.keys[index+1:], parent.keys[index:])
	copy(parent.values[index+1:], parent.values[index:])
	copy(parent.children[index+2:], parent.children[index+1:])

	parent.keys[index] = full.keys[mid]
	parent.values[index] = full.values[mid]
	parent.children[index+1] = right

	full.keys = full.keys[:mid]
	full.values = full.values[:mid]
}

func (b *BTreeMemTable) Delete(key string) {
	b.delete(b.root, key)
}

func (b *BTreeMemTable) delete(node *btreeNode, key string) {
	i := 0
	for i < len(node.keys) && key > node.keys[i] {
		i++
	}

	if i < len(node.keys) && node.keys[i] == key {
		node.keys = append(node.keys[:i], node.keys[i+1:]...)
		node.values = append(node.values[:i], node.values[i+1:]...)
		return
	}

	if node.leaf {
		return
	}

	b.delete(node.children[i], key)
}

func (b *BTreeMemTable) All() []types.Record {
	var records []types.Record
	b.inOrder(b.root, &records)
	return records
}

func (b *BTreeMemTable) inOrder(node *btreeNode, records *[]types.Record) {
	for i := 0; i < len(node.keys); i++ {
		if !node.leaf {
			b.inOrder(node.children[i], records)
		}
		*records = append(*records, types.Record{
			Key:   node.keys[i],
			Value: node.values[i],
		})
	}
	if !node.leaf {
		b.inOrder(node.children[len(node.keys)], records)
	}
}
