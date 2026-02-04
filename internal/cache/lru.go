package cache

type lruEntry struct {
	key   string
	value []byte
	node  *lruNode
}

type lruNode struct {
	key  string
	prev *lruNode
	next *lruNode
}

type lruList struct {
	head *lruNode
	tail *lruNode
}

func newLRUList() *lruList {
	return &lruList{}
}

func (list *lruList) pushFront(key string) *lruNode {
	node := &lruNode{key: key}

	if list.head == nil {
		list.head = node
		list.tail = node
		return node
	}

	node.next = list.head
	list.head.prev = node
	list.head = node

	return node
}

func (list *lruList) moveToFront(node *lruNode) {
	if node == list.head {
		return
	}

	list.remove(node)

	node.prev = nil
	node.next = list.head
	list.head.prev = node
	list.head = node
}

func (list *lruList) remove(node *lruNode) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		list.head = node.next
	}

	if node.next != nil {
		node.next.prev = node.prev
	} else {
		list.tail = node.prev
	}

	node.prev = nil
	node.next = nil
}

func (list *lruList) removeTail() string {
	if list.tail == nil {
		return ""
	}

	key := list.tail.key
	list.remove(list.tail)
	return key
}

func (list *lruList) clear() {
	list.head = nil
	list.tail = nil
}
