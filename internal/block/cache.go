package block

import (
	"container/list"
)

type blockKey struct {
	path  string
	block BlockID
}

type cacheEntry struct {
	key  blockKey
	data []byte
}

// BlockCache is an LRU cache of disk blocks. It contains the maximum capacity,
// a map of entries for fast access and a recency list (front = most recent).
// It is not safe for concurrent use; FileBlockManager serialises access.
type BlockCache struct {
	capacity int
	items    map[blockKey]*list.Element
	lru      *list.List
}

func NewBlockCache(capacity int) *BlockCache {
	if capacity <= 0 {
		capacity = 1
	}
	return &BlockCache{
		capacity: capacity,
		items:    make(map[blockKey]*list.Element),
		lru:      list.New(),
	}
}

// Get returns the cached block and marks it as most recently used.
func (c *BlockCache) Get(path string, block BlockID) ([]byte, bool) {
	key := blockKey{path, block}

	if el, ok := c.items[key]; ok {
		c.lru.MoveToFront(el)
		return el.Value.(*cacheEntry).data, true
	}

	return nil, false
}

// Put adds or replaces a block, evicting the least recently used block when full.
func (c *BlockCache) Put(path string, block BlockID, data []byte) {
	key := blockKey{path, block}

	if el, ok := c.items[key]; ok {
		el.Value.(*cacheEntry).data = data
		c.lru.MoveToFront(el)
		return
	}

	if c.lru.Len() >= c.capacity {
		back := c.lru.Back()
		entry := back.Value.(*cacheEntry)
		delete(c.items, entry.key)
		c.lru.Remove(back)
	}

	el := c.lru.PushFront(&cacheEntry{
		key:  key,
		data: data,
	})
	c.items[key] = el
}

// RemovePath drops every cached block that belongs to path. It must be called
// whenever a file is deleted or replaced, otherwise a later file created under
// the same name would be served stale blocks.
func (c *BlockCache) RemovePath(path string) {
	for key, el := range c.items {
		if key.path == path {
			c.lru.Remove(el)
			delete(c.items, key)
		}
	}
}

// RemovePathBlock drops one cached block.
func (c *BlockCache) RemovePathBlock(path string, block BlockID) {
	key := blockKey{path, block}
	if el, ok := c.items[key]; ok {
		c.lru.Remove(el)
		delete(c.items, key)
	}
}

// Clear empties the cache.
func (c *BlockCache) Clear() {
	c.items = make(map[blockKey]*list.Element)
	c.lru.Init()
}
