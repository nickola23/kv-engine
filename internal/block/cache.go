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

/*	contains maximum capacity, map of cacheEntries for fast access,
	and Least Recently Used list of cacheEntries
*/
type BlockCache struct {
	capacity 	int
	items    	map[blockKey]*list.Element
	lru 		*list.List
}

func NewBlockCache(capacity int) *BlockCache {
	return &BlockCache{
		capacity: capacity,
		items: make(map[blockKey]*list.Element),
		lru: list.New(),
	}
}


// Check if key exists in the map
// Moves cacheEntry to the top of the list which gives it the highest priority and returns data, true if the key exists
// If the key doesn't exist returns nil, false
func (c *BlockCache) Get(path string, block BlockID) ([]byte, bool) {
	key := blockKey{path, block}

	if el, ok := c.items[key]; ok {
		c.lru.MoveToFront(el)
		return el.Value.(*cacheEntry).data, true
	}

	return nil, false
}

// Put adds a block to the cache.
// Checks if the block already exists in the map, if it does, updates its value and moves it to the top of the list.
// If it doesn't exist, checks if the length of the list is greater than capacity.
// If it is, deletes the last (least used) element from both list and the map.
// Finally, adds new cacheEntry to the top of the list and in the map.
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
		key: key,
		data: data,
	})
	c.items[key] = el
}