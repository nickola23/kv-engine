package cache

import (
	"sync"
)

type lruCache struct {
	maxEntries int
	lru        *lruList
	entries    map[string]*lruEntry
	mu         sync.Mutex
}

type Cache interface {
	Get(key string) ([]byte, bool)
	Put(key string, value []byte)
	Delete(key string)
	Clear()
}

func NewLRUCache(maxEntries int) Cache {
	if maxEntries <= 0 {
		maxEntries = 1000 // Default max entries
	}
	return &lruCache{
		maxEntries: maxEntries,
		lru:        newLRUList(),
		entries:    make(map[string]*lruEntry),
	}
}

func (cache *lruCache) Get(key string) ([]byte, bool) {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	entry, exists := cache.entries[key]
	if !exists {
		return nil, false
	}

	cache.lru.moveToFront(entry.node)
	return entry.value, true
}

func (cache *lruCache) Put(key string, value []byte) {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	if entry, exists := cache.entries[key]; exists {
		entry.value = value
		cache.lru.moveToFront(entry.node)
		return
	}

	if len(cache.entries) >= cache.maxEntries {
		evictedKey := cache.lru.removeTail()
		if evictedKey != "" {
			delete(cache.entries, evictedKey)
		}
	}

	node := cache.lru.pushFront(key)
	cache.entries[key] = &lruEntry{
		key:   key,
		value: value,
		node:  node,
	}
}

func (cache *lruCache) Delete(key string) {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	entry, exists := cache.entries[key]
	if !exists {
		return
	}

	cache.lru.remove(entry.node)
	delete(cache.entries, key)
}

func (cache *lruCache) Clear() {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	cache.entries = make(map[string]*lruEntry)
	cache.lru.clear()
}
