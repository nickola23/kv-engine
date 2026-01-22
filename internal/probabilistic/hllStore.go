package probabilistic

import (
	"fmt"
	"sync"
	"KVengine-NASP/pkg/types"
)

// Manages multiple named HyperLogLog instances.
type HLLStore struct {
	mu      sync.RWMutex
	filters map[string]*HyperLogLog 
	hashSeed uint64
}

// Initializes an empty HLLStore with a given hash seed.
func NewHLLStore(hashSeed uint64) *HLLStore {
	return &HLLStore{
		filters:   make(map[string]*HyperLogLog),
		hashSeed: hashSeed,
	}
}

// Creates new HyperLogLog with given parameters:
// - p: precision (4 to 16)
func (store *HLLStore) Create(name string, parameters map[string]int) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	if _, exists := store.filters[name]; exists {
		return types.New(types.ErrInvalidConfig, "hll.create", fmt.Errorf("hll with name '%s' already exists", name))
	}

	precision, ok := parameters["p"]
	if !ok || precision < 4 || precision > 16 {
		return types.New(types.ErrInvalidConfig, "hll.create", fmt.Errorf("invalid parameter 'p': %d", precision))
	}

	hll, err := NewHLL(uint8(precision), store.hashSeed)
	if err != nil {
		return err
	}

	store.filters[name] = hll
	return nil
}

// Deletes a HyperLogLog instance by name.
func (store *HLLStore) Delete(name string) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	if _, exists := store.filters[name]; !exists {
		return types.New(types.ErrKeyNotFound, "hll.delete", fmt.Errorf("hll with name '%s' not found", name))
	}
	delete(store.filters, name)
	return nil
}

// Inserts data into specified HyperLogLog instance.
func (store *HLLStore) Add(name string, data []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	hll, exists := store.filters[name]
	if !exists {
		return types.New(types.ErrKeyNotFound, "hll.add", fmt.Errorf("hll with name '%s' not found", name))
	}
	hll.Add(data)
	return nil
}

// Returns estimated cardinality of the HyperLogLog.
func (store *HLLStore) Query(name string, data []byte) (uint64, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	
	hll, exists := store.filters[name]
	if !exists {
		return 0, types.New(types.ErrKeyNotFound, "hll.query", fmt.Errorf("hll with name '%s' not found", name))
	}
	return hll.Cardinality(), nil
}

// Checks if a HyperLogLog with the given name exists.
func (store *HLLStore) Exists(name string) bool {
	_, ok := store.filters[name]
	return ok
}