package probabilistic

import (
	"fmt"
	"sync"
	"KVengine-NASP/pkg/types"
)

// Manages multiple named Count-Min Sketch instances.
type CMSStore struct {
	mu      sync.RWMutex
	filters map[string]*CountMinSketch
}

// Initializes an empty Count-Min Sketch store.
func NewCMSStore() *CMSStore {
	return &CMSStore{
		filters: make(map[string]*CountMinSketch),
	}
}

// Creates a new Count-Min Sketch instance with provided parameters:
// - epsilon: error bound in parts per million
// - delta: probability bound in parts per million
func (store *CMSStore) Create(name string, parameters map[string]int) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	if _, exists := store.filters[name]; exists {
		return types.New(types.ErrInvalidConfig, "cms.create", fmt.Errorf("cms filter with name '%s' already exists", name))
	}

	epsilonParam, exists := parameters["epsilon"]
	if !exists || epsilonParam <= 0 {
		return types.New(types.ErrInvalidConfig, "cms.create", fmt.Errorf("invalid parameter 'epsilon': %d", epsilonParam))
	}

	deltaParam, exists := parameters["delta"]
	if !exists || deltaParam <= 0 {
		return types.New(types.ErrInvalidConfig, "cms.create", nil)
	}

	epsilon := float64(epsilonParam) / 1_000_000.0
	delta := float64(deltaParam) / 1_000_000.0

	cms, err := NewCountMinSketch(epsilon, delta)
	if err != nil {
		return err
	}

	store.filters[name] = cms
	return nil
}

// Deletes a Count-Min Sketch instance by name.
func (store *CMSStore) Delete(name string) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	if _, exists := store.filters[name]; !exists {
		return types.New(types.ErrKeyNotFound, "cms.delete", fmt.Errorf("cms filter with name '%s' not found", name))
	}
	delete(store.filters, name)
	return nil
}

// Inserts data into the specified Count-Min Sketch.
func (store *CMSStore) Add(name string, data []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	cms, exists := store.filters[name]
	if !exists {
		return types.New(types.ErrKeyNotFound, "cms.add", fmt.Errorf("cms filter with name '%s' not found", name))
	}

	cms.Add(data)
	return nil
}

// Returns the estimated frequency of data from the specified Count-Min Sketch.
func (store *CMSStore) Query(name string, data []byte) (uint64, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()

	cms, exists := store.filters[name]
	if !exists {
		return 0, types.New(types.ErrKeyNotFound, "cms.query", fmt.Errorf("cms filter with name '%s' not found", name))
	}

	return cms.Estimate(data), nil
}

// Checks if a Count-Min Sketch with the given name exists.
func (store *CMSStore) Exists(name string) bool {
	_, ok := store.filters[name]
	return ok
}