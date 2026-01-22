package probabilistic

import (
	"fmt"
	"sync"
	"KVengine-NASP/pkg/types"
)

// Manages multiple named Bloom Filter instances.
type BloomStore struct {
	mu      sync.RWMutex
	filters map[string]*BloomFilter
}

// Initializes an empty Bloom Store.
func NewBloomStore() *BloomStore {
	return &BloomStore{
		filters: make(map[string]*BloomFilter),
	}
}

// Creates a new Bloom Filter instance with provided parameters:
// - expected: expected number of elements
// - false_positive: false positive probability in parts per million
func (store *BloomStore) Create(name string, parameters map[string]int) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	
	if _, exists := store.filters[name]; exists {
		return types.New(types.ErrInvalidConfig, "bloom.create", fmt.Errorf("bloom filter with name '%s' already exists", name))
	}
	
	expectedElements, exists := parameters["expected"]
	if !exists || expectedElements <= 0 {
		return types.New(types.ErrInvalidConfig, "bloom.create", fmt.Errorf("invalid parameter 'expected': %d", expectedElements))
	}

	falsePositivePPM, exists := parameters["false_positive"]
	if !exists || falsePositivePPM <= 0 {
		return types.New(types.ErrInvalidConfig, "bloom.create", fmt.Errorf("invalid parameter 'false_positive': %d", falsePositivePPM))
	}

	// Convert PPM to probability value
	falsePositiveRate := float64(falsePositivePPM) / 1_000_000.0

	bloomFilter, err := NewBloomFilter(uint64(expectedElements), falsePositiveRate)
	if err != nil {
		return err
	}

	store.filters[name] = bloomFilter
	return nil
}

// Deletes a Bloom Filter instance by name.
func (store *BloomStore) Delete(name string) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	
	if _, exists := store.filters[name]; !exists {
		return types.New(types.ErrKeyNotFound, "bloom.delete", fmt.Errorf("bloom filter with name '%s' not found", name))
	}
	delete(store.filters, name)
	return nil
}

// Inserts data into the specified Bloom Filter instance.
func (store *BloomStore) Add(name string, data []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	bloomFilter, exists := store.filters[name]
	if !exists {
		return types.New(types.ErrKeyNotFound, "bloom.add", fmt.Errorf("bloom filter with name '%s' not found", name))
	}

	bloomFilter.Add(data)
	return nil
}

// Checks if data might exist in the specified Bloom Filter.
// Returns 1 if it might exist, 0 if it definitely does not.
func (store *BloomStore) Query(name string, data []byte) (uint64, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	
	bloomFilter, exists := store.filters[name]
	if !exists {
		return 0, types.New(types.ErrKeyNotFound, "bloom.query", fmt.Errorf("bloom filter with name '%s' not found", name))
	}

	if bloomFilter.MightContain(data) {
		return 1, nil
	}

	return 0, nil
}

// Checks if a Bloom Filter with the given name exists.
func (store *BloomStore) Exists(name string) bool {
	_, ok := store.filters[name]
	return ok
}