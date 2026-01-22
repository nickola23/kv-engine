package probabilistic

import (
	"fmt"
	"sync"
	"KVengine-NASP/pkg/types"
)

// Manages multiple named SimHash instances.
type SimHashStore struct {
	mu      sync.RWMutex
	filters map[string]*SimHash
	seed    uint64
}

// Initializes an empty SimHash Store with fixed hashSeed.
func NewSimHashStore(hashSeed uint64) *SimHashStore {
	return &SimHashStore{
		filters: make(map[string]*SimHash),
		seed:    hashSeed,
	}
}

// Creates a new SimHash instance with provided parameters:
// - bits: number of bits for the SimHash (default 64)
func (store *SimHashStore) Create(name string, parameters map[string]int) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	if _, exists := store.filters[name]; exists {
		return types.New(types.ErrInvalidConfig, "simhash.create", fmt.Errorf("simhash with name '%s' already exists", name))
	}

	numBits := parameters["bits"]
	if numBits <= 0 || numBits > 64 {
		numBits = 64
	}

	store.filters[name] = NewSimHash(numBits)
	return nil
}

// Deletes SimHash instance by name.
func (store *SimHashStore) Delete(name string) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	if _, exists := store.filters[name]; !exists {
		return types.New(types.ErrKeyNotFound, "simhash.delete", fmt.Errorf("simhash with name '%s' not found", name))
	}

	delete(store.filters, name)
	return nil
}

// Inserts data into the specified SimHash instance.
func (store *SimHashStore) Add(name string, data []byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()

	simHash, exists := store.filters[name]
	if !exists {
		return types.New(types.ErrKeyNotFound, "simhash.add", fmt.Errorf("simhash with name '%s' not found", name))
	}

	simHash.Add(data, 1, store.seed)
	return nil
}

// Returns the Hamming distance relative to the stored fingerprint.
func (store *SimHashStore) Query(name string, data []byte) (uint64, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()

	simHash, exists := store.filters[name]
	if !exists {
		return 0, types.New(types.ErrKeyNotFound, "simhash.query", fmt.Errorf("simhash with name '%s' not found", name))
	}

	queryHash := NewSimHash(simHash.bits)
	queryHash.Add(data, 1, store.seed)

	return HammingDistance(simHash.Fingerprint(), queryHash.Fingerprint()), nil
}

// Checks if a SimHash with the given name exists.
func (store *SimHashStore) Exists(name string) bool {
	_, ok := store.filters[name]
	return ok
}