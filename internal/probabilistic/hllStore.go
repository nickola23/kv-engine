package probabilistic

import (
	"KVengine-NASP/pkg/types"
	"fmt"
)

// Manages multiple named HyperLogLog instances.
type HLLStore struct {
	hllMap map[string]*HyperLogLog 
	hashSeed uint64
}

// Initializes an empty HLLStore with a given hash seed.
func NewHLLStore(hashSeed uint64) *HLLStore {
	return &HLLStore{
		hllMap:   make(map[string]*HyperLogLog),
		hashSeed: hashSeed,
	}
}

// Creates new HyperLogLog with given parameters:
// - p: precision (4 to 16)
func (store *HLLStore) Create(name string, parameters map[string]int) error {
	if _, exists := store.hllMap[name]; exists {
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

	store.hllMap[name] = hll
	return nil
}

// Deletes a HyperLogLog instance by name.
func (store *HLLStore) Delete(name string) error {
	if _, exists := store.hllMap[name]; !exists {
		return types.New(types.ErrKeyNotFound, "hll.delete", fmt.Errorf("hll with name '%s' not found", name))
	}
	delete(store.hllMap, name)
	return nil
}

// Inserts data into specified HyperLogLog instance.
func (store *HLLStore) Add(name string, element []byte) error {
	hll, exists := store.hllMap[name]
	if !exists {
		return types.New(types.ErrKeyNotFound, "hll.add", fmt.Errorf("hll with name '%s' not found", name))
	}
	hll.Add(element)
	return nil
}

// Returns estimated cardinality of the HyperLogLog.
func (store *HLLStore) Query(name string, element []byte) (uint64, error) {
	hll, exists := store.hllMap[name]
	if !exists {
		return 0, types.New(types.ErrKeyNotFound, "hll.query", fmt.Errorf("hll with name '%s' not found", name))
	}
	return hll.Cardinality(), nil
}
