package probabilistic

import (
	"KVengine-NASP/pkg/types"
	"fmt"
)

// Types of probabilistic data structures.
const (
	BloomType   = "bloom"
	CMSType     = "cms"
	HLLType     = "hll"
	SimHashType = "simhash"
)

// Central store managing multiple probabilistic data structures.
type ProbabilisticStore struct {
	bloomStore   *BloomStore
	cmsStore     *CMSStore
	hllStore     *HLLStore
	simHashStore *SimHashStore
	types        map[string]string
}

// Initializes a new Probabilistic Store with the given hash seed for HLL and SimHash.
func NewProbabilisticStore(hashSeed uint64) *ProbabilisticStore {
	return &ProbabilisticStore{
		bloomStore:   NewBloomStore(),
		cmsStore:     NewCMSStore(),
		hllStore:     NewHLLStore(hashSeed),
		simHashStore: NewSimHashStore(hashSeed),
		types:        make(map[string]string),
	}
}

// Creates a new probabilistic data structure instance based on type parameter:
// - type: 1 for Bloom Filter, 2 for Count-Min Sketch, 3 for HyperLogLog, 4 for SimHash
func (store *ProbabilisticStore) Create(name string, params map[string]int) error {

	// Return an error if name already exists
	if _, exists := store.types[name]; exists {
		return types.New(types.ErrInvalidConfig, "probabilisticStore.create", fmt.Errorf("data structure with name '%s' already exists", name))
	}

	// Determine type
	t, ok := params["type"]
	if !ok {
		return types.New(types.ErrInternal, "probabilisticStore.create", fmt.Errorf("missing type"))
	}

	// Create based on type
	var typeStr string
	switch t {
	case 1:
		typeStr = BloomType
		err := store.bloomStore.Create(name, params)
		if err != nil {
			return err
		}
	case 2:
		typeStr = CMSType
		err := store.cmsStore.Create(name, params)
		if err != nil {
			return err
		}
	case 3:
		typeStr = HLLType
		err := store.hllStore.Create(name, params)
		if err != nil {
			return err
		}
	case 4:
		typeStr = SimHashType
		err := store.simHashStore.Create(name, params)
		if err != nil {
			return err
		}
	default:
		return types.New(types.ErrInternal, "probabilisticStore.create", fmt.Errorf("unknown type"))
	}

	store.types[name] = typeStr
	return nil
}

// Inserts data into the specified probabilistic data structure.
func (store *ProbabilisticStore) Add(name string, data []byte) error {
	t, ok := store.types[name]
	if !ok {
		return types.New(types.ErrKeyNotFound, "probabilisticStore.add", fmt.Errorf("name not found"))
	}

	switch t {
	case BloomType:
		return store.bloomStore.Add(name, data)
	case CMSType:
		return store.cmsStore.Add(name, data)
	case HLLType:
		return store.hllStore.Add(name, data)
	case SimHashType:
		return store.simHashStore.Add(name, data)
	}
	return types.New(types.ErrInternal, "probabilisticStore.add", fmt.Errorf("unknown type"))
}

// Deletes the specified probabilistic data structure instance.
func (store *ProbabilisticStore) Delete(name string) error {
	t, ok := store.types[name]
	if !ok {
		return types.New(types.ErrKeyNotFound, "probabilisticStore.delete", fmt.Errorf("name not found"))
	}

	var err error
	switch t {
	case BloomType:
		err = store.bloomStore.Delete(name)
	case CMSType:
		err = store.cmsStore.Delete(name)
	case HLLType:
		err = store.hllStore.Delete(name)
	case SimHashType:
		err = store.simHashStore.Delete(name)
	}

	if err == nil {
		delete(store.types, name)
	}
	return err
}

// Queries the specified probabilistic data structure for the given data.
func (store *ProbabilisticStore) Query(name string, data []byte) (uint64, error) {
	t, ok := store.types[name]
	if !ok {
		return 0, types.New(types.ErrKeyNotFound, "probabilisticStore.query", fmt.Errorf("name not found"))
	}

	switch t {
	case BloomType:
		return store.bloomStore.Query(name, data)
	case CMSType:
		return store.cmsStore.Query(name, data)
	case HLLType:
		return store.hllStore.Query(name, data)
	case SimHashType:
		return store.simHashStore.Query(name, data)
	}

	return 0, types.New(types.ErrInternal, "probabilisticStore.query", fmt.Errorf("unknown type"))
}
