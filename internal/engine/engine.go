package engine

import (
	"strings"
	// "time"

	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/scan"
	"KVengine-NASP/pkg/types"
)

const probPrefix = "__prob__"

type KVEngine struct {
	cfg config.Config

	wal       WAL
	memtable  memtable.MemTable
	lsm       LSMTree
	probStore *probabilistic.ProbabilisticStore
}

func NewEngine(
	wal WAL,
	memtable memtable.MemTable,
	lsm LSMTree,
	hashSeed uint64,
) *KVEngine {

	return &KVEngine{
		wal:       wal,
		memtable:  memtable,
		lsm:       lsm,
		probStore: probabilistic.NewProbabilisticStore(hashSeed),
	}
}

/*
==============================
Key-Value Engine Operations
==============================
*/

func (e *KVEngine) Put(key string, value []byte) error {
	// Don't allow direct PUT on probabilistic structures
	if isProbKey(key) {
		return types.New(types.ErrInvalidConfig, "engine.put", nil)
	}

	record := types.Record{
		Key:   key,
		Value: value,
	}

	if err := e.wal.Append(record); err != nil {
		return err
	}

	// Write to memtable - check for errors
	return nil
	// return e.memtable.Put(key, value, false, 0)
}

func (e *KVEngine) Get(key string) ([]byte, error) {
	// Don't allow direct GET on probabilistic structures
	if isProbKey(key) {
		return nil, types.New(types.ErrInvalidConfig, "engine.get", nil)
	}

	rec, ok := e.memtable.Get(key)
	if ok && !rec.Tombstone {
		return rec.Value, nil
	}

	// Search in LSM tree
	rec, found, err := e.lsm.Search(key)
	if err != nil {
		return nil, err
	}

	if !found || rec.Tombstone {
		return nil, types.New(types.ErrKeyNotFound, "engine.get", nil)
	}

	return rec.Value, nil
}

func (e *KVEngine) Delete(key string) error {
	// Don't allow direct DELETE on probabilistic structures
	if isProbKey(key) {
		return types.New(types.ErrInvalidConfig, "engine.delete", nil)
	}

	record := types.Record{
		Key:       key,
		Tombstone: true,
	}

	if err := e.wal.Append(record); err != nil {
		return err
	}

	// Delete memtable - check for errors
	return nil
	// return e.memtable.Put(key, value, true, 0)
}

func (e *KVEngine) PrefixIterate(prefix string) (Iterator, error) {
	// Don't iterate over probabilistic structures
	if isProbKey(prefix) || strings.HasPrefix(probPrefix, prefix) {
		return nil, types.New(types.ErrInvalidConfig, "engine.prefixIterate", nil)
	}

	records := scan.Prefix(e.memtable.All(), prefix)
	return scan.NewSliceIterator(records), nil
}

func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	// Don't iterate over probabilistic structures
	if isProbKey(min) || isProbKey(max) {
		return nil, types.New(types.ErrInvalidConfig, "engine.rangeIterate", nil)
	}

	records := scan.Range(e.memtable.All(), min, max)
	return scan.NewSliceIterator(records), nil
}

func (e *KVEngine) BatchWrite(entries []types.Record) error {
	for _, entry := range entries {
		// Don't allow batch write on probabilistic structures
		if isProbKey(entry.Key) {
			return types.New(types.ErrInvalidConfig, "engine.batchWrite", nil)
		}

		if err := e.wal.Append(entry); err != nil {
			return err
		}

		// BatchWrite to memtable - check for errors
		return nil
		// if err := e.memtable.Put(entry.Key, entry.Value, entry.Tombstone, 0); err != nil {
		// 	return err
		// }
	}
	return nil
}

func New(cfg config.Config) Engine {
	return &KVEngine{
		cfg:      cfg,
		memtable: memtable.NewHashMapMemTable(),
	}
}

func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	// Don't scan probabilistic structures
	if isProbKey(prefix) || strings.HasPrefix(probPrefix, prefix) {
		return nil, types.New(types.ErrInvalidConfig, "engine.prefixScan", nil)
	}

	records := e.memtable.All()
	filtered := scan.Prefix(records, prefix)

	return paginate(filtered, pageNumber, pageSize), nil
}

func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	// Don't scan probabilistic structures
	if isProbKey(min) || isProbKey(max) {
		return nil, types.New(types.ErrInvalidConfig, "engine.rangeScan", nil)
	}

	records := e.memtable.All()
	filtered := scan.Range(records, min, max)

	return paginate(filtered, pageNumber, pageSize), nil
}

func (e *KVEngine) DeleteRange(min string, max string) error {
	// Don't delete range over probabilistic structures
	if isProbKey(min) || isProbKey(max) {
		return types.New(types.ErrInvalidConfig, "engine.deleteRange", nil)
	}

	records := e.memtable.All()

	for _, record := range records {
		if record.Key >= min && record.Key <= max {
			if err := e.Delete(record.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

func paginate(records []types.Record, pageNumber int, pageSize int) []types.Record {
	start := pageNumber * pageSize
	if start >= len(records) {
		return []types.Record{}
	}
	end := start + pageSize
	if end > len(records) {
		end = len(records)
	}
	return records[start:end]
}

/*
==============================
Probabilistic Data Structures
==============================
*/

// Checks if the key is reserved for probabilistic data structures.
func isProbKey(key string) bool {
	return strings.HasPrefix(key, probPrefix)
}

// Creates a new probabilistic data structure.
// params must include "type": 1=Bloom, 2=CMS, 3=HLL, 4=SimHash
// Plus structure-specific parameters.
func (e *KVEngine) CreateProb(name string, params map[string]int) error {

	key := probPrefix + name

	// Build CREATE operation payload
	payload, err := e.probStore.Create(name, params)
	if err != nil {
		return err
	}

	record := types.Record{
		Key:   key,
		Value: payload,
	}

	// Write to WAL
	if err := e.wal.Append(record); err != nil {
		return err
	}

	// Write to memtable - check for errors
	return nil
	// return e.memtable.Put(key, value, false, 0)
}

// Adds data to the specified probabilistic data structure.
// structureType: 1=Bloom, 2=CMS, 3=HLL, 4=SimHash
func (e *KVEngine) AddProb(name string, structureType uint8, data []byte) error {

	key := probPrefix + name

	// Build ADD operation payload
	payload := e.probStore.Add(probabilistic.StructureType(structureType), data)

	record := types.Record{
		Key:   key,
		Value: payload,
	}

	// Write to WAL
	if err := e.wal.Append(record); err != nil {
		return err
	}

	// Append to memtable (not replace!)
	return nil
	// return e.memtable.Put(key, payload, false, 0)
}

// Deletes the specified probabilistic data structure.
// structureType: 1=Bloom, 2=CMS, 3=HLL, 4=SimHash
func (e *KVEngine) DeleteProb(name string, structureType uint8) error {

	key := probPrefix + name

	// Build DELETE operation payload
	payload := e.probStore.Delete(probabilistic.StructureType(structureType))

	record := types.Record{
		Key:   key,
		Value: payload,
	}

	// Write to WAL
	if err := e.wal.Append(record); err != nil {
		return err
	}

	// Write DELETE operation to memtable - check for errors
	return nil
	// return e.memtable.Put(key, payload, false, 0)
}

// Queries the specified probabilistic data structure with the given data.
// Returns:
// - Bloom: 1 if might contain, 0 if definitely not
// - CMS: estimated frequency count
// - HLL: estimated cardinality
// - SimHash: Hamming distance from stored fingerprint
func (e *KVEngine) QueryProb(name string, data []byte) (uint64, error) {

	key := probPrefix + name

	// Collect all operation records for this structure
	records, err := e.collectProbRecords(key)
	if err != nil {
		return 0, err
	}

	// Reconstruct and query
	return e.probStore.Query(records, data)
}

// Collects all operation records for a probabilistic data structure.
// Returns records sorted from oldest to newest.
func (e *KVEngine) collectProbRecords(key string) ([]types.Record, error) {

	var all []types.Record

	// 1. Collect from LSM tree (older records)

	// Note: GetAll not implemented so code is commented out, but this is the intended logic.
	/*
	lsmRecords, err := e.lsm.GetAll(key)
	if err != nil {
		return nil, err
	}
	all = append(all, lsmRecords...)

	// 2. Collect from memtable (newer records)
	memRecords := e.memtable.GetAll(key)
	all = append(all, memRecords...)

	if len(all) == 0 {
		return nil, types.New(types.ErrKeyNotFound, "engine.collectProb", nil)
	}
	*/

	// Records should already be in correct order:
	// LSM (older) → memtable (newer)
	// This is critical for correct reconstruction!

	return all, nil
}

// Checks if a record is expired based on its TTL.
// Not used for now, but kept for future TTL implementation.
func isExpired(r types.Record) bool {
	// Note: TTL not implemented yet, so this always returns false.
	// if r.TTL == 0 {
	// 	return false
	// }
	// return time.Now().Unix() > r.TTL
	return false
}