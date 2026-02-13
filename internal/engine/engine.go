package engine

import (
	"sort"
	"strings"
	"time"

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
	e.memtable.Put(key, value)
	return nil
}

func (e *KVEngine) Get(key string) ([]byte, error) {
	rec, ok := e.memtable.Get(key)
	if !ok {
		return nil, types.New(types.ErrKeyNotFound, "key not found", nil)
	}
	return rec.Value, nil
}

func (e *KVEngine) Delete(key string) error {
	_, ok := e.memtable.Get(key)
	if !ok {
		return types.New(types.ErrKeyNotFound, "key not found", nil)
	}

	e.memtable.Delete(key)
	return nil
}

func (e *KVEngine) PrefixIterate(prefix string) (Iterator, error) {
	records := scan.Prefix(e.memtable.All(), prefix)
	return scan.NewSliceIterator(records), nil
}

func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	records := scan.Range(e.memtable.All(), min, max)
	return scan.NewSliceIterator(records), nil
}

func (e *KVEngine) BatchWrite(entries []types.Record) error {
	return types.New(types.ErrKeyNotFound, "prefix scan not implemented", nil)
}

func New(cfg config.Config) Engine {
	return &KVEngine{
		cfg:      cfg,
		memtable: memtable.NewHashMapMemTable(),
	}
}

func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	records := e.memtable.All()
	filtered := scan.Prefix(records, prefix)

	return paginate(filtered, pageNumber, pageSize), nil
}

func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	records := e.memtable.All()
	filtered := scan.Range(records, min, max)

	return paginate(filtered, pageNumber, pageSize), nil
}

func (e *KVEngine) DeleteRange(min string, max string) error {
	records := e.memtable.All()

	for _, record := range records {
		if record.Key >= min && record.Key <= max {
			e.memtable.Delete(record.Key)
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
// ttl: optional time-to-live in seconds (0 = no expiration)
func (e *KVEngine) CreateProb(name string, params map[string]int, ttl int64) error {

	key := probPrefix + name

	payload, err := e.probStore.Create(name, params)
	if err != nil {
		return err
	}

	// Calculate absolute expiration time if TTL is set
	var expiresAt int64
	if ttl > 0 {
		expiresAt = time.Now().Unix() + ttl
	}

	record := types.Record{
		Key:       key,
		Value:     payload,
		Tombstone: false,
		TTL:       expiresAt,
		Timestamp: time.Now().Unix(),
	}

	if err := e.wal.Append(record); err != nil {
		return err
	}

	e.memtable.Put(key, payload)
	return nil
}

// Adds data to the specified probabilistic data structure.
// ttl: optional time-to-live in seconds (0 = no expiration)
func (e *KVEngine) AddProb(name string, structureType uint8, data []byte, ttl int64) error {

	key := probPrefix + name

	payload := e.probStore.Add(probabilistic.StructureType(structureType), data)

	// Calculate absolute expiration time if TTL is set
	var expiresAt int64
	if ttl > 0 {
		expiresAt = time.Now().Unix() + ttl
	}

	record := types.Record{
		Key:       key,
		Value:     payload,
		Tombstone: false,
		TTL:       expiresAt,
		Timestamp: time.Now().Unix(),
	}

	if err := e.wal.Append(record); err != nil {
		return err
	}

	e.memtable.Put(key, payload)
	return nil
}

// Deletes the specified probabilistic data structure.
func (e *KVEngine) DeleteProb(name string, structureType uint8) error {

	key := probPrefix + name

	payload := e.probStore.Delete(probabilistic.StructureType(structureType))

	record := types.Record{
		Key:       key,
		Value:     payload,
		Tombstone: true,
		TTL:       0,
		Timestamp: time.Now().Unix(),
	}

	if err := e.wal.Append(record); err != nil {
		return err
	}

	e.memtable.Put(key, payload)
	return nil
}

// Queries the specified probabilistic data structure with the given data.
func (e *KVEngine) QueryProb(name string, data []byte) (uint64, error) {

	key := probPrefix + name

	records, err := e.collectProbRecords(key)
	if err != nil {
		return 0, err
	}

	// Filter out expired records BEFORE passing to probStore
	validRecords := filterExpiredRecords(records)
	
	if len(validRecords) == 0 {
		return 0, types.New(types.ErrKeyNotFound, "engine.queryProb", nil)
	}

	return e.probStore.Query(validRecords, data)
}

// Collects ALL records for a probabilistic data structure from all storage layers.
// Returns records sorted from oldest to newest (required for merge operator).
func (e *KVEngine) collectProbRecords(key string) ([]types.Record, error) {

	var all []types.Record

	// 1. Get ALL records from memtable (may have multiple versions)
	memRecords := e.memtable.GetAll(key)
	all = append(all, memRecords...)

	// 2. Get ALL records from LSM tree (all levels)
	// IMPORTANT: LSM.SearchAll() must return ALL records with this key,
	// not just the first match!
	lsmRecords, err := e.lsm.SearchAll(key)
	if err != nil {
		return nil, err
	}
	all = append(all, lsmRecords...)

	if len(all) == 0 {
		return nil, types.New(types.ErrKeyNotFound, "engine.collectProb", nil)
	}

	// 3. Sort records by timestamp: oldest → newest
	// This is CRITICAL for merge operator correctness
	sort.Slice(all, func(i, j int) bool {
		return all[i].Timestamp < all[j].Timestamp
	})

	return all, nil
}

// Filters out expired records based on TTL.
// This implements the TTL check BEFORE reconstruction.
func filterExpiredRecords(records []types.Record) []types.Record {
	currentTime := time.Now().Unix()
	validRecords := make([]types.Record, 0, len(records))

	for _, r := range records {
		if !isExpired(r) {
			validRecords = append(validRecords, r)
		}
	}

	return validRecords
}

// Checks if a record is expired based on its TTL.
func isExpired(r types.Record) bool {
	if r.TTL == 0 {
		return false
	}
	return time.Now().Unix() > r.TTL
}