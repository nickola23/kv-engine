package engine

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/pkg/types"
	"sort"
	"strings"
)

type KVEngine struct {
	cfg      config.Config
	memtable memtable.MemTable
}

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
	return nil, types.New(types.ErrKeyNotFound, "prefix scan not implemented", nil)
}

func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	return nil, types.New(types.ErrKeyNotFound, "prefix scan not implemented", nil)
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
	if pageNumber < 1 || pageSize <= 0 {
		return []types.Record{}, nil
	}

	var results []types.Record

	for _, rec := range e.memtable.All() {
		if strings.HasPrefix(rec.Key, prefix) {
			results = append(results, rec)
		}
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})

	start := (pageNumber - 1) * pageSize
	if start >= len(results) {
		return []types.Record{}, nil
	}

	end := start + pageSize
	if end > len(results) {
		end = len(results)
	}

	return results[start:end], nil
}

func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	if pageNumber < 1 || pageSize <= 0 {
		return []types.Record{}, nil
	}

	var results []types.Record

	for _, rec := range e.memtable.All() {
		if rec.Key >= min && rec.Key <= max {
			results = append(results, rec)
		}
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})

	start := (pageNumber - 1) * pageSize
	if start >= len(results) {
		return []types.Record{}, nil
	}

	end := start + pageSize
	if end > len(results) {
		end = len(results)
	}

	return results[start:end], nil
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
