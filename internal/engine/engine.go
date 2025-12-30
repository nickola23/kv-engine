package engine

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/pkg/types"
	"time"
)

type KVEngine struct {
	cfg      config.Config
	memtable map[string]types.Record
}

func (e *KVEngine) Put(key string, value []byte) error {
	e.memtable[key] = types.Record{
		Key:       key,
		Value:     value,
		Tombstone: false,
		Timestamp: time.Now().Unix(),
	}
	return nil
}

func (e *KVEngine) Get(key string) ([]byte, error) {
	rec, ok := e.memtable[key]
	if !ok || rec.Tombstone {
		return nil, types.New(
			types.ErrKeyNotFound,
			"key not found",
			nil,
		)
	}
	return rec.Value, nil
}

func (e *KVEngine) Delete(key string) error {
	e.memtable[key] = types.Record{
		Key:       key,
		Tombstone: true,
		Timestamp: time.Now().Unix(),
	}
	return nil
}

func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	return nil, types.New(types.ErrKeyNotFound, "prefix scan not implemented", nil)
}

func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	return nil, types.New(types.ErrKeyNotFound, "prefix scan not implemented", nil)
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

func (e *KVEngine) DeleteRange(min string, max string) error {
	return types.New(types.ErrKeyNotFound, "prefix scan not implemented", nil)
}
func New(cfg config.Config) Engine {
	return &KVEngine{
		cfg:      cfg,
		memtable: make(map[string]types.Record),
	}
}
