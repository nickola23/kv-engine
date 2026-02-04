package engine

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/internal/scan"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/pkg/types"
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

func (e *KVEngine) Flush() error {
	records := e.memtable.All()
	if len(records) == 0 {
		return nil
	}

	dataWriter, err := sstable.NewWriter("data/sstable-1.data")
	if err != nil {
		return err
	}
	defer dataWriter.Close()

	indexWriter, err := sstable.NewIndexWriter("data/sstable-1.index")
	if err != nil {
		return err
	}
	defer indexWriter.Close()

	for _, rec := range records {
		offset, err := dataWriter.Write(rec)
		if err != nil {
			return err
		}
		if err := indexWriter.Write(rec.Key, offset); err != nil {
			return err
		}
	}

	return nil
}
