package scan

import (
	"KVengine-NASP/pkg/types"
)

type SliceIterator struct {
	records []types.Record
	index   int
	stopped bool
}

func NewSliceIterator(records []types.Record) *SliceIterator {
	return &SliceIterator{
		records: records,
		index:   0,
	}
}

func (it *SliceIterator) Next() (types.Record, error) {
	if it.stopped || it.index >= len(it.records) {
		return types.Record{}, nil
	}

	rec := it.records[it.index]
	it.index++
	return rec, nil
}

func (it *SliceIterator) Value() types.Record {
	if it.index < 0 || it.index >= len(it.records) {
		return types.Record{}
	}
	return it.records[it.index]
}

func (it *SliceIterator) Stop() error {
	it.stopped = true
	return nil
}
