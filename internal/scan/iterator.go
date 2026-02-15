package scan

import (
	"KVengine-NASP/pkg/types"
	"fmt"
)

// Iterator interface for scanning records
type Iterator interface {
	Next() (types.Record, error)
	Previous() (types.Record, error)
	HasNext() bool
	HasPrevious() bool
	Value() types.Record
	Stop() error
	Reset() error
}

// SliceIterator implements Iterator for in-memory record slices
type SliceIterator struct {
	records []types.Record
	index   int
	stopped bool
}

// NewSliceIterator creates a new iterator from a record slice
func NewSliceIterator(records []types.Record) *SliceIterator {
	return &SliceIterator{
		records: records,
		index:   -1, // Start before first element
		stopped: false,
	}
}

// Next returns the next record and advances the iterator
func (it *SliceIterator) Next() (types.Record, error) {
	if it.stopped {
		return types.Record{}, fmt.Errorf("iterator is stopped")
	}

	if !it.HasNext() {
		return types.Record{}, fmt.Errorf("no more records")
	}

	it.index++
	return it.records[it.index], nil
}

// Previous returns the previous record and moves the iterator backward
func (it *SliceIterator) Previous() (types.Record, error) {
	if it.stopped {
		return types.Record{}, fmt.Errorf("iterator is stopped")
	}

	if !it.HasPrevious() {
		return types.Record{}, fmt.Errorf("no previous records")
	}

	it.index--
	return it.records[it.index], nil
}

// HasNext returns true if there are more records to iterate
func (it *SliceIterator) HasNext() bool {
	return !it.stopped && it.index < len(it.records)-1
}

// HasPrevious returns true if there are previous records
func (it *SliceIterator) HasPrevious() bool {
	return !it.stopped && it.index > 0
}

// Value returns the current record without advancing the iterator
func (it *SliceIterator) Value() types.Record {
	if it.index < 0 || it.index >= len(it.records) {
		return types.Record{}
	}
	return it.records[it.index]
}

// Stop stops the iterator
func (it *SliceIterator) Stop() error {
	it.stopped = true
	return nil
}

// Reset resets the iterator to the beginning
func (it *SliceIterator) Reset() error {
	it.index = -1
	it.stopped = false
	return nil
}

// Count returns the total number of records in the iterator
func (it *SliceIterator) Count() int {
	return len(it.records)
}

// Position returns the current position (index) of the iterator
func (it *SliceIterator) Position() int {
	return it.index
}

// IsStopped returns true if the iterator has been stopped
func (it *SliceIterator) IsStopped() bool {
	return it.stopped
}

// Seek moves the iterator to a specific index
func (it *SliceIterator) Seek(index int) error {
	if index < -1 || index >= len(it.records) {
		return fmt.Errorf("index out of bounds: %d (valid range: -1 to %d)", index, len(it.records)-1)
	}

	it.index = index
	return nil
}

// ToSlice returns all remaining records from current position to end
func (it *SliceIterator) ToSlice() []types.Record {
	if it.index < 0 {
		return it.records
	}

	if it.index >= len(it.records) {
		return []types.Record{}
	}

	return it.records[it.index:]
}

// All returns all records in the iterator
func (it *SliceIterator) All() []types.Record {
	return it.records
}
