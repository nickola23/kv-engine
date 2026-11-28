// internal/engine/operations_scan.go
package engine

import (
	"KVengine-NASP/internal/scan"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// newLiveIterator builds a merge iterator over every layer, newest first:
// active memtable, read-only memtables (newest first), then SSTables by level.
// Memtables are snapshotted, so later writes do not affect the iteration.
func (e *KVEngine) newLiveIterator(start string, bounds scan.Bounds) (*scan.LiveIterator, error) {
	var sources []scan.Source

	active, err := e.activeMemtable.Flush()
	if err != nil {
		return nil, types.New(types.ErrMemtable, "newLiveIterator", err)
	}
	sources = append(sources, scan.NewSliceSource(active, start))
	for i := len(e.immutableMemtables) - 1; i >= 0; i-- {
		recs, err := e.immutableMemtables[i].Flush()
		if err != nil {
			return nil, types.New(types.ErrMemtable, "newLiveIterator", err)
		}
		sources = append(sources, scan.NewSliceSource(recs, start))
	}

	e.tree.AcquireIterator()
	e.openIterators++
	sources = append(sources, e.tree.Sources(start)...)

	release := func() {
		e.tree.ReleaseIterator()
		e.openIterators--
	}
	return scan.NewLiveIterator(scan.NewMergeIterator(sources), bounds, isSystemKey, release), nil
}

func prefixBounds(prefix string) (string, scan.Bounds) {
	return prefix, scan.Bounds{Prefix: prefix}
}

func rangeBounds(min, max string) (string, scan.Bounds) {
	return min, scan.Bounds{Max: max, HasMax: true}
}

// collectPage returns page pageNumber (1-based) of pageSize records.
// pageSize < 0 returns every record.
func (e *KVEngine) collectPage(start string, bounds scan.Bounds, pageNumber, pageSize int) ([]types.Record, error) {
	if pageNumber < 1 {
		pageNumber = 1
	}
	if pageSize == 0 {
		pageSize = e.config.Scan.DefaultPageSize
	}

	it, err := e.newLiveIterator(start, bounds)
	if err != nil {
		return nil, err
	}
	defer it.Close()

	skip := 0
	if pageSize > 0 {
		skip = (pageNumber - 1) * pageSize
	}
	out := []types.Record{}
	for {
		rec, ok, err := it.Next()
		if err != nil {
			return nil, types.New(types.ErrSSTable, "scan", err)
		}
		if !ok {
			return out, nil
		}
		if skip > 0 {
			skip--
			continue
		}
		out = append(out, rec)
		if pageSize > 0 && len(out) >= pageSize {
			return out, nil
		}
	}
}

// PrefixScan returns page pageNumber (1-based) of the live records whose key
// starts with prefix, sorted ascending by key.
func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("PrefixScan"); err != nil {
		return nil, err
	}
	if err := e.allow("PrefixScan"); err != nil {
		return nil, err
	}
	start, bounds := prefixBounds(prefix)
	return e.collectPage(start, bounds, pageNumber, pageSize)
}

// RangeScan returns page pageNumber (1-based) of the live records with keys in
// [min, max], sorted ascending by key.
func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("RangeScan"); err != nil {
		return nil, err
	}
	if min > max {
		return nil, types.New(types.ErrInvalidArg, "RangeScan", fmt.Errorf("min %q is greater than max %q", min, max))
	}
	if err := e.allow("RangeScan"); err != nil {
		return nil, err
	}
	start, bounds := rangeBounds(min, max)
	return e.collectPage(start, bounds, pageNumber, pageSize)
}

// engineIterator implements Iterator on top of a merge iterator.
type engineIterator struct {
	e       *KVEngine
	it      *scan.LiveIterator
	stopped bool
}

// Next returns the next record. When the iteration is over it returns an
// EngineError with code ITERATOR_DONE.
func (i *engineIterator) Next() (types.Record, error) {
	i.e.mu.Lock()
	defer i.e.mu.Unlock()

	if i.stopped {
		return types.Record{}, types.New(types.ErrIteratorDone, "Iterator.Next", fmt.Errorf("iterator is stopped"))
	}
	rec, ok, err := i.it.Next()
	if err != nil {
		i.stopped = true
		return types.Record{}, types.New(types.ErrSSTable, "Iterator.Next", err)
	}
	if !ok {
		i.stopped = true
		return types.Record{}, types.New(types.ErrIteratorDone, "Iterator.Next", fmt.Errorf("no more records"))
	}
	return rec, nil
}

// Stop ends the iteration and releases its resources.
func (i *engineIterator) Stop() error {
	i.e.mu.Lock()
	defer i.e.mu.Unlock()
	i.stopped = true
	i.it.Close()
	return nil
}

// PrefixIterate returns an iterator over the live records whose key starts with prefix.
func (e *KVEngine) PrefixIterate(prefix string) (Iterator, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("PrefixIterate"); err != nil {
		return nil, err
	}
	if err := e.allow("PrefixIterate"); err != nil {
		return nil, err
	}
	start, bounds := prefixBounds(prefix)
	it, err := e.newLiveIterator(start, bounds)
	if err != nil {
		return nil, err
	}
	return &engineIterator{e: e, it: it}, nil
}

// RangeIterate returns an iterator over the live records with keys in [min, max].
func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("RangeIterate"); err != nil {
		return nil, err
	}
	if min > max {
		return nil, types.New(types.ErrInvalidArg, "RangeIterate", fmt.Errorf("min %q is greater than max %q", min, max))
	}
	if err := e.allow("RangeIterate"); err != nil {
		return nil, err
	}
	start, bounds := rangeBounds(min, max)
	it, err := e.newLiveIterator(start, bounds)
	if err != nil {
		return nil, err
	}
	return &engineIterator{e: e, it: it}, nil
}

// allBounds matches every key.
var allBounds = scan.Bounds{}
