package scan

import (
	"KVengine-NASP/pkg/types"
	"container/heap"
	"strings"
	"time"
)

// Source yields records in strictly ascending key order (at most one record
// per key). Tombstones are yielded like any other record.
type Source interface {
	Next() (types.Record, bool, error)
	Close()
}

// SliceSource is a Source over an already sorted slice (e.g. a memtable snapshot).
type SliceSource struct {
	records []types.Record
	pos     int
}

// NewSliceSource returns a source over records with key >= start.
func NewSliceSource(sorted []types.Record, start string) *SliceSource {
	s := &SliceSource{records: sorted}
	for s.pos < len(sorted) && sorted[s.pos].Key < start {
		s.pos++
	}
	return s
}

func (s *SliceSource) Next() (types.Record, bool, error) {
	if s.pos >= len(s.records) {
		return types.Record{}, false, nil
	}
	rec := s.records[s.pos]
	s.pos++
	return rec, true, nil
}

func (s *SliceSource) Close() { s.pos = len(s.records) }

type heapItem struct {
	rec      types.Record
	priority int // index of the source; lower = newer data
}

type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].rec.Key != h[j].rec.Key {
		return h[i].rec.Key < h[j].rec.Key
	}
	return h[i].priority < h[j].priority
}
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x interface{}) { *h = append(*h, x.(heapItem)) }
func (h *mergeHeap) Pop() interface{} {
	old := *h
	item := old[len(old)-1]
	*h = old[:len(old)-1]
	return item
}

// MergeIterator merges several sources into one ascending stream with exactly
// one record per key. Sources are given newest first: when several sources
// contain the same key, the record from the source with the lowest index wins.
type MergeIterator struct {
	sources []Source
	h       mergeHeap
	inited  bool
	err     error
	closed  bool
}

func NewMergeIterator(sources []Source) *MergeIterator {
	return &MergeIterator{sources: sources}
}

func (m *MergeIterator) advance(idx int) error {
	rec, ok, err := m.sources[idx].Next()
	if err != nil {
		return err
	}
	if ok {
		heap.Push(&m.h, heapItem{rec: rec, priority: idx})
	}
	return nil
}

// Next returns the newest version of the next key (tombstones included).
func (m *MergeIterator) Next() (types.Record, bool, error) {
	if m.closed || m.err != nil {
		return types.Record{}, false, m.err
	}
	if !m.inited {
		m.inited = true
		for i := range m.sources {
			if err := m.advance(i); err != nil {
				m.err = err
				return types.Record{}, false, err
			}
		}
	}
	if m.h.Len() == 0 {
		return types.Record{}, false, nil
	}

	top := heap.Pop(&m.h).(heapItem)
	if err := m.advance(top.priority); err != nil {
		m.err = err
		return types.Record{}, false, err
	}
	// Drop older versions of the same key from the other sources.
	for m.h.Len() > 0 && m.h[0].rec.Key == top.rec.Key {
		dup := heap.Pop(&m.h).(heapItem)
		if err := m.advance(dup.priority); err != nil {
			m.err = err
			return types.Record{}, false, err
		}
	}
	return top.rec, true, nil
}

func (m *MergeIterator) Close() {
	if m.closed {
		return
	}
	m.closed = true
	for _, s := range m.sources {
		s.Close()
	}
}

// IsExpired reports whether a record's TTL has elapsed at time now (unix ns).
func IsExpired(rec types.Record, now int64) bool {
	return rec.TTL > 0 && now >= rec.Timestamp+rec.TTL
}

// Bounds limits a live iterator to a key range or prefix.
type Bounds struct {
	Prefix string // if non-empty, only keys with this prefix
	Max    string // if HasMax, only keys <= Max
	HasMax bool
}

// LiveIterator filters a merged stream: it hides tombstones, expired records
// and keys rejected by skip, and stops once the bounds are exceeded.
type LiveIterator struct {
	inner   *MergeIterator
	bounds  Bounds
	skip    func(key string) bool
	done    bool
	onClose func()
}

func NewLiveIterator(inner *MergeIterator, bounds Bounds, skip func(string) bool, onClose func()) *LiveIterator {
	return &LiveIterator{inner: inner, bounds: bounds, skip: skip, onClose: onClose}
}

// Next returns the next live record; ok=false when the iteration is over.
func (it *LiveIterator) Next() (types.Record, bool, error) {
	for !it.done {
		rec, ok, err := it.inner.Next()
		if err != nil {
			it.Close()
			return types.Record{}, false, err
		}
		if !ok {
			it.Close()
			break
		}
		if it.bounds.Prefix != "" && !strings.HasPrefix(rec.Key, it.bounds.Prefix) {
			if rec.Key > it.bounds.Prefix {
				it.Close()
				break
			}
			continue
		}
		if it.bounds.HasMax && rec.Key > it.bounds.Max {
			it.Close()
			break
		}
		if rec.Tombstone || IsExpired(rec, time.Now().UnixNano()) {
			continue
		}
		if it.skip != nil && it.skip(rec.Key) {
			continue
		}
		return rec, true, nil
	}
	return types.Record{}, false, nil
}

// Close stops the iteration and releases resources. Safe to call repeatedly.
func (it *LiveIterator) Close() {
	if it.done {
		return
	}
	it.done = true
	it.inner.Close()
	if it.onClose != nil {
		it.onClose()
	}
}
