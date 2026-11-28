package lsm

import "KVengine-NASP/internal/sstable"

// Handle describes one SSTable registered in the tree.
//
// File naming: <SSTableDir>/sstable_<level>_<seq>{.sst | .meta,.data,...}
// seq is a tree-wide, monotonically increasing sequence number: a larger seq
// means the table was written later.
type Handle struct {
	level  int
	seq    uint64
	path   string // base path without extension
	minKey string
	maxKey string
	sizeB  int64
	table  *sstable.Table
}

// engine.SSTableHandle interface
func (h *Handle) Level() int     { return h.level }
func (h *Handle) Path() string   { return h.path }
func (h *Handle) MinKey() string { return h.minKey }
func (h *Handle) MaxKey() string { return h.maxKey }

func (h *Handle) Seq() uint64           { return h.seq }
func (h *Handle) SizeBytes() int64      { return h.sizeB }
func (h *Handle) Table() *sstable.Table { return h.table }
func (h *Handle) RecordCount() uint64   { return h.table.RecordCount() }

func (h *Handle) overlaps(min, max string) bool {
	return !(h.maxKey < min || h.minKey > max)
}

func (h *Handle) mayContain(key string) bool {
	return key >= h.minKey && key <= h.maxKey
}
