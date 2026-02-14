package lsm

import (
	"KVengine-NASP/pkg/types"
	"KVengine-NASP/internal/block"
	"sort"
	"time"
)

// mergeTables reads all records from the given handles via BlockManager,
// merges and de-duplicates them, and returns a sorted slice ready to be
// written as a new SSTable.
//
// Rules (from spec and presentation):
//   - Of two records with the same key, keep the one with the higher Timestamp.
//   - Expired TTL records (now > Timestamp+TTL) are always dropped.
//   - Tombstones are preserved unless isDeepest is true: on the last level
//     there is no older version below, so tombstones can be safely dropped.
func mergeTables(bm *block.FileBlockManager, blockSize int, tables []*Handle, isDeepest bool) ([]types.Record, error) {
	all := make([]types.Record, 0, 256)

	for _, h := range tables {
		recs, err := readAllRecords(bm, h.path+".data", blockSize)
		if err != nil {
			return nil, err
		}
		all = append(all, recs...)
	}

	if len(all) == 0 {
		return nil, nil
	}

	// Sort: primary key asc, secondary timestamp desc (newest first).
	sort.Slice(all, func(i, j int) bool {
		if all[i].Key != all[j].Key {
			return all[i].Key < all[j].Key
		}
		return all[i].Timestamp > all[j].Timestamp
	})

	now := time.Now().UnixNano()
	seen := make(map[string]bool, len(all))
	out := make([]types.Record, 0, len(all))

	for _, rec := range all {
		if seen[rec.Key] {
			continue // already kept the newest version
		}
		seen[rec.Key] = true

		// Drop expired TTL.
		if rec.TTL > 0 && now > rec.Timestamp+rec.TTL {
			continue
		}
		// On the deepest level, tombstones can be garbage-collected.
		if isDeepest && rec.Tombstone {
			continue
		}
		out = append(out, rec)
	}

	return out, nil
}

// keyRange returns the union [min, max] key across a slice of handles.
func keyRange(handles []*Handle) (min, max string) {
	if len(handles) == 0 {
		return "", ""
	}
	min, max = handles[0].minKey, handles[0].maxKey
	for _, h := range handles[1:] {
		if h.minKey < min {
			min = h.minKey
		}
		if h.maxKey > max {
			max = h.maxKey
		}
	}
	return
}

// allIndices returns [0, 1, …, n-1].
func allIndices(n int) []int {
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	return idx
}