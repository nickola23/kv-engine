package lsm

import (
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/pkg/types"
	"KVengine-NASP/internal/block"
	"sort"
	"time"
)

// mergeTables reads all records from the given handles, merges and de-duplicates
// them, and returns a sorted slice ready to be written as a new SSTable.
//
// Standard records: newest timestamp wins, expired TTL dropped, tombstones
// kept unless isDeepest (on the last level no older version exists below).
//
// Probabilistic records (BloomFilter, CountMinSketch, HyperLogLog, SimHash):
// Instead of carrying all ADD ops forward, we reconstruct the final state and
// emit a single SNAPSHOT record, dropping the individual ops. This is the
// snapshot compaction behaviour required by the spec (section 2.3 note).
func mergeTables(bm *block.FileBlockManager, blockSize int, tables []*Handle, isDeepest bool, ps *probabilistic.ProbabilisticStore) ([]types.Record, error) {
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

	// Sort: primary key asc, secondary timestamp desc (newest first within a key).
	sort.Slice(all, func(i, j int) bool {
		if all[i].Key != all[j].Key {
			return all[i].Key < all[j].Key
		}
		return all[i].Timestamp > all[j].Timestamp
	})

	now := time.Now().UnixNano()
	out := make([]types.Record, 0, len(all))

	// Walk through records grouped by key.
	i := 0
	for i < len(all) {
		key := all[i].Key

		// Collect all records for this key.
		j := i
		for j < len(all) && all[j].Key == key {
			j++
		}
		group := all[i:j] // sorted newest-first within the group
		i = j

		// ── Probabilistic records: snapshot compaction ─────────────────────
		if ps != nil && !group[0].Tombstone && probabilistic.IsProbabilisticValue(group[0].Value) {
			// Sort oldest-first for Reconstruct (it replays ops in order).
			sorted := make([]types.Record, len(group))
			copy(sorted, group)
			sort.Slice(sorted, func(a, b int) bool {
				return sorted[a].Timestamp < sorted[b].Timestamp
			})

			snaps, err := ps.CompactionSnapshot(sorted)
			if err != nil {
				return nil, err
			}
			// snaps is empty if the structure was deleted — drop all records.
			out = append(out, snaps...)
			continue
		}

		// ── Standard records: keep newest version only ─────────────────────
		// group[0] is the newest (sorted desc). Check TTL and tombstone.
		newest := group[0]

		// Drop expired TTL.
		if newest.TTL > 0 && now > newest.Timestamp+newest.TTL {
			continue
		}
		// Drop tombstones on the deepest level.
		if isDeepest && newest.Tombstone {
			continue
		}
		out = append(out, newest)
	}

	// Re-sort output ascending by key (probabilistic snapshots may have
	// disrupted the order if keys interleave with normal records).
	sort.Slice(out, func(i, j int) bool {
		return out[i].Key < out[j].Key
	})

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