package scan

import (
	"KVengine-NASP/pkg/types"
	"sort"
	"time"
)

// RangeScan performs range scan on a single record set (basic version)
func RangeScan(records []types.Record, min, max string) []types.Record {
	var result []types.Record

	for _, record := range records {
		if record.Key >= min && record.Key <= max {
			result = append(result, record)
		}
	}

	// Sort by key (ascending)
	sort.Slice(result, func(i, j int) bool {
		return result[i].Key < result[j].Key
	})

	return result
}

// RangeScanWithPagination performs range scan with pagination support
func RangeScanWithPagination(records []types.Record, min, max string, pageNumber, pageSize int) Page {
	// Filter by range
	filtered := RangeScan(records, min, max)

	// Filter tombstones
	filtered = FilterTombstones(filtered)

	// Filter expired records
	currentTime := time.Now().UnixNano()
	filtered = FilterExpired(filtered, currentTime)

	// Create paginated result
	return NewPage(filtered, pageNumber, pageSize)
}

// RangeScanMultiple performs range scan across multiple record sets with pagination
// This is used when scanning across Memtable + multiple SSTables
func RangeScanMultiple(recordSets [][]types.Record, min, max string, pageNumber, pageSize int) Page {
	// Filter each set by range
	var filteredSets [][]types.Record
	for _, set := range recordSets {
		filtered := RangeScan(set, min, max)
		if len(filtered) > 0 {
			filteredSets = append(filteredSets, filtered)
		}
	}

	// Merge all sets (deduplication by timestamp)
	merged := MergeAndSort(filteredSets...)

	// Filter tombstones and expired
	merged = FilterTombstones(merged)
	currentTime := time.Now().UnixNano()
	merged = FilterExpired(merged, currentTime)

	// Create paginated result
	return NewPage(merged, pageNumber, pageSize)
}

// RangeScanIterator creates an iterator for range scan
func RangeScanIterator(records []types.Record, min, max string) *SliceIterator {
	filtered := RangeScan(records, min, max)
	filtered = FilterTombstones(filtered)
	currentTime := time.Now().UnixNano()
	filtered = FilterExpired(filtered, currentTime)

	return NewSliceIterator(filtered)
}

// RangeScanMultipleIterator creates an iterator for range scan across multiple sources
func RangeScanMultipleIterator(recordSets [][]types.Record, min, max string) *SliceIterator {
	var filteredSets [][]types.Record
	for _, set := range recordSets {
		filtered := RangeScan(set, min, max)
		if len(filtered) > 0 {
			filteredSets = append(filteredSets, filtered)
		}
	}

	merged := MergeAndSort(filteredSets...)
	merged = FilterTombstones(merged)
	currentTime := time.Now().UnixNano()
	merged = FilterExpired(merged, currentTime)

	return NewSliceIterator(merged)
}
