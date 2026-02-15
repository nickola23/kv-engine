package scan

import (
	"KVengine-NASP/pkg/types"
	"sort"
	"strings"
	"time"
)

// PrefixScan performs prefix scan on a single record set (basic version)
func PrefixScan(records []types.Record, prefix string) []types.Record {
	var result []types.Record

	for _, record := range records {
		if strings.HasPrefix(record.Key, prefix) {
			result = append(result, record)
		}
	}

	// Sort by key (ascending)
	sort.Slice(result, func(i, j int) bool {
		return result[i].Key < result[j].Key
	})

	return result
}

// PrefixScanWithPagination performs prefix scan with pagination support
func PrefixScanWithPagination(records []types.Record, prefix string, pageNumber, pageSize int) Page {
	// Filter by prefix
	filtered := PrefixScan(records, prefix)

	// Filter tombstones
	filtered = FilterTombstones(filtered)

	// Filter expired records
	currentTime := time.Now().UnixNano()
	filtered = FilterExpired(filtered, currentTime)

	// Create paginated result
	return NewPage(filtered, pageNumber, pageSize)
}

// PrefixScanMultiple performs prefix scan across multiple record sets with pagination
// This is used when scanning across Memtable + multiple SSTables
func PrefixScanMultiple(recordSets [][]types.Record, prefix string, pageNumber, pageSize int) Page {
	// Filter each set by prefix
	var filteredSets [][]types.Record
	for _, set := range recordSets {
		filtered := PrefixScan(set, prefix)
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

// PrefixScanIterator creates an iterator for prefix scan
func PrefixScanIterator(records []types.Record, prefix string) *SliceIterator {
	filtered := PrefixScan(records, prefix)
	filtered = FilterTombstones(filtered)
	currentTime := time.Now().UnixNano()
	filtered = FilterExpired(filtered, currentTime)

	return NewSliceIterator(filtered)
}

// PrefixScanMultipleIterator creates an iterator for prefix scan across multiple sources
func PrefixScanMultipleIterator(recordSets [][]types.Record, prefix string) *SliceIterator {
	var filteredSets [][]types.Record
	for _, set := range recordSets {
		filtered := PrefixScan(set, prefix)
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
