package scan

import (
	"KVengine-NASP/pkg/types"
	"sort"
)

// MergeRecords merges records from multiple sources (Memtable, SSTables)
// Latest timestamp wins for duplicate keys
// Filters out tombstoned records
func MergeRecords(recordSets ...[]types.Record) []types.Record {
	if len(recordSets) == 0 {
		return []types.Record{}
	}

	// Combine all records
	var allRecords []types.Record
	for _, set := range recordSets {
		allRecords = append(allRecords, set...)
	}

	// Sort by key first, then by timestamp (descending) for same key
	sort.Slice(allRecords, func(i, j int) bool {
		if allRecords[i].Key == allRecords[j].Key {
			// For same key, newer timestamp comes first
			return allRecords[i].Timestamp > allRecords[j].Timestamp
		}
		return allRecords[i].Key < allRecords[j].Key
	})

	// Deduplicate - keep only the record with the highest timestamp per key
	// Filter out tombstoned records
	var result []types.Record
	var lastKey string

	for _, record := range allRecords {
		if record.Key != lastKey {
			// New key - check if it's not tombstoned
			if !record.Tombstone {
				result = append(result, record)
			}
			lastKey = record.Key
		}
		// Skip duplicate keys (older timestamps)
	}

	return result
}

// MergeAndSort merges records and ensures they are sorted by key
func MergeAndSort(recordSets ...[]types.Record) []types.Record {
	merged := MergeRecords(recordSets...)

	// Sort by key (ascending)
	sort.Slice(merged, func(i, j int) bool {
		return merged[i].Key < merged[j].Key
	})

	return merged
}

// FilterTombstones removes tombstoned records from a record set
func FilterTombstones(records []types.Record) []types.Record {
	var result []types.Record

	for _, record := range records {
		if !record.Tombstone {
			result = append(result, record)
		}
	}

	return result
}

// FilterExpired removes expired records (TTL check)
func FilterExpired(records []types.Record, currentTime int64) []types.Record {
	var result []types.Record

	for _, record := range records {
		if record.TTL == 0 {
			// No TTL set - record never expires
			result = append(result, record)
		} else {
			// Check if record has expired
			expirationTime := record.Timestamp + record.TTL
			if currentTime < expirationTime {
				result = append(result, record)
			}
		}
	}

	return result
}

// DeduplicateByKey keeps only the latest version of each key
func DeduplicateByKey(records []types.Record) []types.Record {
	if len(records) == 0 {
		return records
	}

	// Sort by key, then by timestamp (descending)
	sort.Slice(records, func(i, j int) bool {
		if records[i].Key == records[j].Key {
			return records[i].Timestamp > records[j].Timestamp
		}
		return records[i].Key < records[j].Key
	})

	// Keep only first occurrence of each key (latest timestamp)
	var result []types.Record
	lastKey := ""

	for _, record := range records {
		if record.Key != lastKey {
			result = append(result, record)
			lastKey = record.Key
		}
	}

	return result
}
