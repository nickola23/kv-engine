// internal/engine/operations_scan.go
package engine

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// PrefixScan returns all records with keys starting with prefix
func (e *KVEngine) PrefixScan(prefix string, pageNumber int, pageSize int) ([]types.Record, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "PrefixScan", fmt.Errorf("engine is closed"))
	}

	var allRecords []types.Record

	// Scan LSM tree
	lsmRecords, err := e.lsmTree.PrefixScan(prefix)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "PrefixScan", fmt.Errorf("LSM prefix scan failed: %w", err))
	}
	for _, r := range lsmRecords {
		if !isSystemKey(r.Key) {
			allRecords = append(allRecords, r)
		}
	}

	// Merge and filter
	mergedRecords := e.mergeRecords(allRecords)
	filteredRecords := e.filterRecords(mergedRecords)

	return e.paginateRecords(filteredRecords, pageNumber, pageSize), nil
}

// RangeScan returns all records with keys in [min, max] range
func (e *KVEngine) RangeScan(min string, max string, pageNumber int, pageSize int) ([]types.Record, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "RangeScan", fmt.Errorf("engine is closed"))
	}

	var allRecords []types.Record

	// Scan LSM tree
	lsmRecords, err := e.lsmTree.RangeScan(min, max)
	if err != nil {
		return nil, types.New(types.ErrSSTable, "RangeScan", fmt.Errorf("LSM range scan failed: %w", err))
	}
	for _, r := range lsmRecords {
		if !isSystemKey(r.Key) {
			allRecords = append(allRecords, r)
		}
	}

	mergedRecords := e.mergeRecords(allRecords)
	filteredRecords := e.filterRecords(mergedRecords)

	return e.paginateRecords(filteredRecords, pageNumber, pageSize), nil
}

// PrefixIterate creates an iterator for prefix scanning
func (e *KVEngine) PrefixIterate(prefix string) (Iterator, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "PrefixIterate", fmt.Errorf("engine is closed"))
	}

	return nil, types.New(types.ErrInternal, "PrefixIterate", fmt.Errorf("not implemented"))
}

// RangeIterate creates an iterator for range scanning
func (e *KVEngine) RangeIterate(min string, max string) (Iterator, error) {
	if e.closed {
		return nil, types.New(types.ErrInternal, "RangeIterate", fmt.Errorf("engine is closed"))
	}

	return nil, types.New(types.ErrInternal, "RangeIterate", fmt.Errorf("not implemented"))
}

// Helper functions

func (e *KVEngine) mergeRecords(records []types.Record) []types.Record {
	recordMap := make(map[string]types.Record)

	for _, record := range records {
		existing, exists := recordMap[record.Key]
		if !exists || record.Timestamp > existing.Timestamp {
			recordMap[record.Key] = record
		}
	}

	result := make([]types.Record, 0, len(recordMap))
	for _, record := range recordMap {
		result = append(result, record)
	}

	return result
}

func (e *KVEngine) filterRecords(records []types.Record) []types.Record {
	now := time.Now().UnixNano()
	result := make([]types.Record, 0, len(records))

	for _, record := range records {
		if record.Tombstone {
			continue
		}

		if record.TTL > 0 && now > record.Timestamp+record.TTL {
			continue
		}

		result = append(result, record)
	}

	return result
}

func (e *KVEngine) paginateRecords(records []types.Record, pageNumber int, pageSize int) []types.Record {
	if pageSize == -1 {
		return records
	}

	if pageSize <= 0 {
		pageSize = e.config.Scan.DefaultPageSize
	}

	start := (pageNumber - 1) * pageSize
	if start < 0 {
		start = 0
	}

	if start >= len(records) {
		return []types.Record{}
	}

	end := start + pageSize
	if end > len(records) {
		end = len(records)
	}

	return records[start:end]
}
