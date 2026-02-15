package scan

import (
	"KVengine-NASP/pkg/types"
	"strings"
)

// SSTableScanner provides efficient scanning using index structures
// This is a helper interface that SSTable readers should implement
type SSTableScanner interface {
	// PrefixScan scans records with keys starting with prefix
	// Uses Summary to check range, Index to find starting position
	PrefixScan(prefix string) ([]types.Record, error)

	// RangeScan scans records with keys in [min, max] range
	// Uses Summary to check range, Index to find boundaries
	RangeScan(min, max string) ([]types.Record, error)

	// GetSummaryMetadata returns min/max key from Summary
	GetSummaryMetadata() (minKey, maxKey string, err error)
}

// OptimizedPrefixScan uses index structures to efficiently scan
// This function should be called by SSTable reader implementations
func OptimizedPrefixScan(
	getSummary func() (minKey, maxKey string, err error),
	findFirstKey func(prefix string) (offset int64, err error),
	readFromOffset func(offset int64) ([]types.Record, error),
	prefix string,
) ([]types.Record, error) {

	// Step 1: Check Summary range
	minKey, maxKey, err := getSummary()
	if err != nil {
		return nil, err
	}

	// Quick range check - if prefix is outside Summary range, skip this SSTable
	if prefix > maxKey {
		// Prefix is after all keys in this SSTable
		return []types.Record{}, nil
	}

	// Check if any key with this prefix could exist
	if !strings.HasPrefix(minKey, prefix) && minKey > prefix {
		// All keys are after the prefix
		return []types.Record{}, nil
	}

	// Step 2: Use Index to find first key with prefix
	offset, err := findFirstKey(prefix)
	if err != nil {
		// Key not found in index
		return []types.Record{}, nil
	}

	// Step 3: Read from Data starting at offset
	records, err := readFromOffset(offset)
	if err != nil {
		return nil, err
	}

	// Step 4: Filter to only include keys with prefix
	var result []types.Record
	for _, rec := range records {
		if strings.HasPrefix(rec.Key, prefix) {
			result = append(result, rec)
		} else if rec.Key > prefix {
			// Keys are sorted, so we can stop once we pass the prefix
			break
		}
	}

	return result, nil
}

// OptimizedRangeScan uses index structures to efficiently scan a range
func OptimizedRangeScan(
	getSummary func() (minKey, maxKey string, err error),
	findKeyRange func(min, max string) (startOffset, endOffset int64, err error),
	readRange func(startOffset, endOffset int64) ([]types.Record, error),
	min, max string,
) ([]types.Record, error) {

	// Step 1: Check Summary range
	summaryMin, summaryMax, err := getSummary()
	if err != nil {
		return nil, err
	}

	// Quick range check - if requested range doesn't overlap with SSTable range, skip
	if max < summaryMin || min > summaryMax {
		// No overlap
		return []types.Record{}, nil
	}

	// Step 2: Use Index to find range boundaries
	startOffset, endOffset, err := findKeyRange(min, max)
	if err != nil {
		return []types.Record{}, nil
	}

	// Step 3: Read the range from Data
	records, err := readRange(startOffset, endOffset)
	if err != nil {
		return nil, err
	}

	// Step 4: Filter to ensure keys are within [min, max]
	var result []types.Record
	for _, rec := range records {
		if rec.Key >= min && rec.Key <= max {
			result = append(result, rec)
		}
	}

	return result, nil
}

// ScanHints provides optimization hints for scanning
type ScanHints struct {
	UseBloomFilter bool // Check bloom filter before scanning
	UseSummary     bool // Check summary range before scanning
	UseIndex       bool // Use index for efficient positioning
	MaxRecords     int  // Stop after reading this many records (0 = no limit)
}

// DefaultScanHints returns default optimization hints
func DefaultScanHints() ScanHints {
	return ScanHints{
		UseBloomFilter: true,
		UseSummary:     true,
		UseIndex:       true,
		MaxRecords:     0, // No limit
	}
}

// ScanStrategy determines the best scanning strategy based on hints
type ScanStrategy struct {
	SkipSSTable   bool  // Skip this SSTable entirely
	UseFullScan   bool  // Do a full table scan
	StartOffset   int64 // Start reading from this offset
	EstimatedSize int   // Estimated number of records to return
}

// DeterminePrefixScanStrategy analyzes the prefix and determines optimal scan strategy
func DeterminePrefixScanStrategy(
	prefix string,
	summaryMin, summaryMax string,
	hints ScanHints,
) ScanStrategy {

	// Check if we should skip this SSTable
	if hints.UseSummary {
		if prefix > summaryMax {
			return ScanStrategy{SkipSSTable: true}
		}

		if !strings.HasPrefix(summaryMin, prefix) && summaryMin > prefix {
			return ScanStrategy{SkipSSTable: true}
		}
	}

	// Use index-based scan
	if hints.UseIndex {
		return ScanStrategy{
			SkipSSTable:   false,
			UseFullScan:   false,
			StartOffset:   -1, // Will be determined by index lookup
			EstimatedSize: 0,  // Unknown until we scan
		}
	}

	// Fallback to full scan
	return ScanStrategy{
		SkipSSTable:   false,
		UseFullScan:   true,
		StartOffset:   0,
		EstimatedSize: 0,
	}
}

// DetermineRangeScanStrategy analyzes the range and determines optimal scan strategy
func DetermineRangeScanStrategy(
	min, max string,
	summaryMin, summaryMax string,
	hints ScanHints,
) ScanStrategy {

	// Check if we should skip this SSTable
	if hints.UseSummary {
		// No overlap between requested range and SSTable range
		if max < summaryMin || min > summaryMax {
			return ScanStrategy{SkipSSTable: true}
		}
	}

	// Use index-based scan
	if hints.UseIndex {
		return ScanStrategy{
			SkipSSTable:   false,
			UseFullScan:   false,
			StartOffset:   -1, // Will be determined by index lookup
			EstimatedSize: 0,
		}
	}

	// Fallback to full scan
	return ScanStrategy{
		SkipSSTable:   false,
		UseFullScan:   true,
		StartOffset:   0,
		EstimatedSize: 0,
	}
}
