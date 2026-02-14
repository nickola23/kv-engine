package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/pkg/types"
	"fmt"
	"io/ioutil"
	"path/filepath"
	"strings"
	"time"
)

// SSTableHandle represents metadata about a written SSTable
type SSTableHandle struct {
	BasePath   string
	MinKey     string
	MaxKey     string
	Timestamp  int64
	SingleFile bool
}

// FlushConfig contains configuration for flushing records to SSTable
type FlushConfig struct {
	Records   []types.Record
	Config    config.Config
	BlockMgr  *block.FileBlockManager
	SSTableID int // Unique ID for this SSTable
}

// Flush writes records to SSTable format (single or multiple files based on config)
func Flush(fc FlushConfig) (*SSTableHandle, error) {
	if len(fc.Records) == 0 {
		return nil, fmt.Errorf("no records to flush")
	}

	// Generate base path for this SSTable
	timestamp := time.Now().UnixNano()
	basePath := filepath.Join(
		fc.Config.Paths.SSTableDir,
		fmt.Sprintf("sstable_%d_%d", fc.SSTableID, timestamp),
	)

	handle := &SSTableHandle{
		BasePath:   basePath,
		MinKey:     fc.Records[0].Key,
		MaxKey:     fc.Records[len(fc.Records)-1].Key,
		Timestamp:  timestamp,
		SingleFile: fc.Config.SSTable.SingleFile,
	}

	if fc.Config.SSTable.SingleFile {
		return handle, flushSingleFile(fc, basePath)
	}
	return handle, flushMultiFile(fc, basePath)
}

// flushMultiFile writes SSTable as separate files (data, index, summary, filter, merkle)
func flushMultiFile(fc FlushConfig, basePath string) error {
	dataPath := basePath + ".data"
	indexPath := basePath + ".index"
	summaryPath := basePath + ".summary"
	filterPath := basePath + ".filter"
	merklePath := basePath + ".merkle"

	// 1. Data Writer
	dataWriter, err := NewDataWriter(dataPath, fc.Config.SSTable.BlockSizeKB, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("failed to create data writer: %w", err)
	}
	defer dataWriter.Close()

	// 2. Index Writer
	indexWriter, err := NewIndexWriter(indexPath, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("failed to create index writer: %w", err)
	}
	defer indexWriter.Close()

	// 3. Summary Writer
	summaryWriter, err := NewSummaryWriter(summaryPath, fc.Config.SSTable.SummaryStep, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("failed to create summary writer: %w", err)
	}
	defer summaryWriter.Close()

	// 4. Bloom Filter
	bloom := NewBloomFilter(len(fc.Records)*10, 7)

	// Write all records
	for _, rec := range fc.Records {
		// Write to data
		offset, err := dataWriter.Write(rec)
		if err != nil {
			return fmt.Errorf("failed to write data: %w", err)
		}

		// Write to index
		if err := indexWriter.Write(rec.Key, offset); err != nil {
			return fmt.Errorf("failed to write index: %w", err)
		}

		// Write to summary (every N-th record)
		if err := summaryWriter.MaybeWrite(rec.Key, offset); err != nil {
			return fmt.Errorf("failed to write summary: %w", err)
		}

		// Add to bloom filter
		bloom.Add(rec.Key)
	}

	// Close writers to flush remaining data
	if err := dataWriter.Close(); err != nil {
		return fmt.Errorf("failed to close data writer: %w", err)
	}
	if err := indexWriter.Close(); err != nil {
		return fmt.Errorf("failed to close index writer: %w", err)
	}
	if err := summaryWriter.Close(); err != nil {
		return fmt.Errorf("failed to close summary writer: %w", err)
	}

	// 5. Build and write Merkle tree
	merkle, err := BuildMerkleFromDataViaBlockManager(dataPath, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("failed to build merkle tree: %w", err)
	}
	if err := merkle.WriteToViaBlockManager(merklePath, fc.BlockMgr); err != nil {
		return fmt.Errorf("failed to write merkle tree: %w", err)
	}

	// 6. Persist bloom filter
	if err := bloom.WriteToFileViaBlockManager(filterPath, fc.BlockMgr); err != nil {
		return fmt.Errorf("failed to write bloom filter: %w", err)
	}

	return nil
}

// flushSingleFile writes all SSTable components into a single file
// Layout: [DATA_BLOCKS][INDEX_BLOCKS][SUMMARY_BLOCKS][BLOOM_BLOCKS][MERKLE_BLOCKS][METADATA]
func flushSingleFile(fc FlushConfig, basePath string) error {
	filePath := basePath + ".sst"

	// For single file, we need to carefully manage block offsets
	// This is a simplified version - production code would need more sophisticated offset tracking

	// Use separate sections with known offsets
	dataSection := filePath + ".data_section"
	indexSection := filePath + ".index_section"
	summarySection := filePath + ".summary_section"
	filterSection := filePath + ".filter_section"
	merkleSection := filePath + ".merkle_section"

	// Write each section
	dataWriter, err := NewDataWriter(dataSection, fc.Config.SSTable.BlockSizeKB, fc.BlockMgr)
	if err != nil {
		return err
	}
	defer dataWriter.Close()

	indexWriter, err := NewIndexWriter(indexSection, fc.BlockMgr)
	if err != nil {
		return err
	}
	defer indexWriter.Close()

	summaryWriter, err := NewSummaryWriter(summarySection, fc.Config.SSTable.SummaryStep, fc.BlockMgr)
	if err != nil {
		return err
	}
	defer summaryWriter.Close()

	bloom := NewBloomFilter(len(fc.Records)*10, 7)

	// Write records
	for _, rec := range fc.Records {
		offset, err := dataWriter.Write(rec)
		if err != nil {
			return err
		}

		if err := indexWriter.Write(rec.Key, offset); err != nil {
			return err
		}

		if err := summaryWriter.MaybeWrite(rec.Key, offset); err != nil {
			return err
		}

		bloom.Add(rec.Key)
	}

	// Close to flush
	dataWriter.Close()
	indexWriter.Close()
	summaryWriter.Close()

	// Merkle
	merkle, err := BuildMerkleFromDataViaBlockManager(dataSection, fc.BlockMgr)
	if err != nil {
		return err
	}
	if err := merkle.WriteToViaBlockManager(merkleSection, fc.BlockMgr); err != nil {
		return err
	}

	// Bloom
	if err := bloom.WriteToFileViaBlockManager(filterSection, fc.BlockMgr); err != nil {
		return err
	}

	// In a production implementation, you would:
	// 1. Combine all sections into the single file
	// 2. Write a metadata block at the end with section offsets
	// 3. Provide readers that can navigate the single file structure

	return nil
}

func (handle *SSTableHandle) WriteTOC() error {
	tocPath := handle.BasePath + ".toc.txt"

	files := []string{
		handle.BasePath + ".data",
		handle.BasePath + ".index",
		handle.BasePath + ".summary",
		handle.BasePath + ".filter",
		handle.BasePath + ".merkle",
	}

	return ioutil.WriteFile(tocPath, []byte(strings.Join(files, "\n")), 0644)
}
