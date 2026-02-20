package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// SSTableHandle contains metadata about a written SSTable.
type SSTableHandle struct {
	BasePath   string
	MinKey     string
	MaxKey     string
	Timestamp  int64
	SingleFile bool
}

// FlushConfig carries everything needed to write records to a new SSTable.
type FlushConfig struct {
	Records   []types.Record
	Config    config.Config
	BlockMgr  *block.FileBlockManager
	SSTableID int // monotonically increasing ID, used in the file name
	Level     int
}

// Flush writes sorted records to an SSTable (multi-file or single-file layout
// depending on fc.Config.SSTable.SingleFile).
// Records MUST be sorted by key before calling Flush.
func Flush(fc FlushConfig) (*SSTableHandle, error) {
	if len(fc.Records) == 0 {
		return nil, fmt.Errorf("no records to flush")
	}

	timestamp := time.Now().UnixNano()
	basePath := filepath.Join(
		fc.Config.Paths.SSTableDir,
		fmt.Sprintf("sstable_%d_%d_%d", fc.Level, timestamp, fc.SSTableID),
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

// flushMultiFile writes the SSTable as five separate files:
//   <base>.data    — data blocks
//   <base>.index   — index entries (key → data byte offset)
//   <base>.summary — sampled index entries (key → index byte offset) + min/max header
//   <base>.filter  — bloom filter
//   <base>.merkle  — merkle tree of data block hashes
//   <base>.toc.txt — table-of-contents listing all component paths
func flushMultiFile(fc FlushConfig, basePath string) error {
	dataPath    := basePath + ".data"
	indexPath   := basePath + ".index"
	summaryPath := basePath + ".summary"
	filterPath  := basePath + ".filter"
	merklePath  := basePath + ".merkle"

	// --- 1. Open all writers ---
	dataWriter, err := NewDataWriter(dataPath, fc.Config.SSTable.BlockSizeKB, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("data writer: %w", err)
	}

	indexWriter, err := NewIndexWriter(indexPath, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("index writer: %w", err)
	}

	summaryWriter, err := NewSummaryWriter(summaryPath, fc.Config.SSTable.SummaryStep, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("summary writer: %w", err)
	}

	// Bloom filter sized for the actual number of records with ~1% false-positive rate.
	bloom := NewBloomFilterOptimal(len(fc.Records), 0.01)

	// --- 2. Write all records ---
	for _, rec := range fc.Records {
		// Before writing to the index, capture the current index byte offset
		// so the summary can record where this entry will land in the index file.
		indexOffset := indexWriter.CurrentByteOffset()

		// Write record to data; get the data block byte offset.
		dataOffset, err := dataWriter.Write(rec)
		if err != nil {
			return fmt.Errorf("data write for key %q: %w", rec.Key, err)
		}

		// Write (key → dataOffset) to index.
		if err := indexWriter.Write(rec.Key, dataOffset); err != nil {
			return fmt.Errorf("index write for key %q: %w", rec.Key, err)
		}

		// Write sampled (key → indexOffset) to summary.
		if err := summaryWriter.MaybeWrite(rec.Key, indexOffset); err != nil {
			return fmt.Errorf("summary write for key %q: %w", rec.Key, err)
		}

		// Add key to bloom filter.
		bloom.Add(rec.Key)
	}

	// --- 3. Close writers (flushes remaining buffers) ---
	if err := dataWriter.Close(); err != nil {
		return fmt.Errorf("data writer close: %w", err)
	}
	if err := indexWriter.Close(); err != nil {
		return fmt.Errorf("index writer close: %w", err)
	}
	if err := summaryWriter.Close(); err != nil {
		return fmt.Errorf("summary writer close: %w", err)
	}

	// --- 4. Build and persist Merkle tree (over data blocks) ---
	merkle, err := BuildMerkleFromDataViaBlockManager(dataPath, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("merkle build: %w", err)
	}
	if err := merkle.WriteToViaBlockManager(merklePath, fc.BlockMgr); err != nil {
		return fmt.Errorf("merkle write: %w", err)
	}

	// --- 5. Persist bloom filter ---
	if err := bloom.WriteToFileViaBlockManager(filterPath, fc.BlockMgr); err != nil {
		return fmt.Errorf("bloom write: %w", err)
	}

	// --- 6. Write TOC ---
	return writeTOC(basePath, []string{dataPath, indexPath, summaryPath, filterPath, merklePath})
}

// flushSingleFile writes all SSTable components into section files that share
// the same path prefix. Each section is a separately managed file addressed
// independently by the Block Manager.
//
// Section naming: <base>.sst.<section>  (must match lsm/handle.go)
//   e.g. basePath.sst.data, basePath.sst.index, ...
func flushSingleFile(fc FlushConfig, basePath string) error {
	prefix := basePath + ".sst"

	dataSection    := prefix + ".data"
	indexSection   := prefix + ".index"
	summarySection := prefix + ".summary"
	filterSection  := prefix + ".filter"
	merkleSection  := prefix + ".merkle"

	dataWriter, err := NewDataWriter(dataSection, fc.Config.SSTable.BlockSizeKB, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("data writer: %w", err)
	}

	indexWriter, err := NewIndexWriter(indexSection, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("index writer: %w", err)
	}

	summaryWriter, err := NewSummaryWriter(summarySection, fc.Config.SSTable.SummaryStep, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("summary writer: %w", err)
	}

	bloom := NewBloomFilterOptimal(len(fc.Records), 0.01)

	for _, rec := range fc.Records {
		indexOffset := indexWriter.CurrentByteOffset()

		dataOffset, err := dataWriter.Write(rec)
		if err != nil {
			return fmt.Errorf("data write for key %q: %w", rec.Key, err)
		}
		if err := indexWriter.Write(rec.Key, dataOffset); err != nil {
			return fmt.Errorf("index write for key %q: %w", rec.Key, err)
		}
		if err := summaryWriter.MaybeWrite(rec.Key, indexOffset); err != nil {
			return fmt.Errorf("summary write for key %q: %w", rec.Key, err)
		}
		bloom.Add(rec.Key)
	}

	if err := dataWriter.Close(); err != nil {
		return fmt.Errorf("data writer close: %w", err)
	}
	if err := indexWriter.Close(); err != nil {
		return fmt.Errorf("index writer close: %w", err)
	}
	if err := summaryWriter.Close(); err != nil {
		return fmt.Errorf("summary writer close: %w", err)
	}

	merkle, err := BuildMerkleFromDataViaBlockManager(dataSection, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("merkle build: %w", err)
	}
	if err := merkle.WriteToViaBlockManager(merkleSection, fc.BlockMgr); err != nil {
		return fmt.Errorf("merkle write: %w", err)
	}

	if err := bloom.WriteToFileViaBlockManager(filterSection, fc.BlockMgr); err != nil {
		return fmt.Errorf("bloom write: %w", err)
	}

	return writeTOC(basePath, []string{dataSection, indexSection, summarySection, filterSection, merkleSection})
}

// writeTOC writes a plain-text table-of-contents file listing the paths of all
// SSTable component files. This makes it easy to discover all files belonging to
// an SSTable without scanning the directory.
func writeTOC(basePath string, paths []string) error {
	tocPath := basePath + ".toc.txt"
	content := strings.Join(paths, "\n") + "\n"
	return os.WriteFile(tocPath, []byte(content), 0644)
}

// WriteTOC is the public method for writing the TOC from a handle.
func (handle *SSTableHandle) WriteTOC() error {
	var paths []string
	if handle.SingleFile {
		prefix := handle.BasePath + ".sst"
		paths = []string{
			prefix + ".data",
			prefix + ".index",
			prefix + ".summary",
			prefix + ".filter",
			prefix + ".merkle",
		}
	} else {
		paths = []string{
			handle.BasePath + ".data",
			handle.BasePath + ".index",
			handle.BasePath + ".summary",
			handle.BasePath + ".filter",
			handle.BasePath + ".merkle",
		}
	}
	return writeTOC(handle.BasePath, paths)
}