package lsm

// writer.go: writes a complete SSTable to disk.
//
// Strategy:
//   Use the sstable package writers (DataWriter, IndexWriter, SummaryWriter)
//   via the BlockManager for all disk I/O — no direct os.File access is used
//   for data, index, summary, filter, or merkle files.
//
// Critical offset threading (matches sstable.writer.go):
//   For each record written:
//     1. Capture indexWriter.CurrentByteOffset()  → this is the index byte offset
//        that the summary needs to store for this entry.
//     2. dataWriter.Write(rec)                    → returns data byte offset.
//     3. indexWriter.Write(key, dataOffset)       → records (key → data byte offset).
//     4. summaryWriter.MaybeWrite(key, indexOffset) → records (key → index byte offset).
//
// File deletion (removeSSTable) uses os.Remove — the BlockManager interface
// has no delete operation.

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
)

// writeSSTable writes a sorted, de-duplicated slice of records as a new SSTable
// at pathPrefix. Respects the SingleFile config setting so that compaction-produced
// SSTables use the same format (and suffixes) as flush-produced ones.
func writeSSTable(bm *block.FileBlockManager, records []types.Record, level int, pathPrefix string, cfg config.Config) (*Handle, error) {
	if len(records) == 0 {
		return nil, types.New(types.ErrInternal, "lsm.writeSSTable",
			fmt.Errorf("cannot write empty SSTable"))
	}

	singleFile := cfg.SSTable.SingleFile
	minKey := records[0].Key
	maxKey := records[len(records)-1].Key

	if singleFile {
		if err := flushSingleFileAt(bm, records, cfg, pathPrefix); err != nil {
			return nil, types.New(types.ErrIO, "lsm.writeSSTable",
				fmt.Errorf("write single-file SSTable: %w", err))
		}
	} else {
		if err := flushMultiFileAt(bm, records, cfg, pathPrefix); err != nil {
			return nil, types.New(types.ErrIO, "lsm.writeSSTable",
				fmt.Errorf("write multi-file SSTable: %w", err))
		}
	}

	// Compute size from the data file for the handle metadata.
	tmp := newHandle(level, pathPrefix, minKey, maxKey, 0, singleFile)
	var sizeB int64
	if info, err := os.Stat(tmp.DataPath()); err == nil {
		sizeB = info.Size()
	}

	return newHandle(level, pathPrefix, minKey, maxKey, sizeB, singleFile), nil
}

// flushMultiFileAt writes an SSTable as separate component files rooted at basePath:
//   basePath.data    — data blocks
//   basePath.index   — index entries (key → data byte offset)
//   basePath.summary — sampled index entries (key → index byte offset) + min/max header
//   basePath.filter  — bloom filter
//   basePath.merkle  — merkle tree of data block hashes
func flushMultiFileAt(bm *block.FileBlockManager, records []types.Record, cfg config.Config, basePath string) error {
	blockSizeKB := cfg.SSTable.BlockSizeKB
	summaryStep := cfg.SSTable.SummaryStep

	dataWriter, err := sstable.NewDataWriter(basePath+".data", blockSizeKB, bm)
	if err != nil {
		return fmt.Errorf("create data writer: %w", err)
	}
	indexWriter, err := sstable.NewIndexWriter(basePath+".index", bm)
	if err != nil {
		dataWriter.Close()
		return fmt.Errorf("create index writer: %w", err)
	}
	summaryWriter, err := sstable.NewSummaryWriter(basePath+".summary", summaryStep, bm)
	if err != nil {
		dataWriter.Close()
		indexWriter.Close()
		return fmt.Errorf("create summary writer: %w", err)
	}

	// Size bloom filter optimally for ~1% false-positive rate.
	bloom := sstable.NewBloomFilterOptimal(len(records), 0.01)

	for _, rec := range records {
		// Capture index byte offset BEFORE writing the index entry.
		// This is the position in the index file where this entry will be stored,
		// which is what the summary needs to record.
		indexOffset := indexWriter.CurrentByteOffset()

		dataOffset, err := dataWriter.Write(rec)
		if err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write data record %q: %w", rec.Key, err)
		}
		if err := indexWriter.Write(rec.Key, dataOffset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write index entry %q: %w", rec.Key, err)
		}
		// Summary receives the INDEX byte offset (not the data offset).
		if err := summaryWriter.MaybeWrite(rec.Key, indexOffset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write summary entry %q: %w", rec.Key, err)
		}
		bloom.Add(rec.Key)
	}

	if err := dataWriter.Close(); err != nil {
		indexWriter.Close(); summaryWriter.Close()
		return fmt.Errorf("close data writer: %w", err)
	}
	if err := indexWriter.Close(); err != nil {
		summaryWriter.Close()
		return fmt.Errorf("close index writer: %w", err)
	}
	if err := summaryWriter.Close(); err != nil {
		return fmt.Errorf("close summary writer: %w", err)
	}

	// Bloom filter — written via BlockManager (direct file I/O is forbidden).
	if err := bloom.WriteToFileViaBlockManager(basePath+".filter", bm); err != nil {
		return fmt.Errorf("write bloom filter: %w", err)
	}

	// Merkle tree — built from data blocks via BlockManager, then persisted the same way.
	merkle, err := sstable.BuildMerkleFromDataViaBlockManager(basePath+".data", bm)
	if err != nil {
		return fmt.Errorf("build merkle tree: %w", err)
	}
	if err := merkle.WriteToViaBlockManager(basePath+".merkle", bm); err != nil {
		return fmt.Errorf("write merkle tree: %w", err)
	}
	return nil
}

// flushSingleFileAt writes an SSTable in single-file mode. Each logical section
// is a separate file named basePath.sst.<section>, matching handle.go:
//   basePath.sst.data
//   basePath.sst.index
//   basePath.sst.summary
//   basePath.sst.filter
//   basePath.sst.merkle
func flushSingleFileAt(bm *block.FileBlockManager, records []types.Record, cfg config.Config, basePath string) error {
	blockSizeKB := cfg.SSTable.BlockSizeKB
	summaryStep := cfg.SSTable.SummaryStep
	sst := basePath + ".sst"

	dataWriter, err := sstable.NewDataWriter(sst+".data", blockSizeKB, bm)
	if err != nil {
		return fmt.Errorf("create data writer: %w", err)
	}
	indexWriter, err := sstable.NewIndexWriter(sst+".index", bm)
	if err != nil {
		dataWriter.Close()
		return fmt.Errorf("create index writer: %w", err)
	}
	summaryWriter, err := sstable.NewSummaryWriter(sst+".summary", summaryStep, bm)
	if err != nil {
		dataWriter.Close()
		indexWriter.Close()
		return fmt.Errorf("create summary writer: %w", err)
	}

	bloom := sstable.NewBloomFilterOptimal(len(records), 0.01)

	for _, rec := range records {
		// Capture index byte offset BEFORE writing the index entry.
		indexOffset := indexWriter.CurrentByteOffset()

		dataOffset, err := dataWriter.Write(rec)
		if err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write data record %q: %w", rec.Key, err)
		}
		if err := indexWriter.Write(rec.Key, dataOffset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write index entry %q: %w", rec.Key, err)
		}
		if err := summaryWriter.MaybeWrite(rec.Key, indexOffset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write summary entry %q: %w", rec.Key, err)
		}
		bloom.Add(rec.Key)
	}

	if err := dataWriter.Close(); err != nil {
		indexWriter.Close(); summaryWriter.Close()
		return fmt.Errorf("close data writer: %w", err)
	}
	if err := indexWriter.Close(); err != nil {
		summaryWriter.Close()
		return fmt.Errorf("close index writer: %w", err)
	}
	if err := summaryWriter.Close(); err != nil {
		return fmt.Errorf("close summary writer: %w", err)
	}

	if err := bloom.WriteToFileViaBlockManager(sst+".filter", bm); err != nil {
		return fmt.Errorf("write bloom filter: %w", err)
	}

	merkle, err := sstable.BuildMerkleFromDataViaBlockManager(sst+".data", bm)
	if err != nil {
		return fmt.Errorf("build merkle tree: %w", err)
	}
	if err := merkle.WriteToViaBlockManager(sst+".merkle", bm); err != nil {
		return fmt.Errorf("write merkle tree: %w", err)
	}
	return nil
}

// removeSSTable deletes all component files of an SSTable from disk.
// os.Remove is used because BlockManager has no delete operation.
func removeSSTable(h *Handle) {
	_ = os.Remove(h.DataPath())
	_ = os.Remove(h.IndexPath())
	_ = os.Remove(h.SummaryPath())
	_ = os.Remove(h.FilterPath())
	_ = os.Remove(h.MerklePath())
}