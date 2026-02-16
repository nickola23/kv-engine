package lsm

// writer.go: writes a complete SSTable to disk.
//
// Strategy:
// 1. Use the existing sstable package writers (DataWriter, IndexWriter, etc.)
//    to build the SSTable files — they write to os.File, which is correct
//    since those are the established writers for the project.
// 2. After the sstable writers close the files, they are on disk; the
//    BlockManager is then used by reader.go for all subsequent reads.
//
// File deletion (removeSSTable) uses os.Remove — the BlockManager interface
// has no delete operation, so this is the only option.

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
)

// writeSSTable writes a sorted, de-duplicated slice of records as a new SSTable
// at pathPrefix, respecting the SingleFile config setting so that compaction-
// produced SSTables use the same format (and suffixes) as flush-produced ones.
func writeSSTable(bm *block.FileBlockManager, records []types.Record, level int, pathPrefix string, cfg config.Config) (*Handle, error) {
	if len(records) == 0 {
		return nil, types.New(types.ErrInternal, "lsm.writeSSTable",
			fmt.Errorf("cannot write empty SSTable"))
	}

	singleFile := cfg.SSTable.SingleFile
	minKey := records[0].Key
	maxKey := records[len(records)-1].Key

	// Delegate to sstable.Flush so both flush and compaction use the exact
	// same write path and produce identically-named files on disk.
	fc := sstable.FlushConfig{
		Records:  records,
		Config:   cfg,
		BlockMgr: bm,
		// SSTableID is unused for naming here — pathPrefix already encodes
		// the unique identity; Flush will append the appropriate suffix(es).
	}
	// sstable.Flush generates its own basePath from SSTableDir + SSTableID +
	// timestamp, but we already have a pathPrefix from nextPath. We need to
	// write the files at exactly pathPrefix, so we call the lower-level
	// helpers directly while still honouring SingleFile.
	if singleFile {
		if err := flushSingleFileAt(fc, pathPrefix); err != nil {
			return nil, types.New(types.ErrIO, "lsm.writeSSTable",
				fmt.Errorf("write single-file SSTable: %w", err))
		}
	} else {
		if err := flushMultiFileAt(fc, pathPrefix); err != nil {
			return nil, types.New(types.ErrIO, "lsm.writeSSTable",
				fmt.Errorf("write multi-file SSTable: %w", err))
		}
	}

	// Compute size from disk using the handle helpers for correct suffix.
	tmp := newHandle(level, pathPrefix, minKey, maxKey, 0, singleFile)
	var sizeB int64
	if info, err := os.Stat(tmp.DataPath()); err == nil {
		sizeB = info.Size()
	}

	return newHandle(level, pathPrefix, minKey, maxKey, sizeB, singleFile), nil
}

// flushMultiFileAt writes an SSTable as separate .data/.index/.summary/.filter/.merkle
// files rooted at basePath. Mirrors sstable.flushMultiFile but takes an explicit path.
func flushMultiFileAt(fc sstable.FlushConfig, basePath string) error {
	blockSizeKB := fc.Config.SSTable.BlockSizeKB
	summaryStep := fc.Config.SSTable.SummaryStep

	dataWriter, err := sstable.NewDataWriter(basePath+".data", blockSizeKB, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("create data writer: %w", err)
	}
	indexWriter, err := sstable.NewIndexWriter(basePath+".index", fc.BlockMgr)
	if err != nil {
		dataWriter.Close()
		return fmt.Errorf("create index writer: %w", err)
	}
	summaryWriter, err := sstable.NewSummaryWriter(basePath+".summary", summaryStep, fc.BlockMgr)
	if err != nil {
		dataWriter.Close()
		indexWriter.Close()
		return fmt.Errorf("create summary writer: %w", err)
	}
	bloom := sstable.NewBloomFilter(len(fc.Records)*10, 7)

	for _, rec := range fc.Records {
		offset, err := dataWriter.Write(rec)
		if err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write record %s: %w", rec.Key, err)
		}
		if err := indexWriter.Write(rec.Key, offset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write index entry %s: %w", rec.Key, err)
		}
		if err := summaryWriter.MaybeWrite(rec.Key, offset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write summary entry %s: %w", rec.Key, err)
		}
		bloom.Add(rec.Key)
	}

	if err := dataWriter.Close(); err != nil {
		indexWriter.Close(); summaryWriter.Close()
		return fmt.Errorf("close data writer: %w", err)
	}
	indexWriter.Close()
	summaryWriter.Close()

	if err := bloom.WriteToFile(basePath + ".filter"); err != nil {
		return fmt.Errorf("write bloom filter: %w", err)
	}
	merkle, err := sstable.BuildMerkleFromData(basePath + ".data")
	if err != nil {
		return fmt.Errorf("build merkle tree: %w", err)
	}
	return merkle.WriteTo(basePath + ".merkle")
}

// flushSingleFileAt writes an SSTable in single-file mode (sections named
// basePath.sst.{data,index,summary,filter,merkle}_section).
func flushSingleFileAt(fc sstable.FlushConfig, basePath string) error {
	blockSizeKB := fc.Config.SSTable.BlockSizeKB
	summaryStep := fc.Config.SSTable.SummaryStep
	sst := basePath + ".sst"

	dataWriter, err := sstable.NewDataWriter(sst+".data_section", blockSizeKB, fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("create data writer: %w", err)
	}
	indexWriter, err := sstable.NewIndexWriter(sst+".index_section", fc.BlockMgr)
	if err != nil {
		dataWriter.Close()
		return fmt.Errorf("create index writer: %w", err)
	}
	summaryWriter, err := sstable.NewSummaryWriter(sst+".summary_section", summaryStep, fc.BlockMgr)
	if err != nil {
		dataWriter.Close()
		indexWriter.Close()
		return fmt.Errorf("create summary writer: %w", err)
	}
	bloom := sstable.NewBloomFilter(len(fc.Records)*10, 7)

	for _, rec := range fc.Records {
		offset, err := dataWriter.Write(rec)
		if err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write record %s: %w", rec.Key, err)
		}
		if err := indexWriter.Write(rec.Key, offset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write index entry %s: %w", rec.Key, err)
		}
		if err := summaryWriter.MaybeWrite(rec.Key, offset); err != nil {
			dataWriter.Close(); indexWriter.Close(); summaryWriter.Close()
			return fmt.Errorf("write summary entry %s: %w", rec.Key, err)
		}
		bloom.Add(rec.Key)
	}

	if err := dataWriter.Close(); err != nil {
		indexWriter.Close(); summaryWriter.Close()
		return fmt.Errorf("close data writer: %w", err)
	}
	indexWriter.Close()
	summaryWriter.Close()

	if err := bloom.WriteToFileViaBlockManager(sst+".filter_section", fc.BlockMgr); err != nil {
		return fmt.Errorf("write bloom filter: %w", err)
	}
	merkle, err := sstable.BuildMerkleFromDataViaBlockManager(sst+".data_section", fc.BlockMgr)
	if err != nil {
		return fmt.Errorf("build merkle tree: %w", err)
	}
	return merkle.WriteToViaBlockManager(sst+".merkle_section", fc.BlockMgr)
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