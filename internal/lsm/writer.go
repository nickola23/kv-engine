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
// at pathPrefix, using the existing sstable package writers.
// Creates: .data, .index, .summary, .filter, .merkle files.
func writeSSTable(bm *block.FileBlockManager, records []types.Record, level int, pathPrefix string, cfg config.Config) (*Handle, error) {
	if len(records) == 0 {
		return nil, types.New(types.ErrInternal, "lsm.writeSSTable",
			fmt.Errorf("cannot write empty SSTable"))
	}

	blockSizeKB := cfg.SSTable.BlockSizeKB
	summaryStep := cfg.SSTable.SummaryStep

	// Data writer
	dataWriter, err := sstable.NewDataWriter(pathPrefix+".data", blockSizeKB, bm)
	if err != nil {
		return nil, types.New(types.ErrIO, "lsm.writeSSTable.data",
			fmt.Errorf("create data writer: %w", err))
	}

	// Index writer
	indexWriter, err := sstable.NewIndexWriter(pathPrefix + ".index", bm)
	if err != nil {
		dataWriter.Close()
		return nil, types.New(types.ErrIO, "lsm.writeSSTable.index",
			fmt.Errorf("create index writer: %w", err))
	}

	// Summary writer
	summaryWriter, err := sstable.NewSummaryWriter(pathPrefix+".summary", summaryStep, bm)
	if err != nil {
		dataWriter.Close()
		indexWriter.Close()
		return nil, types.New(types.ErrIO, "lsm.writeSSTable.summary",
			fmt.Errorf("create summary writer: %w", err))
	}

	bloom := sstable.NewBloomFilter(len(records)*10, 7)
	minKey := records[0].Key
	maxKey := records[len(records)-1].Key

	for _, rec := range records {
		offset, err := dataWriter.Write(rec)
		if err != nil {
			dataWriter.Close()
			indexWriter.Close()
			summaryWriter.Close()
			return nil, types.New(types.ErrIO, "lsm.writeSSTable.write",
				fmt.Errorf("write record %s: %w", rec.Key, err))
		}
		if err := indexWriter.Write(rec.Key, offset); err != nil {
			dataWriter.Close()
			indexWriter.Close()
			summaryWriter.Close()
			return nil, types.New(types.ErrIO, "lsm.writeSSTable.index",
				fmt.Errorf("write index entry %s: %w", rec.Key, err))
		}
		if err := summaryWriter.MaybeWrite(rec.Key, offset); err != nil {
			dataWriter.Close()
			indexWriter.Close()
			summaryWriter.Close()
			return nil, types.New(types.ErrIO, "lsm.writeSSTable.summary",
				fmt.Errorf("write summary entry %s: %w", rec.Key, err))
		}
		bloom.Add(rec.Key)
	}

	// Close data first — Merkle tree is built from the closed .data file.
	if err := dataWriter.Close(); err != nil {
		indexWriter.Close()
		summaryWriter.Close()
		return nil, types.New(types.ErrIO, "lsm.writeSSTable.data",
			fmt.Errorf("close data writer: %w", err))
	}
	indexWriter.Close()
	summaryWriter.Close()

	// Bloom filter
	if err := bloom.WriteToFile(pathPrefix + ".filter"); err != nil {
		return nil, types.New(types.ErrIO, "lsm.writeSSTable.filter",
			fmt.Errorf("write bloom filter: %w", err))
	}

	// Merkle tree
	merkle, err := sstable.BuildMerkleFromData(pathPrefix + ".data")
	if err != nil {
		return nil, types.New(types.ErrSSTable, "lsm.writeSSTable.merkle",
			fmt.Errorf("build merkle tree: %w", err))
	}
	if err := merkle.WriteTo(pathPrefix + ".merkle"); err != nil {
		return nil, types.New(types.ErrIO, "lsm.writeSSTable.merkle",
			fmt.Errorf("write merkle tree: %w", err))
	}

	// Compute size from disk.
	var sizeB int64
	if info, err := os.Stat(pathPrefix + ".data"); err == nil {
		sizeB = info.Size()
	}

	return newHandle(level, pathPrefix, minKey, maxKey, sizeB), nil
}

// removeSSTable deletes all component files of an SSTable from disk.
// os.Remove is used because BlockManager has no delete operation.
func removeSSTable(h *Handle) {
	for _, ext := range []string{".data", ".index", ".summary", ".filter", ".merkle"} {
		_ = os.Remove(h.path + ext)
	}
}