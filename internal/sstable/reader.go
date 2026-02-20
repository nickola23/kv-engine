package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
	"fmt"
	"io"
)

// SSTableReader provides the full read path for one SSTable:
//   1. BloomFilter  — probabilistic early exit
//   2. Summary      — find rough position in index file (key range check + seek)
//   3. Index        — scan from summary position to find exact data byte offset
//   4. Data         — read and decompress the target block, locate the record
type SSTableReader struct {
	basePath   string
	blockMgr   *block.FileBlockManager
	singleFile bool
}

// NewSSTableReader creates a reader for the SSTable rooted at basePath.
func NewSSTableReader(basePath string, singleFile bool, blockMgr *block.FileBlockManager) (*SSTableReader, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &SSTableReader{
		basePath:   basePath,
		blockMgr:   blockMgr,
		singleFile: singleFile,
	}, nil
}

// componentPath returns the file path for a given SSTable component.
// Naming must exactly match lsm/handle.go:
//   singleFile=true:  basePath + ".sst." + component  (e.g. ".sst.data")
//   singleFile=false: basePath + "." + component       (e.g. ".data")
func (r *SSTableReader) componentPath(component string) string {
	if r.singleFile {
		return r.basePath + ".sst." + component
	}
	return r.basePath + "." + component
}

// GetDataReader returns a DataReader for this SSTable.
func (r *SSTableReader) GetDataReader() (*DataReader, error) {
	return NewDataReader(r.componentPath("data"), r.blockMgr)
}

// GetIndexReader returns an IndexReader positioned at the beginning of the index.
func (r *SSTableReader) GetIndexReader() (*IndexReader, error) {
	return NewIndexReader(r.componentPath("index"), r.blockMgr)
}

// GetSummaryReader returns a SummaryReader (metadata is pre-loaded).
func (r *SSTableReader) GetSummaryReader() (*SummaryReader, error) {
	return NewSummaryReader(r.componentPath("summary"), r.blockMgr)
}

// GetBloomFilter loads the bloom filter for this SSTable.
// k (number of hash functions) is stored in the filter file header alongside
// the bitset, so no external parameter is needed.
func (r *SSTableReader) GetBloomFilter() (*BloomFilter, error) {
	return ReadBloomFilterViaBlockManager(r.componentPath("filter"), r.blockMgr)
}

// GetMerkleTree loads and deserializes the Merkle tree for this SSTable.
func (r *SSTableReader) GetMerkleTree() (*MerkleTree, error) {
	return ReadMerkleTreeViaBlockManager(r.componentPath("merkle"), r.blockMgr)
}

// Get retrieves a record by key using the full SSTable read path.
// Returns (record, true, nil) if found, (zero, false, nil) if not present,
// or (zero, false, err) on I/O or decode errors.
func (r *SSTableReader) Get(key string) (types.Record, bool, error) {
	// --- Step 1: Bloom filter check ---
	bloom, err := r.GetBloomFilter()
	if err != nil {
		return types.Record{}, false, fmt.Errorf("bloom filter load: %w", err)
	}
	if !bloom.MightContain(key) {
		// Definitely not in this SSTable.
		return types.Record{}, false, nil
	}

	// --- Step 2: Summary range check + index seek position ---
	summaryReader, err := r.GetSummaryReader()
	if err != nil {
		return types.Record{}, false, fmt.Errorf("summary reader: %w", err)
	}
	defer summaryReader.Close()

	meta := summaryReader.GetMetadata()
	if key < meta.MinKey || key > meta.MaxKey {
		// Key is outside the range of this SSTable.
		return types.Record{}, false, nil
	}

	// Find the largest sampled key ≤ target → gives us an index byte offset to
	// seek to. We scan the index from there instead of from the beginning.
	indexByteOffset, err := summaryReader.FindIndexOffset(key)
	if err != nil {
		return types.Record{}, false, fmt.Errorf("summary scan: %w", err)
	}

	// --- Step 3: Index scan (from the summary-guided position) ---
	indexReader, err := r.GetIndexReader()
	if err != nil {
		return types.Record{}, false, fmt.Errorf("index reader: %w", err)
	}
	defer indexReader.Close()

	// Seek the index reader to the byte offset provided by the summary.
	if indexByteOffset > 0 {
		if err := indexReader.SeekToByteOffset(indexByteOffset, r.blockMgr); err != nil {
			return types.Record{}, false, fmt.Errorf("index seek: %w", err)
		}
	}

	// Scan forward in the index until we find the key or pass it.
	var dataOffset int64 = -1
	for {
		entry, err := indexReader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return types.Record{}, false, fmt.Errorf("index read: %w", err)
		}
		if entry.Key == key {
			dataOffset = entry.DataOffset
			break
		}
		if entry.Key > key {
			// Passed the key — it is not in the index.
			break
		}
	}

	if dataOffset < 0 {
		// Key passed bloom + summary range check but is not in the index.
		// This is a bloom filter false positive.
		return types.Record{}, false, nil
	}

	// --- Step 4: Read the record from the data file ---
	dataReader, err := r.GetDataReader()
	if err != nil {
		return types.Record{}, false, fmt.Errorf("data reader: %w", err)
	}
	defer dataReader.Close()

	record, err := dataReader.ReadAt(dataOffset, key)
	if err != nil {
		return types.Record{}, false, fmt.Errorf("data read at offset %d: %w", dataOffset, err)
	}

	return record, true, nil
}

// ValidateMerkle validates the data file's integrity against the stored Merkle tree.
// Returns (true, -1, nil) if all data blocks are intact, or (false, blockIdx, nil)
// if block blockIdx has been corrupted.
func (r *SSTableReader) ValidateMerkle() (bool, int, error) {
	merkle, err := r.GetMerkleTree()
	if err != nil {
		return false, -1, fmt.Errorf("merkle tree load: %w", err)
	}
	return merkle.ValidateDataViaBlockManager(r.componentPath("data"), r.blockMgr)
}