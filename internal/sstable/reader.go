package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// SSTableReader provides read access to SSTable components
type SSTableReader struct {
	basePath   string
	blockMgr   *block.FileBlockManager
	singleFile bool
}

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

// GetDataReader returns a reader for the data component
func (r *SSTableReader) GetDataReader() (*DataReader, error) {
	path := r.basePath + ".data"
	if r.singleFile {
		path = r.basePath + ".sst.data_section"
	}
	return NewDataReader(path, r.blockMgr)
}

// GetIndexReader returns a reader for the index component
func (r *SSTableReader) GetIndexReader() (*IndexReader, error) {
	path := r.basePath + ".index"
	if r.singleFile {
		path = r.basePath + ".sst.index_section"
	}
	return NewIndexReader(path, r.blockMgr)
}

// GetSummaryReader returns a reader for the summary component
func (r *SSTableReader) GetSummaryReader() (*SummaryReader, error) {
	path := r.basePath + ".summary"
	if r.singleFile {
		path = r.basePath + ".sst.summary_section"
	}
	return NewSummaryReader(path, r.blockMgr)
}

// GetBloomFilter loads the bloom filter
func (r *SSTableReader) GetBloomFilter() (*BloomFilter, error) {
	path := r.basePath + ".filter"
	if r.singleFile {
		path = r.basePath + ".sst.filter_section"
	}

	// Need to know the size - this is simplified
	// In production, store bloom filter size in metadata
	return ReadBloomFilterViaBlockManager(path, 7, 10000, r.blockMgr)
}

// GetMerkleTree loads the merkle tree
func (r *SSTableReader) GetMerkleTree() (*MerkleTree, error) {
	path := r.basePath + ".merkle"
	if r.singleFile {
		path = r.basePath + ".sst.merkle_section"
	}
	return ReadMerkleViaBlockManager(path, r.blockMgr)
}

// Get retrieves a record by key using the full SSTable read path
func (r *SSTableReader) Get(key string) (types.Record, bool, error) {
	// 1. Check Bloom Filter
	bloom, err := r.GetBloomFilter()
	if err != nil {
		return types.Record{}, false, err
	}

	if !bloom.MightContain(key) {
		// Definitely not present
		return types.Record{}, false, nil
	}

	// 2. Check Summary for range
	summaryReader, err := r.GetSummaryReader()
	if err != nil {
		return types.Record{}, false, err
	}
	defer summaryReader.Close()

	metadata := summaryReader.GetMetadata()
	if key < metadata.MinKey || key > metadata.MaxKey {
		// Outside key range
		return types.Record{}, false, nil
	}

	// 3. Binary search in Index
	indexReader, err := r.GetIndexReader()
	if err != nil {
		return types.Record{}, false, err
	}
	defer indexReader.Close()

	// Simplified: linear search through index
	// Production: binary search or use summary to narrow down
	var dataOffset int64 = -1
	for {
		entry, err := indexReader.Read()
		if err != nil {
			break
		}
		if entry.Key == key {
			dataOffset = entry.Offset
			break
		}
	}

	if dataOffset == -1 {
		return types.Record{}, false, nil
	}

	// 4. Read from Data
	dataReader, err := r.GetDataReader()
	if err != nil {
		return types.Record{}, false, err
	}
	defer dataReader.Close()

	record, err := dataReader.ReadAt(dataOffset)
	if err != nil {
		return types.Record{}, false, err
	}

	return record, true, nil
}

// ReadMerkleViaBlockManager reads merkle tree using block manager
func ReadMerkleViaBlockManager(path string, blockMgr *block.FileBlockManager) (*MerkleTree, error) {
	// Read all blocks
	var allData []byte
	blockID := block.BlockID(0)

	for {
		blockData, err := blockMgr.ReadBlock(path, blockID)
		if err != nil {
			break
		}
		allData = append(allData, blockData...)
		blockID++
	}

	if len(allData) == 0 {
		return nil, fmt.Errorf("no merkle data found")
	}

	// Parse merkle data (simplified - production needs better parsing)
	return &MerkleTree{
		Root:   allData[:32], // First 32 bytes as root hash
		Leaves: [][]byte{},   // Would need to parse actual structure
	}, nil
}
