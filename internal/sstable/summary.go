package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"fmt"
	"io"
)

// SummaryEntry maps a sampled key to its byte offset within the SSTable Index file.
// This allows the reader to seek directly to the relevant section of the index
// instead of scanning it from the beginning.
type SummaryEntry struct {
	Key         string
	IndexOffset int64 // byte offset within the .index file
}

// SummaryMetadata stores the minimum and maximum keys present in the SSTable.
// It is written as the first block of the summary file so that the read path
// can quickly determine whether a key could exist in this SSTable at all.
type SummaryMetadata struct {
	MinKey string
	MaxKey string
}

// SummaryWriter writes sampled (key, index_byte_offset) pairs and metadata.
//
// On-disk layout:
//   Block 0: [varint: minKeyLen][minKey][varint: maxKeyLen][maxKey]  ← metadata header
//   Block 1+: [varint: keyLen][key][varint: indexOffset] ...         ← sampled entries
//
// The step parameter controls sparseness: only every step-th index entry is
// recorded (e.g., step=5 means every 5th key from the index is stored here).
type SummaryWriter struct {
	path         string
	blockMgr     *block.FileBlockManager
	step         int
	count        int           // total index entries seen
	buffer       bytes.Buffer  // accumulates encoded summary entries
	currentBlock block.BlockID // next block ID to write (0 is reserved for metadata)
	minKey       string
	maxKey       string
	firstEntry   bool
}

// SummaryReader reads summary entries and metadata block by block.
type SummaryReader struct {
	path         string
	blockMgr     *block.FileBlockManager
	currentBlock block.BlockID // starts at 1 (block 0 is metadata)
	buffer       *bytes.Reader
	metadata     SummaryMetadata
}

// NewSummaryWriter creates a SummaryWriter. Block 0 is reserved for metadata
// and will be written on Close().
func NewSummaryWriter(path string, step int, blockMgr *block.FileBlockManager) (*SummaryWriter, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	if step <= 0 {
		step = 1
	}
	return &SummaryWriter{
		path:         path,
		blockMgr:     blockMgr,
		step:         step,
		firstEntry:   true,
		currentBlock: 1, // block 0 is the metadata header
	}, nil
}

// MaybeWrite is called for every index entry written. It records the key and
// index byte offset in the summary only for every step-th entry.
// indexByteOffset is the byte offset of this entry within the .index file.
func (w *SummaryWriter) MaybeWrite(key string, indexByteOffset int64) error {
	// Track min/max keys across all entries (not just sampled ones).
	if w.firstEntry {
		w.minKey = key
		w.firstEntry = false
	}
	w.maxKey = key

	// Sample every step-th entry.
	if w.count%w.step == 0 {
		if err := encoding.EncodeUvarint(&w.buffer, uint64(len(key))); err != nil {
			return err
		}
		w.buffer.WriteString(key)
		if err := encoding.EncodeUvarint(&w.buffer, uint64(indexByteOffset)); err != nil {
			return err
		}

		blockSize := int(w.blockMgr.BlockSize())
		if w.buffer.Len() >= blockSize {
			if err := w.flushEntryBlock(); err != nil {
				return err
			}
		}
	}

	w.count++
	return nil
}

func (w *SummaryWriter) flushEntryBlock() error {
	if w.buffer.Len() == 0 {
		return nil
	}
	if err := w.blockMgr.WriteBlock(w.path, w.currentBlock, w.buffer.Bytes()); err != nil {
		return err
	}
	w.currentBlock++
	w.buffer.Reset()
	return nil
}

// Close flushes remaining entries and writes the metadata header to block 0.
func (w *SummaryWriter) Close() error {
	// Flush any remaining sampled entries.
	if w.buffer.Len() > 0 {
		if err := w.flushEntryBlock(); err != nil {
			return err
		}
	}

	// Write the metadata block (block 0) with min and max keys.
	var metaBuf bytes.Buffer
	if err := encoding.EncodeUvarint(&metaBuf, uint64(len(w.minKey))); err != nil {
		return err
	}
	metaBuf.WriteString(w.minKey)
	if err := encoding.EncodeUvarint(&metaBuf, uint64(len(w.maxKey))); err != nil {
		return err
	}
	metaBuf.WriteString(w.maxKey)

	return w.blockMgr.WriteBlock(w.path, 0, metaBuf.Bytes())
}

// -----------------------------------------------------------------------

// NewSummaryReader creates a SummaryReader, loading the metadata from block 0.
func NewSummaryReader(path string, blockMgr *block.FileBlockManager) (*SummaryReader, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}

	r := &SummaryReader{
		path:         path,
		blockMgr:     blockMgr,
		currentBlock: 1, // entry data starts at block 1
	}

	// Load metadata from block 0.
	if err := r.loadMetadata(); err != nil {
		return nil, err
	}

	// Pre-load the first entry block so Read() can start immediately.
	blockData, err := blockMgr.ReadBlock(path, 1)
	if err != nil {
		// No entry blocks (empty summary or SSTable with zero records).
		r.buffer = bytes.NewReader(nil)
	} else {
		r.buffer = bytes.NewReader(blockData)
	}

	return r, nil
}

func (r *SummaryReader) loadMetadata() error {
	blockData, err := r.blockMgr.ReadBlock(r.path, 0)
	if err != nil {
		return fmt.Errorf("failed to read summary metadata block: %w", err)
	}

	reader := bytes.NewReader(blockData)

	minKeyLen, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return fmt.Errorf("failed to read minKey length: %w", err)
	}
	minKeyBytes := make([]byte, minKeyLen)
	if _, err := io.ReadFull(reader, minKeyBytes); err != nil {
		return fmt.Errorf("failed to read minKey: %w", err)
	}

	maxKeyLen, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return fmt.Errorf("failed to read maxKey length: %w", err)
	}
	maxKeyBytes := make([]byte, maxKeyLen)
	if _, err := io.ReadFull(reader, maxKeyBytes); err != nil {
		return fmt.Errorf("failed to read maxKey: %w", err)
	}

	r.metadata = SummaryMetadata{
		MinKey: string(minKeyBytes),
		MaxKey: string(maxKeyBytes),
	}
	return nil
}

// GetMetadata returns the min/max key bounds of this SSTable.
func (r *SummaryReader) GetMetadata() SummaryMetadata {
	return r.metadata
}

// Read returns the next sampled summary entry. Returns io.EOF when exhausted.
func (r *SummaryReader) Read() (SummaryEntry, error) {
	for {
		if r.buffer != nil && r.buffer.Len() > 0 {
			break
		}
		// Current block exhausted — load next.
		r.currentBlock++
		blockData, err := r.blockMgr.ReadBlock(r.path, r.currentBlock)
		if err != nil {
			return SummaryEntry{}, io.EOF
		}
		r.buffer = bytes.NewReader(blockData)
	}

	keyLen, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		if err == io.EOF {
			return SummaryEntry{}, io.EOF
		}
		return SummaryEntry{}, fmt.Errorf("failed to read summary key length: %w", err)
	}
	if keyLen == 0 {
		// Padding — move to next block.
		r.buffer = bytes.NewReader(nil)
		return r.Read()
	}

	keyBytes := make([]byte, keyLen)
	if _, err := io.ReadFull(r.buffer, keyBytes); err != nil {
		return SummaryEntry{}, fmt.Errorf("failed to read summary key: %w", err)
	}

	indexOffset, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		return SummaryEntry{}, fmt.Errorf("failed to read summary index offset: %w", err)
	}

	return SummaryEntry{
		Key:         string(keyBytes),
		IndexOffset: int64(indexOffset),
	}, nil
}

// FindIndexOffset searches the summary for the largest sampled key that is ≤
// the target key, and returns the corresponding index file byte offset. The
// caller should start scanning the index from that offset.
//
// Returns (0, nil) if the target key is before the first summary entry,
// meaning the index should be scanned from the beginning.
func (r *SummaryReader) FindIndexOffset(targetKey string) (int64, error) {
	var bestOffset int64 = 0
	found := false

	for {
		entry, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err
		}

		if entry.Key <= targetKey {
			bestOffset = entry.IndexOffset
			found = true
		} else {
			// Summary is sorted; once we pass the target we can stop.
			break
		}
	}

	_ = found // bestOffset=0 is valid (start of index)
	return bestOffset, nil
}

// Close is a no-op; Block Manager handles resource management.
func (r *SummaryReader) Close() error {
	return nil
}