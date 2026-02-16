package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"fmt"
)

type SummaryEntry struct {
	Key         string
	IndexOffset int64
}

type SummaryMetadata struct {
	MinKey string
	MaxKey string
}

type SummaryWriter struct {
	path         string
	blockMgr     *block.FileBlockManager
	step         int
	count        int
	buffer       bytes.Buffer
	currentBlock block.BlockID
	minKey       string
	maxKey       string
	firstEntry   bool
}

type SummaryReader struct {
	path         string
	blockMgr     *block.FileBlockManager
	currentBlock block.BlockID
	buffer       *bytes.Reader
	metadata     SummaryMetadata
}

func NewSummaryWriter(path string, step int, blockMgr *block.FileBlockManager) (*SummaryWriter, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &SummaryWriter{
		path:       path,
		blockMgr:   blockMgr,
		step:       step,
		firstEntry: true,
	}, nil
}

func (w *SummaryWriter) MaybeWrite(key string, indexOffset int64) error {
	// Track min/max keys
	if w.firstEntry {
		w.minKey = key
		w.firstEntry = false
	}
	w.maxKey = key

	// Write only every N-th entry
	if w.count%w.step == 0 {
		// Write key length (varint)
		if err := encoding.EncodeUvarint(&w.buffer, uint64(len(key))); err != nil {
			return err
		}

		// Write key
		w.buffer.WriteString(key)

		// Write index offset (varint)
		if err := encoding.EncodeUvarint(&w.buffer, uint64(indexOffset)); err != nil {
			return err
		}

		// Flush if buffer exceeds block size
		blockSize := int(w.blockMgr.BlockSize())
		if w.buffer.Len() >= blockSize {
			if err := w.flushBlock(); err != nil {
				return err
			}
		}
	}

	w.count++
	return nil
}

func (w *SummaryWriter) flushBlock() error {
	if w.buffer.Len() == 0 {
		return nil
	}

	// Write block via Block Manager
	if err := w.blockMgr.WriteBlock(w.path, w.currentBlock, w.buffer.Bytes()); err != nil {
		return err
	}

	w.currentBlock++
	w.buffer.Reset()
	return nil
}

func (w *SummaryWriter) Close() error {
	// Flush remaining data
	if w.buffer.Len() > 0 {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}

	// Write metadata (min/max keys) at the end
	var metaBuf bytes.Buffer

	// Write min key
	if err := encoding.EncodeUvarint(&metaBuf, uint64(len(w.minKey))); err != nil {
		return err
	}
	metaBuf.WriteString(w.minKey)

	// Write max key
	if err := encoding.EncodeUvarint(&metaBuf, uint64(len(w.maxKey))); err != nil {
		return err
	}
	metaBuf.WriteString(w.maxKey)

	// Write metadata block
	if err := w.blockMgr.WriteBlock(w.path, w.currentBlock, metaBuf.Bytes()); err != nil {
		return err
	}

	return nil
}

func NewSummaryReader(path string, blockMgr *block.FileBlockManager) (*SummaryReader, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}

	// Read first block (data)
	blockData, err := blockMgr.ReadBlock(path, 0)
	if err != nil {
		return nil, err
	}

	reader := &SummaryReader{
		path:     path,
		blockMgr: blockMgr,
		buffer:   bytes.NewReader(blockData),
	}

	// Load metadata from last block
	if err := reader.loadMetadata(); err != nil {
		return nil, err
	}

	return reader, nil
}

func (r *SummaryReader) loadMetadata() error {
	// Try to read the last block (metadata block)
	// In a real implementation, you'd need to know how many blocks exist
	// For now, we'll assume the metadata is in a known location
	// This is simplified - a production system would store block count

	// Read last block (attempt)
	metaBlockID := block.BlockID(100) // Placeholder - should track actual block count
	blockData, err := r.blockMgr.ReadBlock(r.path, metaBlockID)
	if err != nil {
		// If can't read, use empty metadata
		return nil
	}

	reader := bytes.NewReader(blockData)

	// Read min key
	minKeyLen, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return nil
	}
	minKeyBytes := make([]byte, minKeyLen)
	if _, err := reader.Read(minKeyBytes); err != nil {
		return nil
	}

	// Read max key
	maxKeyLen, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return nil
	}
	maxKeyBytes := make([]byte, maxKeyLen)
	if _, err := reader.Read(maxKeyBytes); err != nil {
		return nil
	}

	r.metadata = SummaryMetadata{
		MinKey: string(minKeyBytes),
		MaxKey: string(maxKeyBytes),
	}

	return nil
}

func (r *SummaryReader) GetMetadata() SummaryMetadata {
	return r.metadata
}

func (r *SummaryReader) Read() (SummaryEntry, error) {
	// Check if we need to load next block
	if r.buffer.Len() == 0 {
		r.currentBlock++
		blockData, err := r.blockMgr.ReadBlock(r.path, r.currentBlock)
		if err != nil {
			return SummaryEntry{}, err
		}
		r.buffer = bytes.NewReader(blockData)
	}

	// Read key length
	keyLen, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		return SummaryEntry{}, err
	}
	
	// Zero-length keys indicate padding (valid keys must be non-empty)
	if keyLen == 0 {
		return SummaryEntry{}, fmt.Errorf("EOF")
	}

	// Read key
	keyBytes := make([]byte, keyLen)
	if _, err := r.buffer.Read(keyBytes); err != nil {
		return SummaryEntry{}, err
	}

	// Read index offset
	offset, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		return SummaryEntry{}, err
	}

	return SummaryEntry{
		Key:         string(keyBytes),
		IndexOffset: int64(offset),
	}, nil
}

func (r *SummaryReader) Close() error {
	// Nothing to close with Block Manager
	return nil
}