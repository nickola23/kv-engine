package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"fmt"
)

type IndexEntry struct {
	Key    string
	Offset int64
}

type IndexWriter struct {
	path         string
	blockMgr     *block.FileBlockManager
	buffer       bytes.Buffer
	currentBlock block.BlockID
}

type IndexReader struct {
	path         string
	blockMgr     *block.FileBlockManager
	currentBlock block.BlockID
	buffer       *bytes.Reader
}

func NewIndexWriter(path string, blockMgr *block.FileBlockManager) (*IndexWriter, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &IndexWriter{
		path:     path,
		blockMgr: blockMgr,
	}, nil
}

func (w *IndexWriter) Write(key string, offset int64) error {
	// Write key length (varint)
	if err := encoding.EncodeUvarint(&w.buffer, uint64(len(key))); err != nil {
		return err
	}

	// Write key
	w.buffer.WriteString(key)

	// Write offset (varint)
	if err := encoding.EncodeUvarint(&w.buffer, uint64(offset)); err != nil {
		return err
	}

	// Flush if buffer exceeds block size
	blockSize := int(w.blockMgr.BlockSize())
	if w.buffer.Len() >= blockSize {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}

	return nil
}

func (w *IndexWriter) flushBlock() error {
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

func (w *IndexWriter) Close() error {
	if w.buffer.Len() > 0 {
		return w.flushBlock()
	}
	return nil
}

func NewIndexReader(path string, blockMgr *block.FileBlockManager) (*IndexReader, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}

	// Read first block
	blockData, err := blockMgr.ReadBlock(path, 0)
	if err != nil {
		return nil, err
	}

	return &IndexReader{
		path:     path,
		blockMgr: blockMgr,
		buffer:   bytes.NewReader(blockData),
	}, nil
}

func (r *IndexReader) Read() (IndexEntry, error) {
	// Check if we need to load next block
	if r.buffer.Len() == 0 {
		r.currentBlock++
		blockData, err := r.blockMgr.ReadBlock(r.path, r.currentBlock)
		if err != nil {
			return IndexEntry{}, err
		}
		r.buffer = bytes.NewReader(blockData)
	}

	// Read key length
	keyLen, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		return IndexEntry{}, err
	}
	
	// Zero-length keys indicate padding (valid keys must be non-empty)
	// When we hit padding zeros, DecodeUvarint returns 0
	if keyLen == 0 {
		return IndexEntry{}, fmt.Errorf("EOF")
	}

	// Read key
	keyBytes := make([]byte, keyLen)
	if _, err := r.buffer.Read(keyBytes); err != nil {
		return IndexEntry{}, err
	}

	// Read offset
	offset, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		return IndexEntry{}, err
	}

	return IndexEntry{
		Key:    string(keyBytes),
		Offset: int64(offset),
	}, nil
}

func (r *IndexReader) Close() error {
	// Nothing to close with Block Manager
	return nil
}