package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"fmt"
	"io"
)

// IndexEntry maps a key to its byte offset within the SSTable Data file.
// The offset points to the start of the data block that contains the record.
type IndexEntry struct {
	Key        string
	DataOffset int64 // byte offset of the data block start in the .data file
}

// IndexWriter writes (key, data_offset) pairs into index blocks via Block Manager.
//
// On-disk layout per block (raw, no compression):
//   [varint: key_len][key_bytes][varint: data_offset] ...  (repeated)
//
// The Summary stores the byte offset within the index file where each sampled
// entry begins. IndexWriter therefore tracks the current byte position so that
// the SummaryWriter receives accurate index offsets.
type IndexWriter struct {
	path         string
	blockMgr     *block.FileBlockManager
	buffer       bytes.Buffer
	currentBlock block.BlockID

	// currentByteOffset tracks how many bytes have been committed to disk so far.
	// This is the index-file byte offset of the next entry to be written.
	currentByteOffset int64
}

// IndexReader reads index entries block by block via Block Manager.
type IndexReader struct {
	path         string
	blockMgr     *block.FileBlockManager
	currentBlock block.BlockID
	buffer       *bytes.Reader
}

// NewIndexWriter creates an IndexWriter.
func NewIndexWriter(path string, blockMgr *block.FileBlockManager) (*IndexWriter, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &IndexWriter{
		path:     path,
		blockMgr: blockMgr,
	}, nil
}

// CurrentByteOffset returns the byte offset within the index file where the
// NEXT Write() call will begin recording. The SummaryWriter calls this before
// Write() to capture the index offset for sampled entries.
func (w *IndexWriter) CurrentByteOffset() int64 {
	// Committed bytes + bytes in the current unflushed buffer.
	return w.currentByteOffset + int64(w.buffer.Len())
}

// Write encodes one (key, dataOffset) entry into the index buffer.
// dataOffset is the byte offset in the .data file returned by DataWriter.Write().
func (w *IndexWriter) Write(key string, dataOffset int64) error {
	// Encode key length + key.
	if err := encoding.EncodeUvarint(&w.buffer, uint64(len(key))); err != nil {
		return err
	}
	w.buffer.WriteString(key)

	// Encode data offset.
	if err := encoding.EncodeUvarint(&w.buffer, uint64(dataOffset)); err != nil {
		return err
	}

	// Flush if the buffer is full.
	blockSize := int(w.blockMgr.BlockSize())
	if w.buffer.Len() >= blockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *IndexWriter) flushBlock() error {
	if w.buffer.Len() == 0 {
		return nil
	}

	data := w.buffer.Bytes()
	if err := w.blockMgr.WriteBlock(w.path, w.currentBlock, data); err != nil {
		return err
	}

	w.currentByteOffset += int64(len(data))
	w.currentBlock++
	w.buffer.Reset()
	return nil
}

// Close flushes any remaining buffered entries.
func (w *IndexWriter) Close() error {
	if w.buffer.Len() > 0 {
		return w.flushBlock()
	}
	return nil
}

// -----------------------------------------------------------------------

// NewIndexReader creates an IndexReader positioned at the beginning of the index.
func NewIndexReader(path string, blockMgr *block.FileBlockManager) (*IndexReader, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}

	blockData, err := blockMgr.ReadBlock(path, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to read first index block: %w", err)
	}

	return &IndexReader{
		path:     path,
		blockMgr: blockMgr,
		buffer:   bytes.NewReader(blockData),
	}, nil
}

// SeekToByteOffset positions the reader to a specific byte offset within the
// index file. It identifies the block that contains the offset and loads it,
// then advances the buffer to the correct intra-block position.
func (r *IndexReader) SeekToByteOffset(byteOffset int64, blockMgr *block.FileBlockManager) error {
	blockSize := int64(blockMgr.BlockSize())
	if blockSize == 0 {
		return fmt.Errorf("block size is zero")
	}

	targetBlock := block.BlockID(byteOffset / blockSize)
	intraOffset := int(byteOffset % blockSize)

	blockData, err := blockMgr.ReadBlock(r.path, targetBlock)
	if err != nil {
		return fmt.Errorf("failed to seek to index block %d: %w", targetBlock, err)
	}

	r.currentBlock = targetBlock
	r.buffer = bytes.NewReader(blockData)

	// Advance to the intra-block position.
	if intraOffset > 0 {
		if _, err := r.buffer.Seek(int64(intraOffset), io.SeekStart); err != nil {
			return fmt.Errorf("failed to seek within index block: %w", err)
		}
	}
	return nil
}

// Read reads the next index entry from the current block, loading the next
// block automatically when the current one is exhausted.
func (r *IndexReader) Read() (IndexEntry, error) {
	for {
		if r.buffer != nil && r.buffer.Len() > 0 {
			break
		}
		// Current block exhausted — try the next one.
		r.currentBlock++
		blockData, err := r.blockMgr.ReadBlock(r.path, r.currentBlock)
		if err != nil {
			// No more blocks → EOF.
			return IndexEntry{}, io.EOF
		}
		r.buffer = bytes.NewReader(blockData)
	}

	// Read key length.
	keyLen, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		if err == io.EOF {
			return IndexEntry{}, io.EOF
		}
		return IndexEntry{}, fmt.Errorf("failed to read index key length: %w", err)
	}
	if keyLen == 0 {
		// Padding zeros at end of block — move to next block.
		r.buffer = bytes.NewReader(nil)
		return r.Read()
	}

	keyBytes := make([]byte, keyLen)
	if _, err := io.ReadFull(r.buffer, keyBytes); err != nil {
		return IndexEntry{}, fmt.Errorf("failed to read index key: %w", err)
	}

	dataOffset, err := encoding.DecodeUvarint(r.buffer)
	if err != nil {
		return IndexEntry{}, fmt.Errorf("failed to read index data offset: %w", err)
	}

	return IndexEntry{
		Key:        string(keyBytes),
		DataOffset: int64(dataOffset),
	}, nil
}

// Close is a no-op; Block Manager handles resource management.
func (r *IndexReader) Close() error {
	return nil
}