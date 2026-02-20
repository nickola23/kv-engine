package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
	"bytes"
	"fmt"
	"io"
)

// DataWriter writes SSTable data blocks via the Block Manager.
//
// Layout per block:
//   [varint: compressed_size][compressed_bytes]
//
// Each compressed payload contains:
//   [varint: record_count][record_0][record_1]...
//
// Each record:
//   [1B: tombstone][varint: timestamp][varint: ttl][delta_key][varint: value_len][value_bytes]
//
// The offset returned by Write() is the byte offset of the START of the block
// that contains the record. Since keys are sorted and one block holds multiple
// records, the Index stores (key, block_start_offset) for every record, allowing
// binary/linear search to locate the correct block.
type DataWriter struct {
	path         string
	blockMgr     *block.FileBlockManager
	blockSize    int
	buffer       bytes.Buffer // accumulates encoded records for the current block
	prevKey      string
	recordCount  int
	currentBlock block.BlockID

	// blockStartOffset is the byte offset of the current block being accumulated.
	// It equals currentBlock * blockSize (logical byte position).
	blockStartOffset int64
}

func NewDataWriter(path string, blockSizeKB int, blockMgr *block.FileBlockManager) (*DataWriter, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &DataWriter{
		path:      path,
		blockMgr:  blockMgr,
		blockSize: blockSizeKB * 1024,
	}, nil
}

// Write encodes a record into the current block buffer and returns the byte
// offset of the block start. The caller (IndexWriter) stores this offset so
// that ReadAt can locate the correct block later.
func (w *DataWriter) Write(rec types.Record) (int64, error) {
	// The offset reported is the logical start of the current (not-yet-flushed) block.
	offset := w.blockStartOffset

	// Tombstone flag (1 byte).
	if rec.Tombstone {
		w.buffer.WriteByte(1)
	} else {
		w.buffer.WriteByte(0)
	}

	// Timestamp (varint).
	if err := encoding.EncodeUvarint(&w.buffer, uint64(rec.Timestamp)); err != nil {
		return 0, err
	}

	// TTL (varint).
	if err := encoding.EncodeUvarint(&w.buffer, uint64(rec.TTL)); err != nil {
		return 0, err
	}

	// Key with delta encoding relative to the previous key in this block.
	if err := encoding.EncodeDelta(&w.buffer, w.prevKey, rec.Key); err != nil {
		return 0, err
	}
	w.prevKey = rec.Key

	// Value length (varint) + value bytes.
	if err := encoding.EncodeUvarint(&w.buffer, uint64(len(rec.Value))); err != nil {
		return 0, err
	}
	w.buffer.Write(rec.Value)

	w.recordCount++

	// Flush the block when it is full.
	if w.buffer.Len() >= w.blockSize {
		if err := w.flushBlock(); err != nil {
			return 0, err
		}
	}

	return offset, nil
}

// flushBlock compresses the accumulated records and writes them as one block.
func (w *DataWriter) flushBlock() error {
	if w.recordCount == 0 {
		return nil
	}

	// Prepend record count to the payload before compression.
	var raw bytes.Buffer
	if err := encoding.EncodeUvarint(&raw, uint64(w.recordCount)); err != nil {
		return err
	}
	raw.Write(w.buffer.Bytes())

	compressed, err := encoding.Compress(raw.Bytes())
	if err != nil {
		return err
	}

	// Block on-disk layout: [varint: len(compressed)][compressed_bytes]
	var blockData bytes.Buffer
	if err := encoding.EncodeUvarint(&blockData, uint64(len(compressed))); err != nil {
		return err
	}
	blockData.Write(compressed)

	if err := w.blockMgr.WriteBlock(w.path, w.currentBlock, blockData.Bytes()); err != nil {
		return err
	}

	// Advance to next block.
	w.currentBlock++
	w.blockStartOffset = int64(w.currentBlock) * int64(w.blockSize)

	// Reset per-block state.
	w.buffer.Reset()
	w.recordCount = 0
	w.prevKey = ""

	return nil
}

// Close flushes any remaining buffered records.
func (w *DataWriter) Close() error {
	if w.buffer.Len() > 0 || w.recordCount > 0 {
		return w.flushBlock()
	}
	return nil
}

// -----------------------------------------------------------------------

// DataReader reads individual records from SSTable data blocks via the Block Manager.
type DataReader struct {
	path     string
	blockMgr *block.FileBlockManager
}

func NewDataReader(path string, blockMgr *block.FileBlockManager) (*DataReader, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &DataReader{
		path:     path,
		blockMgr: blockMgr,
	}, nil
}

// ReadAt reads the data block that contains the record with the given key.
// offset is the byte offset of the block start (as stored in the Index).
// key is used to identify the correct record within the block (since multiple
// records may share the same block due to block-aligned storage).
func (w *DataReader) ReadAt(offset int64, key string) (types.Record, error) {
	blockSize := int64(w.blockMgr.BlockSize())
	if blockSize == 0 {
		return types.Record{}, fmt.Errorf("block size is zero")
	}
	blockID := block.BlockID(offset / blockSize)

	blockData, err := w.blockMgr.ReadBlock(w.path, blockID)
	if err != nil {
		return types.Record{}, fmt.Errorf("failed to read data block %d: %w", blockID, err)
	}

	reader := bytes.NewReader(blockData)

	// Read compressed size header.
	compressedSize, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return types.Record{}, fmt.Errorf("failed to read compressed size: %w", err)
	}

	compressedData := make([]byte, compressedSize)
	if _, err := io.ReadFull(reader, compressedData); err != nil {
		return types.Record{}, fmt.Errorf("failed to read compressed data: %w", err)
	}

	decompressed, err := encoding.Decompress(compressedData)
	if err != nil {
		return types.Record{}, fmt.Errorf("failed to decompress block: %w", err)
	}

	decompReader := bytes.NewReader(decompressed)

	// Read record count.
	recordCount, err := encoding.DecodeUvarint(decompReader)
	if err != nil {
		return types.Record{}, fmt.Errorf("failed to read record count: %w", err)
	}

	// Scan all records in the block looking for the target key.
	// Delta encoding requires us to read sequentially from the block start.
	prevKey := ""
	for i := uint64(0); i < recordCount; i++ {
		tombstoneByte, err := decompReader.ReadByte()
		if err != nil {
			return types.Record{}, fmt.Errorf("failed to read tombstone: %w", err)
		}
		tombstone := tombstoneByte == 1

		timestamp, err := encoding.DecodeUvarint(decompReader)
		if err != nil {
			return types.Record{}, fmt.Errorf("failed to read timestamp: %w", err)
		}

		ttl, err := encoding.DecodeUvarint(decompReader)
		if err != nil {
			return types.Record{}, fmt.Errorf("failed to read ttl: %w", err)
		}

		recKey, err := encoding.DecodeDelta(decompReader, prevKey)
		if err != nil {
			return types.Record{}, fmt.Errorf("failed to read key: %w", err)
		}
		prevKey = recKey

		valueLen, err := encoding.DecodeUvarint(decompReader)
		if err != nil {
			return types.Record{}, fmt.Errorf("failed to read value length: %w", err)
		}

		value := make([]byte, valueLen)
		if _, err := io.ReadFull(decompReader, value); err != nil {
			return types.Record{}, fmt.Errorf("failed to read value: %w", err)
		}

		if recKey == key {
			return types.Record{
				Key:       recKey,
				Value:     value,
				Tombstone: tombstone,
				Timestamp: int64(timestamp),
				TTL:       int64(ttl),
			}, nil
		}
	}

	return types.Record{}, fmt.Errorf("key %q not found in block at offset %d", key, offset)
}

// Close is a no-op; Block Manager handles resource management.
func (r *DataReader) Close() error {
	return nil
}