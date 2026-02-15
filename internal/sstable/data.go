package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

type DataWriter struct {
	path         string
	blockMgr     *block.FileBlockManager
	blockSize    int
	buffer       bytes.Buffer
	prevKey      string
	recordCount  int
	currentBlock block.BlockID
}

func NewDataWriter(path string, blockSizeKB int, blockMgr *block.FileBlockManager) (*DataWriter, error) {
	if blockMgr == nil {
		return nil, fmt.Errorf("block manager cannot be nil")
	}
	return &DataWriter{
		path:         path,
		blockMgr:     blockMgr,
		blockSize:    blockSizeKB * 1024,
		currentBlock: 0,
	}, nil
}

func (w *DataWriter) Write(rec types.Record) (int64, error) {
	// Build record without CRC
	var recordBuf bytes.Buffer

	// Tombstone
	if rec.Tombstone {
		recordBuf.WriteByte(1)
	} else {
		recordBuf.WriteByte(0)
	}

	// Timestamp, TTL, Key, Value...
	encoding.EncodeUvarint(&recordBuf, uint64(rec.Timestamp))
	encoding.EncodeUvarint(&recordBuf, uint64(rec.TTL))
	// ... rest of the record

	// ✅ COMPUTE CRC over the record
	crc := crc32.ChecksumIEEE(recordBuf.Bytes())

	// ✅ WRITE CRC first
	binary.Write(&w.buffer, binary.LittleEndian, crc)

	// Then write the actual record
	w.buffer.Write(recordBuf.Bytes())
	// Record block offset (in bytes, not block ID)
	offset := int64(w.currentBlock) * int64(w.blockSize)

	// Write tombstone flag (1 byte)
	if rec.Tombstone {
		w.buffer.WriteByte(1)
	} else {
		w.buffer.WriteByte(0)
	}

	// Write timestamp (varint encoding)
	if err := encoding.EncodeUvarint(&w.buffer, uint64(rec.Timestamp)); err != nil {
		return 0, err
	}

	// Write TTL (varint encoding)
	if err := encoding.EncodeUvarint(&w.buffer, uint64(rec.TTL)); err != nil {
		return 0, err
	}

	// Write key with delta encoding
	if err := encoding.EncodeDelta(&w.buffer, w.prevKey, rec.Key); err != nil {
		return 0, err
	}
	w.prevKey = rec.Key

	// Write value length (varint)
	if err := encoding.EncodeUvarint(&w.buffer, uint64(len(rec.Value))); err != nil {
		return 0, err
	}

	// Write value
	w.buffer.Write(rec.Value)
	w.recordCount++

	// Flush block if full
	if w.buffer.Len() >= w.blockSize {
		if err := w.flushBlock(); err != nil {
			return 0, err
		}
	}

	return offset, nil
}

func (w *DataWriter) flushBlock() error {
	if w.recordCount == 0 {
		return nil
	}

	var raw bytes.Buffer

	// Write record count (varint)
	if err := encoding.EncodeUvarint(&raw, uint64(w.recordCount)); err != nil {
		return err
	}
	raw.Write(w.buffer.Bytes())

	// Compress block
	compressed, err := encoding.Compress(raw.Bytes())
	if err != nil {
		return err
	}

	// Prepare block data with size header
	var blockData bytes.Buffer
	if err := encoding.EncodeUvarint(&blockData, uint64(len(compressed))); err != nil {
		return err
	}
	blockData.Write(compressed)

	// Write block via Block Manager
	if err := w.blockMgr.WriteBlock(w.path, w.currentBlock, blockData.Bytes()); err != nil {
		return err
	}

	// Move to next block
	w.currentBlock++

	// Reset buffer
	w.buffer.Reset()
	w.recordCount = 0
	w.prevKey = ""

	return nil
}

func (w *DataWriter) Close() error {
	// Flush remaining data
	if w.buffer.Len() > 0 || w.recordCount > 0 {
		if err := w.flushBlock(); err != nil {
			return err
		}
	}
	return nil
}

// DataReader reads SSTable data using Block Manager
type DataReader struct {
	path         string
	blockMgr     *block.FileBlockManager
	currentBlock block.BlockID
	buffer       *bytes.Reader
	prevKey      string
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

func (r *DataReader) ReadAt(offset int64) (types.Record, error) {
	// Calculate which block contains this offset
	blockSize := int64(r.blockMgr.BlockSize())
	blockID := block.BlockID(offset / blockSize)

	// Read block via Block Manager
	blockData, err := r.blockMgr.ReadBlock(r.path, blockID)
	if err != nil {
		return types.Record{}, err
	}

	// Decompress and parse
	reader := bytes.NewReader(blockData)

	// Read compressed size
	compressedSize, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return types.Record{}, err
	}

	// Read compressed data
	compressedData := make([]byte, compressedSize)
	if _, err := reader.Read(compressedData); err != nil {
		return types.Record{}, err
	}

	// Decompress
	decompressed, err := encoding.Decompress(compressedData)
	if err != nil {
		return types.Record{}, err
	}

	decompReader := bytes.NewReader(decompressed)

	// Read record count
	recordCount, err := encoding.DecodeUvarint(decompReader)
	if err != nil {
		return types.Record{}, err
	}

	// Read all records in block to find the right one
	// (In a real implementation, you'd want more sophisticated offset tracking)
	var record types.Record
	prevKey := ""

	for i := uint64(0); i < recordCount; i++ {
		// Read tombstone
		tombstoneByte, err := decompReader.ReadByte()
		if err != nil {
			return types.Record{}, err
		}
		tombstone := tombstoneByte == 1

		// Read timestamp
		timestamp, err := encoding.DecodeUvarint(decompReader)
		if err != nil {
			return types.Record{}, err
		}

		// Read TTL
		ttl, err := encoding.DecodeUvarint(decompReader)
		if err != nil {
			return types.Record{}, err
		}

		// Read key (delta decoded)
		key, err := encoding.DecodeDelta(decompReader, prevKey)
		if err != nil {
			return types.Record{}, err
		}
		prevKey = key

		// Read value length
		valueLen, err := encoding.DecodeUvarint(decompReader)
		if err != nil {
			return types.Record{}, err
		}

		// Read value
		value := make([]byte, valueLen)
		if _, err := decompReader.Read(value); err != nil {
			return types.Record{}, err
		}

		record = types.Record{
			Key:       key,
			Value:     value,
			Tombstone: tombstone,
			Timestamp: int64(timestamp),
			TTL:       int64(ttl),
		}
	}

	return record, nil
}

func (r *DataReader) Close() error {
	// Nothing to close with Block Manager
	return nil
}
