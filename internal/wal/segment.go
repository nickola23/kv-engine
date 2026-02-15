package wal

import (
	"fmt"
	"os"
	"path/filepath"

	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
)

// RecordType defines the type of record fragment
type RecordType byte

const (
	RecordTypeFull   RecordType = 1 // Full record in single block
	RecordTypeFirst  RecordType = 2 // First fragment of record
	RecordTypeMiddle RecordType = 3 // Middle fragment of record
	RecordTypeLast   RecordType = 4 // Last fragment of record
)

// Segment represents a single WAL segment
type Segment struct {
	id           int                 // Segment ID (unique identifier)
	path         string              // Path to the segment file
	blockSize    uint64              // Size of each block in bytes
	maxBlocks    uint64              // Maximum number of blocks this segment can hold
	curBlocks    uint64              // Current number of written blocks
	maxLSN       uint64              // Largest LSN (Log Sequence Number) in this segment
	persisted    bool                // Flag indicating whether segment has been persisted to disk
	blockManager *block.FileBlockManager // Block manager for I/O operations
}

func (s *Segment) ID() int {
	return s.id
}

func (s *Segment) MaxLSN() uint64 {
	return s.maxLSN
}

func (s *Segment) CurBlocks() uint64 {
	return s.curBlocks
}

func (s *Segment) Persisted() bool {
	return s.persisted
}

func (s *Segment) SetPersisted(p bool) {
	s.persisted = p
}

// NewSegment creates a new WAL segment file on disk
func NewSegment(dir string, id int, blockSize uint64, maxBlocks uint64, blockManager *block.FileBlockManager) (*Segment, error) {
	// Construct file path, e.g., "wal_dir/segment_1.log"
	path := filepath.Join(dir, fmt.Sprintf("segment_%d.log", id))

	// Create the segment file
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, types.New(types.ErrWAL, "NewSegment", err)
	}
	file.Close() // Close immediately, BlockManager will handle all I/O

	// Return a new Segment instance
	return &Segment{
		id:           id,
		path:         path,
		blockSize:    blockSize,
		maxBlocks:    maxBlocks,
		curBlocks:    0,
		maxLSN:       0,
		persisted:    false,
		blockManager: blockManager,
	}, nil
}

// WriteRecord encodes a Record and writes it to the segment
// Supports block-level fragmentation for records larger than block size
func (s *Segment) WriteRecord(rec *Record) error {
	// Encode the record into bytes
	data, err := rec.Encode()
	if err != nil {
		return types.New(types.ErrWAL, "WriteRecord.Encode", err)
	}

	// Calculate header size (RecordType + Length)
	headerSize := uint64(1 + 4) // 1 byte for type, 4 bytes for length
	maxDataPerBlock := s.blockSize - headerSize

	dataLen := uint64(len(data))
	offset := uint64(0)

	// Determine if record needs to be fragmented
	if dataLen <= maxDataPerBlock {
		// Full record fits in one block
		return s.writeFragment(RecordTypeFull, data)
	}

	// Fragment the record across multiple blocks
	// Write first fragment
	firstChunk := data[offset : offset+maxDataPerBlock]
	if err := s.writeFragment(RecordTypeFirst, firstChunk); err != nil {
		return err
	}
	offset += maxDataPerBlock

	// Write middle fragments
	for offset+maxDataPerBlock < dataLen {
		middleChunk := data[offset : offset+maxDataPerBlock]
		if err := s.writeFragment(RecordTypeMiddle, middleChunk); err != nil {
			return err
		}
		offset += maxDataPerBlock
	}

	// Write last fragment
	lastChunk := data[offset:]
	return s.writeFragment(RecordTypeLast, lastChunk)
}

// writeFragment writes a single fragment to the segment
func (s *Segment) writeFragment(recordType RecordType, data []byte) error {
	// Check if segment is full
	if s.curBlocks >= s.maxBlocks {
		return types.New(types.ErrWAL, "writeFragment", fmt.Errorf("segment %d full", s.id))
	}

	// Create block buffer
	blockBuf := make([]byte, s.blockSize)
	pos := 0

	// Write record type (1 byte)
	blockBuf[pos] = byte(recordType)
	pos++

	// Write data length (4 bytes, uint32)
	dataLen := uint32(len(data))
	blockBuf[pos] = byte(dataLen)
	blockBuf[pos+1] = byte(dataLen >> 8)
	blockBuf[pos+2] = byte(dataLen >> 16)
	blockBuf[pos+3] = byte(dataLen >> 24)
	pos += 4

	// Write data
	copy(blockBuf[pos:], data)
	// Remaining bytes are already zero (padding)

	// Write block using BlockManager
	err := s.blockManager.WriteBlock(s.path, block.BlockID(s.curBlocks), blockBuf)
	if err != nil {
		return types.New(types.ErrWAL, "writeFragment.WriteBlock", err)
	}

	// Update segment metadata
	s.curBlocks++
	s.maxLSN++

	return nil
}

// ReadRecord reads a complete record from the segment starting at the given block index
// Returns the record and the number of blocks read (for advancing the index)
func (s *Segment) ReadRecord(startBlock uint64) (*Record, uint64, error) {
	var completeData []byte
	blocksRead := uint64(0)
	currentBlock := startBlock

	for {
		// Read block using BlockManager
		blockData, err := s.blockManager.ReadBlock(s.path, block.BlockID(currentBlock))
		if err != nil {
			return nil, 0, types.New(types.ErrWAL, "ReadRecord.ReadBlock", err)
		}

		// Parse header
		if len(blockData) < 5 {
			return nil, 0, types.New(types.ErrWAL, "ReadRecord", fmt.Errorf("block too small"))
		}

		recordType := RecordType(blockData[0])
		dataLen := uint32(blockData[1]) | uint32(blockData[2])<<8 |
			uint32(blockData[3])<<16 | uint32(blockData[4])<<24

		// Extract fragment data
		fragmentData := blockData[5 : 5+dataLen]
		completeData = append(completeData, fragmentData...)
		blocksRead++
		currentBlock++

		// Check if we've read the complete record
		if recordType == RecordTypeFull || recordType == RecordTypeLast {
			break
		}

		// Continue reading if this is First or Middle fragment
		if currentBlock >= s.curBlocks {
			return nil, 0, types.New(types.ErrWAL, "ReadRecord", fmt.Errorf("incomplete record"))
		}
	}

	// Decode the complete data into a Record
	rec, err := Decode(completeData)
	if err != nil {
		return nil, 0, types.New(types.ErrCorruptedData, "ReadRecord.Decode", err)
	}

	return rec, blocksRead, nil
}

// Close closes the segment (no-op since BlockManager handles file handles)
func (s *Segment) Close() error {
	return nil
}

// Sync marks the segment as persisted
func (s *Segment) Sync() error {
	s.persisted = true
	return nil
}
