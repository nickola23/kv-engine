package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"path/filepath"

	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
)

// RecordType defines the record fragment type stored in each block header.
type RecordType byte

const (
	RecordTypeFull   RecordType = 1 // Entire record fits in a single block
	RecordTypeFirst  RecordType = 2 // First record fragment
	RecordTypeMiddle RecordType = 3 // Middle record fragment
	RecordTypeLast   RecordType = 4 // Last record fragment
)

// Block header: CRC(4) | Size(2) | Type(1) | LogNumber(4)
const blockHeaderSize = uint64(4 + 2 + 1 + 4)

// generates segment filename based on directory and segment ID
func walSegmentFilename(dir string, id int) string {
	return filepath.Join(dir, fmt.Sprintf("wal_%04d.log", id))
}

// Segment represents one WAL segment: a file of at most maxBlocks blocks.
type Segment struct {
	id           int
	path         string
	blockSize    uint64
	maxBlocks    uint64
	curBlocks    uint64
	records      uint64
	blockManager *block.FileBlockManager
}

func (s *Segment) ID() int             { return s.id }
func (s *Segment) Path() string        { return s.path }
func (s *Segment) MaxLSN() uint64      { return s.records }
func (s *Segment) CurBlocks() uint64   { return s.curBlocks }
func (s *Segment) MaxBlocks() uint64   { return s.maxBlocks }
func (s *Segment) RecordCount() uint64 { return s.records }

// newSegment returns an empty segment; the file is created on the first write.
func newSegment(dir string, id int, blockSize uint64, maxBlocks uint64, blockManager *block.FileBlockManager) *Segment {
	return &Segment{
		id:           id,
		path:         walSegmentFilename(dir, id),
		blockSize:    blockSize,
		maxBlocks:    maxBlocks,
		blockManager: blockManager,
	}
}

// maxPayload is the number of record bytes one block can carry.
func (s *Segment) maxPayload() uint64 { return s.blockSize - blockHeaderSize }

// blocksFor returns how many blocks an encoded record of n bytes occupies.
func (s *Segment) blocksFor(n uint64) uint64 {
	if n == 0 {
		return 1
	}
	return (n + s.maxPayload() - 1) / s.maxPayload()
}

// freeBlocks returns how many blocks can still be appended.
func (s *Segment) freeBlocks() uint64 {
	if s.curBlocks >= s.maxBlocks {
		return 0
	}
	return s.maxBlocks - s.curBlocks
}

// writeFragment writes one fragment into the next free block of the segment.
func (s *Segment) writeFragment(recordType RecordType, data []byte) error {
	blockBuf := make([]byte, s.blockSize)

	binary.LittleEndian.PutUint16(blockBuf[4:6], uint16(len(data)))
	blockBuf[6] = byte(recordType)
	binary.LittleEndian.PutUint32(blockBuf[7:11], uint32(s.id))
	copy(blockBuf[blockHeaderSize:], data)

	// CRC covers Size + Type + LogNumber + Payload (+ zero padding).
	binary.LittleEndian.PutUint32(blockBuf[0:4], crc32.ChecksumIEEE(blockBuf[4:]))

	if err := s.blockManager.WriteBlock(s.path, block.BlockID(s.curBlocks), blockBuf); err != nil {
		return types.New(types.ErrWAL, "Segment.writeFragment", err)
	}

	s.curBlocks++
	return nil
}

// readFragment reads and verifies one block, returning its type and payload.
func (s *Segment) readFragment(blockIdx uint64) (RecordType, []byte, error) {
	blockData, err := s.blockManager.ReadBlock(s.path, block.BlockID(blockIdx))
	if err != nil {
		return 0, nil, types.New(types.ErrWAL, "Segment.readFragment", err)
	}

	stored := binary.LittleEndian.Uint32(blockData[0:4])
	if stored != crc32.ChecksumIEEE(blockData[4:]) {
		return 0, nil, types.New(types.ErrCorruptedData, "Segment.readFragment",
			fmt.Errorf("segment %d block %d: CRC mismatch", s.id, blockIdx))
	}

	size := uint64(binary.LittleEndian.Uint16(blockData[4:6]))
	typ := RecordType(blockData[6])
	if size > s.maxPayload() || typ < RecordTypeFull || typ > RecordTypeLast {
		return 0, nil, types.New(types.ErrCorruptedData, "Segment.readFragment",
			fmt.Errorf("segment %d block %d: invalid header", s.id, blockIdx))
	}
	return typ, blockData[blockHeaderSize : blockHeaderSize+size], nil
}
