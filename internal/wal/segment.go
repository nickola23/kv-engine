package wal

import (
	"fmt"
	"os"

	"KVengine-NASP-dev/pkg/types"
)

// Segment represents a single WAL segment file on disk.
// A segment has a fixed size defined by blockSize * maxBlocks.
type Segment struct {
	id            int
	file          *os.File
	blockSize     int
	maxBlocks     int
	currentOffset int
}

// OpenSegment opens (or creates) a WAL segment file and initializes its state.
func OpenSegment(dir string, id int, blockSize int, maxBlocks int) (*Segment, error) {
	// Construct segment file path, e.g. segment-000001.wal
	path := fmt.Sprintf("%s/segment-%06d.wal", dir, id)

	// Open file in append mode (create if it doesn't exist)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, types.New(types.ErrIO, "wal.segment.open_file", err)
	}

	// Get current file size to determine the write offset
	info, err := f.Stat()
	if err != nil {
		return nil, types.New(types.ErrIO, "wal.segment.stat", err)
	}

	return &Segment{
		id:            id,
		file:          f,
		blockSize:     blockSize,
		maxBlocks:     maxBlocks,
		currentOffset: int(info.Size()),
	}, nil
}

// Remaining returns the number of bytes still available in this segment.
func (s *Segment) Remaining() int {
	return s.blockSize*s.maxBlocks - s.currentOffset
}

// Write appends data to the segment file and updates the offset.
func (s *Segment) Write(data []byte) error {
	n, err := s.file.Write(data)
	if err != nil {
		return types.New(types.ErrIO, "wal.segment.write", err)
	}

	s.currentOffset += n
	return nil
}

// PadBlock fills the rest of the current block with zero bytes.
func (s *Segment) PadBlock() error {
	remaining := s.blockSize - (s.currentOffset % s.blockSize)

	// If already aligned to block boundary, do nothing
	if remaining == s.blockSize {
		return nil
	}

	padding := make([]byte, remaining)
	if _, err := s.file.Write(padding); err != nil {
		return types.New(types.ErrIO, "wal.segment.pad_block", err)
	}

	s.currentOffset += remaining
	return nil
}

// IsFull checks whether the segment has reached its maximum size.
func (s *Segment) IsFull() bool {
	return s.currentOffset >= s.blockSize*s.maxBlocks
}

// Close closes the underlying segment file.
func (s *Segment) Close() error {
	if err := s.file.Close(); err != nil {
		return types.New(types.ErrIO, "wal.segment.close", err)
	}
	return nil
}
