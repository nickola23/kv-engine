package wal

import (
	"fmt"
	"os"
	"path/filepath"

	"KVengine-NASP/pkg/types"
)

// Segment represents a single WAL segment
type Segment struct {
	ID        int      // Segment ID (unique identifier)
	File      *os.File // Open file handle for this segment
	Path      string   // Path to the segment file
	BlockSize int      // Size of each block in bytes
	MaxBlocks int      // Maximum number of blocks this segment can hold
	CurBlocks int      // Current number of written blocks
	MaxLSN    uint64   // Largest LSN (Log Sequence Number) in this segment
	Persisted bool     // Flag indicating whether segment has been persisted to disk
}

// NewSegment creates a new WAL segment file on disk
func NewSegment(dir string, id, blockSize, maxBlocks int) (*Segment, error) {
	// Construct file path, e.g., "wal_dir/segment_1.log"
	path := filepath.Join(dir, fmt.Sprintf("segment_%d.log", id))

	// Open or create the segment file with read/write permissions
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, types.New(types.ErrWAL, "NewSegment", err)
	}

	// Return a new Segment instance
	return &Segment{
		ID:        id,
		File:      file,
		Path:      path,
		BlockSize: blockSize,
		MaxBlocks: maxBlocks,
		CurBlocks: 0,
		MaxLSN:    0,
	}, nil
}

// WriteRecord encodes a Record and writes it to the segment
// Supports block-level fragmentation internally
func (s *Segment) WriteRecord(rec *Record) error {
	// Encode the record into bytes
	data, err := rec.Encode()
	if err != nil {
		return types.New(types.ErrWAL, "WriteRecord.Encode", err)
	}

	// Write the raw byte slice to the segment
	return s.WriteRaw(data)
}

// WriteRaw writes a byte slice to the segment, one block at a time
func (s *Segment) WriteRaw(data []byte) error {
	// Check if the segment is full
	if s.CurBlocks >= s.MaxBlocks {
		return types.New(types.ErrWAL, "WriteRaw", fmt.Errorf("segment %d full", s.ID))
	}

	// Create a buffer of fixed block size and copy data into it (padding the rest)
	buf := make([]byte, s.BlockSize)
	copy(buf, data) // the rest of the block is zero-padded

	// Write the buffer to the file
	n, err := s.File.Write(buf)
	if err != nil {
		return types.New(types.ErrWAL, "WriteRaw.Write", err)
	}
	if n != len(buf) {
		return types.New(types.ErrWAL, "WriteRaw.Write", fmt.Errorf("partial write"))
	}

	// Update segment metadata
	s.CurBlocks++ // increment current blocks count
	s.MaxLSN++    // increment LSN for this segment
	return nil
}

// ReadRaw reads a single block from the segment at a given offset
func (s *Segment) ReadRaw(offset int64) ([]byte, error) {
	buf := make([]byte, s.BlockSize)

	// Read a block from the file at the specified offset
	n, err := s.File.ReadAt(buf, offset)
	if err != nil || n == 0 {
		return nil, types.New(types.ErrWAL, "ReadRaw.ReadAt", err)
	}

	return buf, nil
}

// Close closes the segment file
func (s *Segment) Close() error {
	if err := s.File.Close(); err != nil {
		return types.New(types.ErrWAL, "Close", err)
	}
	return nil
}

// Sync forces the OS to flush the segment file to disk
func (s *Segment) Sync() error {
	if err := s.File.Sync(); err != nil {
		return types.New(types.ErrWAL, "Sync", err)
	}
	return nil
}
