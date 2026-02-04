package wal

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
)

// WAL manages the Write-Ahead Log (WAL)
type WAL struct {
	Dir              string     // Directory where WAL segments are stored
	BlockSize        int        // Size of each block in bytes
	BlocksPerSegment int        // Maximum number of blocks per segment
	Segments         []*Segment // List of all segments in the WAL
	ActiveSeg        *Segment   // Currently active segment for appending
}

// NewWAL creates a new WAL instance
func NewWAL(dir string, blockSize, blocksPerSegment int) (*WAL, error) {
	// Ensure the WAL directory exists
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}

	// Create the first segment (ID=0)
	seg, err := NewSegment(dir, 0, blockSize, blocksPerSegment)
	if err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}

	// Return WAL instance with the first segment active
	return &WAL{
		Dir:              dir,
		BlockSize:        blockSize,
		BlocksPerSegment: blocksPerSegment,
		Segments:         []*Segment{seg},
		ActiveSeg:        seg,
	}, nil
}

// Append adds a new record to the WAL
func (w *WAL) Append(rec *Record) error {
	// Check if the current segment is full
	if w.ActiveSeg.CurBlocks >= w.ActiveSeg.MaxBlocks {
		// Create a new segment
		newSeg, err := NewSegment(w.Dir, len(w.Segments), w.BlockSize, w.BlocksPerSegment)
		if err != nil {
			return types.New(types.ErrWAL, "Append", err)
		}
		w.Segments = append(w.Segments, newSeg)
		w.ActiveSeg = newSeg
	}

	// Encode the record into bytes
	data, err := rec.Encode()
	if err != nil {
		return types.New(types.ErrWAL, "Append.Encode", err)
	}

	// Write the bytes to the active segment
	if err := w.ActiveSeg.WriteRaw(data); err != nil {
		return types.New(types.ErrWAL, "Append.WriteRaw", err)
	}

	return nil
}

// Replay reads all records from all WAL segments in order
func (w *WAL) Replay() ([]*Record, error) {
	var records []*Record

	for i := range w.Segments {
		offset := int64(0)
		for {
			// Read the next record from the segment
			rec, nextOffset, err := w.ReadNext(i, offset)
			if err != nil {
				// End of segment or serious error, stop reading
				break
			}
			records = append(records, rec)
			offset = nextOffset
		}
	}

	return records, nil
}

// Truncate removes WAL segments up to a specified LSN
func (w *WAL) Truncate(uptoLSN uint64) error {
	var newSegs []*Segment

	for _, seg := range w.Segments {
		// Only delete segments that are persisted and have MaxLSN <= uptoLSN
		if seg.Persisted && seg.MaxLSN <= uptoLSN {
			if err := os.Remove(seg.Path); err != nil {
				return types.New(types.ErrWAL, "Truncate", err)
			}
		} else {
			newSegs = append(newSegs, seg)
		}
	}

	w.Segments = newSegs

	// Update active segment to the last remaining one
	if len(newSegs) > 0 {
		w.ActiveSeg = newSegs[len(newSegs)-1]
	}

	return nil
}

// ReadNext reads the next record from a given segment at a given offset
func (w *WAL) ReadNext(segIdx int, offset int64) (*Record, int64, error) {
	// Validate segment index
	if segIdx >= len(w.Segments) {
		return nil, offset, types.New(types.ErrWAL, "ReadNext", fmt.Errorf("segment %d does not exist", segIdx))
	}

	seg := w.Segments[segIdx]

	// Read a block of data at the current offset
	data, err := seg.ReadRaw(offset)
	if err != nil {
		return nil, offset, types.New(types.ErrWAL, "ReadNext.ReadRaw", err)
	}

	// Decode the data into a Record
	rec, err := Decode(data)
	if err != nil {
		return nil, offset, types.New(types.ErrCorruptedData, "ReadNext.Decode", err)
	}

	// Return the record and the offset of the next block
	return rec, offset + int64(seg.BlockSize), nil
}
