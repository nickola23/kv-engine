package wal

import (
	"fmt"
	"os"
	"time"

	"KVengine-NASP/internal/engine"
	"KVengine-NASP/pkg/types"
)

// WAL manages the Write-Ahead Log (WAL)
type WAL struct {
	dir              string              // Directory where WAL segments are stored
	blockSize        uint64              // Size of each block in bytes
	blocksPerSegment uint64              // Maximum number of blocks per segment
	segments         []*Segment          // List of all segments in the WAL
	activeSeg        *Segment            // Currently active segment for appending
	blockManager     engine.BlockManager // Block manager for I/O operations
}

// NewWAL creates a new WAL instance with BlockManager
func NewWAL(dir string, blockSize uint64, blocksPerSegment uint64, blockManager engine.BlockManager) (*WAL, error) {
	// Ensure the WAL directory exists
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}

	// Validate block size
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, types.New(types.ErrInvalidConfig, "NewWAL", fmt.Errorf("invalid block size %d", blockSize))
	}

	// Create the first segment (ID=0)
	seg, err := NewSegment(dir, 0, blockSize, blocksPerSegment, blockManager)
	if err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}

	// Return WAL instance with the first segment active
	return &WAL{
		dir:              dir,
		blockSize:        blockSize,
		blocksPerSegment: blocksPerSegment,
		segments:         []*Segment{seg},
		activeSeg:        seg,
		blockManager:     blockManager,
	}, nil
}

// OpenWAL opens an existing WAL from disk
func OpenWAL(dir string, blockSize uint64, blocksPerSegment uint64, blockManager engine.BlockManager) (*WAL, error) {
	// Validate block size
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, types.New(types.ErrInvalidConfig, "OpenWAL", fmt.Errorf("invalid block size %d", blockSize))
	}

	// Read directory to find existing segments
	entries, err := os.ReadDir(dir)
	if err != nil {
		// If directory doesn't exist, create new WAL
		return NewWAL(dir, blockSize, blocksPerSegment, blockManager)
	}

	var segments []*Segment
	segmentID := 0

	// Load existing segments
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		path := fmt.Sprintf("%s/%s", dir, entry.Name())

		// Create segment wrapper for existing file
		seg := &Segment{
			id:           segmentID,
			path:         path,
			blockSize:    blockSize,
			maxBlocks:    blocksPerSegment,
			curBlocks:    0, // Will be determined by reading
			maxLSN:       0,
			persisted:    true,
			blockManager: blockManager,
		}

		// Determine how many blocks are used in this segment
		fileInfo, err := os.Stat(path)
		if err != nil {
			return nil, types.New(types.ErrWAL, "OpenWAL.Stat", err)
		}
		seg.curBlocks = uint64(fileInfo.Size()) / blockSize

		segments = append(segments, seg)
		segmentID++
	}

	// If no segments found, create a new one
	if len(segments) == 0 {
		return NewWAL(dir, blockSize, blocksPerSegment, blockManager)
	}

	// Set the last segment as active
	activeSeg := segments[len(segments)-1]

	// If the last segment is full, create a new one
	if activeSeg.curBlocks >= activeSeg.maxBlocks {
		newSeg, err := NewSegment(dir, len(segments), blockSize, blocksPerSegment, blockManager)
		if err != nil {
			return nil, types.New(types.ErrWAL, "OpenWAL.NewSegment", err)
		}
		segments = append(segments, newSeg)
		activeSeg = newSeg
	}

	return &WAL{
		dir:              dir,
		blockSize:        blockSize,
		blocksPerSegment: blocksPerSegment,
		segments:         segments,
		activeSeg:        activeSeg,
		blockManager:     blockManager,
	}, nil
}

// Append adds a new record to the WAL (implements engine.WAL interface)
func (w *WAL) Append(record types.Record) error {
	// Check if the current segment is full
	if w.activeSeg.curBlocks >= w.activeSeg.maxBlocks {
		// Create a new segment
		newSeg, err := NewSegment(w.dir, len(w.segments), w.blockSize, w.blocksPerSegment, w.blockManager)
		if err != nil {
			return types.New(types.ErrWAL, "Append", err)
		}
		w.segments = append(w.segments, newSeg)
		w.activeSeg = newSeg
	}

	// Create internal Record from types.Record
	rec := &Record{
		Key:       record.Key,
		Value:     record.Value,
		Tombstone: record.Tombstone,
		Timestamp: time.Unix(0, record.Timestamp), // Convert int64 nanoseconds to time.Time
	}

	// Write the record to the active segment
	if err := w.activeSeg.WriteRecord(rec); err != nil {
		return types.New(types.ErrWAL, "Append.WriteRecord", err)
	}

	return nil
}

// Replay reads all records from all WAL segments in order (implements engine.WAL interface)
func (w *WAL) Replay() ([]types.Record, error) {
	var records []types.Record

	for i := range w.segments {
		blockIdx := uint64(0)
		for blockIdx < w.segments[i].curBlocks {
			// Read the next record from the segment
			rec, blocksRead, err := w.segments[i].ReadRecord(blockIdx)
			if err != nil {
				// If we hit an error, skip to next segment
				break
			}

			// Convert internal Record to types.Record
			records = append(records, types.Record{
				Key:       rec.Key,
				Value:     rec.Value,
				Tombstone: rec.Tombstone,
				Timestamp: rec.Timestamp.UnixNano(), // Convert time.Time to int64 nanoseconds
			})

			blockIdx += blocksRead
		}
	}

	return records, nil
}

// Truncate removes WAL segments up to a specified LSN (implements engine.WAL interface)
func (w *WAL) Truncate(uptoLSN uint64) error {
	var newSegs []*Segment

	for _, seg := range w.segments {
		// Only delete segments that are persisted and have MaxLSN <= uptoLSN
		if seg.persisted && seg.maxLSN <= uptoLSN {
			if err := os.Remove(seg.path); err != nil {
				return types.New(types.ErrWAL, "Truncate", err)
			}
		} else {
			newSegs = append(newSegs, seg)
		}
	}

	w.segments = newSegs

	// Update active segment to the last remaining one
	if len(newSegs) > 0 {
		w.activeSeg = newSegs[len(newSegs)-1]
	} else {
		// If all segments are removed, create a new one
		seg, err := NewSegment(w.dir, 0, w.blockSize, w.blocksPerSegment, w.blockManager)
		if err != nil {
			return types.New(types.ErrWAL, "Truncate.NewSegment", err)
		}
		w.segments = []*Segment{seg}
		w.activeSeg = seg
	}

	return nil
}

// Close closes all segments and their files
func (w *WAL) Close() error {
	for _, seg := range w.segments {
		if err := seg.Close(); err != nil {
			return err
		}
	}
	return nil
}

// GetSegments returns the list of segments (for inspection)
func (w *WAL) GetSegments() []*Segment {
	return w.segments
}

// GetSegmentInfo returns information about a specific segment
type SegmentInfo struct {
	ID        int
	CurBlocks uint64
	MaxBlocks uint64
	MaxLSN    uint64
	Persisted bool
}

func (w *WAL) GetSegmentInfo(idx int) SegmentInfo {
	if idx < 0 || idx >= len(w.segments) {
		return SegmentInfo{}
	}
	seg := w.segments[idx]
	return SegmentInfo{
		ID:        seg.id,
		CurBlocks: seg.curBlocks,
		MaxBlocks: seg.maxBlocks,
		MaxLSN:    seg.maxLSN,
		Persisted: seg.persisted,
	}
}

func (w *WAL) SegmentCount() int {
	return len(w.segments)
}

// MarkSegmentPersisted marks a segment as persisted (ready for truncation)
func (w *WAL) MarkSegmentPersisted(idx int) error {
	if idx < 0 || idx >= len(w.segments) {
		return types.New(types.ErrWAL, "MarkSegmentPersisted", fmt.Errorf("invalid segment index %d", idx))
	}
	return w.segments[idx].Sync()
}
