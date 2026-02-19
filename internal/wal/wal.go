package wal

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"

	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
)

// WAL manages the Write-Ahead Log — an append-only, segmented log on disk
// that acts as a durable backup for the in-memory Memtable.
type WAL struct {
	dir              string
	blockSize        uint64
	blocksPerSegment uint64
	segments         []*Segment
	activeSeg        *Segment
	blockManager     *block.FileBlockManager
	nextSegmentID    int // always monotonically increasing, guarantees unique segment IDs
}

func (w *WAL) Segments() []*Segment { return w.segments }
func (w *WAL) ActiveSeg() *Segment  { return w.activeSeg }
func (w *WAL) SegmentCount() int    { return len(w.segments) }

// NewWAL creates a brand-new, empty WAL. Should only be called on first system startup.
func NewWAL(dir string, blockSize uint64, blocksPerSegment uint64, blockManager *block.FileBlockManager) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, types.New(types.ErrInvalidConfig, "NewWAL", fmt.Errorf("invalid block size %d", blockSize))
	}

	seg, err := NewSegment(dir, 0, blockSize, blocksPerSegment, blockManager)
	if err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}

	return &WAL{
		dir:              dir,
		blockSize:        blockSize,
		blocksPerSegment: blocksPerSegment,
		segments:         []*Segment{seg},
		activeSeg:        seg,
		blockManager:     blockManager,
		nextSegmentID:    1,
	}, nil
}

// OpenWAL opens an existing WAL from disk, or creates a new one if the directory
// is empty. This is the correct function to call on every system startup.
//
// Fixed bugs compared to original:
//
// FIX #1 - Filename format (slide 6/7 of lecture):
//   Lecture specifies: "wal_0001.log" (prefix "wal", zero-padded 4 digits)
//   Original used:     "segment_1.log" (wrong prefix, no zero-padding)
//   Parser now expects "wal_NNNN.log".
//
// FIX #2 - Segment ID parsed from filename (not loop counter):
//   Original assigned IDs as 0,1,2... regardless of actual filename number.
//   After truncation, files could be wal_0005.log, wal_0006.log but would get
//   IDs 0 and 1, causing the next new segment to be wal_0002.log — a conflict.
//
// FIX #3 - Sort segments by ID (not alphabetically):
//   os.ReadDir returns files in alphabetical order:
//   wal_0001, wal_0010, wal_0002 ... which is wrong for replay order.
//
// FIX #4 - Track nextSegmentID:
//   Guarantees every new segment always gets a unique, monotonically increasing ID.
func OpenWAL(dir string, blockSize uint64, blocksPerSegment uint64, blockManager *block.FileBlockManager) (*WAL, error) {
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, types.New(types.ErrInvalidConfig, "OpenWAL", fmt.Errorf("invalid block size %d", blockSize))
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		// Directory does not exist — create a fresh WAL
		return NewWAL(dir, blockSize, blocksPerSegment, blockManager)
	}

	var segments []*Segment
	maxID := -1

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		name := entry.Name()

		// FIX #1 + #2: Parse the segment ID from the filename "wal_NNNN.log"
		if !strings.HasPrefix(name, "wal_") || !strings.HasSuffix(name, ".log") {
			continue // skip unrecognized files
		}
		idStr := strings.TrimPrefix(name, "wal_")
		idStr = strings.TrimSuffix(idStr, ".log")
		segID, parseErr := strconv.Atoi(idStr)
		if parseErr != nil {
			continue
		}

		path := fmt.Sprintf("%s/%s", dir, name)

		seg := &Segment{
			id:           segID,
			path:         path,
			blockSize:    blockSize,
			maxBlocks:    blocksPerSegment,
			curBlocks:    0,
			maxLSN:       0,
			persisted:    true,
			blockManager: blockManager,
		}

		fileInfo, err := os.Stat(path)
		if err != nil {
			return nil, types.New(types.ErrWAL, "OpenWAL.Stat", err)
		}
		seg.curBlocks = uint64(fileInfo.Size()) / blockSize

		segments = append(segments, seg)

		if segID > maxID {
			maxID = segID // FIX #4: track the highest seen ID
		}
	}

	if len(segments) == 0 {
		return NewWAL(dir, blockSize, blocksPerSegment, blockManager)
	}

	// FIX #3: Sort by segment ID so replay reads records in the correct order
	sort.Slice(segments, func(i, j int) bool {
		return segments[i].id < segments[j].id
	})

	nextID := maxID + 1
	activeSeg := segments[len(segments)-1]

	// If the last segment is already full, create a new active one
	if activeSeg.curBlocks >= activeSeg.maxBlocks {
		newSeg, err := NewSegment(dir, nextID, blockSize, blocksPerSegment, blockManager)
		if err != nil {
			return nil, types.New(types.ErrWAL, "OpenWAL.NewSegment", err)
		}
		segments = append(segments, newSeg)
		activeSeg = newSeg
		nextID++
	}

	return &WAL{
		dir:              dir,
		blockSize:        blockSize,
		blocksPerSegment: blocksPerSegment,
		segments:         segments,
		activeSeg:        activeSeg,
		blockManager:     blockManager,
		nextSegmentID:    nextID,
	}, nil
}

// Append adds a new record to the WAL.
// If the active segment does not have enough space, a new segment is automatically created.
func (w *WAL) Append(record *Record) error {
	// Attempt to write into the active segment
	err := w.activeSeg.WriteRecord(record)
	if err == nil {
		return nil
	}

	// Segment is full or does not have enough blocks for fragmentation — create a new one
	newSeg, segErr := NewSegment(w.dir, w.nextSegmentID, w.blockSize, w.blocksPerSegment, w.blockManager)
	if segErr != nil {
		return types.New(types.ErrWAL, "Append.NewSegment",
			fmt.Errorf("WriteRecord error: %v; NewSegment error: %v", err, segErr))
	}

	w.nextSegmentID++
	w.segments = append(w.segments, newSeg)
	w.activeSeg = newSeg

	if err2 := w.activeSeg.WriteRecord(record); err2 != nil {
		return types.New(types.ErrWAL, "Append.WriteRecord",
			fmt.Errorf("write to new segment also failed: %w", err2))
	}

	return nil
}

// Replay reads all records from all segments in segment ID order.
// Segments are already sorted in OpenWAL, so the order is guaranteed to be correct.
// Called during system startup to restore the Memtable state from the previous session.
func (w *WAL) Replay() ([]types.Record, error) {
	var records []types.Record

	for i := range w.segments {
		blockIdx := uint64(0)
		for blockIdx < w.segments[i].curBlocks {
			rec, blocksRead, err := w.segments[i].ReadRecord(blockIdx)
			if err != nil {
				// Skip corrupted/invalid record and move to the next segment
				break
			}

			records = append(records, types.Record{
				Key:       rec.Key,
				Value:     rec.Value,
				Tombstone: rec.Tombstone,
				Timestamp: rec.Timestamp.UnixNano(),
			})

			blockIdx += blocksRead
		}
	}

	return records, nil
}

// TruncateByLowWaterMark deletes all WAL segments whose ID is strictly less than
// the provided lowWaterMark index, provided they are also marked as persisted.
//
// This implements the Low-Water Mark concept from the lecture (slide 7/8):
//   "Low-Water Mark gives the lowest index before which segments can be deleted."
//   "It is an index we pass to the WAL that indicates which part of the WAL can be removed."
//
// A segment can only be deleted when BOTH conditions are true:
//   1. seg.id < lowWaterMark  (segment is before the low-water mark)
//   2. seg.persisted == true  (all records in the segment have been flushed to SSTable)
//
// WHERE THIS SHOULD BE CALLED:
//   In the engine's memtable flush path, after a successful SSTable write.
//   Example (pseudocode in your engine flush function):
//
//     func (e *KVEngine) flushMemtable() error {
//         // 1. Write memtable contents to a new SSTable on disk
//         if err := e.sstableWriter.Write(...); err != nil { return err }
//
//         // 2. Mark all WAL segments that cover the flushed data as persisted
//         for i, seg := range e.wal.Segments() {
//             if seg.MaxLSN() <= lastFlushedLSN {
//                 e.wal.MarkSegmentPersisted(i)
//             }
//         }
//
//         // 3. Call TruncateByLowWaterMark with the ID of the first segment
//         //    that still contains un-flushed data.
//         //    Typically: the index of the current active segment.
//         lwm := e.wal.ActiveSeg().ID()
//         return e.wal.TruncateByLowWaterMark(lwm)
//     }
func (w *WAL) TruncateByLowWaterMark(lowWaterMark int) error {
	var remaining []*Segment

	for _, seg := range w.segments {
		// Delete only if: before the LWM AND already safely persisted to SSTable.
		// The persisted check is a safety guard — we must never delete WAL data
		// that has not yet been written to SSTable, or we risk data loss on crash.
		if seg.id < lowWaterMark && seg.persisted {
			if err := os.Remove(seg.path); err != nil {
				return types.New(types.ErrWAL, "TruncateByLowWaterMark",
					fmt.Errorf("failed to remove segment %d (wal_%04d.log): %w",
						seg.id, seg.id, err))
			}
		} else {
			remaining = append(remaining, seg)
		}
	}

	w.segments = remaining

	if len(remaining) > 0 {
		w.activeSeg = remaining[len(remaining)-1]
	} else {
		// All segments were removed — create a new empty active segment
		seg, err := NewSegment(w.dir, w.nextSegmentID, w.blockSize, w.blocksPerSegment, w.blockManager)
		if err != nil {
			return types.New(types.ErrWAL, "TruncateByLowWaterMark.NewSegment", err)
		}
		w.nextSegmentID++
		w.segments = []*Segment{seg}
		w.activeSeg = seg
	}

	return nil
}

// Truncate removes WAL segments whose maxLSN <= uptoLSN and are marked as persisted.
// This is an LSN-based variant; prefer TruncateByLowWaterMark for segment-index-based deletion.
func (w *WAL) Truncate(uptoLSN uint64) error {
	var remaining []*Segment

	for _, seg := range w.segments {
		if seg.persisted && seg.maxLSN <= uptoLSN {
			if err := os.Remove(seg.path); err != nil {
				return types.New(types.ErrWAL, "Truncate", err)
			}
		} else {
			remaining = append(remaining, seg)
		}
	}

	w.segments = remaining

	if len(remaining) > 0 {
		w.activeSeg = remaining[len(remaining)-1]
	} else {
		seg, err := NewSegment(w.dir, w.nextSegmentID, w.blockSize, w.blocksPerSegment, w.blockManager)
		if err != nil {
			return types.New(types.ErrWAL, "Truncate.NewSegment", err)
		}
		w.nextSegmentID++
		w.segments = []*Segment{seg}
		w.activeSeg = seg
	}

	return nil
}

// Close closes all segments
func (w *WAL) Close() error {
	for _, seg := range w.segments {
		if err := seg.Close(); err != nil {
			return err
		}
	}
	return nil
}

// GetSegments returns the list of all segments (for inspection/testing)
func (w *WAL) GetSegments() []*Segment { return w.segments }

// SegmentInfo holds metadata about a single segment
type SegmentInfo struct {
	ID        int
	CurBlocks uint64
	MaxBlocks uint64
	MaxLSN    uint64
	Persisted bool
}

// GetSegmentInfo returns metadata for the segment at the given list index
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

// MarkSegmentPersisted marks a segment as persisted (safe to delete after LWM truncation).
// Should be called after all records in the segment have been successfully flushed to SSTable.
func (w *WAL) MarkSegmentPersisted(idx int) error {
	if idx < 0 || idx >= len(w.segments) {
		return types.New(types.ErrWAL, "MarkSegmentPersisted",
			fmt.Errorf("invalid segment index %d", idx))
	}
	return w.segments[idx].Sync()
}