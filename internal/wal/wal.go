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
// that acts as a durable backup for the in-memory Memtables.
//
// Every segment has a fixed size expressed in blocks. Segments are only deleted
// (TruncateByLowWaterMark) once all of their records are persisted in SSTables.
type WAL struct {
	dir              string
	blockSize        uint64
	blocksPerSegment uint64
	segments         []*Segment
	activeSeg        *Segment
	blockManager     *block.FileBlockManager
	nextSegmentID    int // always monotonically increasing, guarantees unique segment IDs
}

// LoggedRecord is a memtable record recovered from the WAL together with the
// ID of the segment that holds it.
type LoggedRecord struct {
	Record    types.Record
	SegmentID int
}

func (w *WAL) Segments() []*Segment { return w.segments }
func (w *WAL) ActiveSeg() *Segment  { return w.activeSeg }
func (w *WAL) SegmentCount() int    { return len(w.segments) }

func validWALBlockSize(blockSize uint64) bool {
	return blockSize == 4096 || blockSize == 8192 || blockSize == 16384
}

// NewWAL creates a brand-new, empty WAL in dir.
func NewWAL(dir string, blockSize uint64, blocksPerSegment uint64, blockManager *block.FileBlockManager) (*WAL, error) {
	return newWALStartingAt(dir, blockSize, blocksPerSegment, blockManager, 0)
}

func newWALStartingAt(dir string, blockSize, blocksPerSegment uint64, bm *block.FileBlockManager, firstID int) (*WAL, error) {
	if !validWALBlockSize(blockSize) {
		return nil, types.New(types.ErrInvalidConfig, "NewWAL", fmt.Errorf("invalid block size %d", blockSize))
	}
	if blocksPerSegment == 0 {
		return nil, types.New(types.ErrInvalidConfig, "NewWAL", fmt.Errorf("segment size must be at least one block"))
	}
	if bm.BlockSize() != blockSize {
		return nil, types.New(types.ErrInvalidConfig, "NewWAL", fmt.Errorf("block manager block size %d != WAL block size %d", bm.BlockSize(), blockSize))
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, types.New(types.ErrWAL, "NewWAL", err)
	}

	seg := newSegment(dir, firstID, blockSize, blocksPerSegment, bm)
	return &WAL{
		dir:              dir,
		blockSize:        blockSize,
		blocksPerSegment: blocksPerSegment,
		segments:         []*Segment{seg},
		activeSeg:        seg,
		blockManager:     bm,
		nextSegmentID:    firstID + 1,
	}, nil
}

// OpenWAL opens an existing WAL from disk, or creates a new one if the directory
// is empty. This is the correct function to call on every system startup.
func OpenWAL(dir string, blockSize uint64, blocksPerSegment uint64, blockManager *block.FileBlockManager) (*WAL, error) {
	if !validWALBlockSize(blockSize) {
		return nil, types.New(types.ErrInvalidConfig, "OpenWAL", fmt.Errorf("invalid block size %d", blockSize))
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return NewWAL(dir, blockSize, blocksPerSegment, blockManager)
		}
		return nil, types.New(types.ErrWAL, "OpenWAL", err)
	}

	var segments []*Segment
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "wal_") || !strings.HasSuffix(name, ".log") {
			continue
		}
		segID, parseErr := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(name, "wal_"), ".log"))
		if parseErr != nil || segID < 0 {
			continue
		}

		seg := newSegment(dir, segID, blockSize, blocksPerSegment, blockManager)
		info, err := entry.Info()
		if err != nil {
			return nil, types.New(types.ErrWAL, "OpenWAL.Stat", err)
		}
		// A torn final write may leave a partial block; it will fail its CRC
		// during replay and new records are appended after it.
		seg.curBlocks = (uint64(info.Size()) + blockSize - 1) / blockSize
		if seg.curBlocks > seg.maxBlocks {
			// Segment written with a larger configured size: keep reading it,
			// but never append to it.
			seg.maxBlocks = seg.curBlocks
		}
		segments = append(segments, seg)
	}

	if len(segments) == 0 {
		return NewWAL(dir, blockSize, blocksPerSegment, blockManager)
	}

	sort.Slice(segments, func(i, j int) bool { return segments[i].id < segments[j].id })

	w := &WAL{
		dir:              dir,
		blockSize:        blockSize,
		blocksPerSegment: blocksPerSegment,
		segments:         segments,
		activeSeg:        segments[len(segments)-1],
		blockManager:     blockManager,
		nextSegmentID:    segments[len(segments)-1].id + 1,
	}
	return w, nil
}

// rotate starts a new, empty active segment.
func (w *WAL) rotate() {
	seg := newSegment(w.dir, w.nextSegmentID, w.blockSize, w.blocksPerSegment, w.blockManager)
	w.nextSegmentID++
	w.segments = append(w.segments, seg)
	w.activeSeg = seg
}

// Append durably writes a record and returns the ID of the segment holding
// its first fragment.
//
// A record that does not fit into one block is split into FIRST / MIDDLE /
// LAST fragments. A record that fits into a segment never straddles two
// segments; a record larger than a whole segment continues in the following
// segment(s). Every touched segment is fsynced before Append returns.
func (w *WAL) Append(record *Record) (int, error) {
	data, err := record.Encode()
	if err != nil {
		return 0, err
	}

	seg := w.activeSeg
	maxData := seg.maxPayload()
	total := uint64(len(data))
	nBlocks := seg.blocksFor(total)

	if seg.freeBlocks() == 0 || (nBlocks <= w.blocksPerSegment && seg.freeBlocks() < nBlocks) {
		w.rotate()
	}
	first := w.activeSeg

	var touched []*Segment
	offset := uint64(0)
	for i := uint64(0); i < nBlocks; i++ {
		if w.activeSeg.freeBlocks() == 0 {
			w.rotate()
		}
		end := offset + maxData
		if end > total {
			end = total
		}
		typ := RecordTypeMiddle
		switch {
		case nBlocks == 1:
			typ = RecordTypeFull
		case i == 0:
			typ = RecordTypeFirst
		case i == nBlocks-1:
			typ = RecordTypeLast
		}
		if err := w.activeSeg.writeFragment(typ, data[offset:end]); err != nil {
			return 0, err
		}
		if len(touched) == 0 || touched[len(touched)-1] != w.activeSeg {
			touched = append(touched, w.activeSeg)
		}
		offset = end
	}

	for _, s := range touched {
		if err := w.blockManager.Sync(s.path); err != nil {
			return 0, types.New(types.ErrWAL, "WAL.Append", err)
		}
	}
	first.records++
	return first.id, nil
}

// cursor addresses one block of the log: segment index and block index.
type cursor struct {
	seg   int
	block uint64
}

// normalize moves the cursor past exhausted segments.
func (w *WAL) normalize(c cursor) cursor {
	for c.seg < len(w.segments) && c.block >= w.segments[c.seg].curBlocks {
		c.seg++
		c.block = 0
	}
	return c
}

func (w *WAL) advance(c cursor) cursor {
	c.block++
	return w.normalize(c)
}

// readRecordAt reads the record whose first fragment is at c and returns it
// together with the cursor just past its last fragment.
func (w *WAL) readRecordAt(c cursor) (*Record, cursor, error) {
	op := "WAL.readRecordAt"
	typ, payload, err := w.segments[c.seg].readFragment(c.block)
	if err != nil {
		return nil, c, err
	}
	if typ != RecordTypeFull && typ != RecordTypeFirst {
		return nil, c, types.New(types.ErrCorruptedData, op, fmt.Errorf("record starts with a continuation fragment"))
	}
	complete := append([]byte(nil), payload...)
	cur := w.advance(c)

	for typ != RecordTypeFull && typ != RecordTypeLast {
		if cur.seg >= len(w.segments) {
			return nil, c, types.New(types.ErrCorruptedData, op, fmt.Errorf("incomplete record at end of log"))
		}
		if cur.seg != c.seg && w.segments[cur.seg].id != w.segments[cur.seg-1].id+1 {
			return nil, c, types.New(types.ErrCorruptedData, op, fmt.Errorf("record continues into a missing segment"))
		}
		typ, payload, err = w.segments[cur.seg].readFragment(cur.block)
		if err != nil {
			return nil, c, err
		}
		if typ != RecordTypeMiddle && typ != RecordTypeLast {
			return nil, c, types.New(types.ErrCorruptedData, op, fmt.Errorf("unexpected fragment type %d", typ))
		}
		complete = append(complete, payload...)
		cur = w.advance(cur)
	}

	rec, err := Decode(complete)
	if err != nil {
		return nil, c, err
	}
	return rec, cur, nil
}

// Replay reads all records from all segments in segment ID order.
func (w *WAL) Replay() ([]types.Record, error) {
	logged, err := w.ReplayWithSegments()
	if err != nil {
		return nil, err
	}
	out := make([]types.Record, len(logged))
	for i, lr := range logged {
		out[i] = lr.Record
	}
	return out, nil
}

// ReplayWithSegments reads every intact record, tagging each with the ID of
// the segment that holds its first fragment. Corrupted or incomplete records
// (e.g. a torn final write) are skipped: reading resumes at the next block.
func (w *WAL) ReplayWithSegments() ([]LoggedRecord, error) {
	var out []LoggedRecord
	for _, seg := range w.segments {
		seg.records = 0
	}

	c := w.normalize(cursor{})
	for c.seg < len(w.segments) {
		rec, next, err := w.readRecordAt(c)
		if err != nil {
			c = w.advance(c)
			continue
		}
		seg := w.segments[c.seg]
		for _, r := range rec.Records() {
			out = append(out, LoggedRecord{Record: r, SegmentID: seg.id})
		}
		seg.records++
		c = next
	}
	return out, nil
}

// TruncateByLowWaterMark deletes every segment whose ID is strictly less than
// lowWaterMark. The caller guarantees that all records in those segments are
// persisted in SSTables. If the active segment itself is below the mark, a new
// empty active segment is started first.
func (w *WAL) TruncateByLowWaterMark(lowWaterMark int) error {
	if w.activeSeg.id < lowWaterMark {
		w.rotate()
	}

	var remaining []*Segment
	for _, seg := range w.segments {
		if seg.id < lowWaterMark {
			if err := w.blockManager.DeleteFile(seg.path); err != nil {
				return types.New(types.ErrWAL, "TruncateByLowWaterMark",
					fmt.Errorf("failed to remove segment %d: %w", seg.id, err))
			}
			continue
		}
		remaining = append(remaining, seg)
	}

	w.segments = remaining
	w.activeSeg = remaining[len(remaining)-1]
	return nil
}

// Close closes the WAL. Every write is already durable, so nothing is buffered.
func (w *WAL) Close() error { return nil }

// GetSegments returns the list of all segments (for inspection/testing)
func (w *WAL) GetSegments() []*Segment { return w.segments }

// SegmentInfo holds metadata about a single segment
type SegmentInfo struct {
	ID        int
	CurBlocks uint64
	MaxBlocks uint64
	Records   uint64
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
		Records:   seg.records,
	}
}
