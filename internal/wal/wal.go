package wal

import (
	"bytes"
	"fmt"
	"io"
	"os"

	"your_project/types" // ovo je tvoj paket sa EngineError
)

// WAL represents a Write-Ahead Log manager.
type WAL struct {
	dir       string
	blockSize int
	blocks    int
	segmentID int
	activeSeg *Segment
}

// NewWAL initializes a new WAL instance and opens the first segment.
func NewWAL(dir string, blockSize int, blocksPerSegment int) (*WAL, error) {
	// Ensure WAL directory exists
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, types.New(types.ErrWAL, "mkdir", err)
	}

	// Open initial segment (segment 0)
	seg, err := OpenSegment(dir, 0, blockSize, blocksPerSegment)
	if err != nil {
		return nil, types.New(types.ErrWAL, "open segment 0", err)
	}

	return &WAL{
		dir:       dir,
		blockSize: blockSize,
		blocks:    blocksPerSegment,
		activeSeg: seg,
	}, nil
}

// rotate closes the current segment and opens a new one.
func (w *WAL) rotate() error {
	if w.activeSeg != nil {
		if err := w.activeSeg.Close(); err != nil {
			return types.New(types.ErrWAL, "close segment", err)
		}
	}

	w.segmentID++

	seg, err := OpenSegment(w.dir, w.segmentID, w.blockSize, w.blocks)
	if err != nil {
		return types.New(types.ErrWAL, "open new segment", err)
	}

	w.activeSeg = seg
	return nil
}

// Append writes data to the WAL.
func (w *WAL) Append(data []byte) error {
	maxPayload := w.blockSize - 9

	if len(data) <= maxPayload {
		rec := NewRecord(RecordFull, data)
		buf := new(bytes.Buffer)
		if err := rec.Write(buf); err != nil {
			return types.New(types.ErrWAL, "serialize record", err)
		}

		if w.activeSeg.Remaining() < buf.Len() {
			if err := w.activeSeg.PadBlock(); err != nil {
				return types.New(types.ErrWAL, "pad block", err)
			}
			if err := w.rotate(); err != nil {
				return err
			}
		}

		if err := w.activeSeg.Write(buf.Bytes()); err != nil {
			return types.New(types.ErrWAL, "write record", err)
		}
		return nil
	}

	// Fragmented write
	offset := 0
	first := true

	for offset < len(data) {
		chunk := min(maxPayload, len(data)-offset)
		var t byte

		if first {
			t = RecordFirst
			first = false
		} else if offset+chunk == len(data) {
			t = RecordLast
		} else {
			t = RecordMiddle
		}

		rec := NewRecord(t, data[offset:offset+chunk])
		buf := new(bytes.Buffer)
		if err := rec.Write(buf); err != nil {
			return types.New(types.ErrWAL, "serialize fragment", err)
		}

		if w.activeSeg.Remaining() < buf.Len() {
			if err := w.activeSeg.PadBlock(); err != nil {
				return types.New(types.ErrWAL, "pad block", err)
			}
			if err := w.rotate(); err != nil {
				return err
			}
		}

		if err := w.activeSeg.Write(buf.Bytes()); err != nil {
			return types.New(types.ErrWAL, "write fragment", err)
		}

		offset += chunk
	}

	return nil
}

// Replay replays all WAL segments from disk and reconstructs records.
func (w *WAL) Replay(fn func([]byte)) error {
	for i := 0; ; i++ {
		path := fmt.Sprintf("%s/segment-%06d.wal", w.dir, i)
		f, err := os.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil // kraj WAL-a
			}
			return types.New(types.ErrWAL, "open segment for replay", err)
		}

		var buffer []byte

		for {
			rec, err := ReadRecord(f)
			if err == io.EOF {
				break
			}
			if err != nil {
				return types.New(types.ErrCorruptedData, "read record", err)
			}

			switch rec.Type {
			case RecordFull:
				fn(rec.Data)
			case RecordFirst:
				buffer = rec.Data
			case RecordMiddle:
				buffer = append(buffer, rec.Data...)
			case RecordLast:
				buffer = append(buffer, rec.Data...)
				fn(buffer)
			}
		}

		if err := f.Close(); err != nil {
			return types.New(types.ErrIO, "close segment", err)
		}
	}
}

// min helper
func min(a, b int) int {
	if a < b {
		return a
	}
	return b

	
}
// Truncate removes all WAL segments up to the specified LSN.
// In our simplified WAL, we assume each segment has sequential LSNs
// and that LSN is represented by the segment ID for simplicity.
func (w *WAL) Truncate(uptoLSN uint64) error {
	for i := 0; i <= int(uptoLSN); i++ {
		path := fmt.Sprintf("%s/segment-%06d.wal", w.dir, i)

		if _, err := os.Stat(path); os.IsNotExist(err) {
			// Segment ne postoji, može da se preskoči
			continue
		} else if err != nil {
			return types.New(types.ErrIO, "stat segment", err)
		}

		if err := os.Remove(path); err != nil {
			return types.New(types.ErrIO, "remove segment", err)
		}
	}

	return nil
}
