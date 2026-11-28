package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/pkg/types"
	"fmt"
	"io"
)

// streamWriter turns a sequence of fixed-size blocks (starting at startBlock of
// one file) into an append-only byte stream. Full blocks are handed to the
// Block Manager as soon as they are complete, so memory use stays at one block.
type streamWriter struct {
	bm         *block.FileBlockManager
	path       string
	startBlock uint64
	blockSize  int
	buf        []byte
	blocks     uint64 // blocks already written
	onBlock    func([]byte)
}

func newStreamWriter(bm *block.FileBlockManager, path string, startBlock uint64) *streamWriter {
	bs := int(bm.BlockSize())
	return &streamWriter{bm: bm, path: path, startBlock: startBlock, blockSize: bs, buf: make([]byte, 0, bs)}
}

// Offset is the stream position of the next byte to be written.
func (s *streamWriter) Offset() uint64 {
	return s.blocks*uint64(s.blockSize) + uint64(len(s.buf))
}

// BlocksUsed is the number of blocks the stream occupies once closed.
func (s *streamWriter) BlocksUsed() uint64 {
	if len(s.buf) > 0 {
		return s.blocks + 1
	}
	return s.blocks
}

func (s *streamWriter) emit() error {
	blk := make([]byte, s.blockSize)
	copy(blk, s.buf)
	if err := s.bm.WriteBlock(s.path, block.BlockID(s.startBlock+s.blocks), blk); err != nil {
		return err
	}
	if s.onBlock != nil {
		s.onBlock(blk)
	}
	s.blocks++
	s.buf = s.buf[:0]
	return nil
}

func (s *streamWriter) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		room := s.blockSize - len(s.buf)
		n := len(p)
		if n > room {
			n = room
		}
		s.buf = append(s.buf, p[:n]...)
		p = p[n:]
		written += n
		if len(s.buf) == s.blockSize {
			if err := s.emit(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

// Align pads the current block with zeros so the next write starts on a block boundary.
func (s *streamWriter) Align() error {
	if len(s.buf) == 0 {
		return nil
	}
	return s.emit()
}

// Close writes out the final (zero padded) block.
func (s *streamWriter) Close() error { return s.Align() }

// streamReader reads a byte stream of known length laid out over consecutive
// blocks starting at startBlock. Data is fetched one block at a time through
// the Block Manager (and therefore through the block cache).
type streamReader struct {
	bm         *block.FileBlockManager
	path       string
	startBlock uint64
	blockSize  uint64
	length     uint64
	pos        uint64
	cur        []byte
	curIdx     int64 // index (relative to startBlock) of the block in cur, -1 if none
}

func newStreamReader(bm *block.FileBlockManager, path string, startBlock, length uint64) *streamReader {
	return &streamReader{bm: bm, path: path, startBlock: startBlock, blockSize: bm.BlockSize(), length: length, curIdx: -1}
}

func (r *streamReader) Seek(pos uint64) { r.pos = pos }
func (r *streamReader) Pos() uint64     { return r.pos }
func (r *streamReader) Remaining() uint64 {
	if r.pos >= r.length {
		return 0
	}
	return r.length - r.pos
}

func (r *streamReader) load(idx int64) error {
	if idx == r.curIdx {
		return nil
	}
	data, err := r.bm.ReadBlock(r.path, block.BlockID(r.startBlock+uint64(idx)))
	if err != nil {
		return types.New(types.ErrSSTable, "sstable.streamReader",
			fmt.Errorf("read block %d of %s: %w", r.startBlock+uint64(idx), r.path, err))
	}
	r.cur = data
	r.curIdx = idx
	return nil
}

func (r *streamReader) ReadByte() (byte, error) {
	if r.pos >= r.length {
		return 0, io.EOF
	}
	if err := r.load(int64(r.pos / r.blockSize)); err != nil {
		return 0, err
	}
	b := r.cur[r.pos%r.blockSize]
	r.pos++
	return b, nil
}

func (r *streamReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.pos >= r.length {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && r.pos < r.length {
		if err := r.load(int64(r.pos / r.blockSize)); err != nil {
			return n, err
		}
		off := r.pos % r.blockSize
		avail := r.blockSize - off
		if rem := r.length - r.pos; rem < avail {
			avail = rem
		}
		c := copy(p[n:], r.cur[off:off+avail])
		n += c
		r.pos += uint64(c)
	}
	return n, nil
}

// alignUp rounds pos up to the next multiple of blockSize.
func alignUp(pos, blockSize uint64) uint64 {
	if rem := pos % blockSize; rem != 0 {
		return pos + blockSize - rem
	}
	return pos
}
