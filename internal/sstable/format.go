// Package sstable implements the on-disk Sorted String Table.
//
// An SSTable consists of five sections:
//
//	data    – records grouped into chunks; every chunk starts on a block boundary
//	          and may span several blocks (so values larger than a block work).
//	          chunk  = uvarint(payloadLen) | flags(1B) | payload
//	          payload (optionally gzip compressed) = count | record*
//	          record = tombstone(1B) | timestamp | ttl | key | valueLen | value
//	          (keys are delta encoded against the previous key of the chunk when
//	          DeltaEncoding is on; integers are varints when VarintEncoding is on)
//	index   – one entry per record: keyLen | key | chunkOffset
//	summary – minKey | maxKey, then every SummaryStep-th index entry: keyLen | key | indexOffset
//	filter  – bloom filter over all keys
//	merkle  – SHA-256 leaf per data block (root is recomputed on load)
//
// Single-file layout (<base>.sst): block 0 holds the header, sections follow,
// each starting on a block boundary. Multi-file layout: <base>.meta holds the
// header and every section lives in its own file (<base>.data, <base>.index …).
// The header is written last, so a table without a valid header is incomplete.
//
// Every read and write goes through the Block Manager.
package sstable

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/pkg/types"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

type sectionID int

const (
	secData sectionID = iota
	secIndex
	secSummary
	secFilter
	secMerkle
	numSections
)

var sectionNames = [numSections]string{"data", "index", "summary", "filter", "merkle"}

const (
	headerMagic   = "KVSST002"
	headerVersion = 1
	headerSize    = 8 + 1 + 1 + 4 + 8 + int(numSections)*16

	flagCompression = 1 << 0
	flagDelta       = 1 << 1
	flagVarint      = 1 << 2
	flagSingleFile  = 1 << 3

	chunkFlagCompressed = 1 << 0
)

// File-name suffixes.
const (
	SingleFileSuffix = ".sst"
	MetaSuffix       = ".meta"
)

type sectionInfo struct {
	start  uint64 // first block of the section within its file
	length uint64 // logical length in bytes
}

type header struct {
	flags       byte
	blockSize   uint32
	recordCount uint64
	sections    [numSections]sectionInfo
}

func (h header) has(flag byte) bool { return h.flags&flag != 0 }

func (h header) encode() []byte {
	buf := make([]byte, headerSize)
	copy(buf[0:8], headerMagic)
	buf[8] = headerVersion
	buf[9] = h.flags
	binary.LittleEndian.PutUint32(buf[10:14], h.blockSize)
	binary.LittleEndian.PutUint64(buf[14:22], h.recordCount)
	off := 22
	for _, s := range h.sections {
		binary.LittleEndian.PutUint64(buf[off:off+8], s.start)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], s.length)
		off += 16
	}
	return buf
}

func decodeHeader(data []byte) (header, error) {
	var h header
	if len(data) < headerSize || string(data[0:8]) != headerMagic {
		return h, errors.New("missing or invalid SSTable header")
	}
	if data[8] != headerVersion {
		return h, fmt.Errorf("unsupported SSTable version %d", data[8])
	}
	h.flags = data[9]
	h.blockSize = binary.LittleEndian.Uint32(data[10:14])
	h.recordCount = binary.LittleEndian.Uint64(data[14:22])
	off := 22
	for i := range h.sections {
		h.sections[i].start = binary.LittleEndian.Uint64(data[off : off+8])
		h.sections[i].length = binary.LittleEndian.Uint64(data[off+8 : off+16])
		off += 16
	}
	return h, nil
}

// Options controls how a table is written.
type Options struct {
	SingleFile         bool
	CompressionEnabled bool
	DeltaEncoding      bool
	VarintEncoding     bool
	ChunkSize          int // target uncompressed chunk size in bytes
	SummaryStep        int
	ExpectedRecords    int // used to size the bloom filter
}

// OptionsFromConfig derives writer options from the SSTable configuration.
func OptionsFromConfig(cfg config.SSTableConfig) Options {
	chunk := cfg.BlockSizeKB*1024 - 16
	if chunk < 256 {
		chunk = 256
	}
	step := cfg.SummaryStep
	if step <= 0 {
		step = 1
	}
	return Options{
		SingleFile:         cfg.SingleFile,
		CompressionEnabled: cfg.CompressionEnabled,
		DeltaEncoding:      cfg.DeltaEncoding,
		VarintEncoding:     cfg.VarintEncoding,
		ChunkSize:          chunk,
		SummaryStep:        step,
	}
}

// codec encodes integers either as varints or as fixed 8-byte values.
type codec struct {
	varint bool
	delta  bool
}

func (c codec) putUint(w *bytes.Buffer, v uint64) {
	if c.varint {
		var tmp [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(tmp[:], v)
		w.Write(tmp[:n])
		return
	}
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], v)
	w.Write(tmp[:])
}

func (c codec) getUint(r io.ByteReader) (uint64, error) {
	if c.varint {
		return binary.ReadUvarint(r)
	}
	var v uint64
	for i := 0; i < 8; i++ {
		b, err := r.ReadByte()
		if err != nil {
			if err == io.EOF && i > 0 {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		v |= uint64(b) << (8 * i)
	}
	return v, nil
}

type byteReader interface {
	io.Reader
	io.ByteReader
}

// readBytes reads a length-prefixed byte string.
func (c codec) readBytes(r byteReader, maxLen uint64) ([]byte, error) {
	n, err := c.getUint(r)
	if err != nil {
		return nil, err
	}
	if n > maxLen {
		return nil, errors.New("length prefix exceeds section size")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	return b, nil
}

func (c codec) putBytes(w *bytes.Buffer, b []byte) {
	c.putUint(w, uint64(len(b)))
	w.Write(b)
}

func commonPrefix(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func (c codec) encodeRecord(w *bytes.Buffer, prevKey string, rec types.Record) {
	if rec.Tombstone {
		w.WriteByte(1)
	} else {
		w.WriteByte(0)
	}
	c.putUint(w, uint64(rec.Timestamp))
	c.putUint(w, uint64(rec.TTL))
	if c.delta {
		p := commonPrefix(prevKey, rec.Key)
		c.putUint(w, uint64(p))
		c.putBytes(w, []byte(rec.Key[p:]))
	} else {
		c.putBytes(w, []byte(rec.Key))
	}
	c.putBytes(w, rec.Value)
}

func (c codec) decodeRecord(r *bytes.Reader, prevKey string) (types.Record, error) {
	var rec types.Record
	tb, err := r.ReadByte()
	if err != nil {
		return rec, err
	}
	ts, err := c.getUint(r)
	if err != nil {
		return rec, err
	}
	ttl, err := c.getUint(r)
	if err != nil {
		return rec, err
	}
	limit := uint64(r.Len())
	if c.delta {
		p, err := c.getUint(r)
		if err != nil {
			return rec, err
		}
		if p > uint64(len(prevKey)) {
			return rec, errors.New("delta prefix longer than previous key")
		}
		suffix, err := c.readBytes(r, limit)
		if err != nil {
			return rec, err
		}
		rec.Key = prevKey[:p] + string(suffix)
	} else {
		key, err := c.readBytes(r, limit)
		if err != nil {
			return rec, err
		}
		rec.Key = string(key)
	}
	value, err := c.readBytes(r, limit)
	if err != nil {
		return rec, err
	}
	rec.Tombstone = tb == 1
	rec.Timestamp = int64(ts)
	rec.TTL = int64(ttl)
	if !rec.Tombstone {
		rec.Value = value
	}
	return rec, nil
}
