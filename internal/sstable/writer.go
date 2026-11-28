package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
	"bytes"
	"errors"
	"fmt"
)

// Writer streams sorted records into a new SSTable.
//
// Data chunks are written to disk as soon as they are full; the index, summary,
// bloom filter and Merkle leaves are accumulated in memory and written after
// the data section, followed by the header.
type Writer struct {
	bm    *block.FileBlockManager
	base  string
	opts  Options
	codec codec

	data      *streamWriter
	dataStart uint64

	chunk      bytes.Buffer // uncompressed records of the current chunk
	chunkCount int
	chunkStart uint64 // stream offset where the current chunk will be written
	chunkPrev  string // previous key inside the chunk (delta encoding)

	index     bytes.Buffer
	summary   bytes.Buffer
	bloomKeys []string
	leaves    [][]byte
	count     uint64
	lastKey   string
	minKey    string
	finished  bool
}

// NewWriter starts a table rooted at basePath (no extension).
func NewWriter(bm *block.FileBlockManager, basePath string, opts Options) (*Writer, error) {
	if bm == nil {
		return nil, types.New(types.ErrSSTable, "sstable.NewWriter", errors.New("block manager cannot be nil"))
	}
	if opts.ChunkSize <= 0 {
		opts.ChunkSize = int(bm.BlockSize()) - 16
	}
	if opts.SummaryStep <= 0 {
		opts.SummaryStep = 1
	}
	w := &Writer{
		bm:    bm,
		base:  basePath,
		opts:  opts,
		codec: codec{varint: opts.VarintEncoding, delta: opts.DeltaEncoding},
	}
	if opts.SingleFile {
		w.dataStart = 1 // block 0 is reserved for the header
		w.data = newStreamWriter(bm, basePath+SingleFileSuffix, 1)
	} else {
		w.data = newStreamWriter(bm, basePath+"."+sectionNames[secData], 0)
	}
	w.data.onBlock = func(b []byte) { w.leaves = append(w.leaves, merkleHash(b)) }
	return w, nil
}

// Count returns the number of records added so far.
func (w *Writer) Count() uint64 { return w.count }

// ApproxSize returns the approximate number of data bytes written so far.
func (w *Writer) ApproxSize() uint64 { return w.data.Offset() + uint64(w.chunk.Len()) }

// Add appends a record. Keys must be strictly increasing.
func (w *Writer) Add(rec types.Record) error {
	if w.finished {
		return types.New(types.ErrSSTable, "sstable.Writer.Add", errors.New("writer already finished"))
	}
	if rec.Key == "" {
		return types.New(types.ErrSSTable, "sstable.Writer.Add", errors.New("empty key"))
	}
	if w.count > 0 && rec.Key <= w.lastKey {
		return types.New(types.ErrSSTable, "sstable.Writer.Add",
			fmt.Errorf("keys out of order: %q after %q", rec.Key, w.lastKey))
	}

	estimate := len(rec.Key) + len(rec.Value) + 40
	if w.chunkCount > 0 && w.chunk.Len()+estimate > w.opts.ChunkSize {
		if err := w.flushChunk(); err != nil {
			return err
		}
	}
	if w.chunkCount == 0 {
		w.chunkStart = w.data.Offset()
		w.chunkPrev = ""
	}

	w.codec.encodeRecord(&w.chunk, w.chunkPrev, rec)
	w.chunkPrev = rec.Key
	w.chunkCount++

	// Summary samples every step-th index entry (and records where it starts).
	if w.count%uint64(w.opts.SummaryStep) == 0 {
		w.codec.putBytes(&w.summary, []byte(rec.Key))
		w.codec.putUint(&w.summary, uint64(w.index.Len()))
	}
	w.codec.putBytes(&w.index, []byte(rec.Key))
	w.codec.putUint(&w.index, w.chunkStart)

	w.bloomKeys = append(w.bloomKeys, rec.Key)
	if w.count == 0 {
		w.minKey = rec.Key
	}
	w.lastKey = rec.Key
	w.count++
	return nil
}

func (w *Writer) flushChunk() error {
	if w.chunkCount == 0 {
		return nil
	}
	var payload bytes.Buffer
	w.codec.putUint(&payload, uint64(w.chunkCount))
	payload.Write(w.chunk.Bytes())

	body := payload.Bytes()
	var flags byte
	if w.opts.CompressionEnabled {
		compressed, err := encoding.Compress(body)
		if err != nil {
			return types.New(types.ErrSSTable, "sstable.Writer.flushChunk", err)
		}
		body = compressed
		flags |= chunkFlagCompressed
	}

	var frame bytes.Buffer
	_ = encoding.EncodeUvarint(&frame, uint64(len(body)))
	frame.WriteByte(flags)
	frame.Write(body)

	if _, err := w.data.Write(frame.Bytes()); err != nil {
		return err
	}
	// The next chunk starts on a fresh block.
	if err := w.data.Align(); err != nil {
		return err
	}

	w.chunk.Reset()
	w.chunkCount = 0
	return nil
}

// Finish writes the remaining sections and the header and returns the opened table.
func (w *Writer) Finish() (*Table, error) {
	op := "sstable.Writer.Finish"
	if w.finished {
		return nil, types.New(types.ErrSSTable, op, errors.New("writer already finished"))
	}
	if w.count == 0 {
		return nil, types.New(types.ErrSSTable, op, errors.New("cannot write an empty SSTable"))
	}
	if err := w.flushChunk(); err != nil {
		return nil, err
	}
	dataLen := w.data.Offset()
	if err := w.data.Close(); err != nil {
		return nil, err
	}
	w.finished = true

	var hdr header
	hdr.blockSize = uint32(w.bm.BlockSize())
	hdr.recordCount = w.count
	if w.opts.CompressionEnabled {
		hdr.flags |= flagCompression
	}
	if w.opts.DeltaEncoding {
		hdr.flags |= flagDelta
	}
	if w.opts.VarintEncoding {
		hdr.flags |= flagVarint
	}
	if w.opts.SingleFile {
		hdr.flags |= flagSingleFile
	}
	hdr.sections[secData] = sectionInfo{start: w.dataStart, length: dataLen}

	// Summary section: min/max keys followed by the sampled entries.
	var summary bytes.Buffer
	w.codec.putBytes(&summary, []byte(w.minKey))
	w.codec.putBytes(&summary, []byte(w.lastKey))
	summary.Write(w.summary.Bytes())

	expected := w.opts.ExpectedRecords
	if expected < int(w.count) {
		expected = int(w.count)
	}
	bloom := NewBloomFilterOptimal(expected, 0.01)
	for _, k := range w.bloomKeys {
		bloom.Add(k)
	}
	merkle := NewMerkleTree(w.leaves)

	contents := [numSections][]byte{
		secIndex:   w.index.Bytes(),
		secSummary: summary.Bytes(),
		secFilter:  bloom.Serialize(),
		secMerkle:  merkle.Serialize(),
	}

	nextBlock := w.dataStart + w.data.BlocksUsed()
	for id := secIndex; id < numSections; id++ {
		path := w.base + "." + sectionNames[id]
		start := uint64(0)
		if w.opts.SingleFile {
			path = w.base + SingleFileSuffix
			start = nextBlock
		}
		sw := newStreamWriter(w.bm, path, start)
		if _, err := sw.Write(contents[id]); err != nil {
			return nil, err
		}
		if err := sw.Close(); err != nil {
			return nil, err
		}
		hdr.sections[id] = sectionInfo{start: start, length: uint64(len(contents[id]))}
		nextBlock = start + sw.BlocksUsed()
	}

	t := &Table{bm: w.bm, base: w.base, single: w.opts.SingleFile}
	// Make every section durable before the header marks the table complete.
	for _, p := range t.sectionFiles() {
		if err := w.bm.Sync(p); err != nil {
			return nil, err
		}
	}
	if err := w.bm.WriteBlock(t.headerPath(), 0, hdr.encode()); err != nil {
		return nil, err
	}
	if err := w.bm.Sync(t.headerPath()); err != nil {
		return nil, err
	}

	return OpenTable(w.bm, w.base)
}

// Abort deletes whatever the writer has written so far.
func (w *Writer) Abort() {
	w.finished = true
	_ = DeleteTableFiles(w.bm, w.base)
}
