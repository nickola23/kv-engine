package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// Table is a read handle for one immutable SSTable.
type Table struct {
	bm     *block.FileBlockManager
	base   string
	single bool
	hdr    header
	codec  codec

	once   sync.Once
	bloom  *BloomFilter
	minKey string
	maxKey string
	optErr error
}

// TableExists reports which layout (if any) exists for basePath.
func TableExists(basePath string) (single bool, ok bool) {
	if _, err := os.Stat(basePath + SingleFileSuffix); err == nil {
		return true, true
	}
	if _, err := os.Stat(basePath + MetaSuffix); err == nil {
		return false, true
	}
	return false, false
}

// OpenTable opens the table rooted at basePath, detecting its layout.
func OpenTable(bm *block.FileBlockManager, basePath string) (*Table, error) {
	op := "sstable.OpenTable"
	single, ok := TableExists(basePath)
	if !ok {
		return nil, types.New(types.ErrSSTable, op, fmt.Errorf("no SSTable at %s", basePath))
	}
	t := &Table{bm: bm, base: basePath, single: single}

	raw, err := bm.ReadBlock(t.headerPath(), 0)
	if err != nil {
		return nil, types.New(types.ErrSSTable, op, err)
	}
	hdr, err := decodeHeader(raw)
	if err != nil {
		return nil, types.New(types.ErrCorruptedData, op, fmt.Errorf("%s: %w", basePath, err))
	}
	if uint64(hdr.blockSize) != bm.BlockSize() {
		return nil, types.New(types.ErrInvalidConfig, op,
			fmt.Errorf("%s was written with block size %d, engine uses %d", basePath, hdr.blockSize, bm.BlockSize()))
	}
	t.hdr = hdr
	t.codec = codec{varint: hdr.has(flagVarint), delta: hdr.has(flagDelta)}
	return t, nil
}

func (t *Table) BasePath() string    { return t.base }
func (t *Table) RecordCount() uint64 { return t.hdr.recordCount }
func (t *Table) SingleFile() bool    { return t.single }

func (t *Table) headerPath() string {
	if t.single {
		return t.base + SingleFileSuffix
	}
	return t.base + MetaSuffix
}

func (t *Table) sectionPath(id sectionID) string {
	if t.single {
		return t.base + SingleFileSuffix
	}
	return t.base + "." + sectionNames[id]
}

// sectionFiles lists the files that hold section data.
func (t *Table) sectionFiles() []string {
	if t.single {
		return []string{t.base + SingleFileSuffix}
	}
	out := make([]string, 0, numSections)
	for id := sectionID(0); id < numSections; id++ {
		out = append(out, t.sectionPath(id))
	}
	return out
}

// Files lists every file belonging to the table, header file first (deleting
// in this order makes a partially deleted table look incomplete, never valid).
func (t *Table) Files() []string {
	if t.single {
		return []string{t.base + SingleFileSuffix}
	}
	return append([]string{t.base + MetaSuffix}, t.sectionFiles()...)
}

// DiskSize is the number of bytes the table occupies on disk.
func (t *Table) DiskSize() int64 {
	var total int64
	for _, f := range t.Files() {
		if info, err := os.Stat(f); err == nil {
			total += info.Size()
		}
	}
	return total
}

// Delete removes all files of the table (and their cached blocks).
func (t *Table) Delete() error {
	var firstErr error
	for _, f := range t.Files() {
		if err := t.bm.DeleteFile(f); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (t *Table) reader(id sectionID) *streamReader {
	s := t.hdr.sections[id]
	return newStreamReader(t.bm, t.sectionPath(id), s.start, s.length)
}

func (t *Table) readSection(id sectionID) ([]byte, error) {
	r := t.reader(id)
	buf := make([]byte, t.hdr.sections[id].length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, types.New(types.ErrSSTable, "sstable.readSection",
			fmt.Errorf("%s section of %s: %w", sectionNames[id], t.base, err))
	}
	return buf, nil
}

// loadMeta reads the bloom filter and the summary's key range once.
func (t *Table) loadMeta() error {
	t.once.Do(func() {
		raw, err := t.readSection(secFilter)
		if err != nil {
			t.optErr = err
			return
		}
		bloom, err := DeserializeBloomFilter(raw)
		if err != nil {
			t.optErr = types.New(types.ErrCorruptedData, "sstable.loadMeta", err)
			return
		}
		sr := t.reader(secSummary)
		limit := t.hdr.sections[secSummary].length
		minKey, err := t.codec.readBytes(sr, limit)
		if err != nil {
			t.optErr = types.New(types.ErrCorruptedData, "sstable.loadMeta", err)
			return
		}
		maxKey, err := t.codec.readBytes(sr, limit)
		if err != nil {
			t.optErr = types.New(types.ErrCorruptedData, "sstable.loadMeta", err)
			return
		}
		t.bloom, t.minKey, t.maxKey = bloom, string(minKey), string(maxKey)
	})
	return t.optErr
}

// KeyRange returns the smallest and largest key stored in the table.
func (t *Table) KeyRange() (string, string, error) {
	if err := t.loadMeta(); err != nil {
		return "", "", err
	}
	return t.minKey, t.maxKey, nil
}

// seekIndex finds the first index entry whose key is >= target.
// The summary narrows the part of the index that has to be scanned.
func (t *Table) seekIndex(target string) (string, uint64, bool, error) {
	op := "sstable.seekIndex"
	sr := t.reader(secSummary)
	slen := t.hdr.sections[secSummary].length
	if _, err := t.codec.readBytes(sr, slen); err != nil { // min key
		return "", 0, false, types.New(types.ErrCorruptedData, op, err)
	}
	if _, err := t.codec.readBytes(sr, slen); err != nil { // max key
		return "", 0, false, types.New(types.ErrCorruptedData, op, err)
	}
	indexOffset := uint64(0)
	for sr.Remaining() > 0 {
		k, err := t.codec.readBytes(sr, slen)
		if err != nil {
			return "", 0, false, types.New(types.ErrCorruptedData, op, err)
		}
		off, err := t.codec.getUint(sr)
		if err != nil {
			return "", 0, false, types.New(types.ErrCorruptedData, op, err)
		}
		if string(k) > target {
			break
		}
		indexOffset = off
	}

	ir := t.reader(secIndex)
	ilen := t.hdr.sections[secIndex].length
	if indexOffset > ilen {
		return "", 0, false, types.New(types.ErrCorruptedData, op, errors.New("summary points past index"))
	}
	ir.Seek(indexOffset)
	for ir.Remaining() > 0 {
		k, err := t.codec.readBytes(ir, ilen)
		if err != nil {
			return "", 0, false, types.New(types.ErrCorruptedData, op, err)
		}
		off, err := t.codec.getUint(ir)
		if err != nil {
			return "", 0, false, types.New(types.ErrCorruptedData, op, err)
		}
		if string(k) >= target {
			return string(k), off, true, nil
		}
	}
	return "", 0, false, nil
}

// readChunk decodes the data chunk at offset and returns its records and the
// offset of the following chunk.
func (t *Table) readChunk(r *streamReader, offset uint64) ([]types.Record, uint64, error) {
	op := "sstable.readChunk"
	dlen := t.hdr.sections[secData].length
	if offset >= dlen {
		return nil, 0, io.EOF
	}
	r.Seek(offset)
	plen, err := encoding.DecodeUvarint(r)
	if err != nil {
		return nil, 0, types.New(types.ErrCorruptedData, op, err)
	}
	flags, err := r.ReadByte()
	if err != nil {
		return nil, 0, types.New(types.ErrCorruptedData, op, err)
	}
	if plen > r.Remaining() {
		return nil, 0, types.New(types.ErrCorruptedData, op, fmt.Errorf("chunk at %d overruns data section", offset))
	}
	payload := make([]byte, plen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, 0, types.New(types.ErrCorruptedData, op, err)
	}
	next := alignUp(r.Pos(), uint64(t.hdr.blockSize))

	if flags&chunkFlagCompressed != 0 {
		payload, err = encoding.Decompress(payload)
		if err != nil {
			return nil, 0, types.New(types.ErrCorruptedData, op, err)
		}
	}

	br := bytes.NewReader(payload)
	count, err := t.codec.getUint(br)
	if err != nil || count > uint64(len(payload)) {
		return nil, 0, types.New(types.ErrCorruptedData, op, fmt.Errorf("bad record count in chunk at %d", offset))
	}
	records := make([]types.Record, 0, count)
	prev := ""
	for i := uint64(0); i < count; i++ {
		rec, err := t.codec.decodeRecord(br, prev)
		if err != nil {
			return nil, 0, types.New(types.ErrCorruptedData, op, fmt.Errorf("record %d of chunk at %d: %w", i, offset, err))
		}
		prev = rec.Key
		records = append(records, rec)
	}
	return records, next, nil
}

// Get looks a key up: bloom filter → summary → index → data chunk.
// A tombstone is returned as a found record with Tombstone=true.
func (t *Table) Get(key string) (types.Record, bool, error) {
	if err := t.loadMeta(); err != nil {
		return types.Record{}, false, err
	}
	if !t.bloom.MightContain(key) {
		return types.Record{}, false, nil
	}
	if key < t.minKey || key > t.maxKey {
		return types.Record{}, false, nil
	}
	foundKey, chunkOffset, ok, err := t.seekIndex(key)
	if err != nil || !ok || foundKey != key {
		return types.Record{}, false, err
	}
	records, _, err := t.readChunk(t.reader(secData), chunkOffset)
	if err != nil {
		return types.Record{}, false, err
	}
	for _, rec := range records {
		if rec.Key == key {
			return rec, true, nil
		}
	}
	return types.Record{}, false, types.New(types.ErrCorruptedData, "sstable.Get",
		fmt.Errorf("index points to chunk %d for %q but the key is missing", chunkOffset, key))
}

// Iterator walks the table in key order, one data chunk at a time.
type Iterator struct {
	t      *Table
	r      *streamReader
	next   uint64
	recs   []types.Record
	pos    int
	start  string
	done   bool
	inited bool
}

// NewIterator returns an iterator positioned at the first key >= start.
func (t *Table) NewIterator(start string) *Iterator {
	return &Iterator{t: t, r: t.reader(secData), start: start}
}

// Next returns the next record (tombstones included); ok=false at the end.
func (it *Iterator) Next() (types.Record, bool, error) {
	if it.done {
		return types.Record{}, false, nil
	}
	if !it.inited {
		it.inited = true
		if it.start != "" {
			_, off, ok, err := it.t.seekIndex(it.start)
			if err != nil {
				it.done = true
				return types.Record{}, false, err
			}
			if !ok {
				it.done = true
				return types.Record{}, false, nil
			}
			it.next = off
		}
	}
	for {
		for it.pos < len(it.recs) {
			rec := it.recs[it.pos]
			it.pos++
			if rec.Key >= it.start {
				return rec, true, nil
			}
		}
		recs, next, err := it.t.readChunk(it.r, it.next)
		if err == io.EOF {
			it.done = true
			return types.Record{}, false, nil
		}
		if err != nil {
			it.done = true
			return types.Record{}, false, err
		}
		it.recs, it.pos, it.next = recs, 0, next
	}
}

// Close releases the iterator (nothing is held open between calls).
func (it *Iterator) Close() { it.done = true }

// ValidateMerkle rebuilds the leaf hashes of the data blocks and compares them
// with the stored Merkle tree. Returns (true, -1, nil) if the data is intact,
// otherwise (false, index of the first corrupted block, nil).
func (t *Table) ValidateMerkle() (bool, int, error) {
	raw, err := t.readSection(secMerkle)
	if err != nil {
		return false, -1, err
	}
	stored, err := DeserializeMerkleTree(raw)
	if err != nil {
		return false, -1, types.New(types.ErrCorruptedData, "sstable.ValidateMerkle", err)
	}
	ds := t.hdr.sections[secData]
	blocks := alignUp(ds.length, uint64(t.hdr.blockSize)) / uint64(t.hdr.blockSize)
	leaves := make([][]byte, 0, blocks)
	for i := uint64(0); i < blocks; i++ {
		data, err := t.bm.ReadBlockDirect(t.sectionPath(secData), block.BlockID(ds.start+i))
		if err != nil {
			return false, int(i), nil
		}
		leaves = append(leaves, merkleHash(data))
	}
	actual := NewMerkleTree(leaves)
	if bytes.Equal(actual.Root, stored.Root) && len(actual.Leaves) == len(stored.Leaves) {
		return true, -1, nil
	}
	for i := range leaves {
		if i >= len(stored.Leaves) || !bytes.Equal(leaves[i], stored.Leaves[i]) {
			return false, i, nil
		}
	}
	return false, len(leaves), nil
}

// DeleteTableFiles removes every file that may belong to the table rooted at
// basePath (both layouts), whether or not the table is complete.
func DeleteTableFiles(bm *block.FileBlockManager, basePath string) error {
	paths := []string{basePath + SingleFileSuffix, basePath + MetaSuffix}
	for _, name := range sectionNames {
		paths = append(paths, basePath+"."+name)
	}
	var firstErr error
	for _, p := range paths {
		if err := bm.DeleteFile(p); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
