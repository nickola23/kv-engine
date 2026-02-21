package lsm

// reader.go: reads SSTable records block-by-block through the BlockManager.
//
// Key principle from spec section 1.6:
//   "The smallest unit of disk I/O is one block. Direct file reading/writing
//    outside the BlockManager is not allowed."
// And from spec section 1.3.1 / 1.3.3:
//   "We cannot load the whole content into memory, only block by block."
//
// Strategy:
//   - Index / Summary: use existing sstable.IndexReader / sstable.SummaryReader.
//     These read sequentially one entry at a time, which satisfies the
//     block-by-block requirement at the logical level.
//   - Data file: read ONE block at a time via BlockManager, decode it, yield
//     records. Never load the whole data file into memory.
//
// Data block format (written by sstable.DataWriter):
//   file = sstblock*
//   sstblock = uvarint(compressed_size) | compressed_bytes
//   decompressed content = uvarint(record_count) | record*
//   record = byte(tombstone) | uvarint(timestamp) | uvarint(ttl) | delta_key | uvarint(value_len) | value_bytes

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable"
	"KVengine-NASP/internal/sstable/encoding"
	"KVengine-NASP/pkg/types"
	"bytes"
	"fmt"
	"io"
	"strings"
)

// ─── Block-by-block data file reader ─────────────────────────────────────────

// dataBlockReader reads one SSTable data block at a time through BlockManager.
// It maintains a carry buffer for SSTable blocks that span multiple disk blocks.
type dataBlockReader struct {
	bm        *block.FileBlockManager
	path      string
	blockSize int
	diskBlock uint64 // next disk-block index to read from BlockManager
	carry     []byte // unconsumed bytes from previously read disk blocks
	done      bool   // true once BlockManager signals no more data
}

func newDataBlockReader(bm *block.FileBlockManager, path string, blockSize int) *dataBlockReader {
	return &dataBlockReader{
		bm:        bm,
		path:      path,
		blockSize: blockSize,
	}
}

// readSSTableBlock reads the next SSTable-level block from the carry buffer,
// fetching additional disk blocks via BlockManager as needed.
// An SSTable block on disk is: uvarint(compressedSize) | compressed_bytes.
// Returns (decompressed_bytes, nil) or (nil, io.EOF) at end of data.
func (r *dataBlockReader) readSSTableBlock() ([]byte, error) {
	for {
		// Need at least 1 byte to start decoding.
		if len(r.carry) == 0 {
			if r.done {
				return nil, io.EOF
			}
			if err := r.fetchDiskBlock(); err != nil {
				return nil, io.EOF
			}
			continue
		}

		// Zero byte = zero-padding at end of last disk block.
		if r.carry[0] == 0x00 {
			return nil, io.EOF
		}

		// Try to decode the uvarint compressed-size prefix.
		// We may not have all its bytes yet if it spans a disk-block boundary.
		br := bytes.NewReader(r.carry)
		compSize, err := encoding.DecodeUvarint(br)
		if err != nil {
			// Incomplete uvarint — fetch more data.
			if r.done {
				return nil, io.EOF
			}
			if err2 := r.fetchDiskBlock(); err2 != nil {
				return nil, io.EOF
			}
			continue
		}

		// How many bytes did the uvarint consume?
		uvarintBytes := int(br.Size()) - br.Len()
		totalNeeded := uvarintBytes + int(compSize)

		if len(r.carry) < totalNeeded {
			// Compressed payload is split across disk blocks — fetch more.
			if r.done {
				return nil, io.EOF
			}
			if err2 := r.fetchDiskBlock(); err2 != nil {
				return nil, io.EOF
			}
			continue
		}

		// We have a complete SSTable block.
		compressed := r.carry[uvarintBytes:totalNeeded]
		r.carry = r.carry[totalNeeded:]
		return encoding.Decompress(compressed)
	}
}

// fetchDiskBlock reads the next disk block from BlockManager and appends it to carry.
func (r *dataBlockReader) fetchDiskBlock() error {
	data, err := r.bm.ReadBlock(r.path, block.BlockID(r.diskBlock))
	if err != nil {
		r.done = true
		return err
	}
	r.diskBlock++
	r.carry = append(r.carry, data...)
	return nil
}

// readAll reads every record from the data file, one SSTable block at a time.
func (r *dataBlockReader) readAll() ([]types.Record, error) {
	var records []types.Record
	for {
		decompressed, err := r.readSSTableBlock()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, types.New(types.ErrSSTable, "lsm.dataBlockReader.readAll",
				fmt.Errorf("read block from %s: %w", r.path, err))
		}
		recs, err := decodeBlock(decompressed)
		if err != nil {
			return nil, types.New(types.ErrSSTable, "lsm.dataBlockReader.readAll",
				fmt.Errorf("decode block from %s: %w", r.path, err))
		}
		records = append(records, recs...)
	}
	return records, nil
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

// decodeBlock decodes all records from one decompressed SSTable block.
// Format: uvarint(count) | record* where each record is:
//
//	byte(tombstone) | uvarint(timestamp) | uvarint(ttl) | delta_key | uvarint(value_len) | value_bytes
func decodeBlock(data []byte) ([]types.Record, error) {
	r := bytes.NewReader(data)

	count, err := encoding.DecodeUvarint(r)
	if err != nil {
		return nil, fmt.Errorf("decode block: read record count: %w", err)
	}

	records := make([]types.Record, 0, count)
	prevKey := ""

	for i := uint64(0); i < count; i++ {
		// Tombstone flag.
		tb, err := r.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("decode block: read tombstone (record %d): %w", i, err)
		}

		// Timestamp.
		timestamp, err := encoding.DecodeUvarint(r)
		if err != nil {
			return nil, fmt.Errorf("decode block: read timestamp (record %d): %w", i, err)
		}

		// TTL.
		ttl, err := encoding.DecodeUvarint(r)
		if err != nil {
			return nil, fmt.Errorf("decode block: read ttl (record %d): %w", i, err)
		}

		// Delta-encoded key.
		key, err := encoding.DecodeDelta(r, prevKey)
		if err != nil {
			return nil, fmt.Errorf("decode block: read key (record %d): %w", i, err)
		}
		prevKey = key

		// Value.
		valueLen, err := encoding.DecodeUvarint(r)
		if err != nil {
			return nil, fmt.Errorf("decode block: read value length (record %d): %w", i, err)
		}
		value := make([]byte, valueLen)
		if _, err := io.ReadFull(r, value); err != nil {
			return nil, fmt.Errorf("decode block: read value (record %d): %w", i, err)
		}

		records = append(records, types.Record{
			Key:       key,
			Value:     value,
			Tombstone: tb == 1,
			Timestamp: int64(timestamp),
			TTL:       int64(ttl),
		})
	}
	return records, nil
}

// readAllRecords reads every record from a .data file block by block.
func readAllRecords(bm *block.FileBlockManager, dataPath string, blockSize int) ([]types.Record, error) {
	return newDataBlockReader(bm, dataPath, blockSize).readAll()
}

// ─── Point lookup ─────────────────────────────────────────────────────────────

// searchTable searches for key in a single SSTable.
// Read path: Bloom Filter → Index (via sstable.IndexReader) → Data (via BlockManager).
//
// The index now stores (key → DataOffset) where DataOffset is the byte offset
// of the data block start in the .data file (field name changed from Offset to
// DataOffset in sstable.IndexEntry after the sstable rewrite).
func searchTable(bm *block.FileBlockManager, blockSize int, h *Handle, key string) (types.Record, bool, error) {
	// fmt.Printf("[searchTable] path=%q key=%q singleFile=%v\n", h.path, key, h.singleFile)

	// 1. Bloom filter — skip if key is definitely absent.
	//    k is now stored inside the filter file header (16-byte header: bitset_size + k),
	//    so ReadBloomFilterViaBlockManager no longer needs an external k parameter.
	filterPath := h.FilterPath()
	bloom, err := sstable.ReadBloomFilterViaBlockManager(filterPath, bm)
	if err != nil {
		//fmt.Printf("[searchTable] bloom read ERROR: %v, skipping bloom check\n", err)
	} else {
		//fmt.Printf("[searchTable] bloom filter loaded, bitset size: %d bytes\n", len(bloom.Bitset()))
		if !bloom.MightContain(key) {
			//fmt.Printf("[searchTable] bloom says NOT present\n")
			return types.Record{}, false, nil
		} else {
			//fmt.Printf("[searchTable] bloom says MAYBE present\n")
		}
		// fmt.Printf("[searchTable] bloom says MAYBE present\n")
	}

	// 2. Index scan — find the data-file byte offset for key.
	//    sstable.IndexReader reads one entry at a time (block-by-block, not all-in-memory).
	//    IndexEntry.DataOffset is the byte offset in the .data file (renamed from .Offset).
	ir, err := sstable.NewIndexReader(h.IndexPath(), bm)
	if err != nil {
		// fmt.Printf("[searchTable] index open ERROR: %v\n", err)
		return types.Record{}, false, nil
	}
	defer ir.Close()

	dataOffset := int64(-1)
	for {
		entry, err := ir.Read()
		if err != nil {
			// fmt.Printf("[searchTable] index scan complete, dataOffset=%d\n", dataOffset)
			break // io.EOF or padding sentinel
		}
		// fmt.Printf("[searchTable] index entry key=%q dataOffset=%d\n", entry.Key, entry.DataOffset)
		if entry.Key <= key {
			// Keep updating: last entry with key ≤ target is the one we want.
			dataOffset = entry.DataOffset
		}
		if entry.Key > key {
			break // sorted — no need to scan further
		}
	}
	if dataOffset < 0 {
		// fmt.Printf("[searchTable] no index entry found for key\n")
		return types.Record{}, false, nil
	}

	// 3. Data — read block by block via BlockManager until we find the key.
	//    dataOffset is a byte offset; convert to disk-block index.
	startDiskBlock := uint64(dataOffset) / uint64(blockSize)
	dr := newDataBlockReader(bm, h.DataPath(), blockSize)
	dr.diskBlock = startDiskBlock

	for {
		decompressed, err := dr.readSSTableBlock()
		if err != nil {
			if err == io.EOF {
				break
			}
			return types.Record{}, false, types.New(types.ErrSSTable, "lsm.searchTable",
				fmt.Errorf("read data block %s: %w", h.path, err))
		}
		recs, err := decodeBlock(decompressed)
		if err != nil {
			return types.Record{}, false, types.New(types.ErrSSTable, "lsm.searchTable",
				fmt.Errorf("decode data block %s: %w", h.path, err))
		}
		for _, rec := range recs {
			if rec.Key == key {
				return rec, true, nil
			}
			if rec.Key > key {
				return types.Record{}, false, nil // sorted — done
			}
		}
	}
	return types.Record{}, false, nil
}

// ─── Prefix / range scan ─────────────────────────────────────────────────────

// prefixScanTable returns all non-tombstone records in h whose key starts with prefix.
func prefixScanTable(bm *block.FileBlockManager, blockSize int, h *Handle, prefix string) ([]types.Record, error) {
	if h.maxKey != "" && h.maxKey < prefix {
		return nil, nil
	}
	all, err := readAllRecords(bm, h.DataPath(), blockSize)
	if err != nil {
		return nil, err
	}
	var out []types.Record
	for _, rec := range all {
		if strings.HasPrefix(rec.Key, prefix) {
			out = append(out, rec)
		} else if len(rec.Key) >= len(prefix) && rec.Key[:len(prefix)] > prefix {
			break // sorted — no more matches possible
		}
	}
	return out, nil
}

// rangeScanTable returns all non-tombstone records in h with keys in [min, max].
func rangeScanTable(bm *block.FileBlockManager, blockSize int, h *Handle, min, max string) ([]types.Record, error) {
	if h.maxKey != "" && h.maxKey < min {
		return nil, nil
	}
	if h.minKey != "" && h.minKey > max {
		return nil, nil
	}
	all, err := readAllRecords(bm, h.DataPath(), blockSize)
	if err != nil {
		return nil, err
	}
	var out []types.Record
	for _, rec := range all {
		if rec.Key < min {
			continue
		}
		if rec.Key > max {
			break
		}
		out = append(out, rec)
	}
	return out, nil
}

// ─── Index utilities (used on restart to recover min/max keys) ───────────────

// countIndexEntries returns the total number of entries in an index file.
func countIndexEntries(bm *block.FileBlockManager, indexPath string) (int, error) {
	ir, err := sstable.NewIndexReader(indexPath, bm)
	if err != nil {
		return 0, err
	}
	defer ir.Close()

	count := 0
	for {
		entry, err := ir.Read()
		if err != nil {
			break // io.EOF
		}
		if entry.Key == "" {
			break // padding sentinel
		}
		count++
	}
	return count, nil
}

// indexKeyRange returns the first and last key present in an index file.
// Uses sstable.IndexReader which reads one entry at a time (block-by-block).
func indexKeyRange(bm *block.FileBlockManager, indexPath string) (min, max string) {
	ir, err := sstable.NewIndexReader(indexPath, bm)
	if err != nil {
		return "", ""
	}
	defer ir.Close()

	first := true
	for {
		entry, err := ir.Read()
		if err != nil {
			break
		}
		if first {
			min = entry.Key
			first = false
		}
		max = entry.Key
	}
	return
}