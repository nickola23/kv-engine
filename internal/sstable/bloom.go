package sstable

import (
	"KVengine-NASP/internal/block"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
)

// BloomFilter is a probabilistic data structure for set membership testing.
// It can report false positives but never false negatives.
//
// On-disk layout (via Block Manager):
//   [8B: uint64 little-endian bitset_size_in_bytes][bitset_bytes...]
//
// The 8-byte size header allows the reader to know exactly how many bytes
// belong to the bitset without relying on file size.
type BloomFilter struct {
	bitset []byte
	k      int // number of hash functions
}

// Bitset returns the raw bitset backing the filter.
func (b *BloomFilter) Bitset() []byte {
	return b.bitset
}

// NewBloomFilter creates a bloom filter with the given bitset size (in bytes)
// and k hash functions.
func NewBloomFilter(sizeBytes int, k int) *BloomFilter {
	return &BloomFilter{
		bitset: make([]byte, sizeBytes),
		k:      k,
	}
}

// NewBloomFilterOptimal creates a bloom filter sized for expectedItems elements
// and the given desired false-positive rate (0 < fpRate < 1).
// Uses the standard formulas:
//   m = -n*ln(p) / (ln(2)^2)   (number of bits)
//   k = (m/n)*ln(2)             (number of hash functions)
func NewBloomFilterOptimal(expectedItems int, fpRate float64) *BloomFilter {
	if expectedItems <= 0 {
		expectedItems = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	n := float64(expectedItems)
	m := math.Ceil(-n * math.Log(fpRate) / (math.Log(2) * math.Log(2)))
	k := math.Round((m / n) * math.Log(2))
	if k < 1 {
		k = 1
	}
	sizeBytes := int(math.Ceil(m / 8))
	return &BloomFilter{
		bitset: make([]byte, sizeBytes),
		k:      int(k),
	}
}

// hash returns a 64-bit hash of key seeded with seed.
func hash(key string, seed uint64) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], seed)
	h.Write(buf[:])
	h.Write([]byte(key))
	return h.Sum64()
}

// Add inserts key into the filter using double hashing.
func (b *BloomFilter) Add(key string) {
	size := uint64(len(b.bitset) * 8)
	h1 := hash(key, 0)
	h2 := hash(key, 1)
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % size
		b.bitset[pos/8] |= 1 << (pos % 8)
	}
}

// MightContain returns false if key is definitely not in the set,
// or true if it might be (with some false-positive probability).
func (b *BloomFilter) MightContain(key string) bool {
	size := uint64(len(b.bitset) * 8)
	h1 := hash(key, 0)
	h2 := hash(key, 1)
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % size
		if (b.bitset[pos/8] & (1 << (pos % 8))) == 0 {
			return false
		}
	}
	return true
}

// -----------------------------------------------------------------------
// Persistence via Block Manager (required — no direct file I/O allowed)
// -----------------------------------------------------------------------

// WriteToFileViaBlockManager persists the filter through the Block Manager.
// Layout: [8B little-endian bitset_len][8B little-endian k][bitset_bytes]
func (b *BloomFilter) WriteToFileViaBlockManager(path string, blockMgr *block.FileBlockManager) error {
	// Build the full payload: [bitset_size 8B][k 8B][bitset_bytes].
	header := make([]byte, 16)
	binary.LittleEndian.PutUint64(header[0:8], uint64(len(b.bitset)))
	binary.LittleEndian.PutUint64(header[8:16], uint64(b.k))
	data := append(header, b.bitset...)

	blockSize := int(blockMgr.BlockSize())
	blockID := block.BlockID(0)
	for offset := 0; offset < len(data); offset += blockSize {
		end := offset + blockSize
		if end > len(data) {
			end = len(data)
		}
		if err := blockMgr.WriteBlock(path, blockID, data[offset:end]); err != nil {
			return fmt.Errorf("failed to write bloom filter block %d: %w", blockID, err)
		}
		blockID++
	}
	return nil
}

// ReadBloomFilterViaBlockManager loads a bloom filter written by
// WriteToFileViaBlockManager. It reads the 16-byte header from the first
// block: [8B bitset_size][8B k], then reads blocks until the full bitset is recovered.
func ReadBloomFilterViaBlockManager(path string, blockMgr *block.FileBlockManager) (*BloomFilter, error) {
	// Read the first block to get the header.
	firstBlock, err := blockMgr.ReadBlock(path, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to read bloom filter first block: %w", err)
	}
	if len(firstBlock) < 16 {
		return nil, fmt.Errorf("bloom filter first block too small: %d bytes (need 16 for header)", len(firstBlock))
	}

	bitsetSize := int(binary.LittleEndian.Uint64(firstBlock[0:8]))
	k           := int(binary.LittleEndian.Uint64(firstBlock[8:16]))
	totalSize   := 16 + bitsetSize

	// Accumulate all blocks.
	allData := make([]byte, 0, totalSize)
	allData = append(allData, firstBlock...)

	blockID := block.BlockID(1)
	for len(allData) < totalSize {
		blockData, err := blockMgr.ReadBlock(path, blockID)
		if err != nil {
			break // No more blocks.
		}
		allData = append(allData, blockData...)
		blockID++
	}

	if len(allData) < totalSize {
		return nil, fmt.Errorf("incomplete bloom filter: got %d bytes, expected %d", len(allData), totalSize)
	}

	bitset := make([]byte, bitsetSize)
	copy(bitset, allData[16:16+bitsetSize])

	return &BloomFilter{bitset: bitset, k: k}, nil
}

// -----------------------------------------------------------------------
// Legacy direct-file helpers (only used for Merkle validation path where
// Block Manager path is unavailable; direct I/O otherwise forbidden).
// -----------------------------------------------------------------------

// WriteToFile persists the filter directly to a file.
// NOTE: Use WriteToFileViaBlockManager in all normal paths.
func (b *BloomFilter) WriteToFile(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(b.bitset)
	return err
}

// ReadBloomFilter loads a filter written by WriteToFile.
// NOTE: Use ReadBloomFilterViaBlockManager in all normal paths.
func ReadBloomFilter(path string, k int) (*BloomFilter, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return &BloomFilter{bitset: data, k: k}, nil
}

// K returns the number of hash functions used by this filter.
func (b *BloomFilter) K() int {
	return b.k
}

// --- io.Writer helper so hash() can use binary.Write ---
type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }
var _ io.Writer = discardWriter{}