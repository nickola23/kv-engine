package sstable

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

// BloomFilter is a probabilistic set used to skip SSTables that certainly do
// not contain a key. It can report false positives but never false negatives.
//
// Serialized layout: [4B k][8B bitset length][bitset bytes]
type BloomFilter struct {
	bitset []byte
	k      int
}

// NewBloomFilterOptimal sizes a filter for expectedItems keys and the desired
// false-positive rate using m = -n·ln(p)/ln(2)² and k = (m/n)·ln(2).
func NewBloomFilterOptimal(expectedItems int, fpRate float64) *BloomFilter {
	if expectedItems <= 0 {
		expectedItems = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	n := float64(expectedItems)
	m := math.Ceil(-n * math.Log(fpRate) / (math.Ln2 * math.Ln2))
	k := math.Round((m / n) * math.Ln2)
	if k < 1 {
		k = 1
	}
	sizeBytes := int(math.Ceil(m / 8))
	if sizeBytes < 1 {
		sizeBytes = 1
	}
	return &BloomFilter{bitset: make([]byte, sizeBytes), k: int(k)}
}

func bloomHash(key string, seed uint64) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], seed)
	h.Write(buf[:])
	h.Write([]byte(key))
	return h.Sum64()
}

// Add inserts key using double hashing.
func (b *BloomFilter) Add(key string) {
	size := uint64(len(b.bitset) * 8)
	h1, h2 := bloomHash(key, 0), bloomHash(key, 1)|1
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % size
		b.bitset[pos/8] |= 1 << (pos % 8)
	}
}

// MightContain returns false if key is definitely absent.
func (b *BloomFilter) MightContain(key string) bool {
	size := uint64(len(b.bitset) * 8)
	h1, h2 := bloomHash(key, 0), bloomHash(key, 1)|1
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % size
		if b.bitset[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *BloomFilter) K() int         { return b.k }
func (b *BloomFilter) Bitset() []byte { return b.bitset }

func (b *BloomFilter) Serialize() []byte {
	out := make([]byte, 12+len(b.bitset))
	binary.LittleEndian.PutUint32(out[0:4], uint32(b.k))
	binary.LittleEndian.PutUint64(out[4:12], uint64(len(b.bitset)))
	copy(out[12:], b.bitset)
	return out
}

func DeserializeBloomFilter(data []byte) (*BloomFilter, error) {
	if len(data) < 12 {
		return nil, errors.New("bloom filter too short")
	}
	k := int(binary.LittleEndian.Uint32(data[0:4]))
	n := binary.LittleEndian.Uint64(data[4:12])
	if k < 1 || n == 0 || n != uint64(len(data)-12) {
		return nil, errors.New("invalid bloom filter header")
	}
	bits := make([]byte, n)
	copy(bits, data[12:])
	return &BloomFilter{bitset: bits, k: k}, nil
}
