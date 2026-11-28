package probabilistic

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"fmt"
)

// Probabilistic data structure for membership checks.
type BloomFilter struct {
	bitCount  uint64
	hashCount uint64
	bitset    []byte
	hashSeeds []uint64
}

// Creates a new Bloom Filter using expected number of elements and false positive probability.
func NewBloomFilter(expectedElements uint64, falsePositiveRate float64) (*BloomFilter, error) {
	if expectedElements == 0 || falsePositiveRate <= 0 || falsePositiveRate >= 1 {
		return nil, types.New(types.ErrInvalidConfig, "bloom.new", fmt.Errorf("invalid parameters expectedElements: %d, falsePositiveRate: %f", expectedElements, falsePositiveRate))
	}

	bitCount := bloomM(expectedElements, falsePositiveRate)
	if bitCount < 8 {
		bitCount = 8
	}
	hashCount := bloomK(bitCount, expectedElements)
	if hashCount < 1 {
		hashCount = 1
	}

	byteSize := (bitCount + 7) / 8
	bitset := make([]byte, byteSize)

	hashSeeds := make([]uint64, hashCount)
	for index := range hashSeeds {
		hashSeeds[index] = uint64(index+1) * 0x9e3779b97f4a7c15
	}

	return &BloomFilter{
		bitCount:  bitCount,
		hashCount: hashCount,
		bitset:    bitset,
		hashSeeds: hashSeeds,
	}, nil
}

// Inserts a key into the Bloom Filter.
func (bloom *BloomFilter) Add(key []byte) {
	for index := uint64(0); index < bloom.hashCount; index++ {
		hashValue := hash64(key, bloom.hashSeeds[index]) % bloom.bitCount
		bloom.setBit(hashValue)
	}
}

// Checks if a key might exist in the Bloom Filter.
// Returns 1 if it might exist, 0 if it definitely does not.
func (bloom *BloomFilter) MightContain(key []byte) bool {
	for index := uint64(0); index < bloom.hashCount; index++ {
		hashValue := hash64(key, bloom.hashSeeds[index]) % bloom.bitCount
		if !bloom.getBit(hashValue) {
			return false
		}
	}
	return true
}

// Sets a single bit in the bitset at the specified position.
func (bloom *BloomFilter) setBit(position uint64) {
	byteIndex := position / 8
	bitIndex := position % 8
	bloom.bitset[byteIndex] |= 1 << bitIndex
}

// Checks bit state at the specified position.
func (bloom *BloomFilter) getBit(position uint64) bool {
	byteIndex := position / 8
	bitIndex := position % 8
	return bloom.bitset[byteIndex]&(1<<bitIndex) != 0
}

// Combines another BloomFilter into the current one using bitwise OR.
func (bloom *BloomFilter) Merge(otherBloomFilter *BloomFilter) error {
	if bloom.bitCount != otherBloomFilter.bitCount {
		return types.New(types.ErrInvalidConfig, "bloom.merge", fmt.Errorf("bitCount mismatch"))
	}

	if bloom.hashCount != otherBloomFilter.hashCount {
		return types.New(types.ErrInvalidConfig, "bloom.merge", fmt.Errorf("hashCount mismatch"))
	}

	if len(bloom.bitset) != len(otherBloomFilter.bitset) {
		return types.New(types.ErrInvalidConfig, "bloom.merge", fmt.Errorf("bitset size mismatch"))
	}

	for byteIndex := 0; byteIndex < len(bloom.bitset); byteIndex++ {
		bloom.bitset[byteIndex] |= otherBloomFilter.bitset[byteIndex]
	}

	return nil
}

// Converts the Bloom Filter into a binary representation.
// Layout:[8 bytes bitCount][8 bytes hashCount][bitset...]
func (bloom *BloomFilter) Serialize() []byte {
	buffer := make([]byte, 16+len(bloom.bitset))

	binary.LittleEndian.PutUint64(buffer[0:8], bloom.bitCount)
	binary.LittleEndian.PutUint64(buffer[8:16], bloom.hashCount)
	copy(buffer[16:], bloom.bitset)
	return buffer
}

// Reconstructs a Bloom Filter from its binary form.
func DeserializeBloom(data []byte) (*BloomFilter, error) {
	if len(data) < 16 {
		return nil, types.New(types.ErrCorruptedData, "bloom.deserialize", fmt.Errorf("data too short for deserialization"))
	}

	bitCount := binary.LittleEndian.Uint64(data[0:8])
	hashCount := binary.LittleEndian.Uint64(data[8:16])
	if bitCount == 0 || hashCount == 0 || uint64(len(data)-16) != (bitCount+7)/8 {
		return nil, types.New(types.ErrCorruptedData, "bloom.deserialize", fmt.Errorf("invalid bloom filter header"))
	}

	bitset := make([]byte, len(data)-16)
	copy(bitset, data[16:])

	hashSeeds := make([]uint64, hashCount)
	for index := range hashSeeds {
		hashSeeds[index] = uint64(index+1) * 0x9e3779b97f4a7c15
	}

	return &BloomFilter{
		bitCount:  bitCount,
		hashCount: hashCount,
		bitset:    bitset,
		hashSeeds: hashSeeds,
	}, nil
}
