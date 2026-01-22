package probabilistic

import (
	"fmt"
	"encoding/binary"
	"KVengine-NASP/pkg/types"
)

// Probabilistic data structure for membership checks.
type BloomFilter struct {
	bitCount uint64
	hashFunctionCount uint64
	bitset []byte
	hashSeeds []uint64
}

// Creates a new Bloom Filter using expected number of elements and false positive probability.
func NewBloomFilter(expectedElements uint64, falsePositiveRate float64) (*BloomFilter, error) {
	if expectedElements == 0 || falsePositiveRate <= 0 || falsePositiveRate >= 1 {
		return nil, types.New(types.ErrInvalidConfig, "bloom.new", fmt.Errorf("invalid parameters expectedElements: %d, falsePositiveRate: %f", expectedElements, falsePositiveRate))
	}

	bitCount := bloomM(expectedElements, falsePositiveRate)
	hashFunctionCount := bloomK(bitCount, expectedElements)

	byteSize := (bitCount + 7) / 8
	bitset := make([]byte, byteSize)

	hashSeeds := make([]uint64, hashFunctionCount)
	for index := range hashSeeds {
		hashSeeds[index] = uint64(index+1) * 0x9e3779b97f4a7c15
	}

	return &BloomFilter{
		bitCount:           bitCount,
		hashFunctionCount:  hashFunctionCount,
		bitset:             bitset,
		hashSeeds:          hashSeeds,
	}, nil
}

// Inserts a key into the Bloom Filter.
func (bloomFilter *BloomFilter) Add(key []byte) {
	for index := uint64(0); index < bloomFilter.hashFunctionCount; index++ {
		hashValue := hash64(key, bloomFilter.hashSeeds[index]) % bloomFilter.bitCount
		bloomFilter.setBit(hashValue)
	}
}

// Checks if a key might exist in the Bloom Filter.
// Returns 1 if it might exist, 0 if it definitely does not.
func (bloomFilter *BloomFilter) MightContain(key []byte) bool {
	for index := uint64(0); index < bloomFilter.hashFunctionCount; index++ {
		hashValue := hash64(key, bloomFilter.hashSeeds[index]) % bloomFilter.bitCount
		if !bloomFilter.getBit(hashValue) {
			return false
		}
	}
	return true
}

// Sets a single bit in the bitset at the specified position.
func (bloomFilter *BloomFilter) setBit(position uint64) {
	byteIndex := position / 8
	bitIndex := position % 8
	bloomFilter.bitset[byteIndex] |= 1 << bitIndex
}

// Checks bit state at the specified position.
func (bloomFilter *BloomFilter) getBit(position uint64) bool {
	byteIndex := position / 8
	bitIndex := position % 8
	return bloomFilter.bitset[byteIndex]&(1<<bitIndex) != 0
}

// Combines another BloomFilter into the current one using bitwise OR.
func (bloomFilter *BloomFilter) Merge(otherBloomFilter *BloomFilter) error {
	if bloomFilter.bitCount != otherBloomFilter.bitCount {
		return types.New(types.ErrInvalidConfig, "bloom.merge", fmt.Errorf("bitCount mismatch"))
	}

	if bloomFilter.hashFunctionCount != otherBloomFilter.hashFunctionCount {
		return types.New(types.ErrInvalidConfig, "bloom.merge", fmt.Errorf("hashFunctionCount mismatch"))
	}

	if len(bloomFilter.bitset) != len(otherBloomFilter.bitset) {
		return types.New(types.ErrInvalidConfig, "bloom.merge", fmt.Errorf("bitset size mismatch"))
	}

	for byteIndex := 0; byteIndex < len(bloomFilter.bitset); byteIndex++ {
		bloomFilter.bitset[byteIndex] |= otherBloomFilter.bitset[byteIndex]
	}

	return nil
}


// Converts the Bloom Filter into a binary representation.
// Layout:[8 bytes bitCount][8 bytes hashFunctionCount][bitset...]
func (bloomFilter *BloomFilter) Serialize() []byte {
	buffer := make([]byte, 16+len(bloomFilter.bitset))

	binary.LittleEndian.PutUint64(buffer[0:8], bloomFilter.bitCount)
	binary.LittleEndian.PutUint64(buffer[8:16], bloomFilter.hashFunctionCount)
	copy(buffer[16:], bloomFilter.bitset)

	return buffer
}

// Reconstructs a Bloom Filter from its binary form.
func DeserializeBloom(data []byte) (*BloomFilter, error) {
	if len(data) < 16 {
		return nil, types.New(types.ErrCorruptedData, "bloom.deserialize", fmt.Errorf("data too short for deserialization"))
	}

	bitCount := binary.LittleEndian.Uint64(data[0:8])
	hashFunctionCount := binary.LittleEndian.Uint64(data[8:16])

	bitset := make([]byte, len(data)-16)
	copy(bitset, data[16:])

	hashSeeds := make([]uint64, hashFunctionCount)
	for index := range hashSeeds {
		hashSeeds[index] = uint64(index+1) * 0x9e3779b97f4a7c15
	}

	return &BloomFilter{
		bitCount:           bitCount,
		hashFunctionCount:  hashFunctionCount,
		bitset:             bitset,
		hashSeeds:          hashSeeds,
	}, nil
}
