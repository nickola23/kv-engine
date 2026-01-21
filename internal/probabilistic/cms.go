package probabilistic

import (
	"fmt"
	"math"
	"encoding/binary"
	"KVengine-NASP/pkg/types"
)

// Probabilistic structure for approximate frequency counting.
type CountMinSketch struct {
	hashFunctionsCount uint64
	bucketsPerRow      uint64
	countTable         [][]uint64
	hashSeeds          []uint64
}

// Creates Count-Min Sketch using error bounds epsilon and delta.
func NewCountMinSketch(epsilon float64, delta float64) (*CountMinSketch, error) {
	if epsilon <= 0 || delta <= 0 || delta >= 1 {
		return nil, types.New(types.ErrInvalidConfig, "cms.new", fmt.Errorf("invalid parameters epsilon: %f, delta: %f", epsilon, delta))
	}

	bucketsPerRow := uint64(math.Ceil(math.E / epsilon))
	hashFunctionsCount := uint64(math.Ceil(math.Log(1 / delta)))

	countTable := make([][]uint64, hashFunctionsCount)
	for rowIndex := uint64(0); rowIndex < hashFunctionsCount; rowIndex++ {
		countTable[rowIndex] = make([]uint64, bucketsPerRow)
	}

	hashSeeds := make([]uint64, hashFunctionsCount)
	for seedIndex := uint64(0); seedIndex < hashFunctionsCount; seedIndex++ {
		hashSeeds[seedIndex] = uint64(seedIndex + 1)
	}

	return &CountMinSketch{
		hashFunctionsCount: hashFunctionsCount,
		bucketsPerRow:      bucketsPerRow,
		countTable:         countTable,
		hashSeeds:          hashSeeds,
	}, nil
}

// Increments the count for the given key.
func (countMinSketch *CountMinSketch) Add(key []byte) {
	for rowIndex := uint64(0); rowIndex < countMinSketch.hashFunctionsCount; rowIndex++ {
		hashValue := hash64(key, countMinSketch.hashSeeds[rowIndex])
		bucketIndex := hashValue % countMinSketch.bucketsPerRow
		countMinSketch.countTable[rowIndex][bucketIndex]++
	}
}

// Returns the minimum estimated frequency for the given key.
func (countMinSketch *CountMinSketch) Estimate(key []byte) uint64 {
	var minimum uint64

	for rowIndex := uint64(0); rowIndex < countMinSketch.hashFunctionsCount; rowIndex++ {
		hashValue := hash64(key, countMinSketch.hashSeeds[rowIndex])
		bucketIndex := hashValue % countMinSketch.bucketsPerRow
		currentValue := countMinSketch.countTable[rowIndex][bucketIndex]

		if rowIndex == 0 || currentValue < minimum {
			minimum = currentValue
		}
	}

	return minimum
}

// Combines another Count-Min Sketch into this one if dimensions match.
func (countMinSketch *CountMinSketch) Merge(other *CountMinSketch) error {
	if countMinSketch.hashFunctionsCount != other.hashFunctionsCount ||
		countMinSketch.bucketsPerRow != other.bucketsPerRow {
		return types.New(types.ErrInvalidConfig, "cms.merge", fmt.Errorf("cannot merge cms with different dimensions"))
	}

	for rowIndex := uint64(0); rowIndex < countMinSketch.hashFunctionsCount; rowIndex++ {
		for bucketIndex := uint64(0); bucketIndex < countMinSketch.bucketsPerRow; bucketIndex++ {
			countMinSketch.countTable[rowIndex][bucketIndex] += other.countTable[rowIndex][bucketIndex]
		}
	}

	return nil
}


// Converts the Count-Min Sketch into a binary representation.
// Layout: [8 bytes hashFunctionsCount][8 bytes bucketsPerRow][table...]
func (cms *CountMinSketch) Serialize() []byte {
	totalCells := cms.hashFunctionsCount * cms.bucketsPerRow
	buffer := make([]byte, 16+totalCells*8)

	binary.LittleEndian.PutUint64(buffer[0:8], cms.hashFunctionsCount)
	binary.LittleEndian.PutUint64(buffer[8:16], cms.bucketsPerRow)

	offset := 16
	for rowIndex := uint64(0); rowIndex < cms.hashFunctionsCount; rowIndex++ {
		for columnIndex := uint64(0); columnIndex < cms.bucketsPerRow; columnIndex++ {
			binary.LittleEndian.PutUint64(
				buffer[offset:offset+8],
				cms.countTable[rowIndex][columnIndex],
			)
			offset += 8
		}
	}

	return buffer
}

// Reconstructs a Count-min Sketch from its binary form.
func DeserializeCMS(data []byte) (*CountMinSketch, error) {
	if len(data) < 16 {
		return nil, types.New(types.ErrCorruptedData, "cms.deserialize", fmt.Errorf("data too short for deserialization"))
	}

	hashFunctionsCount := binary.LittleEndian.Uint64(data[0:8])
	bucketsPerRow := binary.LittleEndian.Uint64(data[8:16])

	expectedSize := 16 + hashFunctionsCount*bucketsPerRow*8
	if uint64(len(data)) != expectedSize {
		return nil, types.New(types.ErrCorruptedData, "cms.deserialize", fmt.Errorf("data size does not match expected size"))
	}

	countTable := make([][]uint64, hashFunctionsCount)
	offset := 16

	for rowIndex := uint64(0); rowIndex < hashFunctionsCount; rowIndex++ {
		countTable[rowIndex] = make([]uint64, bucketsPerRow)
		for columnIndex := uint64(0); columnIndex < bucketsPerRow; columnIndex++ {
			countTable[rowIndex][columnIndex] =
				binary.LittleEndian.Uint64(data[offset : offset+8])
			offset += 8
		}
	}

	hashSeeds := make([]uint64, hashFunctionsCount)
	for index := uint64(0); index < hashFunctionsCount; index++ {
		hashSeeds[index] = index + 1
	}

	return &CountMinSketch{
		hashFunctionsCount: hashFunctionsCount,
		bucketsPerRow:      bucketsPerRow,
		countTable:         countTable,
		hashSeeds:          hashSeeds,
	}, nil
}
