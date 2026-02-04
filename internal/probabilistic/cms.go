package probabilistic

import (
	"fmt"
	"math"
	"encoding/binary"
	"KVengine-NASP/pkg/types"
)

// Probabilistic structure for approximate frequency counting.
type CountMinSketch struct {
	hashCount     uint64
	bucketsPerRow uint64
	countTable    [][]uint64
	hashSeeds     []uint64
}

// Creates Count-Min Sketch using error bounds epsilon and delta.
func NewCountMinSketch(epsilon float64, delta float64) (*CountMinSketch, error) {
	if epsilon <= 0 || delta <= 0 || delta >= 1 {
		return nil, types.New(types.ErrInvalidConfig, "cms.new", fmt.Errorf("invalid parameters epsilon: %f, delta: %f", epsilon, delta))
	}

	bucketsPerRow := uint64(math.Ceil(math.E / epsilon))
	hashCount := uint64(math.Ceil(math.Log(1 / delta)))

	countTable := make([][]uint64, hashCount)
	for rowIndex := uint64(0); rowIndex < hashCount; rowIndex++ {
		countTable[rowIndex] = make([]uint64, bucketsPerRow)
	}

	hashSeeds := make([]uint64, hashCount)
	for seedIndex := uint64(0); seedIndex < hashCount; seedIndex++ {
		hashSeeds[seedIndex] = uint64(seedIndex + 1)
	}

	return &CountMinSketch{
		hashCount:     hashCount,
		bucketsPerRow: bucketsPerRow,
		countTable:    countTable,
		hashSeeds:     hashSeeds,
	}, nil
}

// Increments the count for the given key.
func (cms *CountMinSketch) Add(key []byte) {
	for rowIndex := uint64(0); rowIndex < cms.hashCount; rowIndex++ {
		hashValue := hash64(key, cms.hashSeeds[rowIndex])
		bucketIndex := hashValue % cms.bucketsPerRow
		cms.countTable[rowIndex][bucketIndex]++
	}
}

// Returns the minimum estimated frequency for the given key.
func (cms *CountMinSketch) Estimate(key []byte) uint64 {
	var minimum uint64

	for rowIndex := uint64(0); rowIndex < cms.hashCount; rowIndex++ {
		hashValue := hash64(key, cms.hashSeeds[rowIndex])
		bucketIndex := hashValue % cms.bucketsPerRow
		currentValue := cms.countTable[rowIndex][bucketIndex]

		if rowIndex == 0 || currentValue < minimum {
			minimum = currentValue
		}
	}

	return minimum
}

// Combines another Count-Min Sketch into this one if dimensions match.
func (cms *CountMinSketch) Merge(other *CountMinSketch) error {
	if cms.hashCount != other.hashCount ||
		cms.bucketsPerRow != other.bucketsPerRow {
		return types.New(types.ErrInvalidConfig, "cms.merge", fmt.Errorf("cannot merge cms with different dimensions"))
	}

	for rowIndex := uint64(0); rowIndex < cms.hashCount; rowIndex++ {
		for bucketIndex := uint64(0); bucketIndex < cms.bucketsPerRow; bucketIndex++ {
			cms.countTable[rowIndex][bucketIndex] += other.countTable[rowIndex][bucketIndex]
		}
	}

	return nil
}

// Converts the Count-Min Sketch into a binary representation.
// Layout: [8 bytes hashCount][8 bytes bucketsPerRow][table...]
func (cms *CountMinSketch) Serialize() []byte {
	totalCells := cms.hashCount * cms.bucketsPerRow
	buffer := make([]byte, 16+totalCells*8)

	binary.LittleEndian.PutUint64(buffer[0:8], cms.hashCount)
	binary.LittleEndian.PutUint64(buffer[8:16], cms.bucketsPerRow)

	offset := 16
	for rowIndex := uint64(0); rowIndex < cms.hashCount; rowIndex++ {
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

	hashCount := binary.LittleEndian.Uint64(data[0:8])
	bucketsPerRow := binary.LittleEndian.Uint64(data[8:16])

	expectedSize := 16 + hashCount*bucketsPerRow*8
	if uint64(len(data)) != expectedSize {
		return nil, types.New(types.ErrCorruptedData, "cms.deserialize", fmt.Errorf("data size does not match expected size"))
	}

	countTable := make([][]uint64, hashCount)
	offset := 16

	for rowIndex := uint64(0); rowIndex < hashCount; rowIndex++ {
		countTable[rowIndex] = make([]uint64, bucketsPerRow)
		for columnIndex := uint64(0); columnIndex < bucketsPerRow; columnIndex++ {
			countTable[rowIndex][columnIndex] =
				binary.LittleEndian.Uint64(data[offset : offset+8])
			offset += 8
		}
	}

	hashSeeds := make([]uint64, hashCount)
	for index := uint64(0); index < hashCount; index++ {
		hashSeeds[index] = index + 1
	}

	return &CountMinSketch{
		hashCount:     hashCount,
		bucketsPerRow: bucketsPerRow,
		countTable:    countTable,
		hashSeeds:     hashSeeds,
	}, nil
}
