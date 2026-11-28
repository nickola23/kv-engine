package probabilistic

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"fmt"
)

// Probabilistic data structure for similarity estimation.
type SimHash struct {
	bits   int
	vector []int
}

// Creates a new SimHash instance with the given number of bits (default 64).
func NewSimHash(numBits int) *SimHash {
	if numBits <= 0 || numBits > 64 {
		numBits = 64
	}
	return &SimHash{
		bits:   numBits,
		vector: make([]int, numBits),
	}
}

// Hashes data and updates the internal vector using the provided weight.
func (s *SimHash) Add(inputData []byte, featureWeight int, hashSeed uint64) {
	hashValue := hash64(inputData, hashSeed)

	for bitIndex := 0; bitIndex < s.bits; bitIndex++ {
		if (hashValue>>bitIndex)&1 == 1 {
			s.vector[bitIndex] += featureWeight
		} else {
			s.vector[bitIndex] -= featureWeight
		}
	}
}

// Returns the final SimHash fingerprint.
func (s *SimHash) Fingerprint() uint64 {
	var fingerprint uint64

	for bitIndex := 0; bitIndex < s.bits; bitIndex++ {
		if s.vector[bitIndex] > 0 {
			fingerprint |= 1 << bitIndex
		}
	}

	return fingerprint
}

// Calculates the number of differing bits between two fingerprints.
func HammingDistance(fingerprintA, fingerprintB uint64) uint64 {
	xorValue := fingerprintA ^ fingerprintB
	var distance uint64

	for xorValue != 0 {
		distance++
		xorValue &= xorValue - 1
	}

	return distance
}

// Combines another SimHash into the current if number of bits match
func (s *SimHash) Merge(otherSimHash *SimHash) error {
	if s.bits != otherSimHash.bits {
		return types.New(types.ErrInvalidConfig, "simhash.merge", nil)
	}

	for bitIndex := 0; bitIndex < s.bits; bitIndex++ {
		s.vector[bitIndex] += otherSimHash.vector[bitIndex]
	}

	return nil
}

// Converts the SimHash into a binary representation.
// Layout: [8 bytes bitCount][4 bytes per vector entry]
func (s *SimHash) Serialize() []byte {
	buffer := make([]byte, 8+len(s.vector)*4)

	binary.LittleEndian.PutUint64(buffer[0:8], uint64(s.bits))

	offset := 8
	for _, value := range s.vector {
		binary.LittleEndian.PutUint32(buffer[offset:offset+4], uint32(value))
		offset += 4
	}

	return buffer
}

// Reconstructs a SimHash from its binary form.
func DeserializeSimHash(serializedData []byte) (*SimHash, error) {
	if len(serializedData) < 8 {
		return nil, types.New(types.ErrCorruptedData, "simhash.deserialize", fmt.Errorf("data too short"))
	}

	numBits := int(binary.LittleEndian.Uint64(serializedData[0:8]))
	if numBits <= 0 || numBits > 64 {
		return nil, types.New(types.ErrCorruptedData, "simhash.deserialize", fmt.Errorf("invalid bit count"))
	}
	expectedLength := 8 + numBits*4
	if len(serializedData) != expectedLength {
		return nil, types.New(types.ErrCorruptedData, "simhash.deserialize", fmt.Errorf("invalid data length"))
	}

	vector := make([]int, numBits)
	offset := 8
	for i := 0; i < numBits; i++ {
		vector[i] = int(int32(binary.LittleEndian.Uint32(serializedData[offset : offset+4])))
		offset += 4
	}

	return &SimHash{
		bits:   numBits,
		vector: vector,
	}, nil
}
