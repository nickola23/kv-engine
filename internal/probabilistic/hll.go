package probabilistic

import (
	"fmt"
	"math"
	"math/bits"
	"encoding/binary"
	"KVengine-NASP/pkg/types"
)

// Probabilistic data structure for cardinality estimation.
type HyperLogLog struct {
	precision       uint8
	numRegisters    uint32
	registers       []uint8
	hashSeed        uint64
}

// Creates a new HyperLogLog with given precision and hash seed.
func NewHLL(precision uint8, hashSeed uint64) (*HyperLogLog, error) {
	if precision < 4 || precision > 16 {
		return nil, types.New(types.ErrInvalidConfig, "hll.create", nil)
	}

	numRegisters := uint32(1) << precision

	return &HyperLogLog{
		precision:    precision,
		numRegisters: numRegisters,
		registers:    make([]uint8, numRegisters),
		hashSeed:     hashSeed,
	}, nil
}

// Inserts a new element into HyperLogLog
func (h *HyperLogLog) Add(data []byte) {
	hashValue := hash64(data, h.hashSeed)

	bucketIndex := hashValue >> (64 - h.precision)
	w := hashValue << h.precision

	rho := uint8(bits.LeadingZeros64(w) + 1)

	if rho > h.registers[bucketIndex] {
		h.registers[bucketIndex] = rho
	}
}

// Checks the estimated cardinality.
// Returns the estimated number of unique elements.
func (h *HyperLogLog) Cardinality() uint64 {
	var sum float64

	for _, register := range h.registers {
		sum += math.Pow(2, -float64(register))
	}

	alpha := h.alpha()
	estimate := alpha * float64(h.numRegisters*h.numRegisters) / sum

	return uint64(estimate)
}

// Combines another HyperLogLog into this one.
func (h *HyperLogLog) Merge(other *HyperLogLog) error {
	if h.precision != other.precision || h.numRegisters != other.numRegisters {
		return types.New(types.ErrInvalidConfig, "hll.merge", nil)
	}

	for i := range h.registers {
		if other.registers[i] > h.registers[i] {
			h.registers[i] = other.registers[i]
		}
	}

	return nil
}

// Returns the correction factor constant based on number of registers.
func (h *HyperLogLog) alpha() float64 {
	switch h.numRegisters {
	case 16:
		return 0.673
	case 32:
		return 0.697
	case 64:
		return 0.709
	default:
		return 0.7213 / (1 + 1.079/float64(h.numRegisters))
	}
}

// Converts the HyperLogLog into a binary representation.
// Layout: [1 byte precision][8 bytes seed][registers...]
func (hll *HyperLogLog) Serialize() []byte {
	buffer := make([]byte, 1+8+len(hll.registers))

	buffer[0] = hll.precision
	binary.LittleEndian.PutUint64(buffer[1:9], hll.hashSeed)
	copy(buffer[9:], hll.registers)

	return buffer
}

// Reconstructs a HyperLogLog from its binary form.
func DeserializeHLL(data []byte) (*HyperLogLog, error) {
	if len(data) < 9 {
		return nil, types.New(types.ErrCorruptedData, "hll.deserialize", fmt.Errorf("data too short for deserialization"))
	}

	precision := data[0]
	hashSeed := binary.LittleEndian.Uint64(data[1:9])

	registers := make([]uint8, len(data)-9)
	copy(registers, data[9:])

	numRegisters := uint32(1) << precision

	return &HyperLogLog{
		precision:    precision,
		numRegisters: numRegisters,
		registers:    registers,
		hashSeed:     hashSeed,
	}, nil
}