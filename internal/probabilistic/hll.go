package probabilistic

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
)

// Probabilistic data structure for cardinality estimation.
type HyperLogLog struct {
	precision    uint8
	numRegisters uint32
	registers    []uint8
	hashSeed     uint64
}

// Creates a new HyperLogLog with given precision and hash seed.
func NewHLL(precision uint8, hashSeed uint64) (*HyperLogLog, error) {
	if precision < 4 || precision > 16 {
		return nil, types.New(types.ErrInvalidConfig, "hll.create", fmt.Errorf("precision must be between 4 and 16, got %d", precision))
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
func (hll *HyperLogLog) Add(data []byte) {
	hashValue := hash64(data, hll.hashSeed)

	bucketIndex := hashValue >> (64 - hll.precision)
	w := hashValue << hll.precision

	rho := uint8(bits.LeadingZeros64(w) + 1)

	if rho > hll.registers[bucketIndex] {
		hll.registers[bucketIndex] = rho
	}
}

// Checks the estimated cardinality.
// Returns the estimated number of unique elements.
func (hll *HyperLogLog) Cardinality() uint64 {
	var sum float64

	for _, register := range hll.registers {
		sum += math.Pow(2, -float64(register))
	}

	m := float64(hll.numRegisters)
	estimate := hll.alpha() * m * m / sum

	// Small-range correction (linear counting) while empty registers remain.
	if estimate <= 2.5*m {
		zeros := 0
		for _, register := range hll.registers {
			if register == 0 {
				zeros++
			}
		}
		if zeros > 0 {
			estimate = m * math.Log(m/float64(zeros))
		}
	}

	return uint64(math.Round(estimate))
}

// Returns the correction factor constant based on number of registers.
func (hll *HyperLogLog) alpha() float64 {
	switch hll.numRegisters {
	case 16:
		return 0.673
	case 32:
		return 0.697
	case 64:
		return 0.709
	default:
		return 0.7213 / (1 + 1.079/float64(hll.numRegisters))
	}
}

// Combines another HyperLogLog into this one.
func (hll *HyperLogLog) Merge(other *HyperLogLog) error {
	if hll.precision != other.precision || hll.numRegisters != other.numRegisters {
		return types.New(types.ErrInvalidConfig, "hll.merge", fmt.Errorf("cannot merge HLLs with different precision or register counts"))
	}

	for i := range hll.registers {
		if other.registers[i] > hll.registers[i] {
			hll.registers[i] = other.registers[i]
		}
	}

	return nil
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
	if precision < 4 || precision > 16 || len(data)-9 != 1<<precision {
		return nil, types.New(types.ErrCorruptedData, "hll.deserialize", fmt.Errorf("invalid precision or register count"))
	}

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
