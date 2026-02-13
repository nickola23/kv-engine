package probabilistic

import (
	"encoding/binary"
	"fmt"

	"KVengine-NASP/pkg/types"
)

type hllOp uint8

const (
	hllOpCreate hllOp = 0
	hllOpAdd    hllOp = 1
	hllOpSnap   hllOp = 2
	hllOpDelete hllOp = 3
)

type HLLStore struct {
	hashSeed uint64
}

func NewHLLStore(hashSeed uint64) *HLLStore {
	return &HLLStore{
		hashSeed: hashSeed,
	}
}

// Operation Encoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func encodeHLLOp(op hllOp, payload []byte) []byte {
	size := 1 + 8 + len(payload)
	out := make([]byte, size)

	out[0] = byte(op)
	binary.LittleEndian.PutUint64(out[1:9], uint64(len(payload)))
	copy(out[9:], payload)

	return out
}

// Operation Decoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func decodeHLLOp(data []byte) (hllOp, []byte, error) {
	if len(data) < 9 {
		return 0, nil, types.New(types.ErrCorruptedData, "hll.decode", nil)
	}

	op := hllOp(data[0])
	payloadLen := binary.LittleEndian.Uint64(data[1:9])

	if uint64(len(data[9:])) != payloadLen {
		return 0, nil, types.New(types.ErrCorruptedData, "hll.decode", nil)
	}

	return op, data[9:], nil
}

// Build CREATE operation.
// params must include "p" (precision: 4-16).
func (s *HLLStore) BuildCreatePayload(params map[string]int) ([]byte, error) {
	precision, ok := params["p"]
	if !ok || precision < 4 || precision > 16 {
		return nil, types.New(types.ErrInvalidConfig, "hll.createPayload", nil)
	}

	payload := make([]byte, 1)
	payload[0] = byte(precision)

	return payload, nil
}

// CREATE payload:
// | precision(1B) |
func (s *HLLStore) CreateOp(precision uint8) []byte {
	payload := make([]byte, 1)
	payload[0] = precision

	return encodeHLLOp(hllOpCreate, payload)
}

// ADD payload:
// | raw data |
func (s *HLLStore) AddOp(data []byte) []byte {
	return encodeHLLOp(hllOpAdd, data)
}

// DELETE payload:
// empty
func (s *HLLStore) DeleteOp() []byte {
	return encodeHLLOp(hllOpDelete, nil)
}

// SNAPSHOT payload:
// | serialized hll |
func (s *HLLStore) SnapshotOp(serialized []byte) []byte {
	return encodeHLLOp(hllOpSnap, serialized)
}

// Reconstruct HyperLogLog from ordered records.
// Records MUST be sorted oldest → newest.
func (s *HLLStore) Reconstruct(records []types.Record) (*HyperLogLog, error) {
	var hll *HyperLogLog

	for _, r := range records {
		op, payload, err := decodeHLLOp(r.Value)
		if err != nil {
			return nil, err
		}

		switch op {
		case hllOpCreate:
			if len(payload) != 1 {
				return nil, types.New(types.ErrCorruptedData, "hll.reconstruct", nil)
			}

			precision := uint8(payload[0])

			hll, err = NewHLL(precision, s.hashSeed)
			if err != nil {
				return nil, err
			}

		case hllOpAdd:
			if hll == nil {
				return nil, types.New(types.ErrCorruptedData, "hll.reconstruct", fmt.Errorf("add before create"))
			}
			hll.Add(payload)

		case hllOpSnap:
			restored, err := DeserializeHLL(payload)
			if err != nil {
				return nil, err
			}
			hll = restored

		case hllOpDelete:
			hll = nil
		}
	}

	if hll == nil {
		return nil, types.New(types.ErrKeyNotFound, "hll.reconstruct", nil)
	}

	return hll, nil
}

// Query logic:
// Engine must fetch all records for name, then call this.
// For HLL, data parameter is ignored - we just return cardinality.
func (s *HLLStore) QueryFromWrapped(records []types.Record, data []byte) (uint64, error) {
	hll, err := s.Reconstruct(records)
	if err != nil {
		return 0, err
	}

	return hll.Cardinality(), nil
}