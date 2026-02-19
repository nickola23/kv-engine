package probabilistic

import (
	"encoding/binary"
	"fmt"

	"KVengine-NASP/pkg/types"
)

type bloomOp uint8

const (
	opCreate bloomOp = 0
	opAdd    bloomOp = 1
	opSnap   bloomOp = 2
	opDelete bloomOp = 3
)

type BloomStore struct{}

func NewBloomStore() *BloomStore {
	return &BloomStore{}
}

// Operation Encoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func encodeOp(op bloomOp, payload []byte) []byte {
	size := 1 + 8 + len(payload)
	out := make([]byte, size)

	out[0] = byte(op)
	binary.LittleEndian.PutUint64(out[1:9], uint64(len(payload)))
	copy(out[9:], payload)

	return out
}

// Operation Decoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func decodeOp(data []byte) (bloomOp, []byte, error) {
	if len(data) < 9 {
		return 0, nil, types.New(types.ErrCorruptedData, "bloom.decode", nil)
	}

	op := bloomOp(data[0])
	payloadLen := binary.LittleEndian.Uint64(data[1:9])

	if uint64(len(data[9:])) != payloadLen {
		return 0, nil, types.New(types.ErrCorruptedData, "bloom.decode", nil)
	}

	return op, data[9:], nil
}

// Build CREATE operation.
// params must include "expected" and "false_positive".
func (s *BloomStore) BuildCreatePayload(params map[string]int) ([]byte, error) {
	expected, ok := params["expected"]
	if !ok || expected <= 0 {
		return nil, types.New(types.ErrInvalidConfig, "bloom.createPayload", nil)
	}

	falsePPM, ok := params["false_positive"]
	if !ok || falsePPM <= 0 {
		return nil, types.New(types.ErrInvalidConfig, "bloom.createPayload", nil)
	}

	payload := make([]byte, 16)

	binary.LittleEndian.PutUint64(payload[0:8], uint64(expected))
	binary.LittleEndian.PutUint64(payload[8:16], uint64(falsePPM))

	return payload, nil
}

// CREATE payload:
// | expected(8B) | falsePositivePPM(8B) |
func (s *BloomStore) CreateOp(expected uint64, falsePositivePPM uint64) []byte {
	payload := make([]byte, 16)
	binary.LittleEndian.PutUint64(payload[0:8], expected)
	binary.LittleEndian.PutUint64(payload[8:16], falsePositivePPM)

	return encodeOp(opCreate, payload)
}

// ADD payload:
// | raw data |
func (s *BloomStore) AddOp(data []byte) []byte {
	return encodeOp(opAdd, data)
}

// DELETE payload:
// | serialized bloom |
func (s *BloomStore) DeleteOp() []byte {
	return encodeOp(opDelete, nil)
}

// SNAPSHOT payload:
// empty
func (s *BloomStore) SnapshotOp(serialized []byte) []byte {
	return encodeOp(opSnap, serialized)
}


// Reconstruct BloomFilter from ordered records.
// Records MUST be sorted oldest → newest.
func (s *BloomStore) Reconstruct(records []types.Record) (*BloomFilter, error) {
	var bf *BloomFilter
	deleted := false

	for _, r := range records {
		op, payload, err := decodeOp(r.Value)
		if err != nil {
			return nil, err
		}

		switch op {
		case opCreate:
			if len(payload) != 16 {
				return nil, types.New(types.ErrCorruptedData, "bloom.reconstruct", nil)
			}

			expected := binary.LittleEndian.Uint64(payload[0:8])
			falsePPM := binary.LittleEndian.Uint64(payload[8:16])

			p := float64(falsePPM) / 1_000_000.0

			bf, err = NewBloomFilter(expected, p)
			if err != nil {
				return nil, err
			}
			deleted = false // Re-creating after delete

		case opAdd:
			if bf == nil {
				return nil, types.New(types.ErrCorruptedData, "bloom.reconstruct", fmt.Errorf("add before create"))
			}
			bf.Add(payload)

		case opSnap:
			restored, err := DeserializeBloom(payload)
			if err != nil {
				return nil, err
			}
			bf = restored
			deleted = false

		case opDelete:
			bf = nil
			deleted = true
		}
	}

	// If the last operation was a delete, return specific error
	if deleted {
		return nil, types.New(types.ErrKeyNotFound, "bloom.reconstruct", fmt.Errorf("structure was deleted"))
	}

	if bf == nil {
		return nil, types.New(types.ErrKeyNotFound, "bloom.reconstruct", nil)
	}

	return bf, nil
}

// Query logic:
// Engine must fetch all records for name, then call this.
// Records are wrapped by ProbabilisticStore, so we need to unwrap them first.
func (s *BloomStore) QueryFromWrapped(records []types.Record, data []byte) (uint64, error) {
	// Unwrap the records to get bloom-specific operations
	unwrappedRecords := make([]types.Record, 0, len(records))
	for _, r := range records {
		// The outer wrapper is: | structType(1B) | op(1B) | payloadLen(8B) | payload |
		// We need to extract the payload which contains the bloom operation
		if len(r.Value) < 10 {
			return 0, types.New(types.ErrCorruptedData, "bloom.query", fmt.Errorf("record too short"))
		}
		
		// Extract the bloom operation from the wrapped format
		// Skip structType(1B) + op(1B) + payloadLen(8B) = 10 bytes
		payloadLen := binary.LittleEndian.Uint64(r.Value[2:10])
		if uint64(len(r.Value[10:])) != payloadLen {
			return 0, types.New(types.ErrCorruptedData, "bloom.query", fmt.Errorf("payload length mismatch"))
		}
		
		// Create a new record with just the bloom operation (unwrapped)
		unwrappedRecord := types.Record{
			Key:       r.Key,
			Value:     r.Value[10:], // The bloom operation payload
			Timestamp: r.Timestamp,
			Tombstone: r.Tombstone,
			TTL:       r.TTL,
		}
		unwrappedRecords = append(unwrappedRecords, unwrappedRecord)
	}
	
	bf, err := s.Reconstruct(unwrappedRecords)
	if err != nil {
		return 0, err
	}

	if bf.MightContain(data) {
		return 1, nil
	}
	return 0, nil
}