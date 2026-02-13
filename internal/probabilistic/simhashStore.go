package probabilistic

import (
	"encoding/binary"
	"fmt"

	"KVengine-NASP/pkg/types"
)

type simhashOp uint8

const (
	simhashOpCreate simhashOp = 0
	simhashOpAdd    simhashOp = 1
	simhashOpSnap   simhashOp = 2
	simhashOpDelete simhashOp = 3
)

type SimHashStore struct {
	hashSeed uint64
}

func NewSimHashStore(hashSeed uint64) *SimHashStore {
	return &SimHashStore{
		hashSeed: hashSeed,
	}
}

// Operation Encoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func encodeSimHashOp(op simhashOp, payload []byte) []byte {
	size := 1 + 8 + len(payload)
	out := make([]byte, size)

	out[0] = byte(op)
	binary.LittleEndian.PutUint64(out[1:9], uint64(len(payload)))
	copy(out[9:], payload)

	return out
}

// Operation Decoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func decodeSimHashOp(data []byte) (simhashOp, []byte, error) {
	if len(data) < 9 {
		return 0, nil, types.New(types.ErrCorruptedData, "simhash.decode", nil)
	}

	op := simhashOp(data[0])
	payloadLen := binary.LittleEndian.Uint64(data[1:9])

	if uint64(len(data[9:])) != payloadLen {
		return 0, nil, types.New(types.ErrCorruptedData, "simhash.decode", nil)
	}

	return op, data[9:], nil
}

// Build CREATE operation.
// params must include "bits" (number of bits, default 64).
func (s *SimHashStore) BuildCreatePayload(params map[string]int) ([]byte, error) {
	bits, ok := params["bits"]
	if !ok || bits <= 0 || bits > 64 {
		bits = 64
	}

	payload := make([]byte, 4)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(bits))

	return payload, nil
}

// CREATE payload:
// | bits(4B) |
func (s *SimHashStore) CreateOp(bits int) []byte {
	payload := make([]byte, 4)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(bits))

	return encodeSimHashOp(simhashOpCreate, payload)
}

// ADD payload:
// | weight(4B) | raw data |
func (s *SimHashStore) AddOp(data []byte, weight int) []byte {
	payload := make([]byte, 4+len(data))
	binary.LittleEndian.PutUint32(payload[0:4], uint32(weight))
	copy(payload[4:], data)

	return encodeSimHashOp(simhashOpAdd, payload)
}

// DELETE payload:
// empty
func (s *SimHashStore) DeleteOp() []byte {
	return encodeSimHashOp(simhashOpDelete, nil)
}

// SNAPSHOT payload:
// | serialized simhash |
func (s *SimHashStore) SnapshotOp(serialized []byte) []byte {
	return encodeSimHashOp(simhashOpSnap, serialized)
}

// Reconstruct SimHash from ordered records.
// Records MUST be sorted oldest → newest.
func (s *SimHashStore) Reconstruct(records []types.Record) (*SimHash, error) {
	var simhash *SimHash

	for _, r := range records {
		op, payload, err := decodeSimHashOp(r.Value)
		if err != nil {
			return nil, err
		}

		switch op {
		case simhashOpCreate:
			if len(payload) != 4 {
				return nil, types.New(types.ErrCorruptedData, "simhash.reconstruct", nil)
			}

			bits := int(binary.LittleEndian.Uint32(payload[0:4]))
			simhash = NewSimHash(bits)

		case simhashOpAdd:
			if simhash == nil {
				return nil, types.New(types.ErrCorruptedData, "simhash.reconstruct", fmt.Errorf("add before create"))
			}
			if len(payload) < 4 {
				return nil, types.New(types.ErrCorruptedData, "simhash.reconstruct", fmt.Errorf("invalid add payload"))
			}

			weight := int(binary.LittleEndian.Uint32(payload[0:4]))
			data := payload[4:]
			simhash.Add(data, weight, s.hashSeed)

		case simhashOpSnap:
			restored, err := DeserializeSimHash(payload)
			if err != nil {
				return nil, err
			}
			simhash = restored

		case simhashOpDelete:
			simhash = nil
		}
	}

	if simhash == nil {
		return nil, types.New(types.ErrKeyNotFound, "simhash.reconstruct", nil)
	}

	return simhash, nil
}

// Query logic:
// Engine must fetch all records for name, then call this.
// Returns Hamming distance between stored fingerprint and query data.
func (s *SimHashStore) QueryFromWrapped(records []types.Record, data []byte) (uint64, error) {
	simhash, err := s.Reconstruct(records)
	if err != nil {
		return 0, err
	}

	// Create temporary SimHash for query data
	queryHash := NewSimHash(simhash.bits)
	queryHash.Add(data, 1, s.hashSeed)

	return HammingDistance(simhash.Fingerprint(), queryHash.Fingerprint()), nil
}