package probabilistic

import (
	"encoding/binary"
	"fmt"

	"KVengine-NASP/pkg/types"
)

type cmsOp uint8

const (
	cmsOpCreate cmsOp = 0
	cmsOpAdd    cmsOp = 1
	cmsOpSnap   cmsOp = 2
	cmsOpDelete cmsOp = 3
)

type CMSStore struct{}

func NewCMSStore() *CMSStore {
	return &CMSStore{}
}

// Operation Encoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func encodeCMSOp(op cmsOp, payload []byte) []byte {
	size := 1 + 8 + len(payload)
	out := make([]byte, size)

	out[0] = byte(op)
	binary.LittleEndian.PutUint64(out[1:9], uint64(len(payload)))
	copy(out[9:], payload)

	return out
}

// Operation Decoding Layout:
// | op(1B) | payloadLen(8B) | payload |
func decodeCMSOp(data []byte) (cmsOp, []byte, error) {
	if len(data) < 9 {
		return 0, nil, types.New(types.ErrCorruptedData, "cms.decode", nil)
	}

	op := cmsOp(data[0])
	payloadLen := binary.LittleEndian.Uint64(data[1:9])

	if uint64(len(data[9:])) != payloadLen {
		return 0, nil, types.New(types.ErrCorruptedData, "cms.decode", nil)
	}

	return op, data[9:], nil
}

// Build CREATE operation.
// params must include "epsilon" and "delta".
func (s *CMSStore) BuildCreatePayload(params map[string]int) ([]byte, error) {
	epsilon, ok := params["epsilon"]
	if !ok || epsilon <= 0 {
		return nil, types.New(types.ErrInvalidConfig, "cms.createPayload", nil)
	}

	delta, ok := params["delta"]
	if !ok || delta <= 0 {
		return nil, types.New(types.ErrInvalidConfig, "cms.createPayload", nil)
	}

	payload := make([]byte, 16)

	binary.LittleEndian.PutUint64(payload[0:8], uint64(epsilon))
	binary.LittleEndian.PutUint64(payload[8:16], uint64(delta))

	return payload, nil
}

// CREATE payload:
// | epsilonPPM(8B) | deltaPPM(8B) |
func (s *CMSStore) CreateOp(epsilonPPM uint64, deltaPPM uint64) []byte {
	payload := make([]byte, 16)
	binary.LittleEndian.PutUint64(payload[0:8], epsilonPPM)
	binary.LittleEndian.PutUint64(payload[8:16], deltaPPM)

	return encodeCMSOp(cmsOpCreate, payload)
}

// ADD payload:
// | raw data |
func (s *CMSStore) AddOp(data []byte) []byte {
	return encodeCMSOp(cmsOpAdd, data)
}

// DELETE payload:
// empty
func (s *CMSStore) DeleteOp() []byte {
	return encodeCMSOp(cmsOpDelete, nil)
}

// SNAPSHOT payload:
// | serialized cms |
func (s *CMSStore) SnapshotOp(serialized []byte) []byte {
	return encodeCMSOp(cmsOpSnap, serialized)
}

// Reconstruct CountMinSketch from ordered records.
// Records MUST be sorted oldest → newest.
func (s *CMSStore) Reconstruct(records []types.Record) (*CountMinSketch, error) {
	var cms *CountMinSketch

	for _, r := range records {
		op, payload, err := decodeCMSOp(r.Value)
		if err != nil {
			return nil, err
		}

		switch op {
		case cmsOpCreate:
			if len(payload) != 16 {
				return nil, types.New(types.ErrCorruptedData, "cms.reconstruct", nil)
			}

			epsilonPPM := binary.LittleEndian.Uint64(payload[0:8])
			deltaPPM := binary.LittleEndian.Uint64(payload[8:16])

			epsilon := float64(epsilonPPM) / 1_000_000.0
			delta := float64(deltaPPM) / 1_000_000.0

			cms, err = NewCountMinSketch(epsilon, delta)
			if err != nil {
				return nil, err
			}

		case cmsOpAdd:
			if cms == nil {
				return nil, types.New(types.ErrCorruptedData, "cms.reconstruct", fmt.Errorf("add before create"))
			}
			cms.Add(payload)

		case cmsOpSnap:
			restored, err := DeserializeCMS(payload)
			if err != nil {
				return nil, err
			}
			cms = restored

		case cmsOpDelete:
			cms = nil
		}
	}

	if cms == nil {
		return nil, types.New(types.ErrKeyNotFound, "cms.reconstruct", nil)
	}

	return cms, nil
}

// Query logic:
// Engine must fetch all records for name, then call this.
func (s *CMSStore) QueryFromWrapped(records []types.Record, data []byte) (uint64, error) {
	cms, err := s.Reconstruct(records)
	if err != nil {
		return 0, err
	}

	return cms.Estimate(data), nil
}