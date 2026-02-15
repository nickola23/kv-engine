package probabilistic

import (
	"encoding/binary"
	"fmt"

	"KVengine-NASP/pkg/types"
)

type StructureType uint8

const (
	typeBloom   StructureType = 1
	typeCMS     StructureType = 2
	typeHLL     StructureType = 3
	typeSimHash StructureType = 4
)

type ProbabilisticStore struct {
	bloom   *BloomStore
	cms     *CMSStore
	hll     *HLLStore
	simhash *SimHashStore
}

func NewProbabilisticStore(hashSeed uint64) *ProbabilisticStore {
	return &ProbabilisticStore{
		bloom:   NewBloomStore(),
		cms:     NewCMSStore(),
		hll:     NewHLLStore(hashSeed),
		simhash: NewSimHashStore(hashSeed),
	}
}

// Universal Encoding Layout:
// | structType(1B) | op(1B) | payloadLen(8B) | payload |
func wrapOp(st StructureType, op uint8, payload []byte) []byte {
	size := 1 + 1 + 8 + len(payload)
	out := make([]byte, size)

	out[0] = byte(st)
	out[1] = op
	binary.LittleEndian.PutUint64(out[2:10], uint64(len(payload)))
	copy(out[10:], payload)

	return out
}

// Universal Decoding Layout:
// | structType(1B) | op(1B) | payloadLen(8B) | payload |
func unwrapOp(data []byte) (StructureType, uint8, []byte, error) {
	if len(data) < 10 {
		return 0, 0, nil, types.New(types.ErrCorruptedData, "prob.unwrap", nil)
	}

	st := StructureType(data[0])
	op := data[1]
	length := binary.LittleEndian.Uint64(data[2:10])

	if uint64(len(data[10:])) != length {
		return 0, 0, nil, types.New(types.ErrCorruptedData, "prob.unwrap", nil)
	}

	return st, op, data[10:], nil
}

// Build CREATE operation.
// params must include "type".
func (p *ProbabilisticStore) Create(name string, params map[string]int) ([]byte, error) {
	t, ok := params["type"]
	if !ok {
		return nil, types.New(types.ErrInvalidConfig, "prob.create", fmt.Errorf("missing type"))
	}

	switch t {

	case 1:
		payload, err := p.bloom.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
		return wrapOp(typeBloom, 0, payload), nil

	case 2:
		payload, err := p.cms.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
		return wrapOp(typeCMS, 0, payload), nil

	case 3:
		payload, err := p.hll.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
		return wrapOp(typeHLL, 0, payload), nil

	case 4:
		payload, err := p.simhash.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
		return wrapOp(typeSimHash, 0, payload), nil
	}

	return nil, types.New(types.ErrInvalidConfig, "prob.create", fmt.Errorf("unknown type"))
}

// Build ADD operation.
func (p *ProbabilisticStore) Add(st uint8, payload []byte) []byte {
	return wrapOp(StructureType(st), 1, payload)
}

// Build DELETE operation.
func (p *ProbabilisticStore) Delete(st uint8) []byte {
	return wrapOp(StructureType(st), 3, nil)
}

// Query from ordered records.
// Engine must pass ALL records for structure.
func (p *ProbabilisticStore) Query(records []types.Record, data []byte) (uint64, error) {

	if len(records) == 0 {
		return 0, types.New(types.ErrKeyNotFound, "prob.query", nil)
	}

	st, _, _, err := unwrapOp(records[0].Value)
	if err != nil {
		return 0, err
	}

	switch st {
	case typeBloom:
		return p.bloom.QueryFromWrapped(records, data)

	case typeCMS:
		return p.cms.QueryFromWrapped(records, data)

	case typeHLL:
		return p.hll.QueryFromWrapped(records, data)

	case typeSimHash:
		return p.simhash.QueryFromWrapped(records, data)
	}

	return 0, types.New(types.ErrInternal, "prob.query", fmt.Errorf("unknown structure type"))
}
