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
	structType := StructureType(st)
	
	// Encode the payload according to the structure type
	var encodedPayload []byte
	switch structType {
	case typeBloom:
		encodedPayload = p.bloom.AddOp(payload)
	case typeCMS:
		encodedPayload = p.cms.AddOp(payload)
	case typeHLL:
		encodedPayload = p.hll.AddOp(payload)
	case typeSimHash:
		encodedPayload = p.simhash.AddOp(payload, 1)
	default:
		// Fallback: just wrap the raw payload (shouldn't happen)
		encodedPayload = payload
	}
	
	// Now wrap the encoded operation
	return wrapOp(structType, 1, encodedPayload)
}

// Build DELETE operation.
func (p *ProbabilisticStore) Delete(st uint8) []byte {
	return wrapOp(StructureType(st), 3, nil)
}

// Query from ordered records.
// Engine must pass ALL records for structure.
// FIXED: Now properly unwraps records before passing to individual stores
func (p *ProbabilisticStore) Query(records []types.Record, data []byte) (uint64, error) {

	if len(records) == 0 {
		return 0, types.New(types.ErrKeyNotFound, "prob.query", nil)
	}

	st, _, _, err := unwrapOp(records[0].Value)
	if err != nil {
		return 0, err
	}

	// Strip the structType byte from all records before passing to individual stores
	// The wrapped format is: 		structType(1B) | op(1B) | payloadLen(8B) | payload
	// Individual stores expect: 	op(1B) | payloadLen(8B) | payload
	unwrappedRecords := make([]types.Record, len(records))
	for i, r := range records {
		if len(r.Value) < 1 {
			return 0, types.New(types.ErrCorruptedData, "prob.query",
				fmt.Errorf("record value too short at index %d", i))
		}
		unwrappedRecords[i] = types.Record{
			Key:       r.Key,
			Value:     r.Value[1:],
			Timestamp: r.Timestamp,
			Tombstone: r.Tombstone,
			TTL:       r.TTL,
		}
	}

	switch st {
	case typeBloom:
		return p.bloom.QueryFromWrapped(unwrappedRecords, data)

	case typeCMS:
		return p.cms.QueryFromWrapped(unwrappedRecords, data)

	case typeHLL:
		return p.hll.QueryFromWrapped(unwrappedRecords, data)

	case typeSimHash:
		return p.simhash.QueryFromWrapped(unwrappedRecords, data)
	}

	return 0, types.New(types.ErrInternal, "prob.query", fmt.Errorf("unknown structure type"))
}

// CompactionSnapshot is called during LSM compaction when multiple records
// for the same probabilistic structure key are being merged.
// It reconstructs the final state from all ops and returns a single SNAPSHOT
// record that replaces them all, dropping the individual ADD ops.
//
// Input: all records for one key, sorted oldest→newest.
// Output: slice with a single SNAPSHOT record (or empty if the structure was deleted).
//
// Layout reminder:
//   record.Value = wrapOp format: structType(1B) | op(1B) | payloadLen(8B) | payload
//   Reconstruct expects inner format:             op(1B) | payloadLen(8B) | payload
func (p *ProbabilisticStore) CompactionSnapshot(records []types.Record) ([]types.Record, error) {
	if len(records) == 0 {
		return nil, nil
	}

	// Detect structure type from the first record's leading byte.
	if len(records[0].Value) < 1 {
		return nil, types.New(types.ErrCorruptedData, "prob.compactionSnapshot",
			fmt.Errorf("record value too short"))
	}
	st := StructureType(records[0].Value[0])

	// Strip the structType byte so each individual store's Reconstruct gets
	// the inner encodeOp format it expects: op(1B) | payloadLen(8B) | payload.
	inner := make([]types.Record, len(records))
	for i, r := range records {
		if len(r.Value) < 1 {
			return nil, types.New(types.ErrCorruptedData, "prob.compactionSnapshot",
				fmt.Errorf("record value too short at index %d", i))
		}
		inner[i] = types.Record{
			Key:       r.Key,
			Value:     r.Value[1:],
			Timestamp: r.Timestamp,
			Tombstone: r.Tombstone,
			TTL:       r.TTL,
		}
	}

	newestTs := records[len(records)-1].Timestamp

	var snapshotValue []byte

	switch st {
	case typeBloom:
		bf, err := p.bloom.Reconstruct(inner)
		if err != nil {
			// Structure was deleted or never properly created – drop all records.
			return nil, nil
		}
		// Re-wrap: structType(1B) + encodeOp(opSnap, serialized)
		snapInner := p.bloom.SnapshotOp(bf.Serialize())
		snapshotValue = append([]byte{byte(typeBloom)}, snapInner...)

	case typeCMS:
		cms, err := p.cms.Reconstruct(inner)
		if err != nil {
			return nil, nil
		}
		snapInner := p.cms.SnapshotOp(cms.Serialize())
		snapshotValue = append([]byte{byte(typeCMS)}, snapInner...)

	case typeHLL:
		hll, err := p.hll.Reconstruct(inner)
		if err != nil {
			return nil, nil
		}
		snapInner := p.hll.SnapshotOp(hll.Serialize())
		snapshotValue = append([]byte{byte(typeHLL)}, snapInner...)

	case typeSimHash:
		sh, err := p.simhash.Reconstruct(inner)
		if err != nil {
			return nil, nil
		}
		snapInner := p.simhash.SnapshotOp(sh.Serialize())
		snapshotValue = append([]byte{byte(typeSimHash)}, snapInner...)

	default:
		return nil, types.New(types.ErrCorruptedData, "prob.compactionSnapshot",
			fmt.Errorf("unknown structure type %d", st))
	}

	snap := types.Record{
		Key:       records[0].Key,
		Value:     snapshotValue,
		Timestamp: newestTs,
		Tombstone: false,
		TTL:       0,
	}
	return []types.Record{snap}, nil
}

// IsProbabilisticValue returns true if a record value is a wrapped probabilistic
// operation (structType byte 1–4, minimum 10 bytes).
// Exported so the LSM compaction layer can detect these records.
func IsProbabilisticValue(value []byte) bool {
	if len(value) < 10 {
		return false
	}
	st := value[0]
	return st >= 1 && st <= 4
}

func (p *ProbabilisticStore) BuildMetaPayload(st uint8, params map[string]int) ([]byte, error) {
	var payload []byte

	switch StructureType(st) {
	case typeBloom:
		var err error
		payload, err = p.bloom.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
	case typeCMS:
		var err error
		payload, err = p.cms.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
	case typeHLL:
		var err error
		payload, err = p.hll.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
	case typeSimHash:
		var err error
		payload, err = p.simhash.BuildCreatePayload(params)
		if err != nil {
			return nil, err
		}
	default:
		return nil, types.New(types.ErrInvalidConfig, "prob.buildMeta", fmt.Errorf("unknown type"))
	}

	out := make([]byte, 1+8+len(payload))
	out[0] = byte(st)
	binary.LittleEndian.PutUint64(out[1:9], uint64(len(payload)))
	copy(out[9:], payload)

	return out, nil
}