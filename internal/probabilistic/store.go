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
// The returned value is: structType(1B) | op(1B) | payloadLen(8B) | payload,
// where payload is the raw element (SimHash: weight(4B) | element).
func (p *ProbabilisticStore) Add(st uint8, payload []byte) []byte {
	structType := StructureType(st)
	if structType == typeSimHash {
		weighted := make([]byte, 4+len(payload))
		binary.LittleEndian.PutUint32(weighted[0:4], 1)
		copy(weighted[4:], payload)
		payload = weighted
	}
	return wrapOp(structType, 1, payload)
}

// Build DELETE operation.
func (p *ProbabilisticStore) Delete(st uint8) []byte {
	return wrapOp(StructureType(st), 3, nil)
}

// innerRecords strips the structure-type byte so every record carries the
// per-structure op format (op | payloadLen | payload) and checks that all
// records describe the same structure type.
func innerRecords(records []types.Record) (StructureType, []types.Record, error) {
	if len(records) == 0 {
		return 0, nil, types.New(types.ErrKeyNotFound, "prob.inner", nil)
	}
	st, _, _, err := unwrapOp(records[0].Value)
	if err != nil {
		return 0, nil, err
	}
	inner := make([]types.Record, len(records))
	for i, r := range records {
		rst, _, _, err := unwrapOp(r.Value)
		if err != nil {
			return 0, nil, err
		}
		if rst != st {
			return 0, nil, types.New(types.ErrCorruptedData, "prob.inner",
				fmt.Errorf("mixed structure types in records"))
		}
		inner[i] = types.Record{Key: r.Key, Value: r.Value[1:], Timestamp: r.Timestamp, TTL: r.TTL}
	}
	return st, inner, nil
}

// Query from ordered records (oldest first). A single snapshot record is enough.
func (p *ProbabilisticStore) Query(records []types.Record, data []byte) (uint64, error) {
	st, inner, err := innerRecords(records)
	if err != nil {
		return 0, err
	}
	switch st {
	case typeBloom:
		return p.bloom.QueryFromWrapped(inner, data)
	case typeCMS:
		return p.cms.QueryFromWrapped(inner, data)
	case typeHLL:
		return p.hll.QueryFromWrapped(inner, data)
	case typeSimHash:
		return p.simhash.QueryFromWrapped(inner, data)
	}
	return 0, types.New(types.ErrInternal, "prob.query", fmt.Errorf("unknown structure type"))
}

// Merge is the merge operator used for updates: it applies op (an ADD built by
// Add) to the current state (a CREATE or SNAPSHOT value) and returns the new
// state as a single SNAPSHOT value that replaces the old record.
func (p *ProbabilisticStore) Merge(current []byte, op []byte) ([]byte, error) {
	records := []types.Record{{Value: current}, {Value: op}}
	snaps, err := p.CompactionSnapshot(records)
	if err != nil {
		return nil, err
	}
	if len(snaps) != 1 {
		return nil, types.New(types.ErrCorruptedData, "prob.merge", fmt.Errorf("structure state is invalid"))
	}
	return snaps[0].Value, nil
}

// TypeOf returns the structure type stored in a value.
func TypeOf(value []byte) (uint8, error) {
	st, _, _, err := unwrapOp(value)
	return uint8(st), err
}

// SimHashFingerprint returns the fingerprint of a SimHash state value.
func (p *ProbabilisticStore) SimHashFingerprint(value []byte) (uint64, error) {
	st, inner, err := innerRecords([]types.Record{{Value: value}})
	if err != nil {
		return 0, err
	}
	if st != typeSimHash {
		return 0, types.New(types.ErrInvalidArg, "prob.simhashFingerprint", fmt.Errorf("structure is not a SimHash"))
	}
	sh, err := p.simhash.Reconstruct(inner)
	if err != nil {
		return 0, err
	}
	return sh.Fingerprint(), nil
}

// HammingDistanceOf returns the number of differing fingerprint bits.
func HammingDistanceOf(a, b uint64) uint64 { return HammingDistance(a, b) }

// CompactionSnapshot is called during LSM compaction when multiple records
// for the same probabilistic structure key are being merged.
// It reconstructs the final state from all ops and returns a single SNAPSHOT
// record that replaces them all, dropping the individual ADD ops.
//
// Input: all records for one key, sorted oldest→newest.
// Output: slice with a single SNAPSHOT record (or empty if the structure was deleted).
//
// Layout reminder:
//
//	record.Value = wrapOp format: structType(1B) | op(1B) | payloadLen(8B) | payload
//	Reconstruct expects inner format:             op(1B) | payloadLen(8B) | payload
func (p *ProbabilisticStore) CompactionSnapshot(records []types.Record) ([]types.Record, error) {
	if len(records) == 0 {
		return nil, nil
	}

	st, inner, err := innerRecords(records)
	if err != nil {
		return nil, err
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
