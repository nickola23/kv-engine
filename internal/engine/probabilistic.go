// internal/engine/probabilistic.go
package engine

import (
	"KVengine-NASP/internal/probabilistic"
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"fmt"
)

// Probabilistic structures are stored as two regular records:
//
//	probmeta:<name> – metadata block: type(1B) | paramsLen(8B) | creation params
//	prob:<name>     – the structure state (a serialized snapshot)
//
// They cannot be changed with PUT/DELETE. Updates go through the store's merge
// operator: the current state and the ADD operation are merged into a new
// snapshot that replaces the old record, so every layer (memtable, SSTables,
// compaction) only ever needs the newest version of the key.

// Structure type identifiers (params["type"]).
const (
	ProbBloom   = 1
	ProbCMS     = 2
	ProbHLL     = 3
	ProbSimHash = 4
)

func probDataKey(name string) string { return probDataKeyPrefix + name }
func probMetaKey(name string) string { return probMetaKeyPrefix + name }

func validateProbName(op, name string) error {
	if name == "" {
		return types.New(types.ErrInvalidArg, op, fmt.Errorf("structure name must not be empty"))
	}
	return nil
}

// CreateProbabilisticStructure creates (or replaces) a structure. params must
// contain "type" plus the type specific parameters:
//
//	bloom:   expected, false_positive (parts per million)
//	cms:     epsilon, delta (parts per million)
//	hll:     p (precision 4..16)
//	simhash: bits (1..64, default 64)
func (e *KVEngine) CreateProbabilisticStructure(name string, params map[string]int) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	op := "CreateProbStructure"
	if err := e.checkOpen(op); err != nil {
		return err
	}
	if err := validateProbName(op, name); err != nil {
		return err
	}
	t, ok := params["type"]
	if !ok || t < ProbBloom || t > ProbSimHash {
		return types.New(types.ErrInvalidArg, op, fmt.Errorf("missing or unknown structure type"))
	}
	if err := e.allow(op); err != nil {
		return err
	}

	createOp, err := e.probabilisticStore.Create(name, params)
	if err != nil {
		return types.New(types.ErrInvalidArg, op, fmt.Errorf("invalid parameters: %w", err))
	}
	snaps, err := e.probabilisticStore.CompactionSnapshot([]types.Record{{Value: createOp}})
	if err != nil || len(snaps) != 1 {
		return types.New(types.ErrInvalidArg, op, fmt.Errorf("invalid parameters for structure type %d", t))
	}
	meta, err := e.probabilisticStore.BuildMetaPayload(uint8(t), params)
	if err != nil {
		return types.New(types.ErrInvalidArg, op, err)
	}

	ts := e.nextTimestamp()
	batch := []types.Record{
		{Key: probMetaKey(name), Value: meta, Timestamp: ts},
		{Key: probDataKey(name), Value: snaps[0].Value, Timestamp: e.nextTimestamp()},
	}
	return e.logAndApply(wal.NewBatchRecord(batch, ts))
}

// probState returns the structure type and current state of name.
func (e *KVEngine) probState(op, name string) (uint8, []byte, error) {
	meta, found, err := e.internalGet(probMetaKey(name))
	if err != nil {
		return 0, nil, err
	}
	if !found {
		return 0, nil, types.New(types.ErrKeyNotFound, op, fmt.Errorf("structure %q not found", name))
	}
	if len(meta) < 9 || uint64(len(meta)-9) != binary.LittleEndian.Uint64(meta[1:9]) {
		return 0, nil, types.New(types.ErrCorruptedData, op, fmt.Errorf("invalid metadata for %q", name))
	}
	state, found, err := e.internalGet(probDataKey(name))
	if err != nil {
		return 0, nil, err
	}
	if !found {
		return 0, nil, types.New(types.ErrCorruptedData, op, fmt.Errorf("structure %q has metadata but no data", name))
	}
	st, err := probabilistic.TypeOf(state)
	if err != nil || st != meta[0] {
		return 0, nil, types.New(types.ErrCorruptedData, op, fmt.Errorf("structure %q: state does not match metadata", name))
	}
	return meta[0], state, nil
}

// GetProbabilisticType returns the type of a structure (ProbBloom, ProbCMS, …).
func (e *KVEngine) GetProbabilisticType(name string) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("GetProbType"); err != nil {
		return 0, err
	}
	st, _, err := e.probState("GetProbType", name)
	return int(st), err
}

// AddToProbabilisticStructure adds an element using the merge operator.
func (e *KVEngine) AddToProbabilisticStructure(name string, data []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	op := "AddToProbStructure"
	if err := e.checkOpen(op); err != nil {
		return err
	}
	if err := validateProbName(op, name); err != nil {
		return err
	}
	if err := e.allow(op); err != nil {
		return err
	}
	st, state, err := e.probState(op, name)
	if err != nil {
		return err
	}
	newState, err := e.probabilisticStore.Merge(state, e.probabilisticStore.Add(st, data))
	if err != nil {
		return types.New(types.ErrCorruptedData, op, err)
	}
	return e.logAndApply(wal.NewRecord(probDataKey(name), newState, false, e.nextTimestamp(), 0))
}

// QueryProbabilisticStructure queries a structure:
// bloom → 1 if the element might be present, else 0; cms → estimated
// frequency; hll → estimated cardinality (data ignored); simhash → Hamming
// distance between the stored fingerprint and data's fingerprint.
func (e *KVEngine) QueryProbabilisticStructure(name string, data []byte) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	op := "QueryProbStructure"
	if err := e.checkOpen(op); err != nil {
		return 0, err
	}
	if err := validateProbName(op, name); err != nil {
		return 0, err
	}
	if err := e.allow(op); err != nil {
		return 0, err
	}
	_, state, err := e.probState(op, name)
	if err != nil {
		return 0, err
	}
	return e.probabilisticStore.Query([]types.Record{{Key: probDataKey(name), Value: state}}, data)
}

// SimHashDistance returns the Hamming distance between two stored SimHash fingerprints.
func (e *KVEngine) SimHashDistance(name1, name2 string) (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	op := "SimHashDistance"
	if err := e.checkOpen(op); err != nil {
		return 0, err
	}
	if err := e.allow(op); err != nil {
		return 0, err
	}
	var fps [2]uint64
	for i, name := range []string{name1, name2} {
		st, state, err := e.probState(op, name)
		if err != nil {
			return 0, err
		}
		if st != ProbSimHash {
			return 0, types.New(types.ErrInvalidArg, op, fmt.Errorf("structure %q is not a SimHash", name))
		}
		if fps[i], err = e.probabilisticStore.SimHashFingerprint(state); err != nil {
			return 0, err
		}
	}
	return probabilistic.HammingDistanceOf(fps[0], fps[1]), nil
}

// DeleteProbabilisticStructure deletes a structure (metadata and state, atomically).
func (e *KVEngine) DeleteProbabilisticStructure(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	op := "DeleteProbStructure"
	if err := e.checkOpen(op); err != nil {
		return err
	}
	if err := validateProbName(op, name); err != nil {
		return err
	}
	if err := e.allow(op); err != nil {
		return err
	}
	if _, _, err := e.probState(op, name); err != nil {
		return err
	}
	ts := e.nextTimestamp()
	batch := []types.Record{
		{Key: probMetaKey(name), Tombstone: true, Timestamp: ts},
		{Key: probDataKey(name), Tombstone: true, Timestamp: e.nextTimestamp()},
	}
	return e.logAndApply(wal.NewBatchRecord(batch, ts))
}
