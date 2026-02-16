// internal/engine/probabilistic.go
package engine

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"fmt"
)

func (e *KVEngine) CreateProbabilisticStructure(name string, params map[string]int) error {
	if e.closed {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	t, ok := params["type"]
	if !ok {
		return types.New(types.ErrInvalidConfig, "CreateProbStructure", fmt.Errorf("missing type"))
	}

	createOp, err := e.probabilisticStore.Create(name, params)
	if err != nil {
		return err
	}

	metaPayload, err := e.probabilisticStore.BuildMetaPayload(uint8(t), params)
	if err != nil {
		return err
	}

	metaKey := fmt.Sprintf("probmeta:%s", name)
	dataKey := fmt.Sprintf("prob:%s", name)

	if err := e.Put(metaKey, metaPayload); err != nil {
		return err
	}

	return e.Put(dataKey, createOp)
}

// AddToProbabilisticStructure adds data to a probabilistic structure
func (e *KVEngine) AddToProbabilisticStructure(name string, data []byte) error {
	if e.closed {
		return types.New(types.ErrInternal, "AddToProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "AddToProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "AddToProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return types.New(types.ErrKeyNotFound, "AddToProbStructure", fmt.Errorf("structure %s not found", name))
	}

	st, _, err := e.getProbMeta(name)
	if err != nil {
		return err
	}

	addOp := e.probabilisticStore.Add(st, data)
	return e.Put(key, addOp)
}

// QueryProbabilisticStructure queries a probabilistic structure
func (e *KVEngine) QueryProbabilisticStructure(name string, data []byte) (uint64, error) {
	if e.closed {
		return 0, types.New(types.ErrInternal, "QueryProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return 0, types.New(types.ErrInternal, "QueryProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return 0, types.New(types.ErrKeyNotFound, "QueryProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return 0, types.New(types.ErrKeyNotFound, "QueryProbStructure", fmt.Errorf("structure %s not found", name))
	}

	return e.probabilisticStore.Query(records, data) 
}

// DeleteProbabilisticStructure deletes a probabilistic structure
func (e *KVEngine) DeleteProbabilisticStructure(name string) error {
	if e.closed {
		return types.New(types.ErrInternal, "DeleteProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "DeleteProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	key := fmt.Sprintf("prob:%s", name)

	records, err := e.getAllRecordsForKey(key)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "DeleteProbStructure", fmt.Errorf("structure %s not found: %w", name, err))
	}

	if len(records) == 0 {
		return types.New(types.ErrKeyNotFound, "DeleteProbStructure", fmt.Errorf("structure %s not found", name))
	}

	st, _, err := e.getProbMeta(name)
	if err != nil {
		return err
	}

	deleteOp := e.probabilisticStore.Delete(st)

	metaKey := fmt.Sprintf("probmeta:%s", name)

	if err := e.Delete(metaKey); err != nil {
		return err
	}

	return e.Put(key, deleteOp)
}

// Helper methods for probabilistic structures

func (e *KVEngine) getAllRecordsForKey(key string) ([]types.Record, error) {
	var allRecords []types.Record

	if e.lsmTree != nil {
		lsmRecords, err := e.lsmTree.PrefixScan(key)
		if err == nil {
			allRecords = append(allRecords, lsmRecords...)
		}
	}

	for i := 0; i < len(e.immutableMemtables); i++ {
		if record, found := e.immutableMemtables[i].Get(key); found {
			allRecords = append(allRecords, record)
		}
	}

	if e.activeMemtable != nil {
		if record, found := e.activeMemtable.Get(key); found {
			allRecords = append(allRecords, record)
		}
	}


	if len(allRecords) == 0 {
		return nil, types.New(types.ErrKeyNotFound, "getAllRecordsForKey", nil)
	}

	e.sortRecordsByTimestamp(allRecords)

	return allRecords, nil
}

func (e *KVEngine) sortRecordsByTimestamp(records []types.Record) {
	n := len(records)
	for i := 0; i < n-1; i++ {
		for j := 0; j < n-i-1; j++ {
			if records[j].Timestamp > records[j+1].Timestamp {
				records[j], records[j+1] = records[j+1], records[j]
			}
		}
	}
}

func (e *KVEngine) getProbMeta(name string) (uint8, []byte, error) {
	key := fmt.Sprintf("probmeta:%s", name)

	value, err := e.Get(key)
	if err != nil {
		return 0, nil, types.New(types.ErrKeyNotFound, "getProbMeta", err)
	}

	if len(value) < 9 {
		return 0, nil, types.New(types.ErrCorruptedData, "getProbMeta", fmt.Errorf("invalid meta format"))
	}

	st := value[0]
	length := binary.LittleEndian.Uint64(value[1:9])

	if uint64(len(value[9:])) != length {
		return 0, nil, types.New(types.ErrCorruptedData, "getProbMeta", fmt.Errorf("invalid meta payload"))
	}

	return st, value[9:], nil
}
