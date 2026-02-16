// internal/engine/probabilistic.go
package engine

import (
	"KVengine-NASP/pkg/types"
	"fmt"
)

// CreateProbabilisticStructure creates a new probabilistic structure
func (e *KVEngine) CreateProbabilisticStructure(name string, params map[string]int) error {
	if e.closed {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("engine is closed"))
	}

	if e.probabilisticStore == nil {
		return types.New(types.ErrInternal, "CreateProbStructure", fmt.Errorf("probabilistic store not initialized"))
	}

	opBytes, err := e.probabilisticStore.Create(name, params)
	if err != nil {
		return err
	}

	key := fmt.Sprintf("prob:%s", name)
	return e.Put(key, opBytes)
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

	st, err := e.extractStructureType(records[0].Value)
	if err != nil {
		return types.New(types.ErrCorruptedData, "AddToProbStructure", err)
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

	st, err := e.extractStructureType(records[0].Value)
	if err != nil {
		return types.New(types.ErrCorruptedData, "DeleteProbStructure", err)
	}

	deleteOp := e.probabilisticStore.Delete(st)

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

func (e *KVEngine) extractStructureType(data []byte) (uint8, error) {
	if len(data) < 10 {
		return 0, types.New(types.ErrCorruptedData, "extractStructureType", fmt.Errorf("invalid data length"))
	}
	return data[0], nil
}
