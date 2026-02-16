// internal/engine/operations_batch.go
package engine

import (
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// BatchWrite performs multiple writes atomically
func (e *KVEngine) BatchWrite(entries []types.Record) error {
	if e.closed {
		return types.New(types.ErrInternal, "BatchWrite", fmt.Errorf("engine is closed"))
	}

	for _, record := range entries {
		walRecord := wal.NewRecord(record.Key, record.Value, false)
		if err := e.wal.Append(walRecord); err != nil {
			return types.New(types.ErrWAL, "BatchWrite", fmt.Errorf("batch WAL append failed: %w", err))
		}
	}

	for _, record := range entries {
		if err := e.activeMemtable.Put(record.Key, record.Value, record.Tombstone, record.TTL); err != nil {
			return types.New(types.ErrMemtable, "BatchWrite", fmt.Errorf("batch memtable put failed: %w", err))
		}

		if e.cache != nil {
			if record.Tombstone {
				e.cache.Delete(record.Key)
			} else {
				e.cache.Put(record.Key, record.Value)
			}
		}
	}

	if e.activeMemtable.IsFull() {
		if err := e.performFlush(); err != nil {
			return types.New(types.ErrInternal, "BatchWrite", fmt.Errorf("flush failed: %w", err))
		}
	}

	return nil
}

// DeleteRange deletes all keys in [min, max] range
func (e *KVEngine) DeleteRange(min string, max string) error {
	if e.closed {
		return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("engine is closed"))
	}

	records, err := e.RangeScan(min, max, 1, -1)
	if err != nil {
		return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("range scan failed: %w", err))
	}

	for _, record := range records {
		if err := e.Delete(record.Key); err != nil {
			return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("delete failed for key %s: %w", record.Key, err))
		}
	}

	return nil
}
