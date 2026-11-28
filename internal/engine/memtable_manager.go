// internal/engine/memtable_manager.go
package engine

import (
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// rotateMemtable freezes the active memtable (it becomes read-only) and
// starts a new one. When all TableCount memtables are full, the oldest
// read-only table is flushed to an SSTable.
func (e *KVEngine) rotateMemtable() error {
	if e.activeMemtable.Size() == 0 {
		return nil
	}
	e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
	e.immutableFirstSegs = append(e.immutableFirstSegs, e.activeFirstSeg)
	e.activeMemtable = memtable.New(e.config.Memtable)
	e.activeFirstSeg = -1

	for len(e.immutableMemtables) >= e.config.Memtable.TableCount {
		if err := e.flushOldestImmutable(); err != nil {
			return err
		}
	}
	return nil
}

// flushOldestImmutable writes the oldest read-only memtable to a new level-0
// SSTable, drops it from memory, deletes WAL segments that are now fully
// persisted and runs compaction if needed.
func (e *KVEngine) flushOldestImmutable() error {
	if len(e.immutableMemtables) == 0 {
		return nil
	}
	oldest := e.immutableMemtables[0]

	records, err := oldest.Flush()
	if err != nil {
		return types.New(types.ErrMemtable, "flushOldestImmutable", fmt.Errorf("memtable flush failed: %w", err))
	}
	if len(records) > 0 {
		handle, err := e.sstableWriter.Write(records)
		if err != nil {
			return types.New(types.ErrSSTable, "flushOldestImmutable", fmt.Errorf("SSTable write failed: %w", err))
		}
		if err := e.lsmTree.Insert(handle); err != nil {
			return types.New(types.ErrSSTable, "flushOldestImmutable", fmt.Errorf("LSM insert failed: %w", err))
		}
	}

	oldest.Clear()
	e.immutableMemtables = e.immutableMemtables[1:]
	e.immutableFirstSegs = e.immutableFirstSegs[1:]

	if err := e.truncateWAL(); err != nil {
		// Old segments stay on disk and are removed after the next flush.
		fmt.Printf("WARNING: WAL truncation failed: %v\n", err)
	}

	if err := e.lsmTree.Compact(); err != nil {
		fmt.Printf("WARNING: compaction error: %v\n", err)
	}
	return nil
}

// truncateWAL deletes every WAL segment older than the low-water mark: the
// oldest segment that still holds a record not yet persisted in an SSTable.
func (e *KVEngine) truncateWAL() error {
	lwm := e.wal.ActiveSeg().ID() + 1 // everything persisted
	lower := func(seg int) {
		if seg >= 0 && seg < lwm {
			lwm = seg
		}
	}
	lower(e.activeFirstSeg)
	for _, seg := range e.immutableFirstSegs {
		lower(seg)
	}
	lower(e.applyFloor)
	return e.wal.TruncateByLowWaterMark(lwm)
}

// flushAll freezes the active memtable and flushes every memtable to disk.
func (e *KVEngine) flushAll() error {
	if e.activeMemtable.Size() > 0 {
		e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
		e.immutableFirstSegs = append(e.immutableFirstSegs, e.activeFirstSeg)
		e.activeMemtable = memtable.New(e.config.Memtable)
		e.activeFirstSeg = -1
	}
	for len(e.immutableMemtables) > 0 {
		if err := e.flushOldestImmutable(); err != nil {
			return err
		}
	}
	return nil
}
