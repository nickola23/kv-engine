// internal/engine/memtable_manager.go
package engine

import (
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// rotateMemtable is called when the active memtable is full.
// The active memtable becomes immutable (read-only) and a new empty memtable becomes active.
// Returns true if a disk flush should be triggered (all N tables are full).
func (e *KVEngine) rotateMemtable() bool {
	e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
	e.activeMemtable = memtable.New(e.config.Memtable)

	// Flush is triggered only when we have TableCount immutable tables,
	// meaning the N-th table just became immutable (all N slots are occupied).
	return len(e.immutableMemtables) >= e.config.Memtable.TableCount
}

// flushOldestImmutable takes the oldest immutable memtable, flushes it to disk
// as an SSTable, then removes it from memory and truncates the corresponding WAL segments.
func (e *KVEngine) flushOldestImmutable() error {
	if len(e.immutableMemtables) == 0 {
		return nil
	}

	// Take the oldest immutable memtable (FIFO order)
	oldest := e.immutableMemtables[0]

	// Fetch all records — Flush() reads without deleting
	records, err := oldest.Flush()
	if err != nil {
		return types.New(types.ErrMemtable, "engine.flushOldestImmutable",
			fmt.Errorf("memtable flush failed: %w", err))
	}

	if len(records) == 0 {
		// Nothing to flush — just remove from the list
		e.immutableMemtables = e.immutableMemtables[1:]
		return nil
	}

	// Write the SSTable to disk
	sstHandle, err := e.sstableWriter.Write(records)
	if err != nil {
		return types.New(types.ErrSSTable, "flushOldestImmutable",
			fmt.Errorf("SSTable write failed: %w", err))
	}

	// Register the new SSTable in the LSM tree
	if err := e.lsmTree.Insert(sstHandle); err != nil {
		return types.New(types.ErrCompaction, "flushOldestImmutable",
			fmt.Errorf("LSM insert failed: %w", err))
	}

	// Data is safely on disk — clear the in-memory memtable
	oldest.Clear()
	e.immutableMemtables = e.immutableMemtables[1:]

	// --- WAL truncation via Low-Water Mark ---
	e.truncateWALAfterFlush()

	// Check whether compaction should be triggered
	if err := e.lsmTree.Compact(); err != nil {
		// Compaction failure is non-fatal — log and continue
		fmt.Printf("WARNING: compaction error: %v\n", err)
	}

	return nil
}

// truncateWALAfterFlush marks all WAL segments older than the current active segment
// as persisted, then deletes them using the Low-Water Mark mechanism.
//
// This is safe to call only AFTER a successful SSTable write, because at that point
// all data from those older segments is guaranteed to be on disk.
func (e *KVEngine) truncateWALAfterFlush() {
	segments := e.wal.Segments()
	if len(segments) == 0 {
		return
	}

	activeSeg := e.wal.ActiveSeg()
	if activeSeg == nil {
		return
	}

	// Mark every segment that is strictly older than the active segment as persisted.
	// The active segment contains ongoing writes and must NOT be marked persisted yet.
	for i, seg := range segments {
		if seg.ID() < activeSeg.ID() {
			if err := e.wal.MarkSegmentPersisted(i); err != nil {
				fmt.Printf("WARNING: could not mark segment %d as persisted: %v\n", seg.ID(), err)
			}
		}
	}

	// Low-Water Mark = ID of the active segment.
	// All segments with ID < lowWaterMark that are persisted will be deleted.
	lowWaterMark := activeSeg.ID()
	if err := e.wal.TruncateByLowWaterMark(lowWaterMark); err != nil {
		// WAL truncation failure is non-fatal — old segments remain on disk but
		// will be cleaned up on the next successful flush. Log and continue.
		fmt.Printf("WARNING: WAL truncation error (LWM=%d): %v\n", lowWaterMark, err)
	}
}

// performFlush is called when the active memtable is full.
// Rotates the memtable and, if all N tables are full, flushes the oldest to disk.
func (e *KVEngine) performFlush() error {
	shouldFlush := e.rotateMemtable()

	if !shouldFlush {
		// Not enough immutable tables yet — wait until all N slots are full
		return nil
	}

	return e.flushOldestImmutable()
}

// performFinalFlush is called when the engine is shutting down to flush all
// remaining in-memory data to disk, ensuring no data is lost.
func (e *KVEngine) performFinalFlush() error {
	// Rotate the active memtable if it has any data
	if e.activeMemtable.Size() > 0 {
		e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
		e.activeMemtable = memtable.New(e.config.Memtable)
	}

	// Flush all remaining immutable memtables to disk
	for len(e.immutableMemtables) > 0 {
		if err := e.flushOldestImmutable(); err != nil {
			return err
		}
	}

	return nil
}