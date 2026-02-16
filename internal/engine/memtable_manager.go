// internal/engine/memtable_manager.go
package engine

import (
	"KVengine-NASP/internal/memtable"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// performFlush flushes memtable to SSTable
func (e *KVEngine) performFlush() error {
	records, err := e.activeMemtable.Flush()
	if err != nil {
		return types.New(types.ErrMemtable, "performFlush", fmt.Errorf("memtable flush failed: %w", err))
	}

	if len(records) == 0 {
		return nil
	}

	// Handle multi-memtable logic
	if e.config.Memtable.TableCount > 1 {
		e.immutableMemtables = append(e.immutableMemtables, e.activeMemtable)
		e.activeMemtable = memtable.New(e.config.Memtable)

		if len(e.immutableMemtables) > e.config.Memtable.TableCount {
			e.immutableMemtables = e.immutableMemtables[1:]
		}
	}

	// Write SSTable using sstable.Flush
	sstHandle, err := e.sstableWriter.Write(records)
	if err != nil {
		return types.New(types.ErrSSTable, "performFlush", fmt.Errorf("SSTable write failed: %w", err))
	}

	// Insert into LSM Tree
	if err := e.lsmTree.Insert(sstHandle); err != nil {
		return types.New(types.ErrCompaction, "performFlush", fmt.Errorf("LSM insert failed: %w", err))
	}

	// Truncate WAL
	if len(e.wal.Segments()) > 0 {
		activeSeg := e.wal.ActiveSeg()
		if activeSeg != nil && activeSeg.MaxLSN() > 0 {
			activeSeg.SetPersisted(true)

			if err := e.wal.Truncate(activeSeg.MaxLSN()); err != nil {
				fmt.Printf("WAL truncate warning: %v\n", err)
			}
		}
	}

	// Check compaction
	if err := e.lsmTree.Compact(); err != nil {
		fmt.Printf("Compaction warning: %v\n", err)
	}

	return nil
}
