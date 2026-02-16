// internal/engine/stats.go
package engine

import (
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// WALStats returns statistics about the WAL
type WALStats struct {
	SegmentCount    int
	ActiveSegmentID int
	TotalBlocks     int
	MaxLSN          uint64
}

// GetWALStats returns statistics about the WAL
func (e *KVEngine) GetWALStats() WALStats {
	stats := WALStats{
		SegmentCount: len(e.wal.Segments()),
	}

	if e.wal.ActiveSeg() != nil {
		stats.ActiveSegmentID = e.wal.ActiveSeg().ID()
		stats.MaxLSN = e.wal.ActiveSeg().MaxLSN()
	}

	for _, seg := range e.wal.Segments() {
		stats.TotalBlocks += int(seg.CurBlocks())
	}

	return stats
}

// SyncWAL forces WAL to flush to disk
func (e *KVEngine) SyncWAL() error {
	if e.wal == nil {
		return types.New(types.ErrInternal, "SyncWAL", fmt.Errorf("WAL not initialized"))
	}

	if e.wal.ActiveSeg() != nil {
		if err := e.wal.ActiveSeg().Sync(); err != nil {
			return types.New(types.ErrWAL, "SyncWAL", err)
		}
	}

	return nil
}

// GetWAL returns the WAL instance
func (e *KVEngine) GetWAL() *wal.WAL {
	return e.wal
}
