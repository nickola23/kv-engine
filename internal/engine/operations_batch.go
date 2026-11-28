// internal/engine/operations_batch.go
package engine

import (
	"KVengine-NASP/internal/wal"
	"KVengine-NASP/pkg/types"
	"fmt"
)

// BatchWrite applies several puts/deletes atomically: they are written to the
// WAL as one single record, so after a crash either all or none of them are
// recovered. Entries with Tombstone=true are deletes; TTL is honoured for puts.
func (e *KVEngine) BatchWrite(entries []types.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("BatchWrite"); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	for _, rec := range entries {
		if err := validateWriteKey("BatchWrite", rec.Key); err != nil {
			return err
		}
	}
	if err := e.allow("BatchWrite"); err != nil {
		return err
	}

	batch := make([]types.Record, len(entries))
	for i, rec := range entries {
		out := types.Record{Key: rec.Key, Timestamp: e.nextTimestamp()}
		if rec.Tombstone {
			out.Tombstone = true
		} else {
			out.Value = copyBytes(rec.Value)
			if rec.TTL > 0 {
				out.TTL = rec.TTL
			}
		}
		batch[i] = out
	}
	return e.logAndApply(wal.NewBatchRecord(batch, batch[0].Timestamp))
}

// DeleteRange atomically deletes every live key in [min, max] (one WAL record).
// Probabilistic structures are not affected; use their delete operation.
func (e *KVEngine) DeleteRange(min string, max string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.checkOpen("DeleteRange"); err != nil {
		return err
	}
	if min > max {
		return types.New(types.ErrInvalidArg, "DeleteRange", fmt.Errorf("min %q is greater than max %q", min, max))
	}
	if err := e.allow("DeleteRange"); err != nil {
		return err
	}

	start, bounds := rangeBounds(min, max)
	records, err := e.collectPage(start, bounds, 1, -1)
	if err != nil {
		return types.New(types.ErrInternal, "DeleteRange", fmt.Errorf("range scan failed: %w", err))
	}

	var batch []types.Record
	for _, rec := range records {
		if isProbabilisticKey(rec.Key) {
			continue
		}
		batch = append(batch, types.Record{Key: rec.Key, Tombstone: true, Timestamp: e.nextTimestamp()})
	}
	if len(batch) == 0 {
		return nil
	}
	return e.logAndApply(wal.NewBatchRecord(batch, batch[0].Timestamp))
}
