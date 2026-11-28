// internal/engine/backup.go
package engine

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"time"
)

// snapshotSource lets the SnapshotManager read the engine's current data.
// It is called with the engine lock held.
type snapshotSource struct{ e *KVEngine }

func (s *snapshotSource) GetAll() (map[string]types.Record, error) {
	records, err := s.e.collectPage("", allBounds, 1, -1)
	if err != nil {
		return nil, err
	}
	out := make(map[string]types.Record, len(records))
	for _, r := range records {
		out[r.Key] = r
	}
	return out, nil
}

func (s *snapshotSource) Get(key string) (types.Record, bool) {
	rec, found, err := s.e.lookup(key)
	if err != nil || !found || rec.Tombstone {
		return types.Record{}, false
	}
	return rec, true
}

func (e *KVEngine) requireSnapshots(op string) error {
	if err := e.checkOpen(op); err != nil {
		return err
	}
	if !e.config.Snapshots.Enabled {
		return types.New(types.ErrInvalidConfig, op, fmt.Errorf("snapshots are disabled (set Snapshots.Enabled in the config)"))
	}
	return nil
}

func (e *KVEngine) requireBackups(op string) error {
	if err := e.checkOpen(op); err != nil {
		return err
	}
	if !e.config.Backup.Enabled {
		return types.New(types.ErrInvalidConfig, op, fmt.Errorf("backups are disabled (set Backup.Enabled in the config)"))
	}
	return nil
}

// CreateSnapshot stores an in-memory, point-in-time copy of all live data.
func (e *KVEngine) CreateSnapshot() (uint64, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireSnapshots("CreateSnapshot"); err != nil {
		return 0, err
	}
	id := e.snapshotMgr.Create()
	if id == 0 {
		return 0, types.New(types.ErrInternal, "CreateSnapshot", fmt.Errorf("could not read current data"))
	}
	return id, nil
}

// SnapshotGet reads a key as it was when the snapshot was taken.
func (e *KVEngine) SnapshotGet(id uint64, key string) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireSnapshots("SnapshotGet"); err != nil {
		return nil, err
	}
	return e.snapshotMgr.Get(id, key)
}

// ListSnapshots returns the IDs and creation times of all snapshots.
func (e *KVEngine) ListSnapshots() (map[uint64]time.Time, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireSnapshots("ListSnapshots"); err != nil {
		return nil, err
	}
	return e.snapshotMgr.List(), nil
}

// DeleteSnapshot removes a snapshot.
func (e *KVEngine) DeleteSnapshot(id uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireSnapshots("DeleteSnapshot"); err != nil {
		return err
	}
	return e.snapshotMgr.Delete(id)
}

// Checkpoint hard-links the current SSTables (and copies the WAL, which holds
// the not yet flushed data) into a new checkpoint. Returns its name.
func (e *KVEngine) Checkpoint() (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireBackups("Checkpoint"); err != nil {
		return "", err
	}
	return e.checkpointMgr.Checkpoint()
}

// FullBackup copies all SSTables and the WAL. Returns the backup name.
func (e *KVEngine) FullBackup() (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireBackups("FullBackup"); err != nil {
		return "", err
	}
	return e.fullBackupMgr.Backup()
}

// IncrementalBackup copies only files that changed since the previous
// incremental backup (the first one is a full base backup).
func (e *KVEngine) IncrementalBackup() (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.requireBackups("IncrementalBackup"); err != nil {
		return "", err
	}
	return e.incrementalMgr.IncrementalBackup()
}

// BackupList groups the names of the existing backups.
type BackupList struct {
	Checkpoints []string
	Full        []string
	Incremental []string
}

// ListBackups returns the names of all checkpoints and backups.
func (e *KVEngine) ListBackups() (BackupList, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	var out BackupList
	if err := e.requireBackups("ListBackups"); err != nil {
		return out, err
	}
	var err error
	if out.Checkpoints, err = e.checkpointMgr.List(); err != nil {
		return out, err
	}
	if out.Full, err = e.fullBackupMgr.List(); err != nil {
		return out, err
	}
	out.Incremental, err = e.incrementalMgr.List()
	return out, err
}

// Restore replaces the database with the given checkpoint or backup and
// reopens the engine from it. Unsaved in-memory state is discarded.
func (e *KVEngine) Restore(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	op := "Restore"
	if err := e.requireBackups(op); err != nil {
		return err
	}
	if e.openIterators > 0 {
		return types.New(types.ErrInternal, op, fmt.Errorf("stop all open iterators before restoring"))
	}

	var restore func(string) error
	switch {
	case e.checkpointMgr.Exists(name):
		restore = e.checkpointMgr.Restore
	case e.fullBackupMgr.Exists(name):
		restore = e.fullBackupMgr.Restore
	case e.incrementalMgr.Exists(name):
		restore = e.incrementalMgr.Restore
	default:
		return types.New(types.ErrKeyNotFound, op, fmt.Errorf("no checkpoint or backup named %q", name))
	}

	if err := restore(name); err != nil {
		return err
	}
	if err := e.initialize(); err != nil {
		e.closed = true
		return types.New(types.ErrInternal, op, fmt.Errorf("reopen after restore failed: %w", err))
	}
	return nil
}
