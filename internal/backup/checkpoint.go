package backup

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// CheckpointManager creates checkpoints with hard links.
//
// SSTables are immutable, so they are hard-linked (no data is copied). WAL
// segments are still appended to after the checkpoint, so they are copied —
// a hard link would share the inode and silently change the checkpoint.
type CheckpointManager struct {
	sstableDir    string // directory containing SSTable files
	checkpointDir string // base directory for checkpoints
	walDir        string // WAL directory
}

// NewCheckpointManager creates a new checkpoint manager.
func NewCheckpointManager(sstableDir, checkpointDir, walDir string) *CheckpointManager {
	return &CheckpointManager{sstableDir: sstableDir, checkpointDir: checkpointDir, walDir: walDir}
}

// Checkpoint creates a new checkpoint and returns its name.
func (cm *CheckpointManager) Checkpoint() (string, error) {
	name := "checkpoint_" + uniqueStamp()
	path := filepath.Join(cm.checkpointDir, name)

	if err := os.MkdirAll(path, 0755); err != nil {
		return "", types.New(types.ErrBackup, "CheckpointManager.Checkpoint", err)
	}
	if err := linkTree(cm.sstableDir, filepath.Join(path, "data")); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "CheckpointManager.Checkpoint.LinkData", err)
	}
	if err := copyTree(cm.walDir, filepath.Join(path, "wal")); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "CheckpointManager.Checkpoint.CopyWAL", err)
	}
	return name, nil
}

// List returns all available checkpoints, oldest first.
func (cm *CheckpointManager) List() ([]string, error) {
	entries, err := os.ReadDir(cm.checkpointDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, types.New(types.ErrBackup, "CheckpointManager.List", err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

// Exists reports whether a checkpoint with this name exists.
func (cm *CheckpointManager) Exists(name string) bool {
	return name != "" && dirExists(filepath.Join(cm.checkpointDir, name))
}

// Delete removes a specific checkpoint.
func (cm *CheckpointManager) Delete(name string) error {
	if err := os.RemoveAll(filepath.Join(cm.checkpointDir, name)); err != nil {
		return types.New(types.ErrBackup, "CheckpointManager.Delete", err)
	}
	return nil
}

// Restore replaces the SSTable and WAL directories with the checkpoint's
// contents. The engine must be reopened afterwards.
func (cm *CheckpointManager) Restore(name string) error {
	path := filepath.Join(cm.checkpointDir, name)
	if !dirExists(path) {
		return types.New(types.ErrKeyNotFound, "CheckpointManager.Restore",
			fmt.Errorf("checkpoint %s not found", name))
	}
	if err := resetDir(cm.sstableDir); err != nil {
		return types.New(types.ErrBackup, "CheckpointManager.Restore", err)
	}
	if err := resetDir(cm.walDir); err != nil {
		return types.New(types.ErrBackup, "CheckpointManager.Restore", err)
	}
	// The checkpoint's SSTables stay immutable, so linking them back is safe.
	if err := linkTree(filepath.Join(path, "data"), cm.sstableDir); err != nil {
		return types.New(types.ErrBackup, "CheckpointManager.Restore.LinkData", err)
	}
	if err := copyTree(filepath.Join(path, "wal"), cm.walDir); err != nil {
		return types.New(types.ErrBackup, "CheckpointManager.Restore.CopyWAL", err)
	}
	return nil
}

// GetCheckpointPath returns the full path to a checkpoint.
func (cm *CheckpointManager) GetCheckpointPath(name string) string {
	return filepath.Join(cm.checkpointDir, name)
}

// CheckpointInfo describes a checkpoint.
type CheckpointInfo struct {
	Name      string
	Path      string
	CreatedAt time.Time
	Size      int64 // total size in bytes (hard-linked files counted fully)
}

// GetInfo returns detailed information about a checkpoint.
func (cm *CheckpointManager) GetInfo(name string) (*CheckpointInfo, error) {
	path := filepath.Join(cm.checkpointDir, name)
	info, err := os.Stat(path)
	if err != nil {
		return nil, types.New(types.ErrKeyNotFound, "CheckpointManager.GetInfo", err)
	}
	var total int64
	filepath.Walk(path, func(p string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			total += fi.Size()
		}
		return nil
	})
	return &CheckpointInfo{Name: name, Path: path, CreatedAt: info.ModTime(), Size: total}, nil
}
