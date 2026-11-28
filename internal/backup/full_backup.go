package backup

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// BackupManager manages full backups: a complete copy of the SSTable and WAL
// directories.
type BackupManager struct {
	sstableDir string // directory containing SSTable files
	walDir     string // WAL directory
	backupDir  string // base directory for full backups
}

// NewBackupManager creates a new backup manager.
func NewBackupManager(sstableDir, walDir, backupDir string) *BackupManager {
	return &BackupManager{sstableDir: sstableDir, walDir: walDir, backupDir: backupDir}
}

// Backup creates a full backup and returns its name.
func (bm *BackupManager) Backup() (string, error) {
	name := "backup_" + uniqueStamp()
	path := filepath.Join(bm.backupDir, name)

	if err := os.MkdirAll(path, 0755); err != nil {
		return "", types.New(types.ErrBackup, "BackupManager.Backup", err)
	}
	if err := copyTree(bm.sstableDir, filepath.Join(path, "data")); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "BackupManager.Backup.CopyData", err)
	}
	if err := copyTree(bm.walDir, filepath.Join(path, "wal")); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "BackupManager.Backup.CopyWAL", err)
	}
	if err := os.MkdirAll(filepath.Join(path, "data"), 0755); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "BackupManager.Backup", err)
	}
	if err := os.MkdirAll(filepath.Join(path, "wal"), 0755); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "BackupManager.Backup", err)
	}
	metadata := fmt.Sprintf("Backup Name: %s\nCreated: %s\nType: Full Backup\n", name, time.Now().Format(time.RFC3339))
	if err := os.WriteFile(filepath.Join(path, "metadata.txt"), []byte(metadata), 0644); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "BackupManager.Backup.Metadata", err)
	}
	return name, nil
}

// List returns all available full backups, oldest first.
func (bm *BackupManager) List() ([]string, error) {
	entries, err := os.ReadDir(bm.backupDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, types.New(types.ErrBackup, "BackupManager.List", err)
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

// Exists reports whether a full backup with this name exists.
func (bm *BackupManager) Exists(name string) bool {
	return name != "" && dirExists(filepath.Join(bm.backupDir, name))
}

// Delete removes a specific backup.
func (bm *BackupManager) Delete(name string) error {
	if err := os.RemoveAll(filepath.Join(bm.backupDir, name)); err != nil {
		return types.New(types.ErrBackup, "BackupManager.Delete", err)
	}
	return nil
}

// Restore replaces the SSTable and WAL directories with the backup's contents.
// The engine must be reopened afterwards.
func (bm *BackupManager) Restore(name string) error {
	path := name
	if !filepath.IsAbs(name) {
		path = filepath.Join(bm.backupDir, name)
	}
	if err := bm.verifyPath(path); err != nil {
		return err
	}
	if err := resetDir(bm.sstableDir); err != nil {
		return types.New(types.ErrBackup, "BackupManager.Restore", err)
	}
	if err := resetDir(bm.walDir); err != nil {
		return types.New(types.ErrBackup, "BackupManager.Restore", err)
	}
	if err := copyTree(filepath.Join(path, "data"), bm.sstableDir); err != nil {
		return types.New(types.ErrBackup, "BackupManager.Restore.CopyData", err)
	}
	if err := copyTree(filepath.Join(path, "wal"), bm.walDir); err != nil {
		return types.New(types.ErrBackup, "BackupManager.Restore.CopyWAL", err)
	}
	return nil
}

// BackupInfo contains information about a backup.
type BackupInfo struct {
	Name      string
	Path      string
	CreatedAt time.Time
	Size      int64
	FileCount int
}

// GetInfo returns detailed information about a backup.
func (bm *BackupManager) GetInfo(name string) (*BackupInfo, error) {
	path := filepath.Join(bm.backupDir, name)
	info, err := os.Stat(path)
	if err != nil {
		return nil, types.New(types.ErrKeyNotFound, "BackupManager.GetInfo", err)
	}
	var total int64
	var count int
	filepath.Walk(path, func(p string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			total += fi.Size()
			count++
		}
		return nil
	})
	return &BackupInfo{Name: name, Path: path, CreatedAt: info.ModTime(), Size: total, FileCount: count}, nil
}

// Verify checks that a backup is complete.
func (bm *BackupManager) Verify(name string) error {
	return bm.verifyPath(filepath.Join(bm.backupDir, name))
}

func (bm *BackupManager) verifyPath(path string) error {
	if !dirExists(path) {
		return types.New(types.ErrKeyNotFound, "BackupManager.Verify", fmt.Errorf("backup %s not found", path))
	}
	for _, part := range []string{"data", "wal"} {
		if !dirExists(filepath.Join(path, part)) {
			return types.New(types.ErrBackup, "BackupManager.Verify", fmt.Errorf("%s directory missing in backup %s", part, path))
		}
	}
	if _, err := os.Stat(filepath.Join(path, "metadata.txt")); err != nil {
		return types.New(types.ErrBackup, "BackupManager.Verify", fmt.Errorf("metadata missing in backup %s", path))
	}
	return nil
}
