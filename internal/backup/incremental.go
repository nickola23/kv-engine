package backup

import (
	"KVengine-NASP/pkg/types"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// IncrementalBackupManager creates backups that only copy files which are new
// or changed since the previous backup in the chain. Every manifest lists the
// complete file set of the database at backup time and, for each file, the
// backup directory that physically holds its copy — so restoring reproduces
// exactly that file set (files deleted since the base backup do not come back).
type IncrementalBackupManager struct {
	sstableDir string
	walDir     string
	backupDir  string
}

// BackupManifest describes one backup in the chain.
type BackupManifest struct {
	BackupName    string
	Timestamp     time.Time
	ParentBackup  string // empty for the base (full) backup of a chain
	IsIncremental bool
	Files         map[string]FileInfo // key: "data/<file>" or "wal/<file>"
}

// FileInfo contains metadata about a backed up file.
type FileInfo struct {
	Path          string
	Size          int64
	ModTime       time.Time
	IsNewInBackup bool   // the file was copied by this backup
	StoredIn      string // name of the backup directory holding the copy
}

const manifestName = "manifest.json"

// NewIncrementalBackupManager creates a new incremental backup manager.
func NewIncrementalBackupManager(sstableDir, walDir, backupDir string) *IncrementalBackupManager {
	return &IncrementalBackupManager{sstableDir: sstableDir, walDir: walDir, backupDir: backupDir}
}

// IncrementalBackup creates a backup relative to the latest one (or a base
// backup when none exists) and returns its name.
func (ibm *IncrementalBackupManager) IncrementalBackup() (string, error) {
	last, err := ibm.latestManifest()
	if err != nil {
		return "", types.New(types.ErrBackup, "IncrementalBackup", err)
	}

	isIncremental := last != nil
	prefix := "base_"
	if isIncremental {
		prefix = "incremental_"
	}
	name := prefix + uniqueStamp()
	path := filepath.Join(ibm.backupDir, name)
	if err := os.MkdirAll(path, 0755); err != nil {
		return "", types.New(types.ErrBackup, "IncrementalBackup", err)
	}

	manifest := &BackupManifest{
		BackupName:    name,
		Timestamp:     time.Now(),
		IsIncremental: isIncremental,
		Files:         make(map[string]FileInfo),
	}
	if last != nil {
		manifest.ParentBackup = last.BackupName
	}

	for _, src := range []struct{ dir, prefix string }{{ibm.sstableDir, "data"}, {ibm.walDir, "wal"}} {
		if err := ibm.collect(src.dir, src.prefix, path, last, manifest); err != nil {
			os.RemoveAll(path)
			return "", types.New(types.ErrBackup, "IncrementalBackup.Copy", err)
		}
	}

	if err := saveManifest(path, manifest); err != nil {
		os.RemoveAll(path)
		return "", types.New(types.ErrBackup, "IncrementalBackup.SaveManifest", err)
	}
	return name, nil
}

func (ibm *IncrementalBackupManager) collect(sourceDir, prefix, backupPath string, last, manifest *BackupManifest) error {
	if _, err := os.Stat(sourceDir); os.IsNotExist(err) {
		return nil
	}
	return filepath.Walk(sourceDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		rel, err := filepath.Rel(sourceDir, path)
		if err != nil {
			return err
		}
		key := prefix + "/" + filepath.ToSlash(rel)

		if last != nil {
			if prev, ok := last.Files[key]; ok && prev.Size == info.Size() && prev.ModTime.Equal(info.ModTime()) && prev.StoredIn != "" {
				manifest.Files[key] = FileInfo{Path: key, Size: prev.Size, ModTime: prev.ModTime, StoredIn: prev.StoredIn}
				return nil
			}
		}
		if err := copyFile(path, filepath.Join(backupPath, filepath.FromSlash(key))); err != nil {
			return err
		}
		manifest.Files[key] = FileInfo{
			Path:          key,
			Size:          info.Size(),
			ModTime:       info.ModTime(),
			IsNewInBackup: true,
			StoredIn:      manifest.BackupName,
		}
		return nil
	})
}

func saveManifest(backupPath string, manifest *BackupManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(backupPath, manifestName), data, 0644)
}

func (ibm *IncrementalBackupManager) loadManifest(name string) (*BackupManifest, error) {
	data, err := os.ReadFile(filepath.Join(ibm.backupDir, name, manifestName))
	if err != nil {
		return nil, err
	}
	var m BackupManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// latestManifest returns the newest backup that has a manifest, or nil.
func (ibm *IncrementalBackupManager) latestManifest() (*BackupManifest, error) {
	names, err := ibm.List()
	if err != nil {
		return nil, err
	}
	var latest *BackupManifest
	for _, n := range names {
		m, err := ibm.loadManifest(n)
		if err != nil {
			continue
		}
		if latest == nil || m.Timestamp.After(latest.Timestamp) {
			latest = m
		}
	}
	return latest, nil
}

// List returns all backups (directories with a manifest), oldest first.
func (ibm *IncrementalBackupManager) List() ([]string, error) {
	entries, err := os.ReadDir(ibm.backupDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, types.New(types.ErrBackup, "IncrementalBackupManager.List", err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(ibm.backupDir, e.Name(), manifestName)); err == nil {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

// Exists reports whether an incremental-chain backup with this name exists.
func (ibm *IncrementalBackupManager) Exists(name string) bool {
	if name == "" {
		return false
	}
	_, err := os.Stat(filepath.Join(ibm.backupDir, name, manifestName))
	return err == nil
}

// Restore reproduces the exact file set recorded in the backup's manifest.
// The engine must be reopened afterwards.
func (ibm *IncrementalBackupManager) Restore(name string) error {
	name = filepath.Base(name)
	manifest, err := ibm.loadManifest(name)
	if err != nil {
		return types.New(types.ErrKeyNotFound, "IncrementalBackupManager.Restore", fmt.Errorf("backup %s: %w", name, err))
	}

	// Verify every referenced copy exists before touching the live data.
	for key, fi := range manifest.Files {
		if _, err := os.Stat(filepath.Join(ibm.backupDir, fi.StoredIn, filepath.FromSlash(key))); err != nil {
			return types.New(types.ErrBackup, "IncrementalBackupManager.Restore",
				fmt.Errorf("file %s missing from backup %s", key, fi.StoredIn))
		}
	}

	if err := resetDir(ibm.sstableDir); err != nil {
		return types.New(types.ErrBackup, "IncrementalBackupManager.Restore", err)
	}
	if err := resetDir(ibm.walDir); err != nil {
		return types.New(types.ErrBackup, "IncrementalBackupManager.Restore", err)
	}

	for key, fi := range manifest.Files {
		var target string
		switch {
		case strings.HasPrefix(key, "data/"):
			target = filepath.Join(ibm.sstableDir, filepath.FromSlash(strings.TrimPrefix(key, "data/")))
		case strings.HasPrefix(key, "wal/"):
			target = filepath.Join(ibm.walDir, filepath.FromSlash(strings.TrimPrefix(key, "wal/")))
		default:
			continue
		}
		if err := copyFile(filepath.Join(ibm.backupDir, fi.StoredIn, filepath.FromSlash(key)), target); err != nil {
			return types.New(types.ErrBackup, "IncrementalBackupManager.Restore", err)
		}
	}
	return nil
}

// GetBackupChain returns the chain of backups (oldest first) ending at name.
func (ibm *IncrementalBackupManager) GetBackupChain(name string) ([]string, error) {
	chain := []string{}
	seen := map[string]bool{}
	for current := name; current != ""; {
		if seen[current] {
			return nil, types.New(types.ErrCorruptedData, "GetBackupChain", fmt.Errorf("cycle in backup chain at %s", current))
		}
		seen[current] = true
		m, err := ibm.loadManifest(current)
		if err != nil {
			return nil, types.New(types.ErrBackup, "GetBackupChain", err)
		}
		chain = append([]string{current}, chain...)
		current = m.ParentBackup
	}
	return chain, nil
}
