package backup

import (
	"KVengine-NASP/pkg/types"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// IncrementalBackupManager manages incremental backups
type IncrementalBackupManager struct {
	dataDir   string // Directory containing SSTable files
	walDir    string // WAL directory
	backupDir string // Base directory for incremental backups
}

// BackupManifest tracks which files have been backed up
type BackupManifest struct {
	BackupName    string              // Name of this backup
	Timestamp     time.Time           // When backup was created
	ParentBackup  string              // Name of parent backup (empty for first full backup)
	IsIncremental bool                // True if this is incremental, false if full
	Files         map[string]FileInfo // Files in this backup
}

// FileInfo contains metadata about a backed up file
type FileInfo struct {
	Path          string    // Relative path from data/wal root
	Size          int64     // File size in bytes
	ModTime       time.Time // Last modification time
	IsNewInBackup bool      // True if this file is new in this backup
}

// NewIncrementalBackupManager creates a new incremental backup manager
func NewIncrementalBackupManager(dataDir, walDir, backupDir string) *IncrementalBackupManager {
	return &IncrementalBackupManager{
		dataDir:   dataDir,
		walDir:    walDir,
		backupDir: backupDir,
	}
}

// IncrementalBackup creates an incremental backup based on the last backup
func (ibm *IncrementalBackupManager) IncrementalBackup() error {
	// Get the latest backup to use as base
	lastBackup, err := ibm.getLatestBackup()
	if err != nil || lastBackup == "" {
		// No previous backup exists, create a full backup
		return ibm.createFullBackup()
	}

	// Load manifest from last backup
	lastManifest, err := ibm.loadManifest(lastBackup)
	if err != nil {
		return types.New(types.ErrIO, "IncrementalBackup.LoadManifest", err)
	}

	// Create new backup directory
	timestamp := time.Now().Format("20060102_150405")
	backupName := fmt.Sprintf("incremental_%s", timestamp)
	backupPath := filepath.Join(ibm.backupDir, backupName)

	if err := os.MkdirAll(backupPath, 0755); err != nil {
		return types.New(types.ErrIO, "IncrementalBackup.MkdirBackup", err)
	}

	// Create subdirectories
	dataBackupPath := filepath.Join(backupPath, "data")
	walBackupPath := filepath.Join(backupPath, "wal")

	if err := os.MkdirAll(dataBackupPath, 0755); err != nil {
		return types.New(types.ErrIO, "IncrementalBackup.MkdirData", err)
	}

	if err := os.MkdirAll(walBackupPath, 0755); err != nil {
		return types.New(types.ErrIO, "IncrementalBackup.MkdirWAL", err)
	}

	// Create new manifest
	newManifest := &BackupManifest{
		BackupName:    backupName,
		Timestamp:     time.Now(),
		ParentBackup:  lastBackup,
		IsIncremental: true,
		Files:         make(map[string]FileInfo),
	}

	// Copy only changed/new files from data directory
	if err := ibm.copyChangedFiles(ibm.dataDir, dataBackupPath, "data", lastManifest, newManifest); err != nil {
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "IncrementalBackup.CopyData", err)
	}

	// Copy only changed/new files from WAL directory
	if err := ibm.copyChangedFiles(ibm.walDir, walBackupPath, "wal", lastManifest, newManifest); err != nil {
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "IncrementalBackup.CopyWAL", err)
	}

	// Save manifest
	if err := ibm.saveManifest(backupPath, newManifest); err != nil {
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "IncrementalBackup.SaveManifest", err)
	}

	return nil
}

// createFullBackup creates a full backup (used when no previous backup exists)
func (ibm *IncrementalBackupManager) createFullBackup() error {
	timestamp := time.Now().Format("20060102_150405")
	backupName := fmt.Sprintf("full_%s", timestamp)
	backupPath := filepath.Join(ibm.backupDir, backupName)

	// Ensure backup directory exists
	if err := os.MkdirAll(ibm.backupDir, 0755); err != nil {
		return types.New(types.ErrIO, "createFullBackup.MkdirAll", err)
	}

	if err := os.MkdirAll(backupPath, 0755); err != nil {
		return types.New(types.ErrIO, "createFullBackup.MkdirBackup", err)
	}

	// Create subdirectories
	dataBackupPath := filepath.Join(backupPath, "data")
	walBackupPath := filepath.Join(backupPath, "wal")

	if err := os.MkdirAll(dataBackupPath, 0755); err != nil {
		return types.New(types.ErrIO, "createFullBackup.MkdirData", err)
	}

	if err := os.MkdirAll(walBackupPath, 0755); err != nil {
		return types.New(types.ErrIO, "createFullBackup.MkdirWAL", err)
	}

	// Create manifest
	manifest := &BackupManifest{
		BackupName:    backupName,
		Timestamp:     time.Now(),
		ParentBackup:  "",
		IsIncremental: false,
		Files:         make(map[string]FileInfo),
	}

	// Copy all files from data directory
	if err := ibm.copyAllFiles(ibm.dataDir, dataBackupPath, "data", manifest); err != nil {
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "createFullBackup.CopyData", err)
	}

	// Copy all files from WAL directory
	if err := ibm.copyAllFiles(ibm.walDir, walBackupPath, "wal", manifest); err != nil {
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "createFullBackup.CopyWAL", err)
	}

	// Save manifest
	if err := ibm.saveManifest(backupPath, manifest); err != nil {
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "createFullBackup.SaveManifest", err)
	}

	return nil
}

// copyChangedFiles copies only files that are new or modified since last backup
func (ibm *IncrementalBackupManager) copyChangedFiles(sourceDir, targetDir, prefix string, lastManifest, newManifest *BackupManifest) error {
	if _, err := os.Stat(sourceDir); os.IsNotExist(err) {
		return nil // Source doesn't exist, skip
	}

	return filepath.Walk(sourceDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}

		// Get relative path
		relPath, err := filepath.Rel(sourceDir, path)
		if err != nil {
			return err
		}

		// Create key for manifest (prefix/relPath)
		fileKey := filepath.Join(prefix, relPath)

		// Check if file exists in last backup
		lastFileInfo, existsInLast := lastManifest.Files[fileKey]

		// Check if file is new or modified
		isNewOrModified := !existsInLast ||
			info.Size() != lastFileInfo.Size ||
			info.ModTime().After(lastFileInfo.ModTime)

		if isNewOrModified {
			// Copy the file
			targetPath := filepath.Join(targetDir, relPath)
			targetDirPath := filepath.Dir(targetPath)

			if err := os.MkdirAll(targetDirPath, 0755); err != nil {
				return err
			}

			if err := ibm.copyFile(path, targetPath); err != nil {
				return err
			}

			// Add to new manifest
			newManifest.Files[fileKey] = FileInfo{
				Path:          fileKey,
				Size:          info.Size(),
				ModTime:       info.ModTime(),
				IsNewInBackup: true,
			}
		} else {
			// File unchanged, just reference it in manifest
			newManifest.Files[fileKey] = FileInfo{
				Path:          fileKey,
				Size:          info.Size(),
				ModTime:       info.ModTime(),
				IsNewInBackup: false,
			}
		}

		return nil
	})
}

// copyAllFiles copies all files (for full backup)
func (ibm *IncrementalBackupManager) copyAllFiles(sourceDir, targetDir, prefix string, manifest *BackupManifest) error {
	if _, err := os.Stat(sourceDir); os.IsNotExist(err) {
		return nil // Source doesn't exist, skip
	}

	return filepath.Walk(sourceDir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}

		// Get relative path
		relPath, err := filepath.Rel(sourceDir, path)
		if err != nil {
			return err
		}

		// Copy file
		targetPath := filepath.Join(targetDir, relPath)
		targetDirPath := filepath.Dir(targetPath)

		if err := os.MkdirAll(targetDirPath, 0755); err != nil {
			return err
		}

		if err := ibm.copyFile(path, targetPath); err != nil {
			return err
		}

		// Add to manifest
		fileKey := filepath.Join(prefix, relPath)
		manifest.Files[fileKey] = FileInfo{
			Path:          fileKey,
			Size:          info.Size(),
			ModTime:       info.ModTime(),
			IsNewInBackup: true,
		}

		return nil
	})
}

// copyFile copies a single file
func (ibm *IncrementalBackupManager) copyFile(source, destination string) error {
	sourceFile, err := os.Open(source)
	if err != nil {
		return err
	}
	defer sourceFile.Close()

	destFile, err := os.Create(destination)
	if err != nil {
		return err
	}
	defer destFile.Close()

	_, err = io.Copy(destFile, sourceFile)
	if err != nil {
		return err
	}

	return destFile.Sync()
}

// saveManifest saves the backup manifest to a JSON file
func (ibm *IncrementalBackupManager) saveManifest(backupPath string, manifest *BackupManifest) error {
	manifestPath := filepath.Join(backupPath, "manifest.json")

	file, err := os.Create(manifestPath)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return encoder.Encode(manifest)
}

// loadManifest loads a backup manifest from a JSON file
func (ibm *IncrementalBackupManager) loadManifest(backupName string) (*BackupManifest, error) {
	backupPath := filepath.Join(ibm.backupDir, backupName)
	manifestPath := filepath.Join(backupPath, "manifest.json")

	file, err := os.Open(manifestPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var manifest BackupManifest
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&manifest); err != nil {
		return nil, err
	}

	return &manifest, nil
}

// getLatestBackup returns the name of the most recent backup
func (ibm *IncrementalBackupManager) getLatestBackup() (string, error) {
	entries, err := os.ReadDir(ibm.backupDir)
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}

	var latestBackup string
	var latestTime time.Time

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		info, err := entry.Info()
		if err != nil {
			continue
		}

		if info.ModTime().After(latestTime) {
			latestTime = info.ModTime()
			latestBackup = entry.Name()
		}
	}

	return latestBackup, nil
}

// Restore restores data from an incremental backup chain
func (ibm *IncrementalBackupManager) Restore(path string) error {
	var backupPath string

	// Check if path is absolute or relative
	if filepath.IsAbs(path) {
		backupPath = path
	} else {
		backupPath = filepath.Join(ibm.backupDir, path)
	}

	// Load manifest
	backupName := filepath.Base(backupPath)
	manifest, err := ibm.loadManifest(backupName)
	if err != nil {
		return types.New(types.ErrIO, "Restore.LoadManifest", err)
	}

	// Build restore chain (from oldest to newest)
	chain := []string{backupName}
	currentBackup := manifest.ParentBackup

	for currentBackup != "" {
		chain = append([]string{currentBackup}, chain...)
		parentManifest, err := ibm.loadManifest(currentBackup)
		if err != nil {
			return types.New(types.ErrIO, "Restore.LoadParentManifest", err)
		}
		currentBackup = parentManifest.ParentBackup
	}

	// Clear existing data
	if err := os.RemoveAll(ibm.dataDir); err != nil {
		return types.New(types.ErrIO, "Restore.RemoveData", err)
	}

	if err := os.RemoveAll(ibm.walDir); err != nil {
		return types.New(types.ErrIO, "Restore.RemoveWAL", err)
	}

	// Recreate directories
	if err := os.MkdirAll(ibm.dataDir, 0755); err != nil {
		return types.New(types.ErrIO, "Restore.MkdirData", err)
	}

	if err := os.MkdirAll(ibm.walDir, 0755); err != nil {
		return types.New(types.ErrIO, "Restore.MkdirWAL", err)
	}

	// Restore files from each backup in chain
	for _, backupInChain := range chain {
		if err := ibm.restoreFromBackup(backupInChain); err != nil {
			return types.New(types.ErrIO, "Restore.RestoreFromBackup", err)
		}
	}

	return nil
}

// restoreFromBackup restores files from a single backup
func (ibm *IncrementalBackupManager) restoreFromBackup(backupName string) error {
	backupPath := filepath.Join(ibm.backupDir, backupName)
	manifest, err := ibm.loadManifest(backupName)
	if err != nil {
		return err
	}

	// Restore only files that are new in this backup
	for _, fileInfo := range manifest.Files {
		if !fileInfo.IsNewInBackup {
			continue // Skip files that weren't changed in this backup
		}

		// Determine source and target paths
		var sourcePath, targetPath string

		if filepath.HasPrefix(fileInfo.Path, "data") {
			relPath, _ := filepath.Rel("data", fileInfo.Path)
			sourcePath = filepath.Join(backupPath, "data", relPath)
			targetPath = filepath.Join(ibm.dataDir, relPath)
		} else if filepath.HasPrefix(fileInfo.Path, "wal") {
			relPath, _ := filepath.Rel("wal", fileInfo.Path)
			sourcePath = filepath.Join(backupPath, "wal", relPath)
			targetPath = filepath.Join(ibm.walDir, relPath)
		} else {
			continue
		}

		// Create target directory
		targetDir := filepath.Dir(targetPath)
		if err := os.MkdirAll(targetDir, 0755); err != nil {
			return err
		}

		// Copy file
		if err := ibm.copyFile(sourcePath, targetPath); err != nil {
			return err
		}
	}

	return nil
}

// List returns all available backups
func (ibm *IncrementalBackupManager) List() ([]string, error) {
	if _, err := os.Stat(ibm.backupDir); os.IsNotExist(err) {
		return []string{}, nil
	}

	entries, err := os.ReadDir(ibm.backupDir)
	if err != nil {
		return nil, types.New(types.ErrIO, "IncrementalBackupManager.List", err)
	}

	var backups []string
	for _, entry := range entries {
		if entry.IsDir() {
			backups = append(backups, entry.Name())
		}
	}

	return backups, nil
}

// GetBackupChain returns the chain of backups needed to restore a given backup
func (ibm *IncrementalBackupManager) GetBackupChain(backupName string) ([]string, error) {
	manifest, err := ibm.loadManifest(backupName)
	if err != nil {
		return nil, types.New(types.ErrIO, "GetBackupChain.LoadManifest", err)
	}

	chain := []string{backupName}
	currentBackup := manifest.ParentBackup

	for currentBackup != "" {
		chain = append([]string{currentBackup}, chain...)
		parentManifest, err := ibm.loadManifest(currentBackup)
		if err != nil {
			return nil, types.New(types.ErrIO, "GetBackupChain.LoadParentManifest", err)
		}
		currentBackup = parentManifest.ParentBackup
	}

	return chain, nil
}
