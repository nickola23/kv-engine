package backup

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// BackupManager manages full backups by copying all files
type BackupManager struct {
	dataDir   string // Directory containing SSTable files
	walDir    string // WAL directory
	backupDir string // Base directory for backups
}

// NewBackupManager creates a new backup manager
func NewBackupManager(dataDir, walDir, backupDir string) *BackupManager {
	return &BackupManager{
		dataDir:   dataDir,
		walDir:    walDir,
		backupDir: backupDir,
	}
}

// Backup creates a full backup by copying all files
// Returns the name of the created backup
func (bm *BackupManager) Backup() error {
	// Create backup directory with timestamp
	timestamp := time.Now().Format("20060102_150405")
	backupName := fmt.Sprintf("backup_%s", timestamp)
	backupPath := filepath.Join(bm.backupDir, backupName)

	// Ensure backup base directory exists
	if err := os.MkdirAll(bm.backupDir, 0755); err != nil {
		return types.New(types.ErrIO, "BackupManager.Backup.MkdirAll", err)
	}

	// Create specific backup directory
	if err := os.MkdirAll(backupPath, 0755); err != nil {
		return types.New(types.ErrIO, "BackupManager.Backup.MkdirBackup", err)
	}

	// Create subdirectories for data and WAL
	dataBackupPath := filepath.Join(backupPath, "data")
	walBackupPath := filepath.Join(backupPath, "wal")

	if err := os.MkdirAll(dataBackupPath, 0755); err != nil {
		return types.New(types.ErrIO, "BackupManager.Backup.MkdirData", err)
	}

	if err := os.MkdirAll(walBackupPath, 0755); err != nil {
		return types.New(types.ErrIO, "BackupManager.Backup.MkdirWAL", err)
	}

	// Copy all SSTable files
	if err := bm.copyDirectory(bm.dataDir, dataBackupPath); err != nil {
		// Clean up on failure
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "BackupManager.Backup.CopyData", err)
	}

	// Copy all WAL files
	if err := bm.copyDirectory(bm.walDir, walBackupPath); err != nil {
		// Clean up on failure
		os.RemoveAll(backupPath)
		return types.New(types.ErrIO, "BackupManager.Backup.CopyWAL", err)
	}

	// Create metadata file
	if err := bm.createMetadata(backupPath, backupName); err != nil {
		return types.New(types.ErrIO, "BackupManager.Backup.CreateMetadata", err)
	}

	return nil
}

// copyDirectory recursively copies all files from source to target
func (bm *BackupManager) copyDirectory(sourceDir, targetDir string) error {
	// Check if source directory exists
	if _, err := os.Stat(sourceDir); os.IsNotExist(err) {
		// Source doesn't exist, that's okay (might not have files yet)
		return nil
	}

	// Walk through source directory
	return filepath.Walk(sourceDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		// Skip directories
		if info.IsDir() {
			return nil
		}

		// Get relative path
		relPath, err := filepath.Rel(sourceDir, path)
		if err != nil {
			return err
		}

		// Target path
		targetPath := filepath.Join(targetDir, relPath)

		// Create target directory if needed
		targetDirPath := filepath.Dir(targetPath)
		if err := os.MkdirAll(targetDirPath, 0755); err != nil {
			return err
		}

		// Copy file
		if err := bm.copyFile(path, targetPath); err != nil {
			return fmt.Errorf("failed to copy %s to %s: %w", path, targetPath, err)
		}

		return nil
	})
}

// copyFile copies a single file from source to destination
func (bm *BackupManager) copyFile(source, destination string) error {
	// Open source file
	sourceFile, err := os.Open(source)
	if err != nil {
		return err
	}
	defer sourceFile.Close()

	// Create destination file
	destFile, err := os.Create(destination)
	if err != nil {
		return err
	}
	defer destFile.Close()

	// Copy contents
	_, err = io.Copy(destFile, sourceFile)
	if err != nil {
		return err
	}

	// Sync to disk
	return destFile.Sync()
}

// createMetadata creates a metadata file with backup information
func (bm *BackupManager) createMetadata(backupPath, backupName string) error {
	metadataPath := filepath.Join(backupPath, "metadata.txt")

	file, err := os.Create(metadataPath)
	if err != nil {
		return err
	}
	defer file.Close()

	metadata := fmt.Sprintf("Backup Name: %s\n", backupName)
	metadata += fmt.Sprintf("Created: %s\n", time.Now().Format(time.RFC3339))
	metadata += "Type: Full Backup\n"

	_, err = file.WriteString(metadata)
	return err
}

// List returns all available backups
func (bm *BackupManager) List() ([]string, error) {
	// Check if backup directory exists
	if _, err := os.Stat(bm.backupDir); os.IsNotExist(err) {
		return []string{}, nil
	}

	entries, err := os.ReadDir(bm.backupDir)
	if err != nil {
		return nil, types.New(types.ErrIO, "BackupManager.List", err)
	}

	var backups []string
	for _, entry := range entries {
		if entry.IsDir() {
			backups = append(backups, entry.Name())
		}
	}

	return backups, nil
}

// Delete removes a specific backup
func (bm *BackupManager) Delete(backupName string) error {
	backupPath := filepath.Join(bm.backupDir, backupName)

	if err := os.RemoveAll(backupPath); err != nil {
		return types.New(types.ErrIO, "BackupManager.Delete", err)
	}

	return nil
}

// Restore restores data from a backup
func (bm *BackupManager) Restore(path string) error {
	var backupPath string

	// Check if path is absolute or relative
	if filepath.IsAbs(path) {
		backupPath = path
	} else {
		// Assume it's a backup name in the backup directory
		backupPath = filepath.Join(bm.backupDir, path)
	}

	// Check if backup exists
	if _, err := os.Stat(backupPath); os.IsNotExist(err) {
		return types.New(types.ErrKeyNotFound, "BackupManager.Restore",
			fmt.Errorf("backup %s not found", path))
	}

	dataBackupPath := filepath.Join(backupPath, "data")
	walBackupPath := filepath.Join(backupPath, "wal")

	// Clear existing data
	if err := os.RemoveAll(bm.dataDir); err != nil {
		return types.New(types.ErrIO, "BackupManager.Restore.RemoveData", err)
	}

	if err := os.RemoveAll(bm.walDir); err != nil {
		return types.New(types.ErrIO, "BackupManager.Restore.RemoveWAL", err)
	}

	// Recreate directories
	if err := os.MkdirAll(bm.dataDir, 0755); err != nil {
		return types.New(types.ErrIO, "BackupManager.Restore.MkdirData", err)
	}

	if err := os.MkdirAll(bm.walDir, 0755); err != nil {
		return types.New(types.ErrIO, "BackupManager.Restore.MkdirWAL", err)
	}

	// Copy files back
	if err := bm.copyDirectory(dataBackupPath, bm.dataDir); err != nil {
		return types.New(types.ErrIO, "BackupManager.Restore.CopyData", err)
	}

	if err := bm.copyDirectory(walBackupPath, bm.walDir); err != nil {
		return types.New(types.ErrIO, "BackupManager.Restore.CopyWAL", err)
	}

	return nil
}

// BackupInfo contains information about a backup
type BackupInfo struct {
	Name      string
	Path      string
	CreatedAt time.Time
	Size      int64 // Total size in bytes
	FileCount int   // Number of files in backup
}

// GetInfo returns detailed information about a backup
func (bm *BackupManager) GetInfo(backupName string) (*BackupInfo, error) {
	backupPath := filepath.Join(bm.backupDir, backupName)

	info, err := os.Stat(backupPath)
	if err != nil {
		return nil, types.New(types.ErrKeyNotFound, "BackupManager.GetInfo", err)
	}

	// Calculate total size and file count
	var totalSize int64
	var fileCount int

	filepath.Walk(backupPath, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			totalSize += info.Size()
			fileCount++
		}
		return nil
	})

	return &BackupInfo{
		Name:      backupName,
		Path:      backupPath,
		CreatedAt: info.ModTime(),
		Size:      totalSize,
		FileCount: fileCount,
	}, nil
}

// Verify checks if a backup is valid and complete
func (bm *BackupManager) Verify(backupName string) error {
	backupPath := filepath.Join(bm.backupDir, backupName)

	// Check if backup exists
	if _, err := os.Stat(backupPath); os.IsNotExist(err) {
		return types.New(types.ErrKeyNotFound, "BackupManager.Verify",
			fmt.Errorf("backup %s not found", backupName))
	}

	// Check if data directory exists
	dataBackupPath := filepath.Join(backupPath, "data")
	if _, err := os.Stat(dataBackupPath); os.IsNotExist(err) {
		return types.New(types.ErrInternal, "BackupManager.Verify",
			fmt.Errorf("data directory missing in backup %s", backupName))
	}

	// Check if WAL directory exists
	walBackupPath := filepath.Join(backupPath, "wal")
	if _, err := os.Stat(walBackupPath); os.IsNotExist(err) {
		return types.New(types.ErrInternal, "BackupManager.Verify",
			fmt.Errorf("wal directory missing in backup %s", backupName))
	}

	// Check if metadata exists
	metadataPath := filepath.Join(backupPath, "metadata.txt")
	if _, err := os.Stat(metadataPath); os.IsNotExist(err) {
		return types.New(types.ErrInternal, "BackupManager.Verify",
			fmt.Errorf("metadata missing in backup %s", backupName))
	}

	return nil
}
