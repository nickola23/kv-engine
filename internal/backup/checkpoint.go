package backup

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// CheckpointManager manages checkpoint creation using hard links
type CheckpointManager struct {
	dataDir       string // Directory containing SSTable files
	checkpointDir string // Base directory for checkpoints
	walDir        string // WAL directory
}

// NewCheckpointManager creates a new checkpoint manager
func NewCheckpointManager(dataDir, checkpointDir, walDir string) *CheckpointManager {
	return &CheckpointManager{
		dataDir:       dataDir,
		checkpointDir: checkpointDir,
		walDir:        walDir,
	}
}

// Checkpoint creates a new checkpoint using hard links
// Returns the path to the checkpoint directory
func (cm *CheckpointManager) Checkpoint() error {
	// Create checkpoint directory with timestamp
	timestamp := time.Now().Format("20060102_150405")
	checkpointPath := filepath.Join(cm.checkpointDir, fmt.Sprintf("checkpoint_%s", timestamp))

	// Ensure checkpoint base directory exists
	if err := os.MkdirAll(cm.checkpointDir, 0755); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Checkpoint.MkdirAll", err)
	}

	// Create specific checkpoint directory
	if err := os.MkdirAll(checkpointPath, 0755); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Checkpoint.MkdirCheckpoint", err)
	}

	// Create subdirectories for data and WAL
	dataCheckpointPath := filepath.Join(checkpointPath, "data")
	walCheckpointPath := filepath.Join(checkpointPath, "wal")

	if err := os.MkdirAll(dataCheckpointPath, 0755); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Checkpoint.MkdirData", err)
	}

	if err := os.MkdirAll(walCheckpointPath, 0755); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Checkpoint.MkdirWAL", err)
	}

	// Create hard links for all SSTable files
	if err := cm.linkDirectory(cm.dataDir, dataCheckpointPath); err != nil {
		// Clean up on failure
		os.RemoveAll(checkpointPath)
		return types.New(types.ErrIO, "CheckpointManager.Checkpoint.LinkData", err)
	}

	// Create hard links for all WAL files
	if err := cm.linkDirectory(cm.walDir, walCheckpointPath); err != nil {
		// Clean up on failure
		os.RemoveAll(checkpointPath)
		return types.New(types.ErrIO, "CheckpointManager.Checkpoint.LinkWAL", err)
	}

	return nil
}

// linkDirectory creates hard links for all files in source directory to target directory
func (cm *CheckpointManager) linkDirectory(sourceDir, targetDir string) error {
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

		// Create hard link
		if err := os.Link(path, targetPath); err != nil {
			return fmt.Errorf("failed to create hard link from %s to %s: %w", path, targetPath, err)
		}

		return nil
	})
}

// List returns all available checkpoints
func (cm *CheckpointManager) List() ([]string, error) {
	// Check if checkpoint directory exists
	if _, err := os.Stat(cm.checkpointDir); os.IsNotExist(err) {
		return []string{}, nil
	}

	entries, err := os.ReadDir(cm.checkpointDir)
	if err != nil {
		return nil, types.New(types.ErrIO, "CheckpointManager.List", err)
	}

	var checkpoints []string
	for _, entry := range entries {
		if entry.IsDir() {
			checkpoints = append(checkpoints, entry.Name())
		}
	}

	return checkpoints, nil
}

// Delete removes a specific checkpoint
func (cm *CheckpointManager) Delete(checkpointName string) error {
	checkpointPath := filepath.Join(cm.checkpointDir, checkpointName)

	if err := os.RemoveAll(checkpointPath); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Delete", err)
	}

	return nil
}

// Restore restores data from a checkpoint
// This copies files back from checkpoint to main data/wal directories
func (cm *CheckpointManager) Restore(checkpointName string) error {
	checkpointPath := filepath.Join(cm.checkpointDir, checkpointName)

	// Check if checkpoint exists
	if _, err := os.Stat(checkpointPath); os.IsNotExist(err) {
		return types.New(types.ErrKeyNotFound, "CheckpointManager.Restore",
			fmt.Errorf("checkpoint %s not found", checkpointName))
	}

	dataCheckpointPath := filepath.Join(checkpointPath, "data")
	walCheckpointPath := filepath.Join(checkpointPath, "wal")

	// Clear existing data
	if err := os.RemoveAll(cm.dataDir); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Restore.RemoveData", err)
	}

	if err := os.RemoveAll(cm.walDir); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Restore.RemoveWAL", err)
	}

	// Recreate directories
	if err := os.MkdirAll(cm.dataDir, 0755); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Restore.MkdirData", err)
	}

	if err := os.MkdirAll(cm.walDir, 0755); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Restore.MkdirWAL", err)
	}

	// Copy files back (we use hard links again)
	if err := cm.linkDirectory(dataCheckpointPath, cm.dataDir); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Restore.LinkData", err)
	}

	if err := cm.linkDirectory(walCheckpointPath, cm.walDir); err != nil {
		return types.New(types.ErrIO, "CheckpointManager.Restore.LinkWAL", err)
	}

	return nil
}

// GetCheckpointPath returns the full path to a checkpoint
func (cm *CheckpointManager) GetCheckpointPath(checkpointName string) string {
	return filepath.Join(cm.checkpointDir, checkpointName)
}

// GetCheckpointInfo returns information about a checkpoint
type CheckpointInfo struct {
	Name      string
	Path      string
	CreatedAt time.Time
	Size      int64 // Total size in bytes (approximate)
}

// GetInfo returns detailed information about a checkpoint
func (cm *CheckpointManager) GetInfo(checkpointName string) (*CheckpointInfo, error) {
	checkpointPath := filepath.Join(cm.checkpointDir, checkpointName)

	info, err := os.Stat(checkpointPath)
	if err != nil {
		return nil, types.New(types.ErrKeyNotFound, "CheckpointManager.GetInfo", err)
	}

	// Calculate total size
	var totalSize int64
	filepath.Walk(checkpointPath, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			totalSize += info.Size()
		}
		return nil
	})

	return &CheckpointInfo{
		Name:      checkpointName,
		Path:      checkpointPath,
		CreatedAt: info.ModTime(),
		Size:      totalSize,
	}, nil
}
