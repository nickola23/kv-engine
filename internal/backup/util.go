package backup

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// uniqueStamp returns a sortable timestamp that is unique per call even when
// several backups are taken within the same second.
func uniqueStamp() string {
	now := time.Now()
	return fmt.Sprintf("%s_%09d", now.Format("20060102_150405"), now.Nanosecond())
}

// copyFile copies source to destination and fsyncs the copy.
func copyFile(source, destination string) error {
	src, err := os.Open(source)
	if err != nil {
		return err
	}
	defer src.Close()

	if err := os.MkdirAll(filepath.Dir(destination), 0755); err != nil {
		return err
	}
	dst, err := os.Create(destination)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		return err
	}
	if err := dst.Sync(); err != nil {
		dst.Close()
		return err
	}
	return dst.Close()
}

// copyTree copies every regular file below sourceDir into targetDir.
// A missing sourceDir is treated as empty.
func copyTree(sourceDir, targetDir string) error {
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
		return copyFile(path, filepath.Join(targetDir, rel))
	})
}

// linkTree hard-links every regular file below sourceDir into targetDir.
func linkTree(sourceDir, targetDir string) error {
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
		target := filepath.Join(targetDir, rel)
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			return err
		}
		if err := os.Link(path, target); err != nil {
			return fmt.Errorf("failed to create hard link from %s to %s: %w", path, target, err)
		}
		return nil
	})
}

// resetDir removes dir and recreates it empty.
func resetDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return os.MkdirAll(dir, 0755)
}

func dirExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}
