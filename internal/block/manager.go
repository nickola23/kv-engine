package block

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
	"sync"
)

// FileBlockManager is the only component that touches file contents on disk.
// Every file is treated as a sequence of fixed-size blocks; the block is the
// smallest unit of I/O. Reads go through an LRU block cache.
type FileBlockManager struct {
	mu        sync.Mutex
	blockSize uint64
	cache     *BlockCache
	syncWrite bool // fsync after every block write (used for the WAL)
}

func NewFileBlockManager(blockSize uint64, cacheCapacity int) (*FileBlockManager, error) {
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, types.New(
			types.ErrInvalidConfig,
			"block.NewFileBlockManager",
			fmt.Errorf("invalid block size %d (allowed: 4096, 8192, 16384)", blockSize),
		)
	}
	return &FileBlockManager{
		blockSize: blockSize,
		cache:     NewBlockCache(cacheCapacity),
	}, nil
}

// SetSyncWrites makes every WriteBlock durable (fsync) before returning.
func (bm *FileBlockManager) SetSyncWrites(sync bool) {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.syncWrite = sync
}

func (bm *FileBlockManager) BlockSize() uint64 {
	return bm.blockSize
}

func (bm *FileBlockManager) blockOffset(block BlockID) int64 {
	return int64(uint64(block) * bm.blockSize)
}

// ReadBlock returns a copy of the requested block. A block that lies (even
// partially) beyond the end of the file is returned zero padded; a block that
// starts at or after EOF is reported as an IO error.
func (bm *FileBlockManager) ReadBlock(path string, block BlockID) ([]byte, error) {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	if data, ok := bm.cache.Get(path, block); ok {
		return cloneBytes(data), nil
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, types.New(types.ErrIO, "block.ReadBlock.open", err)
	}
	defer file.Close()

	buf := make([]byte, bm.blockSize)
	n, err := file.ReadAt(buf, bm.blockOffset(block))
	if err != nil && n == 0 {
		return nil, types.New(types.ErrIO, "block.ReadBlock.read",
			fmt.Errorf("block %d of %s: %w", block, path, err))
	}

	bm.cache.Put(path, block, buf)
	return cloneBytes(buf), nil
}

// ReadBlockDirect reads a block straight from disk, bypassing (and refreshing)
// the cache. Used by integrity checks that must see what is really on disk.
func (bm *FileBlockManager) ReadBlockDirect(path string, block BlockID) ([]byte, error) {
	bm.mu.Lock()
	bm.cache.RemovePathBlock(path, block)
	bm.mu.Unlock()
	return bm.ReadBlock(path, block)
}

// WriteBlock writes a block of data to the file at the specified block index.
// If the provided data is shorter than blockSize, the remaining bytes are filled with zeros.
// Ensures that every block on disk has exactly blockSize bytes.
func (bm *FileBlockManager) WriteBlock(path string, block BlockID, data []byte) error {
	if len(data) > int(bm.blockSize) {
		return types.New(
			types.ErrInternal,
			"block.WriteBlock",
			fmt.Errorf("data size %d exceeds block size %d", len(data), bm.blockSize),
		)
	}
	buf := make([]byte, bm.blockSize)
	copy(buf, data)

	bm.mu.Lock()
	defer bm.mu.Unlock()

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return types.New(types.ErrIO, "block.WriteBlock.open", err)
	}

	if _, err = file.WriteAt(buf, bm.blockOffset(block)); err != nil {
		file.Close()
		return types.New(types.ErrIO, "block.WriteBlock.write", err)
	}
	if bm.syncWrite {
		if err := file.Sync(); err != nil {
			file.Close()
			return types.New(types.ErrIO, "block.WriteBlock.sync", err)
		}
	}
	if err := file.Close(); err != nil {
		return types.New(types.ErrIO, "block.WriteBlock.close", err)
	}

	bm.cache.Put(path, block, buf)
	return nil
}

// BlockCount returns the number of whole or partial blocks in the file.
func (bm *FileBlockManager) BlockCount(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, types.New(types.ErrIO, "block.BlockCount", err)
	}
	size := uint64(info.Size())
	return (size + bm.blockSize - 1) / bm.blockSize, nil
}

// Sync flushes the file's contents to stable storage.
func (bm *FileBlockManager) Sync(path string) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	file, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		return types.New(types.ErrIO, "block.Sync.open", err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return types.New(types.ErrIO, "block.Sync", err)
	}
	return nil
}

// DeleteFile removes the file and evicts its blocks from the cache.
// Deleting a file that does not exist is not an error.
func (bm *FileBlockManager) DeleteFile(path string) error {
	bm.mu.Lock()
	defer bm.mu.Unlock()

	bm.cache.RemovePath(path)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return types.New(types.ErrIO, "block.DeleteFile", err)
	}
	return nil
}

// ClearCache drops every cached block (used after restoring from a backup).
func (bm *FileBlockManager) ClearCache() {
	bm.mu.Lock()
	defer bm.mu.Unlock()
	bm.cache.Clear()
}

func cloneBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
