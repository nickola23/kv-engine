package block

import (
	"KVengine-NASP/pkg/types"
	"fmt"
	"os"
)

type FileBlockManager struct {
	blockSize uint64
	cache     *BlockCache
}

func NewFileBlockManager(blockSize uint64, cacheCapacity int) (*FileBlockManager, error) {
	if blockSize != 4096 && blockSize != 8192 && blockSize != 16384 {
		return nil, types.New(
			types.ErrInvalidConfig,
			"block.NewFileBlockManager",
			fmt.Errorf("invalid block size %d", blockSize),
		)
	}
	return &FileBlockManager{
		blockSize: blockSize,
		cache:     NewBlockCache(cacheCapacity),
	}, nil
}

func (bm *FileBlockManager) BlockSize() uint64 {
	return bm.blockSize
}

func (bm *FileBlockManager) blockOffset(block BlockID) int64 {
	return int64(uint64(block) * bm.blockSize)
}

func (bm *FileBlockManager) ReadBlock(path string, block BlockID) ([]byte, error) {

	if data, ok := bm.cache.Get(path, block); ok {
		return data, nil
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, types.New(
			types.ErrIO,
			"block.ReadBlock.open",
			err,
		)
	}
	defer file.Close()

	buf := make([]byte, bm.blockSize)
	_, err = file.ReadAt(buf, bm.blockOffset(block))
	if err != nil {
		return nil, types.New(
			types.ErrIO,
			"block.ReadBlock.read",
			err,
		)
	}

	bm.cache.Put(path, block, buf)
	return buf, nil
}

// WriteBlock writes a block of data to the file at the specified block index.
// If the provided data is shorter than blockSize, the remaining bytes are filled with zeros.
// Ensures that every block on disk has exactly blockSize bytes.
func (bm *FileBlockManager) WriteBlock(path string, block BlockID, data []byte) error {

	buf := make([]byte, bm.blockSize)

	if len(data) > int(bm.blockSize) {
		return types.New(
			types.ErrInternal,
			"block.WriteBlock",
			fmt.Errorf("data size %d exceeds block size %d", len(data), bm.blockSize),
		)
	}
	copy(buf, data)

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return types.New(
			types.ErrIO,
			"block.WriteBlock.open",
			err,
		)
	}
	defer file.Close()

	_, err = file.WriteAt(buf, bm.blockOffset(block))
	if err != nil {
		return types.New(
			types.ErrIO,
			"block.WriteBlock.write",
			err,
		)
	}

	bm.cache.Put(path, block, buf)
	return nil
}
