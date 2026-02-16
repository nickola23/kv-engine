package sstable

import (
	"KVengine-NASP/internal/block"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"os"
)

type BloomFilter struct {
	bitset []byte
	k      int
}

func (b *BloomFilter) Bitset() []byte {
	return b.bitset
}

func NewBloomFilter(size int, k int) *BloomFilter {
	return &BloomFilter{
		bitset: make([]byte, size),
		k:      k,
	}
}

func hash(key string, seed uint64) uint64 {
	h := fnv.New64a()
	binary.Write(h, binary.LittleEndian, seed)
	h.Write([]byte(key))
	return h.Sum64()
}

func (b *BloomFilter) Add(key string) {
	size := uint64(len(b.bitset) * 8)

	h1 := hash(key, 0)
	h2 := hash(key, 1)

	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % size
		byteIndex := pos / 8
		bitIndex := pos % 8
		b.bitset[byteIndex] |= (1 << bitIndex)
	}
}

func (b *BloomFilter) MightContain(key string) bool {
	size := uint64(len(b.bitset) * 8)

	h1 := hash(key, 0)
	h2 := hash(key, 1)
	for i := 0; i < b.k; i++ {
		pos := (h1 + uint64(i)*h2) % size
		byteIndex := pos / 8
		bitIndex := pos % 8

		if (b.bitset[byteIndex] & (1 << bitIndex)) == 0 {
			return false
		}
	}
	return true
}

func (b *BloomFilter) WriteToFile(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(b.bitset)
	return err
}

func (b *BloomFilter) WriteToFileViaBlockManager(path string, blockMgr *block.FileBlockManager) error {
	// Prepend the bitset size as an 8-byte header so we can read it back correctly
	sizeHeader := make([]byte, 8)
	binary.LittleEndian.PutUint64(sizeHeader, uint64(len(b.bitset)))
	
	// Combine header + bitset
	data := append(sizeHeader, b.bitset...)
	
	// Write data in blocks
	blockSize := int(blockMgr.BlockSize())
	blockID := block.BlockID(0)

	for offset := 0; offset < len(data); offset += blockSize {
		end := offset + blockSize
		if end > len(data) {
			end = len(data)
		}

		chunk := data[offset:end]
		if err := blockMgr.WriteBlock(path, blockID, chunk); err != nil {
			return err
		}
		blockID++
	}

	return nil
}

func ReadBloomFilter(path string, k int) (*BloomFilter, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return &BloomFilter{
		bitset: data,
		k:      k,
	}, nil
}

func ReadBloomFilterViaBlockManager(path string, k int, blockMgr *block.FileBlockManager) (*BloomFilter, error) {
	// Read first block to get the size header
	firstBlock, err := blockMgr.ReadBlock(path, 0)
	if err != nil {
		return nil, err
	}
	
	if len(firstBlock) < 8 {
		return nil, fmt.Errorf("bloom filter file too small: %d bytes", len(firstBlock))
	}
	
	// Read the size from the first 8 bytes
	bitsetSize := int(binary.LittleEndian.Uint64(firstBlock[0:8]))
	
	// Calculate total size (header + bitset)
	totalSize := 8 + bitsetSize
	
	// Read all necessary blocks
	allData := make([]byte, 0, totalSize)
	blockID := block.BlockID(0)
	
	for len(allData) < totalSize {
		blockData, err := blockMgr.ReadBlock(path, blockID)
		if err != nil {
			break
		}
		
		// Append only what we need
		remaining := totalSize - len(allData)
		if len(blockData) > remaining {
			blockData = blockData[:remaining]
		}
		
		allData = append(allData, blockData...)
		blockID++
	}
	
	if len(allData) < totalSize {
		return nil, fmt.Errorf("incomplete bloom filter read: got %d bytes, expected %d", len(allData), totalSize)
	}
	
	// Extract the bitset (skip the 8-byte header)
	bitset := allData[8:totalSize]
	
	return &BloomFilter{
		bitset: bitset,
		k:      k,
	}, nil
}