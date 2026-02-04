package sstable

import (
	"encoding/binary"
	"hash/fnv"
	"os"
)

type BloomFilter struct {
	bitset []byte
	k      int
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
