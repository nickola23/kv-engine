package sstable

import (
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"crypto/sha256"
	"os"
)

type MerkleTree struct {
	Root   []byte
	Leaves [][]byte
}

func merkleHash(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}

func BulidMerkleFromData(path string) (*MerkleTree, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var leaves [][]byte

	for { // read block size
		blockSize, err := encoding.DecodeUvarint(f)
		if err != nil {
			break
		}

		block := make([]byte, blockSize)
		if _, err := f.Read(block); err != nil {
			return nil, err
		}

		hash := merkleHash(block)
		leaves = append(leaves, hash)
	}

	root := buildMerkleRoot(leaves)

	return &MerkleTree{
		Root:   root,
		Leaves: leaves,
	}, nil
}

func buildMerkleRoot(leaves [][]byte) []byte {
	if len(leaves) == 0 {
		return nil
	}
	nodes := leaves

	for len(nodes) > 1 {
		var level [][]byte
		for i := 0; i < len(nodes); i += 2 {
			left := nodes[i]
			var right []byte
			if i+1 < len(nodes) {
				right = nodes[i+1]
			} else {
				right = left
			}
			combined := append(left, right...)
			level = append(level, merkleHash(combined))
		}
		nodes = level
	}
	return nodes[0]
}

func (m *MerkleTree) WriteTo(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	if err := encoding.EncodeUvarint(f, uint64(len(m.Leaves))); err != nil {
		return err
	}

	for _, h := range m.Leaves {
		if err := encoding.EncodeUvarint(f, uint64(len(h))); err != nil {
			return err
		}
		if _, err := f.Write(h); err != nil {
			return err
		}
	}
	return nil
}

func ReadMerkle(path string) (*MerkleTree, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	n, err := encoding.DecodeUvarint(f)
	if err != nil {
		return nil, err
	}

	var leaves [][]byte
	for i := uint64(0); i < n; i++ {
		l, err := encoding.DecodeUvarint(f)
		if err != nil {
			return nil, err
		}
		h := make([]byte, l)
		if _, err := f.Read(h); err != nil {
			return nil, err
		}
		leaves = append(leaves, h)
	}
	root := buildMerkleRoot(leaves)
	return &MerkleTree{
		Root:   root,
		Leaves: leaves,
	}, nil
}

func (m *MerkleTree) ValidateData(path string) (bool, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, -1, err
	}
	defer f.Close()

	index := 0
	for {
		blockSize, err := encoding.DecodeUvarint(f)
		if err != nil {
			break
		}

		block := make([]byte, blockSize)
		if _, err := f.Read(block); err != nil {
			return false, -1, err
		}
		hash := merkleHash(block)

		if !bytes.Equal(hash, m.Leaves[index]) {
			return false, index, nil
		}
		index++
	}
	return true, -1, nil
}
