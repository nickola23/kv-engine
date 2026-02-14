package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"crypto/sha256"
	"fmt"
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

func BuildMerkleFromData(path string) (*MerkleTree, error) {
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

func BuildMerkleFromDataViaBlockManager(path string, blockMgr *block.FileBlockManager) (*MerkleTree, error) {
	var leaves [][]byte
	blockID := block.BlockID(0)

	// Read all blocks and compute hashes
	for {
		blockData, err := blockMgr.ReadBlock(path, blockID)
		if err != nil {
			break // End of file
		}

		hash := merkleHash(blockData)
		leaves = append(leaves, hash)
		blockID++
	}

	if len(leaves) == 0 {
		return nil, fmt.Errorf("no data blocks found")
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

func (m *MerkleTree) WriteToViaBlockManager(path string, blockMgr *block.FileBlockManager) error {
	var buf bytes.Buffer

	// Write leaf count
	if err := encoding.EncodeUvarint(&buf, uint64(len(m.Leaves))); err != nil {
		return err
	}

	// Write all leaves
	for _, h := range m.Leaves {
		if err := encoding.EncodeUvarint(&buf, uint64(len(h))); err != nil {
			return err
		}
		buf.Write(h)
	}

	// Write in blocks
	data := buf.Bytes()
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
