package sstable

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/sstable/encoding"
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
)

// MerkleTree holds the root hash and all leaf hashes.
// Each leaf corresponds to one data block (hashed after compression).
//
// On-disk layout (via Block Manager):
//   [varint: leaf_count]
//   [varint: hash_len][hash_bytes] × leaf_count
//
// The root is recomputed from the leaves on read and is never stored
// explicitly, because it can always be derived deterministically.
type MerkleTree struct {
	Root   []byte
	Leaves [][]byte
}

// merkleHash computes SHA-256 of data.
func merkleHash(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}

// buildMerkleRoot computes the root of a Merkle tree from the given leaves.
// If the number of nodes at any level is odd, the last node is paired with itself.
func buildMerkleRoot(leaves [][]byte) []byte {
	if len(leaves) == 0 {
		return nil
	}
	nodes := make([][]byte, len(leaves))
	copy(nodes, leaves)

	for len(nodes) > 1 {
		var level [][]byte
		for i := 0; i < len(nodes); i += 2 {
			left := nodes[i]
			right := left // duplicate last node if count is odd
			if i+1 < len(nodes) {
				right = nodes[i+1]
			}
			combined := append(left, right...) //nolint:gocritic
			level = append(level, merkleHash(combined))
		}
		nodes = level
	}
	return nodes[0]
}

// BuildMerkleFromDataViaBlockManager builds a Merkle tree by reading all data
// blocks from the given path and hashing each raw block (including the
// compressed-size header). This is what gets stored in the .merkle file.
func BuildMerkleFromDataViaBlockManager(path string, blockMgr *block.FileBlockManager) (*MerkleTree, error) {
	var leaves [][]byte
	blockID := block.BlockID(0)

	for {
		blockData, err := blockMgr.ReadBlock(path, blockID)
		if err != nil {
			break // No more blocks.
		}
		leaves = append(leaves, merkleHash(blockData))
		blockID++
	}

	if len(leaves) == 0 {
		return nil, fmt.Errorf("no data blocks found at %s", path)
	}

	return &MerkleTree{
		Root:   buildMerkleRoot(leaves),
		Leaves: leaves,
	}, nil
}

// WriteToViaBlockManager serializes the Merkle tree through the Block Manager.
func (m *MerkleTree) WriteToViaBlockManager(path string, blockMgr *block.FileBlockManager) error {
	var buf bytes.Buffer

	// Number of leaves.
	if err := encoding.EncodeUvarint(&buf, uint64(len(m.Leaves))); err != nil {
		return err
	}

	// Each leaf: [varint: len][hash_bytes].
	for _, h := range m.Leaves {
		if err := encoding.EncodeUvarint(&buf, uint64(len(h))); err != nil {
			return err
		}
		buf.Write(h)
	}

	data := buf.Bytes()
	blockSize := int(blockMgr.BlockSize())
	blockID := block.BlockID(0)

	for offset := 0; offset < len(data); offset += blockSize {
		end := offset + blockSize
		if end > len(data) {
			end = len(data)
		}
		if err := blockMgr.WriteBlock(path, blockID, data[offset:end]); err != nil {
			return fmt.Errorf("failed to write merkle block %d: %w", blockID, err)
		}
		blockID++
	}
	return nil
}

// ReadMerkleTreeViaBlockManager deserializes a Merkle tree written by
// WriteToViaBlockManager. The root is recomputed from the recovered leaves.
func ReadMerkleTreeViaBlockManager(path string, blockMgr *block.FileBlockManager) (*MerkleTree, error) {
	// Read all blocks into a single byte slice.
	var allData []byte
	blockID := block.BlockID(0)
	for {
		blockData, err := blockMgr.ReadBlock(path, blockID)
		if err != nil {
			break
		}
		allData = append(allData, blockData...)
		blockID++
	}

	if len(allData) == 0 {
		return nil, fmt.Errorf("no merkle data found at %s", path)
	}

	reader := bytes.NewReader(allData)

	// Read leaf count.
	n, err := encoding.DecodeUvarint(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read merkle leaf count: %w", err)
	}

	leaves := make([][]byte, 0, n)
	for i := uint64(0); i < n; i++ {
		hashLen, err := encoding.DecodeUvarint(reader)
		if err != nil {
			return nil, fmt.Errorf("failed to read merkle hash length for leaf %d: %w", i, err)
		}
		h := make([]byte, hashLen)
		if _, err := io.ReadFull(reader, h); err != nil {
			return nil, fmt.Errorf("failed to read merkle hash for leaf %d: %w", i, err)
		}
		leaves = append(leaves, h)
	}

	return &MerkleTree{
		Root:   buildMerkleRoot(leaves),
		Leaves: leaves,
	}, nil
}

// ValidateDataViaBlockManager validates the data file against this Merkle tree.
// It reads each data block, hashes it, and compares it against the stored leaf
// hash. Returns (true, -1, nil) if all blocks match, or (false, blockIndex, nil)
// if a mismatch is detected at blockIndex.
func (m *MerkleTree) ValidateDataViaBlockManager(dataPath string, blockMgr *block.FileBlockManager) (bool, int, error) {
	for i, expectedHash := range m.Leaves {
		blockData, err := blockMgr.ReadBlock(dataPath, block.BlockID(i))
		if err != nil {
			return false, i, fmt.Errorf("failed to read data block %d during validation: %w", i, err)
		}
		actualHash := merkleHash(blockData)
		if !bytes.Equal(actualHash, expectedHash) {
			return false, i, nil
		}
	}
	return true, -1, nil
}