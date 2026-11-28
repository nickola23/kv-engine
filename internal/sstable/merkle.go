package sstable

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// MerkleTree holds one SHA-256 leaf per data block and the derived root.
//
// Serialized layout: [8B leaf count][32B leaf]*  (the root is recomputed)
type MerkleTree struct {
	Root   []byte
	Leaves [][]byte
}

func merkleHash(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}

// buildMerkleRoot computes the root; an odd node at any level is paired with itself.
func buildMerkleRoot(leaves [][]byte) []byte {
	if len(leaves) == 0 {
		return nil
	}
	nodes := make([][]byte, len(leaves))
	copy(nodes, leaves)
	for len(nodes) > 1 {
		next := make([][]byte, 0, (len(nodes)+1)/2)
		for i := 0; i < len(nodes); i += 2 {
			left := nodes[i]
			right := left
			if i+1 < len(nodes) {
				right = nodes[i+1]
			}
			combined := make([]byte, 0, len(left)+len(right))
			combined = append(combined, left...)
			combined = append(combined, right...)
			next = append(next, merkleHash(combined))
		}
		nodes = next
	}
	return nodes[0]
}

func NewMerkleTree(leaves [][]byte) *MerkleTree {
	return &MerkleTree{Root: buildMerkleRoot(leaves), Leaves: leaves}
}

func (m *MerkleTree) Serialize() []byte {
	out := make([]byte, 8, 8+len(m.Leaves)*sha256.Size)
	binary.LittleEndian.PutUint64(out[0:8], uint64(len(m.Leaves)))
	for _, l := range m.Leaves {
		out = append(out, l...)
	}
	return out
}

func DeserializeMerkleTree(data []byte) (*MerkleTree, error) {
	if len(data) < 8 {
		return nil, errors.New("merkle data too short")
	}
	n := binary.LittleEndian.Uint64(data[0:8])
	if uint64(len(data)-8) != n*sha256.Size {
		return nil, errors.New("merkle data has wrong length")
	}
	leaves := make([][]byte, n)
	for i := uint64(0); i < n; i++ {
		off := 8 + i*sha256.Size
		leaf := make([]byte, sha256.Size)
		copy(leaf, data[off:off+sha256.Size])
		leaves[i] = leaf
	}
	return NewMerkleTree(leaves), nil
}
