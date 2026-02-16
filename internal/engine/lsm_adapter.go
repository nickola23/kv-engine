// internal/engine/lsm_adapter.go
package engine

import (
	"KVengine-NASP/internal/lsm"
	"KVengine-NASP/pkg/types"
)

// ============================================================================
// LSM Tree Adapter - Wraps lsm.Tree to implement engine.LSMTree interface
// ============================================================================

// LSMTreeAdapter wraps lsm.Tree and adapts it to engine.LSMTree interface
type LSMTreeAdapter struct {
	tree *lsm.Tree
}

// Insert adds a new SSTable to the tree
func (a *LSMTreeAdapter) Insert(table SSTableHandle) error {
	return a.tree.Insert(table)
}

// Search finds a key in the LSM tree
func (a *LSMTreeAdapter) Search(key string) (types.Record, bool, error) {
	return a.tree.Search(key)
}

// PrefixScan scans for keys with given prefix
func (a *LSMTreeAdapter) PrefixScan(prefix string) ([]types.Record, error) {
	return a.tree.PrefixScan(prefix)
}

// RangeScan scans for keys in given range
func (a *LSMTreeAdapter) RangeScan(min string, max string) ([]types.Record, error) {
	return a.tree.RangeScan(min, max)
}

// Compact performs compaction
func (a *LSMTreeAdapter) Compact() error {
	return a.tree.Compact()
}
