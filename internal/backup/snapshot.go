package backup

import (
	"KVengine-NASP/pkg/types"
	"sync"
	"sync/atomic"
	"time"
)

// Snapshot represents a point-in-time view of the data
type Snapshot struct {
	id        uint64                  // Unique snapshot ID
	timestamp time.Time               // When snapshot was created
	data      map[string]types.Record // Copy of data at snapshot time
	mu        sync.RWMutex            // Protects data map
}

// SnapshotManager manages multiple snapshots in memory
type SnapshotManager struct {
	snapshots  map[uint64]*Snapshot // Active snapshots by ID
	nextID     uint64               // Next snapshot ID to assign
	dataSource DataSource           // Source of current data
	mu         sync.RWMutex         // Protects snapshots map
}

// DataSource provides access to current data for snapshot creation
type DataSource interface {
	// GetAll returns all current key-value pairs
	GetAll() (map[string]types.Record, error)

	// Get returns value for a specific key
	Get(key string) (types.Record, bool)
}

// NewSnapshotManager creates a new snapshot manager
func NewSnapshotManager(dataSource DataSource) *SnapshotManager {
	return &SnapshotManager{
		snapshots:  make(map[uint64]*Snapshot),
		nextID:     1,
		dataSource: dataSource,
	}
}

// Create creates a new snapshot and returns its ID
func (sm *SnapshotManager) Create() uint64 {
	// Get all current data
	data, err := sm.dataSource.GetAll()
	if err != nil {
		// If we can't get data, return 0 to indicate failure
		return 0
	}

	// Create a deep copy of the data (WITHOUT TTL if not in your Record)
	dataCopy := make(map[string]types.Record, len(data))
	for k, v := range data {
		// Copy the record (Value is []byte, need deep copy)
		valueCopy := make([]byte, len(v.Value))
		copy(valueCopy, v.Value)

		dataCopy[k] = types.Record{
			Key:       v.Key,
			Value:     valueCopy,
			Tombstone: v.Tombstone,
			Timestamp: v.Timestamp,
			// NO TTL field - remove if not in your types.Record
		}
	}

	// Assign new snapshot ID
	snapshotID := atomic.AddUint64(&sm.nextID, 1) - 1

	// Create snapshot
	snapshot := &Snapshot{
		id:        snapshotID,
		timestamp: time.Now(),
		data:      dataCopy,
	}

	// Store snapshot
	sm.mu.Lock()
	sm.snapshots[snapshotID] = snapshot
	sm.mu.Unlock()

	return snapshotID
}

// Get retrieves a value from a specific snapshot
func (sm *SnapshotManager) Get(snapshotID uint64, key string) ([]byte, error) {
	sm.mu.RLock()
	snapshot, exists := sm.snapshots[snapshotID]
	sm.mu.RUnlock()

	if !exists {
		return nil, types.New(types.ErrKeyNotFound, "SnapshotManager.Get", nil)
	}

	snapshot.mu.RLock()
	record, found := snapshot.data[key]
	snapshot.mu.RUnlock()

	if !found || record.Tombstone {
		return nil, types.New(types.ErrKeyNotFound, "SnapshotManager.Get", nil)
	}

	// Return a copy of the value to prevent external modification
	valueCopy := make([]byte, len(record.Value))
	copy(valueCopy, record.Value)

	return valueCopy, nil
}

// Delete removes a snapshot from memory
func (sm *SnapshotManager) Delete(snapshotID uint64) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if _, exists := sm.snapshots[snapshotID]; !exists {
		return types.New(types.ErrKeyNotFound, "SnapshotManager.Delete", nil)
	}

	delete(sm.snapshots, snapshotID)
	return nil
}

// List returns all active snapshot IDs with their timestamps
func (sm *SnapshotManager) List() map[uint64]time.Time {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	result := make(map[uint64]time.Time, len(sm.snapshots))
	for id, snapshot := range sm.snapshots {
		result[id] = snapshot.timestamp
	}

	return result
}

// Count returns the number of active snapshots
func (sm *SnapshotManager) Count() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	return len(sm.snapshots)
}

// Clear removes all snapshots from memory
func (sm *SnapshotManager) Clear() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.snapshots = make(map[uint64]*Snapshot)
}

// GetSnapshot returns the full snapshot data (for debugging/testing)
func (sm *SnapshotManager) GetSnapshot(snapshotID uint64) (map[string]types.Record, error) {
	sm.mu.RLock()
	snapshot, exists := sm.snapshots[snapshotID]
	sm.mu.RUnlock()

	if !exists {
		return nil, types.New(types.ErrKeyNotFound, "SnapshotManager.GetSnapshot", nil)
	}

	snapshot.mu.RLock()
	defer snapshot.mu.RUnlock()

	// Return a copy (WITHOUT TTL if not in your Record)
	result := make(map[string]types.Record, len(snapshot.data))
	for k, v := range snapshot.data {
		valueCopy := make([]byte, len(v.Value))
		copy(valueCopy, v.Value)

		result[k] = types.Record{
			Key:       v.Key,
			Value:     valueCopy,
			Tombstone: v.Tombstone,
			Timestamp: v.Timestamp,
			// NO TTL field
		}
	}

	return result, nil
}

// GetTimestamp returns when a snapshot was created
func (sm *SnapshotManager) GetTimestamp(snapshotID uint64) (time.Time, error) {
	sm.mu.RLock()
	snapshot, exists := sm.snapshots[snapshotID]
	sm.mu.RUnlock()

	if !exists {
		return time.Time{}, types.New(types.ErrKeyNotFound, "SnapshotManager.GetTimestamp", nil)
	}

	return snapshot.timestamp, nil
}
