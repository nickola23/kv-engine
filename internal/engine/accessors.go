// internal/engine/accessors.go
package engine

import (
	"KVengine-NASP/internal/block"
	"KVengine-NASP/internal/rate"
	"time"
)

// GetBlockManager returns the block manager
func (e *KVEngine) GetBlockManager() *block.FileBlockManager {
	return e.blockMgr
}

// GetCache returns the cache
func (e *KVEngine) GetCache() Cache {
	return e.cache
}

// GetRateLimiter returns the rate limiter
func (e *KVEngine) GetRateLimiter() RateLimiter {
	return e.rateLimiter
}

// SetRateLimiter sets a new rate limiter
func (e *KVEngine) SetRateLimiter(limiter RateLimiter) {
	e.rateLimiter = limiter
}

// DisableRateLimit disables rate limiting
func (e *KVEngine) DisableRateLimit() {
	e.rateLimiter = nil
}

// EnableRateLimit enables rate limiting with specified parameters
func (e *KVEngine) EnableRateLimit(tokens int, refillInterval time.Duration) {
	e.rateLimiter = rate.NewTokenBucket(tokens, refillInterval)
}


// MemtableStats returns statistics about memtables
type MemtableStats struct {
	ActiveSize       int
	ActiveIsFull     bool
	ImmutableCount   int
	ImmutableSizes   []int
	TotalRecords     int
	Implementation   string
}

// GetMemtableStats returns statistics about memtables
func (e *KVEngine) GetMemtableStats() MemtableStats {
	stats := MemtableStats{
		ActiveSize:     e.activeMemtable.Size(),
		ActiveIsFull:   e.activeMemtable.IsFull(),
		ImmutableCount: len(e.immutableMemtables),
		ImmutableSizes: make([]int, len(e.immutableMemtables)),
		Implementation: e.config.Memtable.Implementation,
	}

	stats.TotalRecords = stats.ActiveSize
	for i, immutable := range e.immutableMemtables {
		size := immutable.Size()
		stats.ImmutableSizes[i] = size
		stats.TotalRecords += size
	}

	return stats
}

// GetActiveMemtable returns the active memtable
func (e *KVEngine) GetActiveMemtable() Memtable {
	return e.activeMemtable
}

// GetImmutableMemtables returns immutable memtables
func (e *KVEngine) GetImmutableMemtables() []Memtable {
	return e.immutableMemtables
}

// GetProbabilisticStore returns the probabilistic store
func (e *KVEngine) GetProbabilisticStore() ProbabilisticStore {
	return e.probabilisticStore
}
