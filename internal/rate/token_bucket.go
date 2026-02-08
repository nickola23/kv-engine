package rate

import (
	"KVengine-NASP/pkg/types"
	"sync"
	"time"
)

type TokenBucket struct {
	capacity       int
	tokens         int
	refillInterval time.Duration
	lastRefill     time.Time
	mu             sync.Mutex
}

// Creates a new token bucket with the given capacity and refill interval.
func NewTokenBucket(capacity int, refillInterval time.Duration) *TokenBucket {
	return &TokenBucket{
		capacity:       capacity,
		tokens:         capacity,
		refillInterval: refillInterval,
		lastRefill:     time.Now(),
	}
}

// Reffils token bucket to full capacity if the refill interval has elapsed.
func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill)
	if elapsed >= tb.refillInterval {
		tb.tokens = tb.capacity
		tb.lastRefill = now
	}
}

// Allow checks if a token is available and deducts it if so
// Returning true if the request is allowed.
func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()

	if tb.tokens > 0 {
		tb.tokens--
		return true
	}
	return false
}

// Serialize encodes the token bucket state into bytes for persistence.
// Format: [8 bytes tokens][8 bytes lastRefill timestamp]
func (tb *TokenBucket) Serialize() ([]byte, error) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.tokens < 0 || tb.tokens > tb.capacity {
		return nil, types.New(types.ErrCorruptedData, "TokenBucket.Serialize", nil)
	}
	data := make([]byte, 16)
	// first 8 bytes tokens, next 8 bytes timestamp
	copy(data[0:8], intToBytes(tb.tokens))
	copy(data[8:16], int64ToBytes(tb.lastRefill.UnixNano()))
	return data, nil
}

// Deserialize decodes token bucket state from bytes, validating data integrity.
func (tb *TokenBucket) Deserialize(data []byte) error {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if len(data) < 16 {
		return types.New(types.ErrCorruptedData, "TokenBucket.Deserialize", nil)
	}
	tokens := bytesToInt(data[0:8])
	if tokens < 0 || tokens > tb.capacity {
		return types.New(types.ErrCorruptedData, "TokenBucket.Deserialize", nil)
	}
	tb.tokens = tokens
	tb.lastRefill = time.Unix(0, bytesToInt64(data[8:16]))
	return nil
}

// Converts an int to an 8-byte big-endian representation.
func intToBytes(i int) []byte {
	b := make([]byte, 8)
	for idx := 0; idx < 8; idx++ {
		b[idx] = byte(i >> (56 - idx*8))
	}
	return b
}

// Converts an int64 to an 8-byte big-endian representation.
func int64ToBytes(i int64) []byte {
	b := make([]byte, 8)
	for idx := 0; idx < 8; idx++ {
		b[idx] = byte(i >> (56 - idx*8))
	}
	return b
}

// Converts an 8-byte big-endian representation back to an int.
func bytesToInt(b []byte) int {
	var val int
	for idx := 0; idx < 8; idx++ {
		val |= int(b[idx]) << (56 - idx*8)
	}
	return val
}

// Converts an 8-byte big-endian representation back to an int64.
func bytesToInt64(b []byte) int64 {
	var val int64
	for idx := 0; idx < 8; idx++ {
		val |= int64(b[idx]) << (56 - idx*8)
	}
	return val
}
