package rate

import (
	"KVengine-NASP/pkg/types"
	"encoding/binary"
	"time"
)

type TokenBucket struct {
	capacity       int
	tokens         int
	refillInterval time.Duration
	lastRefill     time.Time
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

func (tb *TokenBucket) SetRefillInterval(i time.Duration) {
	tb.refillInterval = i
}

// Reffils token bucket to full capacity if the refill interval has elapsed.
func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill)

	if elapsed <= 0 {
		return
	}

	ratePerNano := float64(tb.capacity) / float64(tb.refillInterval)

	newTokens := int(float64(elapsed) * ratePerNano)

	if newTokens <= 0 {
		return
	}

	tb.tokens += newTokens
	if tb.tokens > tb.capacity {
		tb.tokens = tb.capacity
	}

	tb.lastRefill = now
}

// Allow checks if a token is available and deducts it if so
// Returning true if the request is allowed.
func (tb *TokenBucket) Allow() bool {
	tb.refill()

	if tb.tokens > 0 {
		tb.tokens--
		return true
	}
	return false
}

// Serialize encodes full bucket state.
// Layout: [8 bytes capacity][8 bytes tokens][8 bytes refillInterval in ns][8 bytes lastRefill unix nano]
func (tb *TokenBucket) Serialize() ([]byte, error) {
	if tb.capacity <= 0 ||
		tb.tokens < 0 ||
		tb.tokens > tb.capacity ||
		tb.refillInterval <= 0 {
		return nil, types.New(types.ErrCorruptedData, "TokenBucket.Serialize", nil)
	}

	data := make([]byte, 32)

	binary.BigEndian.PutUint64(data[0:8], uint64(tb.capacity))
	binary.BigEndian.PutUint64(data[8:16], uint64(tb.tokens))
	binary.BigEndian.PutUint64(data[16:24], uint64(tb.refillInterval.Nanoseconds()))
	binary.BigEndian.PutUint64(data[24:32], uint64(tb.lastRefill.UnixNano()))

	return data, nil
}

// Deserialize restores bucket state from bytes.
func (tb *TokenBucket) Deserialize(data []byte) error {
	if len(data) != 32 {
		return types.New(types.ErrCorruptedData, "TokenBucket.Deserialize", nil)
	}

	capacity := int(binary.BigEndian.Uint64(data[0:8]))
	tokens := int(binary.BigEndian.Uint64(data[8:16]))
	refillNs := int64(binary.BigEndian.Uint64(data[16:24]))
	lastRefill := int64(binary.BigEndian.Uint64(data[24:32]))

	if capacity <= 0 ||
		tokens < 0 ||
		tokens > capacity ||
		refillNs <= 0 {
		return types.New(types.ErrCorruptedData, "TokenBucket.Deserialize", nil)
	}

	tb.capacity = capacity
	tb.tokens = tokens
	tb.refillInterval = time.Duration(refillNs)
	tb.lastRefill = time.Unix(0, lastRefill)

	return nil
}