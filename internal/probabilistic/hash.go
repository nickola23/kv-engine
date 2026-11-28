package probabilistic

import "hash/fnv"

// hash64 hashes data with FNV-1a and mixes in the seed with a SplitMix64
// finalizer, so different seeds yield independent-looking hash values (plain
// XOR with small seeds would only flip low bits and correlate the rows of a
// Count-Min Sketch or the probes of a Bloom filter).
func hash64(data []byte, seed uint64) uint64 {
	h := fnv.New64a()
	h.Write(data)
	x := h.Sum64() ^ (seed * 0x9e3779b97f4a7c15)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
