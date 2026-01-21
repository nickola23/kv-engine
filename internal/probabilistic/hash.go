package probabilistic

import "hash/fnv"

func hash64(data []byte, seed uint64) uint64 {
	h := fnv.New64a()
	h.Write(data)
	sum := h.Sum64()
	return sum ^ seed
}
