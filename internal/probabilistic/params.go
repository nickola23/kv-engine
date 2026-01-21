package probabilistic

import "math"

func bloomM(n uint64, p float64) uint64 {
	return uint64(-float64(n) * math.Log(p) / (math.Ln2 * math.Ln2))
}

func bloomK(m uint64, n uint64) uint64 {
	return uint64(math.Round((float64(m) / float64(n)) * math.Ln2))
}
