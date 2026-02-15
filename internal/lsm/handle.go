package lsm

// Handle is a concrete implementation of engine.SSTableHandle.
// It carries metadata about one on-disk SSTable.
type Handle struct {
	level   int
	path    string // base path without extension, e.g. "data/sstables/L0_123"
	minKey  string
	maxKey  string
	sizeB   int64  // approximate data file size in bytes
}

func newHandle(level int, path, minKey, maxKey string, sizeB int64) *Handle {
	return &Handle{
		level:  level,
		path:   path,
		minKey: minKey,
		maxKey: maxKey,
		sizeB:  sizeB,
	}
}

// engine.SSTableHandle interface
func (h *Handle) Level() int     { return h.level }
func (h *Handle) Path() string   { return h.path }
func (h *Handle) MinKey() string { return h.minKey }
func (h *Handle) MaxKey() string { return h.maxKey }