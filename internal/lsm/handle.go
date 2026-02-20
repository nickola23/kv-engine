package lsm

// Handle carries metadata about one on-disk SSTable and provides
// helper methods for the path of each component file.
//
// Single-file naming convention (singleFile=true):
//   <base>.sst.data
//   <base>.sst.index
//   <base>.sst.summary
//   <base>.sst.filter
//   <base>.sst.merkle
//
// Multi-file naming convention (singleFile=false):
//   <base>.data
//   <base>.index
//   <base>.summary
//   <base>.filter
//   <base>.merkle
//
// The single-file sentinel used by loadFromDisk is ".sst.data" and the
// multi-file sentinel is ".data". After stripping the sentinel the base
// path is clean (no leftover suffix), so handle paths are always correct.
type Handle struct {
	level      int
	path       string // base path WITHOUT any extension, e.g. "data/sstables/sstable_0_123_1"
	minKey     string
	maxKey     string
	sizeB      int64 // approximate data-file size in bytes
	singleFile bool
}

func newHandle(level int, path, minKey, maxKey string, sizeB int64, singleFile bool) *Handle {
	return &Handle{
		level:      level,
		path:       path,
		minKey:     minKey,
		maxKey:     maxKey,
		sizeB:      sizeB,
		singleFile: singleFile,
	}
}

// engine.SSTableHandle interface
func (h *Handle) Level() int     { return h.level }
func (h *Handle) Path() string   { return h.path }
func (h *Handle) MinKey() string { return h.minKey }
func (h *Handle) MaxKey() string { return h.maxKey }

// ── Component path helpers ────────────────────────────────────────────────────
// Always use these; never build paths by hand.

func (h *Handle) DataPath() string {
	if h.singleFile {
		return h.path + ".sst.data"
	}
	return h.path + ".data"
}

func (h *Handle) IndexPath() string {
	if h.singleFile {
		return h.path + ".sst.index"
	}
	return h.path + ".index"
}

func (h *Handle) SummaryPath() string {
	if h.singleFile {
		return h.path + ".sst.summary"
	}
	return h.path + ".summary"
}

func (h *Handle) FilterPath() string {
	if h.singleFile {
		return h.path + ".sst.filter"
	}
	return h.path + ".filter"
}

func (h *Handle) MerklePath() string {
	if h.singleFile {
		return h.path + ".sst.merkle"
	}
	return h.path + ".merkle"
}