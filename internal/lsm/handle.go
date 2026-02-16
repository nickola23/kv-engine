package lsm

// Handle is a concrete implementation of engine.SSTableHandle.
// It carries metadata about one on-disk SSTable.
type Handle struct {
	level      int
	path       string // base path without extension, e.g. "data/sstables/sstable_1_123"
	minKey     string
	maxKey     string
	sizeB      int64 // approximate data file size in bytes
	singleFile bool  // true → suffixes are .sst.{data,index,...}_section; false → .{data,index,...}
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

// Path helpers — always use these instead of appending suffixes manually.
func (h *Handle) DataPath() string {
	if h.singleFile {
		return h.path + ".sst.data_section"
	}
	return h.path + ".data"
}

func (h *Handle) IndexPath() string {
	if h.singleFile {
		return h.path + ".sst.index_section"
	}
	return h.path + ".index"
}

func (h *Handle) FilterPath() string {
	if h.singleFile {
		return h.path + ".sst.filter_section"
	}
	return h.path + ".filter"
}

func (h *Handle) SummaryPath() string {
	if h.singleFile {
		return h.path + ".sst.summary_section"
	}
	return h.path + ".summary"
}

func (h *Handle) MerklePath() string {
	if h.singleFile {
		return h.path + ".sst.merkle_section"
	}
	return h.path + ".merkle"
}