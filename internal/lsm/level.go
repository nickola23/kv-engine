package lsm

// Level holds the list of SSTable handles at one LSM level.
// Exported because the Compactor interface (interfaces.go) references *Level.
// Handles are ordered oldest-first (index 0 = oldest, last = newest).
type Level struct {
	Index  int
	tables []*Handle
}

func newLevel(index int) *Level {
	return &Level{Index: index, tables: make([]*Handle, 0)}
}

func (l *Level) add(h *Handle) {
	l.tables = append(l.tables, h)
}

// removeAt removes handles at the given positions.
func (l *Level) removeAt(positions []int) {
	skip := make(map[int]bool, len(positions))
	for _, p := range positions {
		skip[p] = true
	}
	kept := make([]*Handle, 0, len(l.tables))
	for i, h := range l.tables {
		if !skip[i] {
			kept = append(kept, h)
		}
	}
	l.tables = kept
}

// Count returns the number of SSTables in this level.
func (l *Level) Count() int {
	return len(l.tables)
}

// TotalBytes returns the sum of data-file sizes across all SSTables.
func (l *Level) TotalBytes() int64 {
	var total int64
	for _, h := range l.tables {
		total += h.sizeB
	}
	return total
}