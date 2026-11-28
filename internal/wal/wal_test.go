package wal

import (
	"KVengine-NASP/internal/block"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func openTestWAL(t *testing.T, dir string, blocksPerSegment uint64) *WAL {
	t.Helper()
	bm, err := block.NewFileBlockManager(4096, 16)
	if err != nil {
		t.Fatal(err)
	}
	w, err := OpenWAL(dir, 4096, blocksPerSegment, bm)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestRecordsLargerThanASegment(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, 2) // 2 blocks per segment (~8 KB)

	var want [][]byte
	for i, size := range []int{10, 5000, 30000, 0, 100, 9000} {
		v := bytes.Repeat([]byte{byte('a' + i)}, size)
		want = append(want, v)
		if _, err := w.Append(NewRecord(fmt.Sprintf("k%d", i), v, false, int64(i+1), int64(i))); err != nil {
			t.Fatalf("append %d bytes: %v", size, err)
		}
	}

	w = openTestWAL(t, dir, 2)
	got, err := w.ReplayWithSegments()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("replayed %d records, want %d", len(got), len(want))
	}
	for i, lr := range got {
		if lr.Record.Key != fmt.Sprintf("k%d", i) || !bytes.Equal(lr.Record.Value, want[i]) ||
			lr.Record.Timestamp != int64(i+1) || lr.Record.TTL != int64(i) {
			t.Fatalf("record %d mismatch: key=%s len=%d ts=%d ttl=%d", i, lr.Record.Key, len(lr.Record.Value), lr.Record.Timestamp, lr.Record.TTL)
		}
	}
}

func TestTornWriteIsSkipped(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, 8)
	w.Append(NewRecord("a", []byte("1"), false, 1, 0))
	w.Append(NewRecord("b", bytes.Repeat([]byte("x"), 6000), false, 2, 0)) // 2 blocks
	// Corrupt the last block (simulates a crash in the middle of the record).
	path := filepath.Join(dir, "wal_0000.log")
	raw, _ := os.ReadFile(path)
	raw[len(raw)-100] ^= 0xFF
	os.WriteFile(path, raw, 0644)

	w = openTestWAL(t, dir, 8)
	w.Append(NewRecord("c", []byte("3"), false, 3, 0))
	w.Append(NewRecord("", nil, true, 4, 0))

	w = openTestWAL(t, dir, 8)
	got, _ := w.ReplayWithSegments()
	var keys []string
	for _, lr := range got {
		keys = append(keys, lr.Record.Key)
	}
	if fmt.Sprint(keys) != "[a c ]" {
		t.Fatalf("replayed keys %v, want [a c <empty-delete>]", keys)
	}
}

func TestBatchRecordRoundTrip(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, 4)
	batch := NewBatchRecord(nil, 10)
	batch.Batch = append(batch.Batch,
		NewRecord("x", []byte("1"), false, 11, 5).Records()[0],
		NewRecord("y", nil, true, 12, 0).Records()[0])
	if _, err := w.Append(batch); err != nil {
		t.Fatal(err)
	}
	w = openTestWAL(t, dir, 4)
	got, _ := w.ReplayWithSegments()
	if len(got) != 2 || got[0].Record.Key != "x" || got[0].Record.TTL != 5 || !got[1].Record.Tombstone {
		t.Fatalf("batch replay mismatch: %+v", got)
	}
}

func TestTruncateKeepsSegmentsAtOrAboveMark(t *testing.T) {
	dir := t.TempDir()
	w := openTestWAL(t, dir, 1)
	var segs []int
	for i := 0; i < 5; i++ {
		s, _ := w.Append(NewRecord(fmt.Sprintf("k%d", i), []byte("v"), false, int64(i), 0))
		segs = append(segs, s)
	}
	if err := w.TruncateByLowWaterMark(segs[3]); err != nil {
		t.Fatal(err)
	}
	w = openTestWAL(t, dir, 1)
	got, _ := w.ReplayWithSegments()
	if len(got) != 2 || got[0].Record.Key != "k3" {
		t.Fatalf("after truncation got %+v", got)
	}
	// Everything persisted: all segments go, a fresh one is started.
	if err := w.TruncateByLowWaterMark(w.ActiveSeg().ID() + 1); err != nil {
		t.Fatal(err)
	}
	w.Append(NewRecord("new", []byte("v"), false, 9, 0))
	w = openTestWAL(t, dir, 1)
	got, _ = w.ReplayWithSegments()
	if len(got) != 1 || got[0].Record.Key != "new" {
		t.Fatalf("after full truncation got %+v", got)
	}
}
