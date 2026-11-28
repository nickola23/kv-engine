package engine

import (
	"KVengine-NASP/internal/config"
	"KVengine-NASP/pkg/types"
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

func testConfig(dir string) config.Config {
	cfg := config.Default()
	cfg.Paths = config.PathsConfig{
		DataDir:       dir,
		WALDir:        filepath.Join(dir, "wal"),
		SSTableDir:    filepath.Join(dir, "sstables"),
		BackupDir:     filepath.Join(dir, "backups"),
		CheckpointDir: filepath.Join(dir, "checkpoints"),
	}
	cfg.WAL.SegmentMaxRecords = 4
	cfg.Memtable.MaxEntries = 8
	cfg.Memtable.TableCount = 2
	cfg.LSM.MaxLevels = 3
	cfg.LSM.Compaction.SizeTiered.MaxTablesPerLevel = 3
	cfg.Cache.MaxEntries = 4
	cfg.Backup.Enabled = true
	cfg.Snapshots.Enabled = true
	return cfg
}

func openEngine(t *testing.T, cfg config.Config) *KVEngine {
	t.Helper()
	e, err := NewEngineWithConfig(cfg)
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	return e
}

// model is the expected state: key -> value (absent = deleted / never written).
type model map[string][]byte

func verify(t *testing.T, e *KVEngine, m model, universe []string) {
	t.Helper()
	for _, k := range universe {
		got, err := e.Get(k)
		want, ok := m[k]
		if !ok {
			if !types.HasCode(err, types.ErrKeyNotFound) {
				t.Fatalf("key %q: expected KEY_NOT_FOUND, got value=%q err=%v", k, got, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("key %q: unexpected error %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("key %q: got %q want %q", k, got, want)
		}
	}
	// Full scan must match the model exactly, sorted.
	recs, err := e.RangeScan("", "\xff", 1, -1)
	if err != nil {
		t.Fatalf("range scan: %v", err)
	}
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(recs) != len(keys) {
		t.Fatalf("scan returned %d records, model has %d", len(recs), len(keys))
	}
	for i, r := range recs {
		if r.Key != keys[i] || !bytes.Equal(r.Value, m[keys[i]]) {
			t.Fatalf("scan[%d] = %q=%q, want %q=%q", i, r.Key, r.Value, keys[i], m[keys[i]])
		}
	}
}

func randomWorkload(t *testing.T, e *KVEngine, m model, rng *rand.Rand, n int, universe []string) {
	t.Helper()
	for i := 0; i < n; i++ {
		k := universe[rng.Intn(len(universe))]
		if rng.Intn(4) == 0 {
			if err := e.Delete(k); err != nil {
				t.Fatalf("delete %q: %v", k, err)
			}
			delete(m, k)
		} else {
			v := []byte(fmt.Sprintf("v%d-%s", i, strings.Repeat("x", rng.Intn(40))))
			if err := e.Put(k, v); err != nil {
				t.Fatalf("put %q: %v", k, err)
			}
			m[k] = v
		}
	}
}

func universe(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("key%04d", i)
	}
	return out
}

func TestPutGetDeleteAcrossFlushRestartCompaction(t *testing.T) {
	for _, impl := range []string{"hashmap", "skiplist", "btree"} {
		for _, single := range []bool{true, false} {
			for _, strategy := range []string{"size-tiered", "leveled"} {
				name := fmt.Sprintf("%s/single=%v/%s", impl, single, strategy)
				t.Run(name, func(t *testing.T) {
					cfg := testConfig(t.TempDir())
					cfg.Memtable.Implementation = impl
					cfg.SSTable.SingleFile = single
					cfg.LSM.Compaction.Strategy = strategy
					cfg.LSM.Compaction.Leveled.BaseLevelSizeMB = 1
					u := universe(80)
					m := model{}
					rng := rand.New(rand.NewSource(42))

					e := openEngine(t, cfg)
					randomWorkload(t, e, m, rng, 500, u)
					verify(t, e, m, u)
					if err := e.Close(); err != nil {
						t.Fatal(err)
					}

					e = openEngine(t, cfg)
					verify(t, e, m, u)
					randomWorkload(t, e, m, rng, 250, u)
					if err := e.CompactNow(); err != nil {
						t.Fatal(err)
					}
					verify(t, e, m, u)
					if err := e.Close(); err != nil {
						t.Fatal(err)
					}
					e = openEngine(t, cfg)
					verify(t, e, m, u)
					e.Close()
				})
			}
		}
	}
}

func TestCrashRecoveryWithoutClose(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Memtable.TableCount = 3
	u := universe(100)
	m := model{}
	rng := rand.New(rand.NewSource(7))

	e := openEngine(t, cfg)
	randomWorkload(t, e, m, rng, 400, u)
	// Simulate a crash: the engine is abandoned without Close/flush.
	e = openEngine(t, cfg)
	verify(t, e, m, u)
	randomWorkload(t, e, m, rng, 200, u)
	e = openEngine(t, cfg) // crash again
	verify(t, e, m, u)
	e.Close()
}

func TestLargeValuesAndManyKeys(t *testing.T) {
	for _, compress := range []bool{false, true} {
		t.Run(fmt.Sprintf("compress=%v", compress), func(t *testing.T) {
			cfg := testConfig(t.TempDir())
			cfg.WAL.SegmentMaxRecords = 64
			cfg.Memtable.MaxEntries = 500
			cfg.SSTable.CompressionEnabled = compress
			cfg.SSTable.VarintEncoding = !compress
			cfg.SSTable.DeltaEncoding = !compress
			e := openEngine(t, cfg)

			m := model{}
			rng := rand.New(rand.NewSource(1))
			for _, size := range []int{0, 1, 4000, 4096, 10000, 100000} {
				v := make([]byte, size)
				rng.Read(v)
				k := fmt.Sprintf("big-%d", size)
				if err := e.Put(k, v); err != nil {
					t.Fatalf("put %d bytes: %v", size, err)
				}
				m[k] = v
			}
			// Enough keys for multi-block index and summary sections.
			var keys []string
			for i := 0; i < 3000; i++ {
				k := fmt.Sprintf("many/%s/%06d", strings.Repeat("p", 30), i)
				v := []byte(fmt.Sprintf("value-%d", i))
				if err := e.Put(k, v); err != nil {
					t.Fatal(err)
				}
				m[k] = v
				keys = append(keys, k)
			}
			for k := range m {
				if strings.HasPrefix(k, "big-") {
					keys = append(keys, k)
				}
			}
			keys = append(keys, "many/absent", "zzz")
			if err := e.Flush(); err != nil {
				t.Fatal(err)
			}
			verify(t, e, m, keys)
			e.Close()
			e = openEngine(t, cfg)
			if err := e.CompactNow(); err != nil {
				t.Fatal(err)
			}
			verify(t, e, m, keys)
			res, err := e.ValidateSSTables()
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range res {
				if !r.OK {
					t.Fatalf("merkle validation failed for %s: %+v", r.Path, r)
				}
			}
			e.Close()
		})
	}
}

func TestDeletedKeysStayDeletedThroughCompaction(t *testing.T) {
	for _, strategy := range []string{"size-tiered", "leveled"} {
		t.Run(strategy, func(t *testing.T) {
			cfg := testConfig(t.TempDir())
			cfg.LSM.Compaction.Strategy = strategy
			cfg.Memtable.TableCount = 1
			cfg.Memtable.MaxEntries = 2
			e := openEngine(t, cfg)

			if err := e.Put("victim", []byte("old")); err != nil {
				t.Fatal(err)
			}
			// Push the value down the levels.
			for i := 0; i < 40; i++ {
				e.Put(fmt.Sprintf("filler%03d", i), []byte("x"))
			}
			e.CompactNow()
			if err := e.Delete("victim"); err != nil {
				t.Fatal(err)
			}
			for round := 0; round < 5; round++ {
				for i := 0; i < 40; i++ {
					e.Put(fmt.Sprintf("filler%d-%03d", round, i), []byte("y"))
				}
				e.Flush()
				e.CompactNow()
				if _, err := e.Get("victim"); !types.HasCode(err, types.ErrKeyNotFound) {
					t.Fatalf("round %d: deleted key resurrected: err=%v", round, err)
				}
			}
			e.Close()
			e = openEngine(t, cfg)
			if _, err := e.Get("victim"); !types.HasCode(err, types.ErrKeyNotFound) {
				t.Fatalf("after restart: deleted key resurrected: err=%v", err)
			}
			e.Close()
		})
	}
}

func TestTTL(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)

	ttl := 300 * time.Millisecond
	if err := e.PutWithTTL("temp", []byte("v"), int64(ttl)); err != nil {
		t.Fatal(err)
	}
	if err := e.Put("perm", []byte("p")); err != nil {
		t.Fatal(err)
	}
	if v, err := e.Get("temp"); err != nil || string(v) != "v" {
		t.Fatalf("before expiry: %q %v", v, err)
	}
	// Survives a restart (TTL is in the WAL) while still valid.
	e.Close()
	e = openEngine(t, cfg)
	if v, err := e.Get("temp"); err != nil || string(v) != "v" {
		t.Fatalf("after restart before expiry: %q %v", v, err)
	}
	time.Sleep(ttl + 100*time.Millisecond)
	if _, err := e.Get("temp"); !types.HasCode(err, types.ErrKeyExpired) {
		t.Fatalf("expected KEY_EXPIRED, got %v", err)
	}
	recs, _ := e.PrefixScan("", 1, -1)
	for _, r := range recs {
		if r.Key == "temp" {
			t.Fatal("expired key returned by scan")
		}
	}
	e.Flush()
	e.CompactNow()
	if _, err := e.Get("temp"); err == nil {
		t.Fatal("expired key readable after compaction")
	}
	if v, err := e.Get("perm"); err != nil || string(v) != "p" {
		t.Fatalf("perm: %q %v", v, err)
	}
	e.Close()
}

func TestEmptyValueIsNotATombstone(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)
	if err := e.Put("empty", []byte{}); err != nil {
		t.Fatal(err)
	}
	e = openEngine(t, cfg) // crash + replay
	if v, err := e.Get("empty"); err != nil || len(v) != 0 {
		t.Fatalf("empty value after replay: %q %v", v, err)
	}
	e.Close()
	e = openEngine(t, cfg)
	if v, err := e.Get("empty"); err != nil || len(v) != 0 {
		t.Fatalf("empty value after flush: %q %v", v, err)
	}
	e.Close()
}

func TestScansAndPagination(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)
	m := model{}
	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("user:%03d", i)
		e.Put(k, []byte(k))
		m[k] = []byte(k)
		e.Put(fmt.Sprintf("order:%03d", i), []byte("o"))
	}
	for i := 0; i < 60; i += 5 {
		k := fmt.Sprintf("user:%03d", i)
		e.Delete(k)
		delete(m, k)
	}
	e.Put("user:007", []byte("updated")) // newest version lives in the memtable
	m["user:007"] = []byte("updated")

	var want []string
	for k := range m {
		want = append(want, k)
	}
	sort.Strings(want)

	var got []string
	for page := 1; ; page++ {
		recs, err := e.PrefixScan("user:", page, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			if !bytes.Equal(r.Value, m[r.Key]) {
				t.Fatalf("%s: got %q want %q", r.Key, r.Value, m[r.Key])
			}
			got = append(got, r.Key)
		}
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("prefix scan mismatch\n got %v\nwant %v", got, want)
	}

	recs, err := e.RangeScan("user:010", "user:020", 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	var rk []string
	for _, r := range recs {
		rk = append(rk, r.Key)
	}
	if strings.Join(rk, ",") != "user:011,user:012,user:013,user:014,user:016,user:017,user:018,user:019" {
		t.Fatalf("range scan: %v", rk)
	}
	// Internal records must never be visible.
	all, _ := e.RangeScan("", "\xff", 1, -1)
	for _, r := range all {
		if isSystemKey(r.Key) {
			t.Fatalf("system key leaked: %s", r.Key)
		}
	}
	e.Close()
}

func TestIterators(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)
	for i := 0; i < 50; i++ {
		e.Put(fmt.Sprintf("a%02d", i), []byte("x"))
		e.Put(fmt.Sprintf("b%02d", i), []byte("y"))
	}
	it, err := e.PrefixIterate("a")
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	prev := ""
	for {
		rec, err := it.Next()
		if types.HasCode(err, types.ErrIteratorDone) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if rec.Key <= prev || !strings.HasPrefix(rec.Key, "a") {
			t.Fatalf("bad order/prefix: %q after %q", rec.Key, prev)
		}
		prev = rec.Key
		count++
		// Writes (and the flushes/compactions they trigger) during iteration
		// must not break the iterator.
		e.Put(fmt.Sprintf("c%03d", count), []byte("z"))
	}
	if count != 50 {
		t.Fatalf("iterated %d records, want 50", count)
	}

	rit, err := e.RangeIterate("b10", "b12")
	if err != nil {
		t.Fatal(err)
	}
	r1, _ := rit.Next()
	if r1.Key != "b10" {
		t.Fatalf("range iterate first = %q", r1.Key)
	}
	rit.Stop()
	if _, err := rit.Next(); !types.HasCode(err, types.ErrIteratorDone) {
		t.Fatalf("next after stop: %v", err)
	}
	e.Close()
}

func TestBatchWriteAndDeleteRange(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)
	e.Put("keep", []byte("1"))
	e.Put("gone", []byte("2"))

	batch := []types.Record{
		{Key: "b1", Value: []byte("one")},
		{Key: "b2", Value: []byte("two")},
		{Key: "gone", Tombstone: true},
	}
	for i := 0; i < 30; i++ { // larger than a memtable: rotations mid-batch
		batch = append(batch, types.Record{Key: fmt.Sprintf("r%02d", i), Value: []byte("r")})
	}
	if err := e.BatchWrite(batch); err != nil {
		t.Fatal(err)
	}
	if err := e.BatchWrite([]types.Record{{Key: "ok", Value: []byte("x")}, {Key: ""}}); !types.HasCode(err, types.ErrInvalidArg) {
		t.Fatalf("invalid batch accepted: %v", err)
	}
	if _, err := e.Get("ok"); !types.HasCode(err, types.ErrKeyNotFound) {
		t.Fatal("rejected batch was partially applied")
	}

	e = openEngine(t, cfg) // crash + replay
	m := model{"keep": []byte("1"), "b1": []byte("one"), "b2": []byte("two")}
	u := []string{"keep", "gone", "b1", "b2", "ok"}
	for i := 0; i < 30; i++ {
		k := fmt.Sprintf("r%02d", i)
		m[k] = []byte("r")
		u = append(u, k)
	}
	verify(t, e, m, u)

	if err := e.DeleteRange("r05", "r24"); err != nil {
		t.Fatal(err)
	}
	for i := 5; i <= 24; i++ {
		delete(m, fmt.Sprintf("r%02d", i))
	}
	verify(t, e, m, u)
	e = openEngine(t, cfg)
	verify(t, e, m, u)
	e.Close()
}

func TestReservedKeys(t *testing.T) {
	e := openEngine(t, testConfig(t.TempDir()))
	defer e.Close()
	for _, k := range []string{"__sys::x", "prob:x", "probmeta:x"} {
		if err := e.Put(k, []byte("v")); !types.HasCode(err, types.ErrReservedKey) {
			t.Fatalf("put %q: %v", k, err)
		}
		if err := e.Delete(k); !types.HasCode(err, types.ErrReservedKey) {
			t.Fatalf("delete %q: %v", k, err)
		}
	}
	if err := e.Put("", []byte("v")); !types.HasCode(err, types.ErrInvalidArg) {
		t.Fatalf("empty key: %v", err)
	}
}

func TestProbabilisticStructures(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(e.CreateProbabilisticStructure("bf", map[string]int{"type": ProbBloom, "expected": 1000, "false_positive": 10000}))
	must(e.CreateProbabilisticStructure("cms", map[string]int{"type": ProbCMS, "epsilon": 1000, "delta": 10000}))
	must(e.CreateProbabilisticStructure("hll", map[string]int{"type": ProbHLL, "p": 12}))
	for i := 0; i < 300; i++ {
		must(e.AddToProbabilisticStructure("bf", []byte(fmt.Sprintf("item%d", i))))
		must(e.AddToProbabilisticStructure("hll", []byte(fmt.Sprintf("u%d", i%200))))
		if i%3 == 0 {
			must(e.AddToProbabilisticStructure("cms", []byte("hot")))
		}
		must(e.AddToProbabilisticStructure("cms", []byte(fmt.Sprintf("cold%d", i))))
	}

	check := func(stage string) {
		t.Helper()
		for i := 0; i < 300; i++ {
			got, err := e.QueryProbabilisticStructure("bf", []byte(fmt.Sprintf("item%d", i)))
			if err != nil || got != 1 {
				t.Fatalf("%s: bloom false negative for item%d (%d, %v)", stage, i, got, err)
			}
		}
		fp := 0
		for i := 0; i < 1000; i++ {
			got, _ := e.QueryProbabilisticStructure("bf", []byte(fmt.Sprintf("absent%d", i)))
			fp += int(got)
		}
		if fp > 50 {
			t.Fatalf("%s: bloom false positive rate too high: %d/1000", stage, fp)
		}
		hot, err := e.QueryProbabilisticStructure("cms", []byte("hot"))
		if err != nil || hot < 100 || hot > 110 {
			t.Fatalf("%s: cms hot = %d (%v), want ~100", stage, hot, err)
		}
		card, err := e.QueryProbabilisticStructure("hll", nil)
		if err != nil || card < 180 || card > 220 {
			t.Fatalf("%s: hll cardinality = %d (%v), want ~200", stage, card, err)
		}
	}
	check("memory")
	must(e.Flush())
	must(e.CompactNow())
	check("after flush+compaction")
	e.Close()
	e = openEngine(t, cfg)
	check("after restart")

	must(e.CreateProbabilisticStructure("doc1", map[string]int{"type": ProbSimHash}))
	must(e.CreateProbabilisticStructure("doc2", map[string]int{"type": ProbSimHash}))
	must(e.CreateProbabilisticStructure("doc3", map[string]int{"type": ProbSimHash}))
	words := strings.Fields("the quick brown fox jumps over the lazy dog near the river bank today")
	for _, w := range words {
		must(e.AddToProbabilisticStructure("doc1", []byte(w)))
		must(e.AddToProbabilisticStructure("doc2", []byte(w)))
	}
	must(e.AddToProbabilisticStructure("doc2", []byte("again")))
	for _, w := range strings.Fields("completely unrelated text about databases storage engines and trees") {
		must(e.AddToProbabilisticStructure("doc3", []byte(w)))
	}
	near, err := e.SimHashDistance("doc1", "doc2")
	must(err)
	far, err := e.SimHashDistance("doc1", "doc3")
	must(err)
	if near >= far {
		t.Fatalf("simhash: similar docs distance %d >= different docs distance %d", near, far)
	}

	must(e.DeleteProbabilisticStructure("bf"))
	if _, err := e.QueryProbabilisticStructure("bf", []byte("item1")); !types.HasCode(err, types.ErrKeyNotFound) {
		t.Fatalf("deleted structure still queryable: %v", err)
	}
	if err := e.CreateProbabilisticStructure("bad", map[string]int{"type": ProbCMS, "epsilon": 1000, "delta": 2_000_000}); err == nil {
		t.Fatal("invalid CMS parameters accepted")
	}
	e.Close()
}

func TestRateLimiterIsPersisted(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.RateLimit = config.RateLimitConfig{Enabled: true, Tokens: 3, RefillIntervalMs: 3_600_000}
	e := openEngine(t, cfg)
	for i := 0; i < 3; i++ {
		if err := e.Put(fmt.Sprintf("k%d", i), []byte("v")); err != nil {
			t.Fatalf("op %d: %v", i, err)
		}
	}
	if err := e.Put("k3", []byte("v")); !types.HasCode(err, types.ErrRateLimited) {
		t.Fatalf("expected RATE_LIMITED, got %v", err)
	}
	if _, err := e.Get("k0"); !types.HasCode(err, types.ErrRateLimited) {
		t.Fatalf("expected RATE_LIMITED for get, got %v", err)
	}
	e.Close()
	e = openEngine(t, cfg)
	if err := e.Put("k4", []byte("v")); !types.HasCode(err, types.ErrRateLimited) {
		t.Fatalf("restart refilled the bucket: %v", err)
	}
	e.Close()

	cfg.RateLimit.RefillIntervalMs = 50
	e = openEngine(t, cfg)
	time.Sleep(80 * time.Millisecond)
	if err := e.Put("k5", []byte("v")); err != nil {
		t.Fatalf("after refill: %v", err)
	}
	e.Close()
}

func TestBackupsAndRestore(t *testing.T) {
	cfg := testConfig(t.TempDir())
	e := openEngine(t, cfg)
	u := universe(80)
	m := model{}
	rng := rand.New(rand.NewSource(3))
	snapshotModel := func() model {
		c := model{}
		for k, v := range m {
			c[k] = v
		}
		return c
	}

	randomWorkload(t, e, m, rng, 300, u)
	cp, err := e.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	mCheckpoint := snapshotModel()

	base, err := e.IncrementalBackup()
	if err != nil {
		t.Fatal(err)
	}
	mBase := snapshotModel()

	randomWorkload(t, e, m, rng, 300, u)
	e.CompactNow()
	full, err := e.FullBackup()
	if err != nil {
		t.Fatal(err)
	}
	mFull := snapshotModel()
	inc, err := e.IncrementalBackup()
	if err != nil {
		t.Fatal(err)
	}
	mInc := snapshotModel()

	randomWorkload(t, e, m, rng, 300, u)

	for _, tc := range []struct {
		name string
		want model
	}{{cp, mCheckpoint}, {inc, mInc}, {base, mBase}, {full, mFull}} {
		if err := e.Restore(tc.name); err != nil {
			t.Fatalf("restore %s: %v", tc.name, err)
		}
		verify(t, e, tc.want, u)
		// The restored engine keeps working and survives a restart.
		e.Put("after-restore", []byte("x"))
		e.Close()
		e = openEngine(t, cfg)
		w := model{"after-restore": []byte("x")}
		for k, v := range tc.want {
			w[k] = v
		}
		verify(t, e, w, append(u, "after-restore"))
		e.Delete("after-restore")
	}
	if err := e.Restore("does-not-exist"); !types.HasCode(err, types.ErrKeyNotFound) {
		t.Fatalf("restore missing backup: %v", err)
	}
	list, err := e.ListBackups()
	if err != nil || len(list.Checkpoints) != 1 || len(list.Full) != 1 || len(list.Incremental) != 2 {
		t.Fatalf("list backups: %+v %v", list, err)
	}
	e.Close()
}

func TestSnapshots(t *testing.T) {
	e := openEngine(t, testConfig(t.TempDir()))
	defer e.Close()
	e.Put("a", []byte("1"))
	id, err := e.CreateSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	e.Put("a", []byte("2"))
	e.Put("b", []byte("3"))
	if v, err := e.SnapshotGet(id, "a"); err != nil || string(v) != "1" {
		t.Fatalf("snapshot a = %q %v", v, err)
	}
	if _, err := e.SnapshotGet(id, "b"); !types.HasCode(err, types.ErrKeyNotFound) {
		t.Fatalf("snapshot b: %v", err)
	}
}

func TestMerkleDetectsCorruption(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.SSTable.SingleFile = false
	e := openEngine(t, cfg)
	for i := 0; i < 20; i++ {
		e.Put(fmt.Sprintf("k%02d", i), []byte("value"))
	}
	e.Flush()
	res, _ := e.ValidateSSTables()
	if len(res) == 0 {
		t.Fatal("no sstables")
	}
	for _, r := range res {
		if !r.OK {
			t.Fatalf("fresh table invalid: %+v", r)
		}
	}
	dataFile := res[0].Path + ".data"
	raw, err := os.ReadFile(dataFile)
	if err != nil {
		t.Fatal(err)
	}
	raw[5] ^= 0xFF
	if err := os.WriteFile(dataFile, raw, 0644); err != nil {
		t.Fatal(err)
	}
	res, _ = e.ValidateSSTables()
	if res[0].OK || res[0].BadBlock != 0 {
		t.Fatalf("corruption not detected: %+v", res[0])
	}
	e.Close()
}

func TestStaleCacheAfterOverwriteAndDelete(t *testing.T) {
	e := openEngine(t, testConfig(t.TempDir()))
	defer e.Close()
	e.Put("k", []byte("1"))
	e.Get("k")
	e.Put("k", []byte("2"))
	if v, _ := e.Get("k"); string(v) != "2" {
		t.Fatalf("stale cache: %q", v)
	}
	e.Delete("k")
	if _, err := e.Get("k"); !types.HasCode(err, types.ErrKeyNotFound) {
		t.Fatalf("deleted key served from cache: %v", err)
	}
	e.PutWithTTL("t", []byte("x"), int64(50*time.Millisecond))
	e.Get("t")
	time.Sleep(80 * time.Millisecond)
	if _, err := e.Get("t"); !types.HasCode(err, types.ErrKeyExpired) {
		t.Fatalf("expired key served from cache: %v", err)
	}
}

// TestRepositoryConfigShape mirrors config.json in the repository: tiny WAL
// segments (2 blocks), 2-entry memtables, a single memtable and a 2-entry cache.
func TestRepositoryConfigShape(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.WAL.SegmentMaxRecords = 2
	cfg.Memtable = config.MemtableConfig{Implementation: "skiplist", MaxEntries: 2, MaxSizeKB: 10240, TableCount: 1}
	cfg.Cache.MaxEntries = 2
	cfg.LSM.Compaction.SizeTiered.MaxTablesPerLevel = 4
	cfg.LSM.MaxLevels = 5

	u := universe(60)
	m := model{}
	rng := rand.New(rand.NewSource(11))
	e := openEngine(t, cfg)
	randomWorkload(t, e, m, rng, 200, u)
	big := bytes.Repeat([]byte("B"), 50000) // larger than a whole WAL segment
	if err := e.Put("big", big); err != nil {
		t.Fatal(err)
	}
	m["big"] = big
	u = append(u, "big")
	if err := e.CreateProbabilisticStructure("cms", map[string]int{"type": ProbCMS, "epsilon": 1000, "delta": 10000}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := e.AddToProbabilisticStructure("cms", []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	verifyNoProb := func() {
		t.Helper()
		for _, k := range u {
			got, err := e.Get(k)
			want, ok := m[k]
			if ok != (err == nil) || (ok && !bytes.Equal(got, want)) {
				t.Fatalf("key %q: got %q err=%v, want present=%v", k, got, err, ok)
			}
		}
		if n, err := e.QueryProbabilisticStructure("cms", []byte("x")); err != nil || n != 5 {
			t.Fatalf("cms = %d %v", n, err)
		}
	}
	verifyNoProb()
	e = openEngine(t, cfg) // crash
	verifyNoProb()
	e.Close()
	e = openEngine(t, cfg)
	verifyNoProb()
	e.Close()
}
