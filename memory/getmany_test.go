package memory

import (
	"context"
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
)

// fixedClock is a clock the test moves by hand, so that an expiry test is
// immediate and exact rather than slow and occasionally flaky.
type fixedClock struct{ nanos atomic.Int64 }

func (c *fixedClock) Now() time.Time { return time.Unix(0, c.nanos.Load()) }

// batchTable is a table that answers a whole window at once.
//
// No shipping table implements the optional batched read yet, so without this
// the engine path in getmany.go would be code no test ever runs. It delegates
// to the single-key Get, which makes it useless as an optimisation and exactly
// right as an oracle: whatever the engine path produces must equal what the
// fallback produces from the same table.
type batchTable struct {
	engine.Engine
	calls atomic.Int64
}

func (t *batchTable) GetMany(hs []uint64, keys []string, now int64, dst []engine.Record, found []bool) {
	t.calls.Add(1)
	for i, k := range keys {
		dst[i], found[i] = t.Get(hs[i], k, now)
	}
}

// batchPath names one of the two ways a batch is served, and how to build a
// store that serves it that way.
//
// The batched read has two implementations, one for a table that answers a
// whole window at once and one for a table that does not, and a defect living
// in one batch path and not the other is the defect this package keeps finding.
// Properties of the batch are therefore checked against both rather than
// against whichever one the default engine happens to take.
type batchPath struct {
	name string
	// build returns the store and, on the engine path, the table whose call
	// counter proves the path was actually taken. The fallback returns nil for
	// the table, because there is nothing to prove: it is what runs by default.
	build func(tb testing.TB, cfg Config) (*store, *batchTable)
	// fixedAllocs is what one call on this path may allocate beyond the one
	// copy each hit is entitled to, whatever the batch holds. It is none for
	// the fallback, whose scratch is a stack frame, and the three scratch
	// slices for the engine path, which cannot stay on the stack because they
	// cross an interface call. It is a property of the path rather than of any
	// one batch, which is what lets a test compare batches of different lengths
	// and different hit rates against it.
	fixedAllocs int
}

// batchPaths returns both ways a batch is served.
//
// It is a function rather than a variable because this package keeps no
// package-level tables.
func batchPaths() []batchPath {
	return []batchPath{
		{"fallback", func(tb testing.TB, cfg Config) (*store, *batchTable) { return newCOWStore(tb, cfg), nil }, 0},
		{"engine", newBatchStore, 3},
	}
}

// requireTaken fails when the engine batch path was configured and not reached,
// so that a test on that path cannot pass by never running it.
func requireTaken(tb testing.TB, table *batchTable) {
	tb.Helper()
	if table != nil && table.calls.Load() == 0 {
		tb.Fatal("the engine batch path was never taken, so this proved nothing")
	}
}

// newBatchStore builds a store over a table that answers a whole window at
// once, which is the only way the engine batch path runs: nothing shipping
// implements it.
func newBatchStore(tb testing.TB, cfg Config) (*store, *batchTable) {
	tb.Helper()
	prepared := cfg.defaults()
	table := &batchTable{Engine: cow.New(cow.Config{
		Shards:          prepared.Shards,
		Hasher:          prepared.Hasher,
		ExpectedEntries: prepared.ExpectedEntries,
	})}
	s := newStore(table, cfg)
	tb.Cleanup(func() { _ = s.Close() })
	return s, table
}

func newCOWStore(tb testing.TB, cfg Config) *store {
	tb.Helper()
	prepared := cfg.defaults()
	s := newStore(cow.New(cow.Config{
		Shards:          prepared.Shards,
		Hasher:          prepared.Hasher,
		ExpectedEntries: prepared.ExpectedEntries,
	}), cfg)
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

func fill(tb testing.TB, s *store, n int) []string {
	tb.Helper()
	ctx := context.Background()
	keys := make([]string, n)
	for i := range n {
		keys[i] = "key-" + strconv.Itoa(i)
		if err := s.Set(ctx, keys[i], []byte(strconv.Itoa(i))); err != nil {
			tb.Fatal(err)
		}
	}
	return keys
}

// TestGetManyAlignsWithItsInputAtEveryWindowBoundary protects the arithmetic of
// the windowed loop.
//
// The three-phase read works a fixed window at a time, so a batch whose length
// is not a multiple of the window has a short final pass, and a batch shorter
// than one window has only a short pass. Every off-by-one this design can have
// lives at one of those boundaries, and a test that reads a single key would
// find none of them. That matters because a caller matches results to inputs by
// position: a batch that drops or shifts one result is silently wrong rather
// than loudly broken.
func TestGetManyAlignsWithItsInputAtEveryWindowBoundary(t *testing.T) {
	s := newCOWStore(t, Config{})
	present := fill(t, s, 4*batchWindow)
	ctx := context.Background()

	for _, n := range []int{0, 1, 2, batchWindow - 1, batchWindow, batchWindow + 1, 2 * batchWindow, 2*batchWindow + 1, 3*batchWindow - 1, 4 * batchWindow} {
		keys := make([]string, n)
		for i := range n {
			// Every third key is absent, so a batch of any length mixes hits
			// and misses across a window edge rather than being uniform.
			switch i % 3 {
			case 2:
				keys[i] = "absent-" + strconv.Itoa(i)
			default:
				keys[i] = present[i]
			}
		}

		got, err := s.GetMany(ctx, keys, nil)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if len(got) != n {
			t.Fatalf("n=%d: got %d results", n, len(got))
		}
		for i, r := range got {
			if r.Key != keys[i] {
				t.Fatalf("n=%d: result %d is for %q, want %q", n, i, r.Key, keys[i])
			}
			want := i%3 != 2
			if r.Found != want {
				t.Fatalf("n=%d: result %d found=%v, want %v", n, i, r.Found, want)
			}
			if want && string(r.Value) != strconv.Itoa(i) {
				t.Fatalf("n=%d: result %d value %q", n, i, r.Value)
			}
		}
	}
}

// TestGetManyKeepsDuplicatesAndOrderAcrossWindows protects the contract that a
// result can be matched to its input by position.
//
// The same key repeated must produce that many results, and a repeat that
// straddles a window boundary must not be collapsed into one. A batch path that
// deduplicated for speed would be faster and would break every caller that
// zips its keys against its results.
func TestGetManyKeepsDuplicatesAndOrderAcrossWindows(t *testing.T) {
	s := newCOWStore(t, Config{})
	fill(t, s, 4)

	keys := make([]string, 0, 2*batchWindow)
	for range 2 * batchWindow {
		keys = append(keys, "key-1")
	}
	keys[batchWindow] = "key-2"

	got, err := s.GetMany(context.Background(), keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(keys) {
		t.Fatalf("got %d results for %d keys", len(got), len(keys))
	}
	for i, r := range got {
		if r.Key != keys[i] || !r.Found {
			t.Fatalf("result %d: %+v", i, r)
		}
		want := "1"
		if i == batchWindow {
			want = "2"
		}
		if string(r.Value) != want {
			t.Fatalf("result %d value %q, want %q", i, r.Value, want)
		}
	}
}

// TestGetManyReportsAnExpiredEntryAbsentBeforeAnySweep protects the rule that
// what an operation can see and what is physically there are different
// questions.
//
// An entry whose expiry has passed and which no sweep has reached is still
// occupying a bucket. The batch must report it absent from the instant it
// expires, exactly as a single Get does, rather than at whatever later moment
// the sweeper happens to reach that shard. A batch that answered from the
// bucket instead of from the clock would hand back a value the caller was
// promised had gone.
func TestGetManyReportsAnExpiredEntryAbsentBeforeAnySweep(t *testing.T) {
	clk := &fixedClock{}
	clk.nanos.Store(time.Now().UnixNano())
	s := newCOWStore(t, Config{
		Clock: clk,
		// Precise, so the batch sees the clock the test moves rather than a
		// coarse value refreshed by a ticker, and no sweeper interval is short
		// enough to reclaim anything during the test.
		Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
	})
	ctx := context.Background()

	keys := make([]string, batchWindow+1)
	for i := range keys {
		keys[i] = "k-" + strconv.Itoa(i)
		if err := s.SetTTL(ctx, keys[i], []byte("v"), time.Minute); err != nil {
			t.Fatal(err)
		}
	}

	clk.nanos.Add(int64(2 * time.Minute))

	got, err := s.GetMany(ctx, keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range got {
		if r.Found {
			t.Fatalf("result %d reported an expired entry as present", i)
		}
	}
	// The entries are still physically there, which is the point: the batch
	// filtered them rather than the table having lost them.
	if n := s.table.Len(); n != int64(len(keys)) {
		t.Fatalf("table holds %d entries, want %d still unreclaimed", n, len(keys))
	}
}

// TestGetManyAccountsForEveryKeyItRead protects the read counters against a
// batch that counts itself as one read.
//
// Statistics feed the read-to-write ratio a caller uses to choose an engine, so
// a batch of thirty-two reads that recorded one get would understate a
// read-dominated workload by a factor of thirty-two and point the caller at the
// wrong engine. Hits and misses are checked as well because they were the half
// the batch path used to omit entirely, and the batch counters because they are
// now behind the same gate as the rest and a gate that counted nothing would
// otherwise satisfy the test that says a read with statistics off counts
// nothing.
func TestGetManyAccountsForEveryKeyItRead(t *testing.T) {
	for _, path := range batchPaths() {
		t.Run(path.name, func(t *testing.T) {
			s, table := path.build(t, Config{Stats: StatsExact})
			present := fill(t, s, batchWindow)
			ctx := context.Background()

			keys := append(append([]string{}, present...), "absent-a", "absent-b")
			if _, err := s.GetMany(ctx, keys, nil); err != nil {
				t.Fatal(err)
			}
			requireTaken(t, table)

			st := s.Stats()
			if st.Gets != uint64(len(keys)) {
				t.Errorf("Gets = %d, want %d", st.Gets, len(keys))
			}
			if st.Hits != uint64(len(present)) {
				t.Errorf("Hits = %d, want %d", st.Hits, len(present))
			}
			if st.Misses != 2 {
				t.Errorf("Misses = %d, want 2", st.Misses)
			}
			if st.Batches != 1 || st.BatchKeys != uint64(len(keys)) {
				t.Errorf("Batches = %d, BatchKeys = %d, want 1 and %d", st.Batches, st.BatchKeys, len(keys))
			}
		})
	}
}

// TestGetManyWithStatisticsOffMovesNoCounterAtAll protects the promise that a
// store with statistics off does not write to shared memory on the read path.
//
// The counters are the only thing on this path that several cores would write
// to one line, so a batch that updates any of them unconditionally undoes for
// thirty-two keys at a time what the single-key path is careful to avoid for
// one. The batch was incrementing Batches and BatchKeys on every read, and the
// version of this test that let that through named the three counters the
// implementation happened to gate: it asserted what the code did rather than
// what the store promises. Comparing the whole [iqkvs.Stats] value instead
// covers a counter added to this path later on the day it is added, rather than
// on the day somebody remembers to name it here.
func TestGetManyWithStatisticsOffMovesNoCounterAtAll(t *testing.T) {
	for _, path := range batchPaths() {
		t.Run(path.name, func(t *testing.T) {
			s, table := path.build(t, Config{Stats: StatsOff})
			probe := probeCounters(t, s)
			keys := append(fill(t, s, batchWindow), "absent")

			// Two readings with nothing in between. If any figure in Stats moved
			// on its own the comparison below could not attribute a change to
			// the read, and this says so rather than blaming the batch.
			if first, second := s.Stats(), s.Stats(); first != second {
				t.Fatalf("Stats does not hold still at rest, so a change cannot be attributed to the read:\nfirst  %+v\nsecond %+v", first, second)
			}

			before := s.Stats()
			if _, err := s.GetMany(context.Background(), keys, nil); err != nil {
				t.Fatal(err)
			}
			requireTaken(t, table)

			if after := s.Stats(); after != before {
				t.Errorf("a read with statistics off moved a counter:\nbefore %+v\nafter  %+v", before, after)
			}
			if got := probe.Counted(); got != (memstats.Counted{}) {
				t.Errorf("a read with statistics off reached the counters, which is the write to shared "+
					"memory the gate exists to prevent: %+v", got)
			}
		})
	}
}

// probeCounters puts counters this package's tests can read in place of the
// ones a store built, and leaves the gate as the configuration set it.
//
// A store with statistics off holds counters that count nothing and have no
// word to read, so a read that reached them would be invisible: it would write
// nothing, and it would have paid an indirect call for the nothing. The probe
// counts every call exactly and reports the raw words it wrote, so a read that
// reaches the counters when the gate should have kept it out moves a word a
// test can see, exactly as it moved the plain atomics the store used to keep.
//
// The probe reports through Stats as well, so a store with one in it says read
// accounting is on whatever its configuration said; that is the probe's doing,
// and it is the counters and not the report that a test using this examines.
func probeCounters(tb testing.TB, s *store) *memstats.Exact {
	tb.Helper()
	if s.countsReads {
		tb.Fatal("the store says it counts reads, so a probe in place of its counters would be counted into")
	}
	probe := memstats.NewExact(memstats.Config{Stripes: 1})
	s.counters = probe
	return probe
}

// TestWriteBatchesAreCountedWithStatisticsOff protects the other half of what
// the batch counters mean, so that gating the read side does not quietly turn
// them off for writes as well.
//
// A write is already writing to shared memory, so counting it costs nothing
// worth measuring, and a caller who reads Batches on a store with statistics
// off is entitled to the write batches. Without this the read-side gate could
// be widened to cover everything and nothing would notice.
func TestWriteBatchesAreCountedWithStatisticsOff(t *testing.T) {
	s := newCOWStore(t, Config{Stats: StatsOff})
	ctx := context.Background()

	items := []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}}
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteMany(ctx, []string{"a"}); err != nil {
		t.Fatal(err)
	}

	st := s.Stats()
	if st.Batches != 2 || st.BatchKeys != 3 {
		t.Errorf("Batches = %d, BatchKeys = %d after two write batches over three keys, want 2 and 3", st.Batches, st.BatchKeys)
	}
	if _, err := s.GetMany(ctx, []string{"b"}, nil); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Batches != 2 || st.BatchKeys != 3 {
		t.Errorf("a read with statistics off was counted as a batch: Batches = %d, BatchKeys = %d", st.Batches, st.BatchKeys)
	}
}

// TestGetManyAllocatesOneCopyPerHitNothingForAMissAndNothingPerWindow protects
// the reason the three phases work a fixed window at a time, and the older
// promise that a key which is not there is answered without allocating.
//
// The window exists so the fallback's scratch is a stack frame rather than a
// heap allocation, and so the engine path's scratch, which has to escape into
// the interface call, is made once for the call rather than once for each
// window. Both are invisible in the results: a later change that sizes the
// scratch to the batch, that lets the fallback's arrays reach an interface
// call, or that moves the engine path's three makes inside the loop would leave
// every answer correct and nothing else would notice.
//
// Batches of misses are measured alongside batches of hits because this test
// has already lost that half once. The test it replaced read absent keys only
// and required no allocation at all; the replacement read present keys only and
// required one allocation per hit, which left nothing saying what a miss may
// cost. A one-byte make in the miss branch of phase three passes the second and
// fails the first, and it passes on either batch path, because phase three is
// written out twice. Anyone checking that again should note that a zero-length
// make will not do as the injection: a zero-sized allocation is not counted, so
// it changes neither test's answer. Both hit rates and both paths are measured
// here so that neither half can be lost again.
//
// What is asserted is the count beyond one copy per hit, because a copy per hit
// is exactly what the batch is entitled to allocate: [iqkvs.GetResult.Value]
// belongs to the caller and may be modified. That figure is the path's
// fixedAllocs, and it has to hold for a batch of one window and a batch of
// four, and whether the keys are all present, all absent or half of each. A
// per-miss allocation breaks it on the absent shapes, a per-window scratch
// breaks it on the long ones, and a scratch that reached the heap on the
// fallback breaks it on all of them.
func TestGetManyAllocatesOneCopyPerHitNothingForAMissAndNothingPerWindow(t *testing.T) {
	ctx := context.Background()
	const (
		oneWindow   = batchWindow
		manyWindows = 4 * batchWindow
	)

	for _, path := range batchPaths() {
		t.Run(path.name, func(t *testing.T) {
			s, table := path.build(t, Config{})
			present := fill(t, s, manyWindows)

			absent := make([]string, manyWindows)
			for i := range absent {
				absent[i] = "absent-" + strconv.Itoa(i)
			}
			// Alternated rather than split into halves, so that a window with
			// only misses in it is not what the mixed shape happens to measure.
			mixed := make([]string, manyWindows)
			for i := range mixed {
				if i%2 == 0 {
					mixed[i] = present[i]
					continue
				}
				mixed[i] = absent[i]
			}

			for _, shape := range []struct {
				name string
				keys []string
				hits int
			}{
				{"one window of hits", present[:oneWindow], oneWindow},
				{"four windows of hits", present, manyWindows},
				{"one window of misses", absent[:oneWindow], 0},
				{"four windows of misses", absent, 0},
				{"four windows of every other key missing", mixed, manyWindows / 2},
			} {
				dst := make([]iqkvs.GetResult, 0, len(shape.keys))
				var err error
				allocs := testing.AllocsPerRun(50, func() {
					dst, err = s.GetMany(ctx, shape.keys, dst[:0])
				})
				if err != nil {
					t.Fatal(err)
				}
				if beyond := allocs - float64(shape.hits); beyond != float64(path.fixedAllocs) {
					t.Errorf("%s: %v allocations for %d keys of which %d hit, which is %v beyond the one copy each hit is entitled to, want %d whatever the batch holds",
						shape.name, allocs, len(shape.keys), shape.hits, beyond, path.fixedAllocs)
				}
			}
			requireTaken(t, table)
		})
	}
}

// TestGetManyEngineBatchPathAgreesWithTheFallback protects the two paths
// against drifting apart.
//
// A defect that lives only in a batch path has been found repeatedly in this
// package, and here there are two batch paths: one for a table that overlaps
// its own probes and one for a table that does not. Nothing ships implementing
// the first, so only a test can keep it honest. The oracle is the fallback
// reading the same table.
func TestGetManyEngineBatchPathAgreesWithTheFallback(t *testing.T) {
	prepared := Config{}.defaults()
	table := cow.New(cow.Config{Shards: prepared.Shards, Hasher: prepared.Hasher})
	batched := &batchTable{Engine: table}

	plain := newStore(table, Config{})
	t.Cleanup(func() { _ = plain.Close() })
	// Two front ends over one table, so the two paths read identical data.
	wrapped := newStore(batched, Config{})
	t.Cleanup(func() { wrapped.hub.close() })

	present := fill(t, plain, 3*batchWindow)
	ctx := context.Background()

	keys := make([]string, 0, len(present)+batchWindow)
	for i, k := range present {
		keys = append(keys, k)
		if i%5 == 0 {
			keys = append(keys, "absent-"+strconv.Itoa(i))
		}
	}

	want, err := plain.GetMany(ctx, keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := wrapped.GetMany(ctx, keys, nil)
	if err != nil {
		t.Fatal(err)
	}

	if batched.calls.Load() == 0 {
		t.Fatal("the engine batch path was never taken, so this test proved nothing")
	}
	if len(got) != len(want) {
		t.Fatalf("got %d results, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Key != want[i].Key || got[i].Found != want[i].Found || string(got[i].Value) != string(want[i].Value) {
			t.Fatalf("result %d: %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestGetManyRefusesAClosedStoreAndANilContext protects the batch's front-door
// checks, which the single-key path gets from the same helper.
//
// A batch that skipped them would read a table another goroutine is entitled to
// have released.
func TestGetManyRefusesAClosedStoreAndANilContext(t *testing.T) {
	s := newCOWStore(t, Config{})
	fill(t, s, 2)

	//nolint:staticcheck // passing nil is the misuse this test is about.
	if _, err := s.GetMany(nil, []string{"key-0"}, nil); err == nil {
		t.Error("a nil context was accepted")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetMany(context.Background(), []string{"key-0"}, nil); err == nil {
		t.Error("a closed store served a batch")
	}
}

// --- measurement -----------------------------------------------------------

// getManyLoop is the baseline the three-phase read has to beat: one loop that
// hashes a key, looks it up and builds its result before moving on.
//
// It is the shape the code had before criterion 13, kept here rather than
// in the package because it exists only to be measured against. Without it the
// benchmark would report how fast the batch is and never whether batching is
// what made it fast.
func (s *store) getManyLoop(keys []string, now int64, dst []iqkvs.GetResult) []iqkvs.GetResult {
	for _, k := range keys {
		r, ok := s.table.Get(s.table.Hash(k), k, now)
		res := iqkvs.GetResult{Key: k, Found: ok}
		if ok {
			res.Value = []byte(r.Val)
		}
		dst = append(dst, res)
	}
	return dst
}

// largeShards is the shard count the large store is built with.
//
// It is far above the default of sixty-four because a copy-on-write write
// clones its whole shard, so filling a million entries at the default shard
// count is quadratic and does not finish in a benchmark's lifetime. This is not
// a thumb on the scale: it is what a copy-on-write store of that size has to be
// configured as to be writable at all, and both arms of the comparison read the
// same table. The small store keeps the default, because that is what a small
// store would really be configured as, and because a directory of eight
// thousand shards is itself larger than a thousand entries.
const largeShards = 8192

// getManyFused is the two-phase variant: hashing and probing fused into one
// loop, results still built in a pass of their own.
//
// It exists to attribute the three-phase read's effect to one of its two
// splits. If taking phase one away costs nothing, phase one is dead weight and
// what the batch is really buying is keeping the allocator out from between the
// probes; if taking it away pays, phase one is worse than dead weight. Which of
// those it is is for the suites this machine cannot stand in for, and the doc
// comment on [store.getMany] says why nothing is claimed about it here and
// where it is settled instead.
func (s *store) getManyFused(keys []string, now int64, dst []iqkvs.GetResult) []iqkvs.GetResult {
	var (
		records [batchWindow]engine.Record
		found   [batchWindow]bool
	)
	for base := 0; base < len(keys); base += batchWindow {
		window := keys[base:min(base+batchWindow, len(keys))]
		for i, k := range window {
			records[i], found[i] = s.table.Get(s.table.Hash(k), k, now)
		}
		for i, k := range window {
			r := iqkvs.GetResult{Key: k, Found: found[i]}
			if found[i] {
				r.Value = []byte(records[i].Val)
			}
			dst = append(dst, r)
		}
	}
	return dst
}

// The three benchmark arms have to do the same work as one another, or a
// campaign comparing them measures which of them cut a corner rather than what
// [store.getMany]'s doc comment says they are being compared for.
//
// It is worth saying which property this is not. A sentence about a measurement
// is not something a unit test can fail on, and a test written to look as
// though it could would be a test written for a property that asserts nothing
// about it. What can be held is that [store.getManyPhased],
// [store.getManyFused] and [store.getManyLoop] return the same results for the
// same keys and allocate the same amount doing it, which is what makes a
// rotated campaign a measurement of the order of the work and of nothing else.
//
// Both halves matter and for different reasons. An arm that dropped a window
// would be quicker and wrong, and the arms walk their windows differently
// enough that one of them can lose a short tail while the others do not. An arm
// that allocated differently would be measuring the allocator rather than the
// phases, and the allocator is exactly what getMany's comment offers as the
// explanation of the gain, so a comparison between arms that allocate
// differently would confirm that explanation by construction.
//
// The keys include hits, misses, a repeat and a total length that is not a
// multiple of the window, because an agreement that held only on whole windows
// of present keys would be an agreement about nothing a caller does.
func TestTheBenchmarkArmsDoTheSameWorkAsOneAnother(t *testing.T) {
	s := newCOWStore(t, Config{})
	present := fill(t, s, 3*batchWindow+7)

	probe := make([]string, 0, len(present)+3)
	probe = append(probe, present...)
	probe = append(probe, "absent-1", present[0], "absent-2")

	want, hits := s.getManyPhased(probe, 0, make([]iqkvs.GetResult, 0, len(probe)))
	for _, arm := range []struct {
		name string
		got  []iqkvs.GetResult
	}{
		{"fused", s.getManyFused(probe, 0, make([]iqkvs.GetResult, 0, len(probe)))},
		{"loop", s.getManyLoop(probe, 0, make([]iqkvs.GetResult, 0, len(probe)))},
	} {
		if len(arm.got) != len(want) {
			t.Errorf("the %s arm returned %d results for %d keys and the phased arm returned %d; "+
				"two arms that read different numbers of keys cannot be compared",
				arm.name, len(arm.got), len(probe), len(want))
			continue
		}
		for i := range want {
			if arm.got[i].Key != want[i].Key || arm.got[i].Found != want[i].Found ||
				string(arm.got[i].Value) != string(want[i].Value) {
				t.Errorf("the %s arm's result %d is %+v and the phased arm's is %+v",
					arm.name, i, arm.got[i], want[i])
				break
			}
		}
	}

	// One copy per hit and nothing else, on every arm. The count is the same
	// number for all three rather than a per-arm figure, because the moment they
	// differ the benchmark is comparing allocation counts and calling the
	// difference memory-level parallelism.
	dst := make([]iqkvs.GetResult, 0, len(probe))
	for _, arm := range []struct {
		name string
		run  func()
	}{
		{"phased", func() { dst, _ = s.getManyPhased(probe, 0, dst[:0]) }},
		{"fused", func() { dst = s.getManyFused(probe, 0, dst[:0]) }},
		{"loop", func() { dst = s.getManyLoop(probe, 0, dst[:0]) }},
	} {
		if allocs := testing.AllocsPerRun(50, arm.run); allocs != float64(hits) {
			t.Errorf("the %s arm allocated %v times for %d keys of which %d hit, "+
				"want one copy per hit and nothing more; an arm that allocates unlike "+
				"the others is not measuring the phases",
				arm.name, allocs, len(probe), hits)
		}
	}
}

// benchmarkGetMany runs the three arms as separate sub-benchmarks so that each
// can be given a process of its own.
//
// They are sub-benchmarks and not one body with a switch because the only
// reading of them that means anything is one arm to a process with the arms
// rotated between rounds: three arms in one process in a fixed order flatter
// whichever runs first by more than the effect being measured. Build the binary
// once with "go test -c -o /tmp/memory.test ./memory", then run each arm on its
// own with "-test.bench '^BenchmarkGetManySmallStore$/^Fused$' -test.run '^$'",
// changing which arm goes first every round. Anything read out of a single "go
// test -bench ." is the arm order and not the arms.
func benchmarkGetMany(b *testing.B, entries, shards, batch int) {
	s := newCOWStore(b, Config{Shards: shards, ExpectedEntries: entries})
	keys := fill(b, s, entries)

	// A fresh random order per benchmark, so the probes are scattered over the
	// whole store rather than walking it in the order it was built, which would
	// hand the prefetcher exactly the pattern this feature claims not to need.
	rng := rand.New(rand.NewPCG(1, 2))
	probe := make([]string, batch)
	for i := range probe {
		probe[i] = keys[rng.IntN(entries)]
	}

	dst := make([]iqkvs.GetResult, 0, batch)

	b.Run("Phased", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			dst, _ = s.getManyPhased(probe, 0, dst[:0])
		}
		b.StopTimer()

	})
	b.Run("Fused", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			dst = s.getManyFused(probe, 0, dst[:0])
		}
		b.StopTimer()

	})
	b.Run("Loop", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			dst = s.getManyLoop(probe, 0, dst[:0])
		}
		b.StopTimer()

	})
}

// BenchmarkGetManySmallStore measures the batch where the design expects
// it to be worth nothing: a store that fits in cache has no misses to overlap.
func BenchmarkGetManySmallStore(b *testing.B) { benchmarkGetMany(b, 1_000, 0, batchWindow) }

// BenchmarkGetManyLargeStore measures the batch where the design expects
// it to be worth a lot: a store several times the size of one core's share of
// the last-level cache, where a probe is a trip to main memory.
func BenchmarkGetManyLargeStore(b *testing.B) {
	benchmarkGetMany(b, 1_000_000, largeShards, batchWindow)
}

// BenchmarkGetManyReadOnlyContention measures the batch where a counter on the
// read path is the only thing that can show up: every core reading the same
// small store at once.
//
// A counter costs one core a private read-modify-write and costs every core a
// serialising one, because the line has to be held exclusively by whichever of
// them writes it next, so a single-threaded benchmark cannot tell whether the
// read path writes to shared memory unasked and this one can. That is what
// makes the claim that statistics are off by default checkable rather than
// asserted. Both modes are run so that whatever the arm reports has something
// to be compared against.
//
// The batch length is swept because the two batch counters are charged once per
// call rather than once per key, so their share of a call is divided by the
// batch's length: largest at one key, smallest at a full window, and never
// nothing, because a call makes the two writes however many keys it read. Which
// end of that a caller is at is what decides whether counting on this path is
// affordable, and a benchmark fixed at a full window can only see one end of
// it. What the sweep comes to is batched lookup's to record, for the reason
// [store.getMany]'s comment gives: this machine is shared, and the arm measures
// how many cores are writing one line as much as it measures the code.
func BenchmarkGetManyReadOnlyContention(b *testing.B) {
	for _, batch := range []int{1, 4, batchWindow} {
		b.Run("keys="+strconv.Itoa(batch), func(b *testing.B) {
			for _, mode := range []StatsMode{StatsOff, StatsExact, StatsSampled} {
				b.Run(mode.String(), func(b *testing.B) {
					s := newCOWStore(b, Config{Stats: mode})
					keys := fill(b, s, 1_000)[:batch]
					ctx := context.Background()
					// The arm asserts it is in the mode it is named for, by
					// the store's own report, before anything is timed.
					if st := s.Stats(); st.ReadAccounting != (mode != StatsOff) || st.Sampled != (mode == StatsSampled) {
						b.Fatalf("the store reports accounting %t and sampled %t, so this is not the %s arm",
							st.ReadAccounting, st.Sampled, mode)
					}

					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						dst := make([]iqkvs.GetResult, 0, len(keys))
						for pb.Next() {
							var err error
							if dst, err = s.GetMany(ctx, keys, dst[:0]); err != nil {
								b.Error(err)
								return
							}
						}
					})
				})
			}
		})
	}
}

// probePhased and probeLoop stop at the lookup, so that the phases can be
// measured with the value copy taken out.
//
// This is the pair that asks what the split of hashing from probing is worth on
// its own, with nothing built between the probes to confuse the answer. A hash
// depends on nothing but the key bytes, so phase one overlaps no misses by
// itself and costs a round trip through the scratch arrays; if the three-phase
// read's gain came from that split rather than from what the third phase keeps
// out from between the probes, this pair is where it would show.
//
// Which way it comes out is not written down here, and it is not written down
// in [store.getMany]'s comment either. It used to be, in both places, as the
// phased form coming out slower at both sizes and slower by more on the small
// store, and a later campaign put the ordering the other way round on the large
// store and had the two arms swapping places from round to round. That is what
// a difference narrower than a shared machine's own noise looks like, and there
// is no wording of it that survives the next reader taking it again. What the
// pair is for is that batched lookup on a machine that can hold still can take it and
// settle it.
func (s *store) probePhased(keys []string, now int64) int {
	var (
		hashes  [batchWindow]uint64
		records [batchWindow]engine.Record
		found   [batchWindow]bool
	)
	hits := 0
	for base := 0; base < len(keys); base += batchWindow {
		window := keys[base:min(base+batchWindow, len(keys))]
		for i, k := range window {
			hashes[i] = s.table.Hash(k)
		}
		for i, k := range window {
			records[i], found[i] = s.table.Get(hashes[i], k, now)
		}
		for i := range window {
			if found[i] {
				hits += len(records[i].Val)
			}
		}
	}
	return hits
}

func (s *store) probeLoop(keys []string, now int64) int {
	hits := 0
	for _, k := range keys {
		if r, ok := s.table.Get(s.table.Hash(k), k, now); ok {
			hits += len(r.Val)
		}
	}
	return hits
}

func benchmarkGetManyProbes(b *testing.B, entries, shards, batch int) {
	s := newCOWStore(b, Config{Shards: shards, ExpectedEntries: entries})
	keys := fill(b, s, entries)

	rng := rand.New(rand.NewPCG(3, 4))
	probe := make([]string, batch)
	for i := range probe {
		probe[i] = keys[rng.IntN(entries)]
	}

	var sink int
	b.Run("Phased", func(b *testing.B) {
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			sink += s.probePhased(probe, 0)
		}
		b.StopTimer()

	})
	b.Run("Loop", func(b *testing.B) {
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			sink += s.probeLoop(probe, 0)
		}
		b.StopTimer()

	})
	if sink == 0 {
		b.Fatal("the probes were optimised away")
	}
}

// BenchmarkGetManyProbesSmallStore isolates the lookups on a store that fits in
// cache, where there are no misses to overlap and the phases can only cost.
func BenchmarkGetManyProbesSmallStore(b *testing.B) {
	benchmarkGetManyProbes(b, 1_000, 0, batchWindow)
}

// BenchmarkGetManyProbesLargeStore isolates the lookups on a store far larger
// than the last-level cache, which is the only place criterion 13's claim
// can be true.
func BenchmarkGetManyProbesLargeStore(b *testing.B) {
	benchmarkGetManyProbes(b, 1_000_000, largeShards, batchWindow)
}

// The batch's scratch is the size [store.getMany]'s comment says it is.
//
// That comment states the only numbers left in this file's documentation, and
// it is allowed to state them because they are the compiler's rather than a
// reading of a machine: the window, the size of a record and the bytes of
// scratch that follow from the two. This test is what makes that true. Without
// it, a field added to [engine.Record] or a change to the window would leave
// the comment quietly wrong, which is the shape every other figure in this file
// was taken out for.
//
// A layout test may use unsafe.Sizeof and nothing else here may, which is why
// the arithmetic is done from it rather than from a constant somebody could
// edit to agree with whatever the comment said.
func TestTheBatchScratchIsTheSizeTheCommentSays(t *testing.T) {
	const (
		wantRecord  = 32
		wantScratch = 1312
	)
	if got := unsafe.Sizeof(engine.Record{}); got != wantRecord {
		t.Errorf("an engine.Record is %d bytes and getMany's comment says %d; a record that changed "+
			"size changes what a window of them costs", got, wantRecord)
	}

	var (
		hashes  [batchWindow]uint64
		records [batchWindow]engine.Record
		found   [batchWindow]bool
	)
	scratch := unsafe.Sizeof(hashes) + unsafe.Sizeof(records) + unsafe.Sizeof(found)
	if scratch != wantScratch {
		t.Errorf("the three scratch arrays are %d bytes and getMany's comment says %d, from %d hashes, "+
			"%d records and %d flags", scratch, wantScratch, batchWindow, batchWindow, batchWindow)
	}
	if batchWindow != 32 {
		t.Errorf("the window is %d and getMany's comment counts thirty-two of everything", batchWindow)
	}
}

// TestASingleKeyReadWithStatisticsOffMovesNoCounterAtAll holds the same
// property for the read path a caller reaches one key at a time.
//
// The gate exists at three places where a read publishes a counter, and until
// now a test held it at one of them: the batch. The other two were correct by
// inspection, which is the state the batch was in before somebody looked. A
// read that writes to shared memory unasked is the one thing this library's
// read path is not allowed to do, so every entry point that can reach the
// accounting is asked here rather than the one that was found wanting.
//
// Both a hit and a miss, because they take different arms of the same gate,
// and every read-shaped entry point rather than Get alone, because a counter
// moved by ViewValue is as much a shared write as one moved by Get and nothing
// else would notice.
//
// The counters are read directly rather than through [store.Stats], and that is
// the whole reason this test works. Stats reports Gets, Hits and Misses only
// when read accounting is on, so a store that counts every read with statistics
// off shows a caller nothing at all: the first version of this test watched
// Stats, and an ungated counter passed it. What is being protected is the
// shared write, not the reported figure, so the shared word is what is
// examined. The counters a store with statistics off holds have no word to
// examine, so [probeCounters] puts ones that do in their place. The whole of
// Stats is compared as well, so that a counter added to the store itself is
// seen on the day it is added rather than on the day somebody names it here.
func TestASingleKeyReadWithStatisticsOffMovesNoCounterAtAll(t *testing.T) {
	s := newCOWStore(t, Config{Stats: StatsOff})
	ctx := context.Background()
	if err := s.SetString(ctx, "present", "v"); err != nil {
		t.Fatal(err)
	}
	probe := probeCounters(t, s)

	reads := []struct {
		name string
		read func(key string)
	}{
		{"Get", func(key string) { _, _, _ = s.Get(ctx, key) }},
		{"GetString", func(key string) { _, _, _ = s.GetString(ctx, key) }},
		{"LoadString", func(key string) { _, _ = s.LoadString(key) }},
		{"Append", func(key string) { _, _, _ = s.Append(ctx, key, nil) }},
		{"AppendValue", func(key string) { _, _ = s.AppendValue(key, nil) }},
		{"View", func(key string) { _, _ = s.View(ctx, key, func([]byte) error { return nil }) }},
		{"ViewValue", func(key string) { _, _ = s.ViewValue(key, func([]byte) error { return nil }) }},
		{"Exists", func(key string) { _, _ = s.Exists(ctx, key) }},
	}

	for _, r := range reads {
		for _, key := range []string{"present", "absent"} {
			t.Run(r.name+"/"+key, func(t *testing.T) {
				before, stats := probe.Counted(), s.Stats()
				r.read(key)
				if after := probe.Counted(); after != before {
					t.Errorf("a read with statistics off reached the counters, which is a write to "+
						"memory every reader shares:\nbefore %+v\nafter  %+v", before, after)
				}
				if after := s.Stats(); after != stats {
					t.Errorf("a read with statistics off moved a figure Stats reports:\nbefore %+v\nafter  %+v",
						stats, after)
				}
				if got := probe.Counted(); got != (memstats.Counted{}) {
					t.Errorf("the counters hold %+v with statistics off, so something has been "+
						"counting reads since this store was built", got)
				}
			})
		}
	}
}

// TestASampledReadWritesNothingUnlessTheDrawSelectsIt holds, at the store, the
// property the sampled mode exists for: a read the draw did not select touches
// no shared memory, on every read-shaped entry point and on the batch. It is
// held by what the read writes rather than by what Stats reports, as the two
// tests above hold the off mode, because a report multiplies and a word either
// moved or it did not.
//
// The plausible way to get this wrong is to draw the sample from a shared
// counter, which writes a line on every read in order to decide whether to
// write one on this read. The memstats package holds its own draw against that
// in TestAnUnsampledReadWritesNoWord; this holds that the store does no drawing
// and no counting of its own around it. So the draw is supplied and counted:
// every read must draw exactly once from the source its counters were given,
// and when that source says no, no word of the counters and no figure of Stats
// moves. When it says yes, the words move by exactly what the read did, and a
// batch moves them in full and as one, which is the other half of the mode.
func TestASampledReadWritesNothingUnlessTheDrawSelectsIt(t *testing.T) {
	for _, path := range batchPaths() {
		t.Run(path.name, func(t *testing.T) {
			s, table := path.build(t, Config{Stats: StatsSampled})
			ctx := context.Background()
			if err := s.SetString(ctx, "present", "v"); err != nil {
				t.Fatal(err)
			}
			if !s.countsReads {
				t.Fatal("a store with sampled statistics says it counts nothing")
			}

			draws := 0
			// Every low bit set: the draw says no whatever the shift.
			verdict := ^uint64(0)
			probe := memstats.NewSampled(memstats.Config{Stripes: 1, Random: func() uint64 {
				draws++
				return verdict
			}})
			s.counters = probe

			reads := []struct {
				name string
				read func(key string)
			}{
				{"Get", func(key string) { _, _, _ = s.Get(ctx, key) }},
				{"GetString", func(key string) { _, _, _ = s.GetString(ctx, key) }},
				{"LoadString", func(key string) { _, _ = s.LoadString(key) }},
				{"Append", func(key string) { _, _, _ = s.Append(ctx, key, nil) }},
				{"AppendValue", func(key string) { _, _ = s.AppendValue(key, nil) }},
				{"View", func(key string) { _, _ = s.View(ctx, key, func([]byte) error { return nil }) }},
				{"ViewValue", func(key string) { _, _ = s.ViewValue(key, func([]byte) error { return nil }) }},
				{"Exists", func(key string) { _, _ = s.Exists(ctx, key) }},
				{"GetMany", func(key string) { _, _ = s.GetMany(ctx, []string{key, key, key}, nil) }},
			}

			for _, r := range reads {
				for _, key := range []string{"present", "absent"} {
					t.Run(r.name+"/"+key, func(t *testing.T) {
						draws = 0
						before, stats := probe.Counted(), s.Stats()
						r.read(key)
						if draws != 1 {
							t.Errorf("the read drew %d words from the source its counters were given, want exactly "+
								"one: the sampling decision is being taken somewhere else", draws)
						}
						if after := probe.Counted(); after != before {
							t.Errorf("a read the draw did not select moved the counters:\nbefore %+v\nafter  %+v",
								before, after)
						}
						if after := s.Stats(); after != stats {
							t.Errorf("a read the draw did not select moved a figure Stats reports:\nbefore %+v\nafter  %+v",
								stats, after)
						}
					})
				}
			}
			requireTaken(t, table)

			// A drawn zero is selected. A hit and a miss each move one word, and
			// a batch of two hits and a miss moves the four of one stripe, by the
			// whole batch, as one operation.
			verdict = 0
			if _, err := s.Exists(ctx, "present"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Exists(ctx, "absent"); err != nil {
				t.Fatal(err)
			}
			if got, want := probe.Counted(), (memstats.Counted{Hits: 1, Misses: 1}); got != want {
				t.Errorf("a selected hit and a selected miss left the counters at %+v, want %+v", got, want)
			}
			draws = 0
			if _, err := s.GetMany(ctx, []string{"present", "absent", "present"}, nil); err != nil {
				t.Fatal(err)
			}
			if draws != 1 {
				t.Errorf("a batch of three keys drew %d times, want one: a batch is one sampling decision", draws)
			}
			if got, want := probe.Counted(), (memstats.Counted{Hits: 3, Misses: 2, Batches: 1, BatchKeys: 3}); got != want {
				t.Errorf("a selected batch of two hits and a miss left the counters at %+v, want %+v", got, want)
			}

			st := s.Stats()
			if !st.ReadAccounting || !st.Sampled {
				t.Errorf("a store with sampled statistics reports accounting %t and sampled %t",
					st.ReadAccounting, st.Sampled)
			}
			if f := probe.Factor(); st.Hits != 3*f || st.Misses != 2*f || st.Gets != 5*f {
				t.Errorf("Stats reports %d gets, %d hits and %d misses from three selected hits and two selected "+
					"misses at one in %d", st.Gets, st.Hits, st.Misses, f)
			}
		})
	}
}

// BenchmarkReadWithStatisticsOff measures a single-key read on a store that
// counts nothing, which is what every caller who has not asked for statistics
// is running. The gate that keeps the accounting off the read path is the only
// thing between the caller and the lookup, so this is the arm that would show
// the gate costing something. Exists is the entry point because it is the whole
// read path and nothing else: no value is copied out, so an allocation cannot
// hide what the gate costs.
//
// Serial and parallel, because a write to shared memory only shows when more
// than one core is reading, and that is the thing the gate exists to prevent.
// The arm asserts from the inside that the store is in the mode it is named
// for. No figure is quoted here: what the gate costs belongs to the machine it
// was measured on.
func BenchmarkReadWithStatisticsOff(b *testing.B) {
	const keys = 1 << 10
	s := newCOWStore(b, Config{Stats: StatsOff})
	names := fill(b, s, keys)
	ctx := context.Background()
	if s.Stats().ReadAccounting {
		b.Fatal("the store reports read accounting on, so this is not the arm it is named for")
	}

	b.Run("serial", func(b *testing.B) {
		b.ReportAllocs()
		i := 0
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			ok, err := s.Exists(ctx, names[i&(keys-1)])
			if err != nil || !ok {
				b.Fatal("a key the benchmark wrote is missing")
			}
			i++
		}
		b.StopTimer()

	})
	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		var missing atomic.Int64
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				if ok, err := s.Exists(ctx, names[i&(keys-1)]); err != nil || !ok {
					missing.Add(1)
				}
				i++
			}
		})
		if missing.Load() != 0 {
			b.Fatal("a key the benchmark wrote is missing")
		}
	})
}
