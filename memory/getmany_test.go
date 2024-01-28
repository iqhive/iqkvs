package memory

import (
	"context"
	"math/rand"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/engine"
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

	count := n
	for i := 0; i < count; i++ {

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

		count2 := n
		for i := 0;
		// Every third key is absent, so a batch of any length mixes hits
		// and misses across a window edge rather than being uniform.
		i < count2; i++ {

			if i%3 == 2 {
				keys[i] = "absent-" + strconv.Itoa(i)
			} else {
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

	for remaining := 2 * batchWindow; remaining > 0; remaining-- {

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
// the batch path used to omit entirely.
func TestGetManyAccountsForEveryKeyItRead(t *testing.T) {
	s := newCOWStore(t, Config{Stats: StatsExact})
	present := fill(t, s, batchWindow)
	ctx := context.Background()

	keys := append(append([]string{}, present...), "absent-a", "absent-b")
	if _, err := s.GetMany(ctx, keys, nil); err != nil {
		t.Fatal(err)
	}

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
		t.Errorf("Batches = %d, BatchKeys = %d", st.Batches, st.BatchKeys)
	}
}

// TestGetManyCountsNothingWhenStatisticsAreOff protects the promise that a
// store with statistics off does not write to shared memory on the read path.
//
// The read counters are the only thing on this path that several cores would
// write to the same line, and a batch that updated them unconditionally would
// undo for thirty-two keys at a time what the single-key path is careful to
// avoid for one.
func TestGetManyCountsNothingWhenStatisticsAreOff(t *testing.T) {
	s := newCOWStore(t, Config{Stats: StatsOff})
	keys := fill(t, s, 4)
	if _, err := s.GetMany(context.Background(), keys, nil); err != nil {
		t.Fatal(err)
	}
	if st := s.Stats(); st.Gets != 0 || st.Hits != 0 || st.Misses != 0 {
		t.Errorf("read counters moved with statistics off: %d/%d/%d", st.Gets, st.Hits, st.Misses)
	}
}

// TestGetManyAllocatesNothingBeyondTheValuesItCopies protects the reason the
// three phases work a fixed window at a time.
//
// The window exists so the scratch arrays are a stack frame rather than a heap
// allocation per call. That is invisible in the results and easy to lose: a
// later change that sizes the scratch to the batch, or that lets it reach an
// interface call, makes every batch allocate and nothing else would notice.
// Absent keys are used so that the only allocation left to observe would be the
// one this test is about.
func TestGetManyAllocatesNothingBeyondTheValuesItCopies(t *testing.T) {
	s := newCOWStore(t, Config{})
	fill(t, s, 8)
	ctx := context.Background()

	keys := make([]string, 4*batchWindow)
	for i := range keys {
		keys[i] = "absent-" + strconv.Itoa(i)
	}
	dst := make([]iqkvs.GetResult, 0, len(keys))

	got := testing.AllocsPerRun(100, func() {
		var err error
		dst, err = s.GetMany(ctx, keys, dst[:0])
		if err != nil {
			t.Fatal(err)
		}
	})
	if got != 0 {
		t.Errorf("%v allocations per batch, want 0", got)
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
// splits. If it matches the three-phase number, phase one is dead weight and
// what the batch is really buying is keeping the allocator out from between the
// probes.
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

func benchmarkGetMany(b *testing.B, entries, shards, batch int) {
	s := newCOWStore(b, Config{Shards: shards, ExpectedEntries: entries})
	keys := fill(b, s, entries)

	// A fresh random order per benchmark, so the probes are scattered over the
	// whole store rather than walking it in the order it was built, which would
	// hand the prefetcher exactly the pattern this feature claims not to need.
	rng := rand.New(rand.NewSource(int64(1)))
	probe := make([]string, batch)
	for i := range probe {
		probe[i] = keys[rng.Intn(entries)]
	}

	dst := make([]iqkvs.GetResult, 0, batch)

	b.Run("Phased", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			dst, _ = s.getManyPhased(probe, 0, dst[:0])
		}
	})
	b.Run("Fused", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration2 := 0; iteration2 < b.N; iteration2++ {
			dst = s.getManyFused(probe, 0, dst[:0])
		}
	})
	b.Run("Loop", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration3 := 0; iteration3 < b.N; iteration3++ {
			dst = s.getManyLoop(probe, 0, dst[:0])
		}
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

// probePhased and probeLoop stop at the lookup, so that the phases can be
// measured with the value copy taken out.
//
// This is the pair that shows where criterion 13's gain does not come
// from. With nothing built between the probes, the phased form is consistently
// slower than the loop at both sizes, by roughly a hundred nanoseconds per
// window of thirty-two: the split of hashing from probing buys no overlap and
// costs a round trip through the scratch arrays. The gain the full benchmark
// reports therefore belongs entirely to the third phase, which keeps the
// allocator out from between the probes.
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

	rng := rand.New(rand.NewSource(int64(3)))
	probe := make([]string, batch)
	for i := range probe {
		probe[i] = keys[rng.Intn(entries)]
	}

	var sink int
	b.Run("Phased", func(b *testing.B) {
		b.ResetTimer()
		for iteration4 := 0; iteration4 < b.N; iteration4++ {
			sink += s.probePhased(probe, 0)
		}
	})
	b.Run("Loop", func(b *testing.B) {
		b.ResetTimer()
		for iteration5 := 0; iteration5 < b.N; iteration5++ {
			sink += s.probeLoop(probe, 0)
		}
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
