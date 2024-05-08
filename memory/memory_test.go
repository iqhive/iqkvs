package memory_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// clockAdapter lets a controllable test clock drive a store.
type clockAdapter struct{ c *kvtest.Clock }

func (a clockAdapter) Now() time.Time { return a.c.Now() }

func TestReadMostlyConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return memory.NewReadMostly(memory.Config{
			Clock: clockAdapter{clock},
			// An exact clock, so that an expiry set at the test's instant is
			// honoured at exactly that instant rather than at the next tick.
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	}, kvtest.WithClock(clock), kvtest.WithBoundedStore(func(tb testing.TB, maxEntries int64) iqkvs.Store {
		return memory.NewReadMostly(memory.Config{MaxEntries: maxEntries})
	}))
}

func TestBalancedConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return memory.NewBalanced(memory.Config{
			Clock:      clockAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	}, kvtest.WithClock(clock), kvtest.WithBoundedStore(func(tb testing.TB, maxEntries int64) iqkvs.Store {
		return memory.NewBalanced(memory.Config{MaxEntries: maxEntries})
	}))
}

func TestSingleShardConformance(t *testing.T) {
	// One shard maximises contention and removes the luck that many shards
	// bring to a lock-ordering mistake.
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return memory.NewBalanced(memory.Config{
			Shards:     1,
			Clock:      clockAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	}, kvtest.WithClock(clock), kvtest.WithBoundedStore(func(tb testing.TB, maxEntries int64) iqkvs.Store {
		return memory.NewBalanced(memory.Config{Shards: 1, MaxEntries: maxEntries})
	}))
}

// The portable suite, over every registered engine kind rather than over the
// constructors somebody happened to wire it to.
//
// [kvtest.Conformance] asks its bounded cases only of a store the caller can
// build with a maximum entry count, because a bound is a configuration and not
// a capability. Those cases were reached through four constructors of this one
// driver, all of them on the two default tables, so the section that holds a
// driver to its bound while a bulk load and a clear run beside writers had
// never been asked of the fifteen other tables this phase built. The registry
// is what closes that: every kind, in every role that will build one, answers
// the whole portable contract including the bound.
//
// It is a separate test from TestEveryEngineKindConforms rather than an option
// added to it, because the bounded cases fill and refill a store many times
// over and the unbounded run should stay the cheap one. What each of them
// varies is the same: the kind, and the front end.
//
// The bound is the suite's own, because these cases fill the store to it
// repeatedly and know what size they can afford; the store is held to the
// number its descriptor publishes rather than to the number it was asked for.
func TestEveryEngineKindConformsWhileBounded(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			ran := false
			for role, build := range map[string]struct {
				serves func(memory.Config) error
				plain  func(memory.Config) iqkvs.Store
				capped func(memory.Config) iqkvs.Store
			}{
				"read-mostly": {
					serves: func(c memory.Config) error { return c.Validate(memory.EngineCOW) },
					plain:  func(c memory.Config) iqkvs.Store { return memory.NewReadMostly(c) },
					capped: func(c memory.Config) iqkvs.Store { return memory.NewReadMostly(c) },
				},
				"balanced": {
					serves: func(c memory.Config) error { return c.Validate(memory.EngineStriped) },
					plain:  func(c memory.Config) iqkvs.Store { return memory.NewBalanced(c) },
					capped: func(c memory.Config) iqkvs.Store { return memory.NewBalanced(c) },
				},
			} {
				if build.serves(configFor(kind, kvtest.NewClock())) != nil {
					continue
				}
				ran = true
				t.Run(role, func(t *testing.T) {
					clock := kvtest.NewClock()
					kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
						return build.plain(configFor(kind, clock))
					}, kvtest.WithClock(clock), kvtest.WithBoundedStore(func(_ testing.TB, maxEntries int64) iqkvs.Store {
						// The bound replaces the generous one configFor gives
						// an evicting kind, so that kind is held to the bound
						// the case asked for like every other.
						cfg := configFor(kind, clock)
						cfg.MaxEntries = maxEntries
						return build.capped(cfg)
					}))
				})
			}
			if !ran {
				t.Fatal("this kind is registered but can serve neither front end, so nothing can ever select it")
			}
		})
	}
}

// The promise the whole package rests on: a store that never sets an expiry
// starts nothing in the background.
func TestNoGoroutineUntilExpiryIsUsed(t *testing.T) {
	before := runtime.NumGoroutine()

	s := memory.NewReadMostly(memory.Config{})
	ctx := testutil.CleanupContext(t)
	for i := range 100 {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Get(ctx, "k"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("a store with no expiring entries started %d goroutine(s)", after-before)
	}

	// The first expiring write is what starts it.
	if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() <= before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if runtime.NumGoroutine() <= before {
		t.Error("no reclamation goroutine was started after an expiring write")
	}

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// And Close must leave nothing running.
	deadline = time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("Close left %d goroutine(s) running", after-before)
	}
}

// The read paths that exist to be free must actually be free. An allocation
// here is a discrete event, not a measurement, so there is no tolerance.
func TestZeroAllocationReads(t *testing.T) {
	s := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	ctx := testutil.CleanupContext(t)
	if err := s.Set(ctx, "present", []byte("a value of moderate length")); err != nil {
		t.Fatal(err)
	}

	t.Run("LoadString", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { stringSink, boolSink = s.LoadString("present") })
	})

	t.Run("Miss", func(t *testing.T) {
		kvtest.AssertAllocs(t, 0, func() { stringSink, boolSink = s.LoadString("absent") })
	})

	t.Run("AppendValue", func(t *testing.T) {
		buf := make([]byte, 0, 64)
		kvtest.AssertAllocs(t, 0, func() {
			bytesSink, boolSink = s.AppendValue("present", buf[:0])
		})
	})

	t.Run("ViewValue", func(t *testing.T) {
		if !unsafeBuild {
			t.Skip("the copying build allocates in View by design; this asserts what the unsafe build buys")
		}
		kvtest.AssertAllocs(t, 0, func() {
			_, _ = s.ViewValue("present", func(b []byte) error {
				lenSink = len(b)
				return nil
			})
		})
	})
}

// With statistics off, a read must not write to memory another core reads. The
// counters are the only shared state a read could touch, so this asserts they
// stay untouched.
func TestReadsDoNotWriteWhenStatisticsAreOff(t *testing.T) {
	s := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	ctx := testutil.CleanupContext(t)
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	before := s.Stats()

	for range 10_000 {
		if _, _, err := s.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
	}

	after := s.Stats()
	if after.Gets != before.Gets || after.Hits != before.Hits {
		t.Errorf("ten thousand reads changed the counters: gets %d->%d hits %d->%d",
			before.Gets, after.Gets, before.Hits, after.Hits)
	}
	if after.ReadAccounting {
		t.Error("read accounting is reported as on when it is off")
	}
	// Zero here means unknown, not "no reads happened", and the flag is what
	// tells the difference.
	if after.HitRatio() != -1 {
		t.Errorf("HitRatio = %v with accounting off; it must report unknown", after.HitRatio())
	}
}

func TestStatisticsWhenSwitchedOn(t *testing.T) {
	s := memory.NewBalanced(memory.Config{Stats: memory.StatsExact})
	t.Cleanup(func() { _ = s.Close() })

	ctx := testutil.CleanupContext(t)
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, _, err := s.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := s.Get(ctx, "absent"); err != nil {
		t.Fatal(err)
	}

	st := s.Stats()
	if !st.ReadAccounting {
		t.Fatal("read accounting is reported as off when it is on")
	}
	if st.Gets != 11 || st.Hits != 10 || st.Misses != 1 {
		t.Errorf("gets=%d hits=%d misses=%d", st.Gets, st.Hits, st.Misses)
	}
	if got := st.HitRatio(); got < 0.9 || got > 0.92 {
		t.Errorf("HitRatio = %v", got)
	}
}

// A snapshot is a moment. Later writes must not show through it, or it cannot
// be used for a consistent enumeration.
func TestSnapshotIsAMoment(t *testing.T) {
	s := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)

	if err := s.Set(ctx, "k", []byte("original")); err != nil {
		t.Fatal(err)
	}
	view := s.Snapshot()
	defer view.Release()

	if err := s.Set(ctx, "k", []byte("changed")); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "added", []byte("v")); err != nil {
		t.Fatal(err)
	}

	value, ok := view.Get("k")
	if !ok || string(value) != "original" {
		t.Errorf("the snapshot shows %q found=%v", value, ok)
	}
	if _, ok := view.Get("added"); ok {
		t.Error("the snapshot shows a key written after it was taken")
	}
	if view.Len() != 1 {
		t.Errorf("the snapshot holds %d entries", view.Len())
	}
}

// The balanced engine cannot offer a consistent snapshot, and must not claim
// one.
func TestBalancedDoesNotClaimSnapshots(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	d := iqkvs.Inspect(s)
	if d.Capabilities.HasAny(iqkvs.CapSnapshot) {
		t.Error("the balanced engine advertises snapshots")
	}
	if !d.Scan.MayMiss {
		t.Error("the balanced engine's scans may miss a concurrent write, and must say so")
	}
}

func TestCapacityRejectsRatherThanEvicting(t *testing.T) {
	s := memory.NewBalanced(memory.Config{MaxEntries: 3})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)

	for i := range 3 {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	err := s.Set(ctx, "one-too-many", []byte("v"))
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("a write past the limit returned %v, want ErrCapacity", err)
	}

	// Nothing was discarded to make room: the store rejects rather than
	// evicting, which is why its descriptor still says it does not evict.
	for i := range 3 {
		if _, found, _ := s.Get(ctx, "k"+strconv.Itoa(i)); !found {
			t.Errorf("k%d was evicted to make room", i)
		}
	}
	// Overwriting an existing key is not a new entry, so it must still work.
	if err := s.Set(ctx, "k0", []byte("replaced")); err != nil {
		t.Errorf("overwriting an existing key at capacity returned %v", err)
	}
	if iqkvs.Inspect(s).Retention != iqkvs.NoEviction {
		t.Error("a bounded store that rejects should still declare that it does not evict")
	}
	if s.Stats().Rejected == 0 {
		t.Error("the rejection was not counted")
	}
}

func TestConfigurationMistakesArePanics(t *testing.T) {
	// A store built from a configuration that cannot work should fail at
	// construction, not at the first operation that trips over it.
	cases := map[string]memory.Config{
		"negative shards":        {Shards: -1},
		"negative entry limit":   {MaxEntries: -1},
		"wrong engine for store": {Engine: memory.EngineStriped},
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("the constructor accepted a configuration that cannot work")
				}
			}()
			memory.NewReadMostly(cfg)
		})
	}

	// And the same mistakes are available as errors for callers who prefer them.
	if err := (memory.Config{Shards: -1}).Validate(memory.EngineCOW); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("Validate returned %v", err)
	}
}

func TestSweepReclaimsAndNotifies(t *testing.T) {
	clock := kvtest.NewClock()
	s := memory.NewReadMostly(memory.Config{
		Clock:      clockAdapter{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
	t.Cleanup(func() { _ = s.Close() })
	ctx := testutil.CleanupContext(t)

	if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "permanent", []byte("v")); err != nil {
		t.Fatal(err)
	}

	clock.Advance(2 * time.Minute)
	// The entry is already invisible; sweeping is about the memory it still
	// occupies.
	if _, found, _ := s.Get(ctx, "expiring"); found {
		t.Error("an expired entry was still visible")
	}
	s.Sweep()

	if got := s.Stats().Expired; got != 1 {
		t.Errorf("Expired = %d after sweeping one expired entry", got)
	}
	if _, found, _ := s.Get(ctx, "permanent"); !found {
		t.Error("the sweep removed an entry with no expiry")
	}
}

var (
	stringSink string
	bytesSink  []byte
	boolSink   bool
	lenSink    int
)

// The bound a batch used to walk straight through.
//
// [memory.Config.MaxEntries] on a store that does not evict is kept by
// refusing, and the refusal is decided from the store's entry count. A batch
// takes every one of its admission decisions inside the table's update
// callback, and the count is only credited afterwards, in the loop the front
// end runs over the results, so every key in a batch read the count as it was
// before the batch started and every key was admitted. Measured against the
// tree as it stood: SetMany and AtomicSetMany of five thousand items into
// memory.NewBalanced(memory.Config{MaxEntries: 100}) both returned nil, left
// the store holding five thousand entries and reported Rejected as zero.
//
// The guard that existed, admitAtomicBatch, could not have caught it. It
// returns immediately when no eviction policy is named, which is exactly the
// configuration in which MaxEntries is the only bound there is.
//
// Everything here is the default configuration but for the bound itself, which
// has to be set for there to be a bound to cross. Neither the defect nor the
// fix has anything to do with how many shards there are.
func TestABatchCannotWriteMoreEntriesThanTheStoreWillHold(t *testing.T) {
	const (
		limit = 100
		batch = 5000
	)

	items := func(from, n int) []iqkvs.SetItem {
		out := make([]iqkvs.SetItem, n)
		for i := range out {
			out[i] = iqkvs.SetItem{Key: "k" + strconv.Itoa(from+i), Value: []byte("v")}
		}
		return out
	}

	t.Run("SetMany keeps what fits and refuses the rest", func(t *testing.T) {
		s := memory.NewBalanced(memory.Config{MaxEntries: limit})
		t.Cleanup(func() { _ = s.Close() })
		ctx := testutil.CleanupContext(t)

		err := s.SetMany(ctx, items(0, batch))
		if !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("a batch of %d into a store bounded at %d returned %v, want ErrCapacity", batch, limit, err)
		}
		if n, _ := s.Len(ctx); n != limit {
			t.Errorf("the store holds %d entries, want no more than the bound of %d", n, limit)
		}

		// A non-atomic batch stops at the first item that will not fit, so what
		// landed is the prefix, and the caller is told which positions did not.
		for i := range limit {
			if _, found, _ := s.Get(ctx, "k"+strconv.Itoa(i)); !found {
				t.Fatalf("k%d is missing, so the batch did not keep the prefix it had room for", i)
			}
		}
		if _, found, _ := s.Get(ctx, "k"+strconv.Itoa(limit)); found {
			t.Errorf("k%d was written, so the store took one more entry than its bound", limit)
		}
		be, ok := errutil.AsType[*iqkvs.BatchError](err)
		if !ok {
			t.Fatalf("a partly applied batch returned %T, want an *iqkvs.BatchError naming the positions", err)
		}
		if !be.Partial || len(be.Indexes) != batch-limit || be.Indexes[0] != limit {
			t.Errorf("the batch error names %d positions from %d, partial %v; want %d from %d, partial true",
				len(be.Indexes), be.Indexes[0], be.Partial, batch-limit, limit)
		}

		// The counters describe what happened rather than what was asked for. A
		// batch that stopped part way still wrote, and its writes used to be
		// applied and then never counted, because the loop that counts them was
		// skipped on any error.
		st := s.Stats()
		if st.Rejected != 1 {
			t.Errorf("Rejected is %d, want 1: one batch refused is one rejection however many positions it names", st.Rejected)
		}
		if st.Sets != limit || st.BatchKeys != limit || st.Batches != 1 {
			t.Errorf("Sets %d, BatchKeys %d, Batches %d; want %d, %d and 1, the keys the batch actually wrote",
				st.Sets, st.BatchKeys, st.Batches, limit, limit)
		}
	})

	t.Run("AtomicSetMany refuses the whole batch", func(t *testing.T) {
		s := memory.NewBalanced(memory.Config{MaxEntries: limit})
		t.Cleanup(func() { _ = s.Close() })
		ctx := testutil.CleanupContext(t)

		err := s.AtomicSetMany(ctx, items(0, batch))
		if !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("an atomic batch of %d into a store bounded at %d returned %v, want ErrCapacity", batch, limit, err)
		}
		// All or nothing, so a refusal is nothing, and it is reported in the
		// shape a single-key refusal is reported in rather than as a partial
		// failure, because no part of it was applied.
		if _, partial := errutil.AsType[*iqkvs.BatchError](err); partial {
			t.Errorf("an atomic refusal returned a partial-failure error: %v", err)
		}
		if n, _ := s.Len(ctx); n != 0 {
			t.Errorf("the store holds %d entries after a refused atomic batch, want 0", n)
		}
		st := s.Stats()
		if st.Rejected != 1 {
			t.Errorf("Rejected is %d, want 1", st.Rejected)
		}
		if st.Sets != 0 || st.Batches != 0 || st.BatchKeys != 0 {
			t.Errorf("Sets %d, Batches %d, BatchKeys %d; want zero for a batch that wrote nothing",
				st.Sets, st.Batches, st.BatchKeys)
		}
	})

	// The other direction, which a fix that refused on the size of the batch
	// alone would break: a batch is only refused for the entries it creates, so
	// a full store still takes a batch that overwrites what it already holds,
	// and a store with room takes a batch that fits.
	t.Run("a batch that fits is not refused", func(t *testing.T) {
		s := memory.NewBalanced(memory.Config{MaxEntries: limit})
		t.Cleanup(func() { _ = s.Close() })
		ctx := testutil.CleanupContext(t)

		if err := s.SetMany(ctx, items(0, limit)); err != nil {
			t.Fatalf("a batch of exactly the bound returned %v", err)
		}
		if err := s.AtomicSetMany(ctx, items(0, limit)); err != nil {
			t.Fatalf("overwriting every key of a full store returned %v", err)
		}
		if n, _ := s.Len(ctx); n != limit {
			t.Errorf("the store holds %d entries, want %d", n, limit)
		}
		if r := s.Stats().Rejected; r != 0 {
			t.Errorf("Rejected is %d, want 0: nothing here asked for an entry the store had no room for", r)
		}
	})
}

// Two batches must not both be admitted through a gate only one of them fits.
//
// A batch's admission decisions are taken before its entries are counted, so a
// fix that only remembered how many entries the batch itself had admitted so
// far would close the gate against one batch and leave it open to two: each
// would start from the same settled count and each would admit a full store's
// worth. The claim a batch takes is therefore taken by compare-and-swap on a
// counter every admission reads, so a place claimed by one batch is a place the
// other cannot have.
//
// Default configuration but for the bound. Written as several batches whose
// total demand is far more than the store can hold, and asserting only that the
// store never ends up over its bound, because which batch wins which place is
// the scheduler's business and not a property.
//
// Repeated over many stores rather than measured once, because a single round
// is a single interleaving. Against a version of the fix that kept the claim in
// the batch instead of sharing it, one round left the store holding between 101
// and 300 entries against a bound of 100, on a machine whose load average was
// between thirty and thirty-six with other work on it; how often one round
// caught it at all moved between samples on that machine, which is why the
// rounds are here and why no rate is written down. What settles a rate is a
// quiet machine, and nothing here needs one: the property is that the store is
// never over its bound, and every round asserts it.
func TestTwoBatchesCannotBothTakeTheLastPlace(t *testing.T) {
	const (
		limit   = 100
		writers = 8
		each    = 200
		rounds  = 64
	)
	ctx := testutil.CleanupContext(t)

	for round := range rounds {
		s := memory.NewBalanced(memory.Config{MaxEntries: limit})

		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				items := make([]iqkvs.SetItem, each)
				for i := range items {
					items[i] = iqkvs.SetItem{
						Key:   "w" + strconv.Itoa(w) + "k" + strconv.Itoa(i),
						Value: []byte("v"),
					}
				}
				<-start
				// The error is not asserted on: every one of these batches is
				// far larger than the store, so all of them are refused, and
				// which of them got places first is not a property.
				if w%2 == 0 {
					_ = s.SetMany(ctx, items)
				} else {
					_ = s.AtomicSetMany(ctx, items)
				}
			}()
		}
		close(start)
		wg.Wait()

		n, err := s.Len(ctx)
		_ = s.Close()
		if err != nil {
			t.Fatal(err)
		}
		if n > limit {
			t.Fatalf("round %d: %d writers batching %d keys each into a store bounded at %d left it holding %d",
				round, writers, each, limit, n)
		}
	}
}

// boundedStore is the part of a front end these tests use.
//
// The four constructors return four types and the property is the same for all
// of them, which is the whole point: a bound that is kept on the type a caller
// happens to hold is not a bound the package keeps.
type boundedStore interface {
	Set(ctx context.Context, key string, value []byte) error
	SetString(ctx context.Context, key, value string) error
	StoreString(key, value string) error
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error)
	Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error)
	Delete(ctx context.Context, key string) error
	Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error)
	CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error)
	Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Len(ctx context.Context) (int64, error)
	Close() error
	Descriptor() iqkvs.Descriptor
	Stats() iqkvs.Stats
}

// creatingDoors is every way into the store that can bring a new entry into
// existence, named so that a failure says which one let an entry past.
//
// The single-key gate is one function, and each of these calls it from its own
// place. Enumerating the ways in is not enough on its own, which is what the
// engine loop around this is for, but a door added without the gate is a hole
// that no amount of enumerating engines would find.
func creatingDoors(ctx context.Context, s boundedStore) map[string]func() error {
	return map[string]func() error{
		"Set":         func() error { return s.Set(ctx, "door-set", []byte("v")) },
		"SetString":   func() error { return s.SetString(ctx, "door-setstring", "v") },
		"StoreString": func() error { return s.StoreString("door-storestring", "v") },
		"SetTTL":      func() error { return s.SetTTL(ctx, "door-setttl", []byte("v"), time.Minute) },
		"Create": func() error {
			_, err := s.Create(ctx, "door-create", []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"Swap": func() error {
			_, _, err := s.Swap(ctx, "door-swap", []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"CompareAndSwap": func() error {
			// The zero version means "only if absent", so this one creates.
			_, _, err := s.CompareAndSwap(ctx, "door-cas", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"Increment": func() error {
			_, err := s.Increment(ctx, "door-increment", 1, 0)
			return err
		},
	}
}

// buildOrRefuse builds a store, reporting the refusal instead of failing when
// the configuration cannot serve that constructor.
//
// A constructor panics on a configuration that cannot work, and most pairs of
// engine and front end here are such a configuration: a read-mostly store
// refuses a table with no snapshot, and the cache constructors refuse a table
// that never evicts. Those refusals are the package working, so they are
// collected rather than asserted on, and the caller checks that something was
// built.
func buildOrRefuse(build func() boundedStore) (s boundedStore, refused string) {
	defer func() {
		if r := recover(); r != nil {
			s, refused = nil, fmt.Sprint(r)
		}
	}()
	return build(), ""
}

func boundItems(from, n int) []iqkvs.SetItem {
	out := make([]iqkvs.SetItem, n)
	for i := range out {
		out[i] = iqkvs.SetItem{Key: "k" + strconv.Itoa(from+i), Value: []byte("v")}
	}
	return out
}

// A store must do at its bound what its descriptor says it does, on every
// engine and through every constructor.
//
// [memory.Config.MaxEntries] promises that a write which would create a new entry is
// rejected, unless a policy was named and the store evicts instead, and the
// descriptor is where a caller who was handed an [iqkvs.Store] reads which of
// the two they have. Both halves are asserted here against every registered
// kind, because the last enumeration of this property was an enumeration of the
// ways in rather than of the tables underneath them, and it therefore held on
// fifteen tables and not on the sixteenth: [memory.EngineRMK] reports a structural
// ceiling in its traits, the store read that as a bound the table would keep
// and stood its own admission gate down, and a store asked for a hundred
// entries then took five thousand through Set, SetMany and AtomicSetMany alike
// while its descriptor reported no bound at all.
//
// The engine and the bound are the only things moved from the defaults, and
// moving the engine is the point of the test.
func TestEveryEngineKeepsTheConfiguredEntryBound(t *testing.T) {
	const (
		limit = 100
		batch = 5000
	)
	ctx := testutil.CleanupContext(t)

	// Both the configurations that reach a table: one that names no policy, and
	// one that names the first policy [memory.EvictionPolicies] offers. Which
	// of them a kind accepts is the kind's business; what neither may do is
	// build a store that behaves unlike its own descriptor.
	configs := map[string]memory.Config{
		"no policy": {MaxEntries: limit},
		"a policy":  {MaxEntries: limit, Eviction: memory.EvictionPolicies()[0]},
	}

	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			built := 0
			for name, base := range configs {
				cfg := base
				cfg.Engine = kind
				constructors := map[string]func() boundedStore{
					"NewReadMostly":      func() boundedStore { return memory.NewReadMostly(cfg) },
					"NewBalanced":        func() boundedStore { return memory.NewBalanced(cfg) },
					"NewReadMostlyCache": func() boundedStore { return memory.NewReadMostlyCache(cfg) },
					"NewBalancedCache":   func() boundedStore { return memory.NewBalancedCache(cfg) },
				}
				for how, build := range constructors {
					t.Run(name+" through "+how, func(t *testing.T) {
						s, refused := buildOrRefuse(build)
						if refused != "" {
							t.Skipf("refused at construction: %s", refused)
						}
						built++
						t.Cleanup(func() { _ = s.Close() })

						d := s.Descriptor()
						if d.Limits.MaxEntries != limit {
							t.Errorf("the descriptor reports a bound of %d, but the store was asked for %d",
								d.Limits.MaxEntries, limit)
						}
						if d.Retention == iqkvs.MayEvict {
							assertEvictsAtTheBound(t, ctx, s, limit, batch, build)
							return
						}
						assertRejectsAtTheBound(t, ctx, s, limit, batch, build)
					})
				}
			}
			if built == 0 {
				t.Fatalf("%s built no store through any constructor, so it is registered and unreachable", kind)
			}
		})
	}
}

// assertRejectsAtTheBound holds a store that says it does not evict to that.
//
// A fresh store is built for each of the three write paths, because the first
// of them leaves the store full and a full store would refuse the next for the
// wrong reason.
func assertRejectsAtTheBound(t *testing.T, ctx context.Context, s boundedStore, limit, batch int, build func() boundedStore) {
	t.Helper()

	for i := range limit {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatalf("filling the store to its bound failed at key %d: %v", i, err)
		}
	}
	if err := s.Set(ctx, "one-too-many", []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("the single-key write past the bound returned %v, want ErrCapacity", err)
	}
	if n, _ := s.Len(ctx); n != int64(limit) {
		t.Errorf("the store holds %d entries after being offered one too many, want %d", n, limit)
	}
	// Rejecting is not evicting: a store that refuses must still hold
	// everything it accepted, which is the difference the descriptor names.
	if _, found, _ := s.Get(ctx, "k0"); !found {
		t.Error("the first key is gone, so the store discarded rather than refused")
	}
	// An overwrite creates no entry, so the bound has nothing to say about it.
	if err := s.Set(ctx, "k0", []byte("replaced")); err != nil {
		t.Errorf("overwriting an existing key at the bound returned %v", err)
	}

	// Every other way in, on a store that is already full.
	for door, write := range creatingDoors(ctx, s) {
		if err := write(); !errors.Is(err, iqkvs.ErrCapacity) {
			t.Errorf("%s created an entry past the bound: it returned %v, want ErrCapacity", door, err)
		}
	}
	if n, _ := s.Len(ctx); n != int64(limit) {
		t.Errorf("the store holds %d entries after every door was offered one, want %d", n, limit)
	}

	// The same constructor that has already built one, so a refusal here is
	// not possible; reported rather than dereferenced so that if it ever
	// becomes possible the test says so instead of panicking.
	many, refused := buildOrRefuse(build)
	if refused != "" {
		t.Fatalf("the constructor refused a second store it had already built: %s", refused)
	}
	defer func() { _ = many.Close() }()
	if err := many.SetMany(ctx, boundItems(0, batch)); !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("a batch of %d into a store bounded at %d returned %v, want ErrCapacity", batch, limit, err)
	}
	if n, _ := many.Len(ctx); n != int64(limit) {
		t.Errorf("a batch of %d left the store holding %d entries, want the bound of %d", batch, n, limit)
	}

	atomic, refused := buildOrRefuse(build)
	if refused != "" {
		t.Fatalf("the constructor refused a second store it had already built: %s", refused)
	}
	defer func() { _ = atomic.Close() }()
	if err := atomic.AtomicSetMany(ctx, boundItems(0, batch)); !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("an atomic batch of %d into a store bounded at %d returned %v, want ErrCapacity", batch, limit, err)
	}
	if n, _ := atomic.Len(ctx); n != 0 {
		t.Errorf("a refused atomic batch left the store holding %d entries, want none of it applied", n)
	}
}

// assertEvictsAtTheBound holds a store that says it may evict to that.
//
// The bound is an upper limit rather than a target here: the evicting table
// divides it across the shards, so a key set that lands unevenly is evicted
// from before the store as a whole is full. What must not happen is a refusal,
// which is the failure the store's own admission gate causes when it is left
// standing in front of a policy that had victims to offer.
func assertEvictsAtTheBound(t *testing.T, ctx context.Context, s boundedStore, limit, batch int, build func() boundedStore) {
	t.Helper()

	for i := range batch {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatalf("a store that says it may evict refused the write of key %d: %v", i, err)
		}
	}
	if n, _ := s.Len(ctx); n > int64(limit) {
		t.Errorf("the store holds %d entries, want no more than its bound of %d", n, limit)
	}

	many, refused := buildOrRefuse(build)
	if refused != "" {
		t.Fatalf("the constructor refused a second store it had already built: %s", refused)
	}
	defer func() { _ = many.Close() }()
	if err := many.SetMany(ctx, boundItems(0, batch)); err != nil {
		t.Errorf("a batch of %d into a store that says it may evict returned %v", batch, err)
	}
	if n, _ := many.Len(ctx); n > int64(limit) {
		t.Errorf("a batch left the store holding %d entries, want no more than the bound of %d", n, limit)
	}
}

// An image with more entries than the bound allows is refused, on every engine.
//
// This is the fourth door onto [memory.Config.MaxEntries], and the one that
// cannot be walked from a store already at its bound: the image has to be made
// somewhere, and making one takes an unbounded store of the same kind, which is
// why it is here rather than among the doors the other test walks.
//
// It was open on the same engine and for the same reason. A load takes the
// tighter of the configured bound and the table's own, and on the store whose
// configured bound had been zeroed the tighter of the two was the table's
// structural ceiling, which no store on any machine reaches. So an image of
// more entries than the caller's bound loaded whole and the store kept every
// one of them.
//
// The bound and the engine are the only things moved from the defaults.
func TestAnImageLargerThanTheBoundIsRefused(t *testing.T) {
	const (
		limit  = 100
		stored = 200
	)
	ctx := testutil.CleanupContext(t)

	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			src, refused := buildOrRefuse(func() boundedStore {
				return memory.NewBalanced(memory.Config{Engine: kind})
			})
			if refused != "" {
				// The evicting table needs a policy and a bound, and an image
				// small enough for a cache is one the cache accepts, so there
				// is nothing here for it to refuse.
				t.Skipf("no unbounded store of this kind to write an image with: %s", refused)
			}
			t.Cleanup(func() { _ = src.Close() })
			for i := range stored {
				if err := src.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			var image bytes.Buffer
			if err := src.(*memory.Balanced).SaveImage(ctx, &image); err != nil {
				t.Fatal(err)
			}

			dst := memory.NewBalanced(memory.Config{Engine: kind, MaxEntries: limit})
			t.Cleanup(func() { _ = dst.Close() })
			err := dst.LoadImage(ctx, bytes.NewReader(image.Bytes()))
			if !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("loading an image of %d entries into a store bounded at %d returned %v, want ErrCapacity",
					stored, limit, err)
			}
			if n, _ := dst.Len(ctx); n != 0 {
				t.Errorf("a refused load left the store holding %d entries, want none of it applied", n)
			}
		})
	}
}
