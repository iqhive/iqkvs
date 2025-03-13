package memory_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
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
	errSink    error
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
		var be *iqkvs.BatchError
		ok := errors.As(err, &be)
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
		if errors.As(err, new(*iqkvs.BatchError)) {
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
				switch w % 2 {
				case 0:
					_ = s.SetMany(ctx, items)
				default:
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

// A policy named alongside a table that never discards anything is a
// configuration error rather than a field quietly ignored.
//
// Naming a policy selects the evicting table, and an explicit Engine overrides
// that selection, so the pair describes a store that keeps its bound by
// refusing while the policy chooses nothing. Everything downstream reads the
// pair as one answer: the descriptor published [iqkvs.MayEvict] and a cache
// profile, so a caller who checked [iqkvs.Require] with NoEviction set was
// refused a store that would have kept every key they gave it, and one who
// wanted a cache was handed something that refuses writes instead. The two
// cache constructors already refused the pair; the two unbounded ones accepted
// it.
//
// What is asserted is the property rather than the refusal: a store that was
// allowed to name a policy must run it. A configuration refused by every
// constructor is then held to being refused as an error as well, so that a
// caller who would rather have the error than the panic gets one.
func TestAPolicyIsRefusedUnlessTheTableWillRunIt(t *testing.T) {
	const limit = 100
	policy := memory.EvictionPolicies()[0]
	ctx := testutil.CleanupContext(t)
	accepted := 0

	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			cfg := memory.Config{MaxEntries: limit, Engine: kind, Eviction: policy}
			built := 0
			for how, build := range map[string]func() boundedStore{
				"NewBalanced":        func() boundedStore { return memory.NewBalanced(cfg) },
				"NewReadMostly":      func() boundedStore { return memory.NewReadMostly(cfg) },
				"NewBalancedCache":   func() boundedStore { return memory.NewBalancedCache(cfg) },
				"NewReadMostlyCache": func() boundedStore { return memory.NewReadMostlyCache(cfg) },
			} {
				s, refused := buildOrRefuse(build)
				if refused != "" {
					continue
				}
				built++
				accepted++
				if r := s.Descriptor().Retention; r != iqkvs.MayEvict {
					t.Errorf("%s built a store with the %q policy whose descriptor reports retention %v",
						how, policy, r)
				}
				// The policy is what makes room, so a write past the bound is
				// a write the store takes. One that refuses instead has a
				// policy named, published and never asked.
				for i := range limit * 5 {
					if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
						t.Fatalf("%s built a store with the %q policy that refused key %d: %v",
							how, policy, i, err)
					}
				}
				if n, _ := s.Len(ctx); n > limit {
					t.Errorf("%s: the store holds %d entries, want no more than the bound of %d", how, n, limit)
				}
				_ = s.Close()
			}
			if built > 0 {
				return
			}
			// Refused by every constructor, so it must also be available as an
			// error, in both roles, for a caller who would rather have one.
			for role, name := range map[memory.EngineKind]string{
				memory.EngineCOW:     "read-mostly",
				memory.EngineStriped: "balanced",
			} {
				err := cfg.Validate(role)
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("Validate in the %s role returned %v, want an invalid-argument error", name, err)
				}
			}
		})
	}

	// The mirror, so that refusing everything cannot pass: some table must
	// still accept the policy that tells it what to discard.
	if accepted == 0 {
		t.Error("no engine accepted an eviction policy, so this test refuses every configuration")
	}
}

// A bound that only holds while the writers take turns is not a bound.
//
// [memory.Config.MaxEntries] says how many entries the store holds, and says
// nothing about how many goroutines are writing. It used to mean the first only
// for one of them: the admission read the settled entry count from inside one
// shard's critical section, and the entry it admitted was credited after that
// section had been left, so writers in different shards all decided from the
// same number and each of them added one to it. Measured against the tree as it
// stood, with thirty-two writers, a bound of 1024, no expiry, no eviction and
// nothing else moved from the defaults: every registered kind that does not
// evict finished above its bound and stayed there, in both roles, the sharded
// tables by up to a dozen entries and the single-shard one by a single entry.
// The shard lock narrows the window and does not close it, because the count is
// credited after the lock is released whatever is underneath. What got through
// was one place per writer in the window rather than one place, so it grew with
// the writer count.
//
// The bound is asserted exactly rather than as a ceiling. The store must end
// holding it: not more, which is the defect, and not fewer, which is what a fix
// that claimed places and failed to give back the ones it did not use would
// leave behind. The refusals are counted for the same reason. Every key here is
// distinct and offered once, so the writes that found no place are exactly the
// ones that were refused, and an arm that quietly stopped writing, or one that
// refused a write it had already made room for, shows up in that number rather
// than in neither.
//
// Every registered kind is raced, through both front ends that do not evict,
// because the bound belongs to the front end while the shards belong to the
// table, and it was the shard count that decided whether the defect appeared. A
// kind whose table keeps the bound by evicting is raced too and held to
// refusing nothing at all, which is what notices a change made for the engines
// that need the gate switching it back on for the one that does not. That arm
// is only a guard because it fills the store past its bound first; the comment
// on the assertion says what it was measured to guard and what it guarded
// before, which was nothing.
//
// The bound and the engine are the only things moved from the defaults. There
// has to be a bound for there to be one to cross, and moving the engine is the
// point.
func TestTheEntryBoundHoldsWhenWritersRace(t *testing.T) {
	const (
		bound   = 1024
		writers = 32
		free    = 8
		each    = 4
		rounds  = 16
	)
	ctx := testutil.CleanupContext(t)

	// The store is filled to a few places short of its bound and the writers
	// are then released together, each with a few keys of its own. That puts
	// every writer in the window at once rather than hoping some of them land
	// in it, and it keeps the arithmetic exact: the free places are the writes
	// that can be taken, and every other write has nowhere to go.
	//
	// A single free place and one write each is the sharper probe and it is not
	// the one used, because it catches only the tables whose update is quick.
	// On [memory.EngineHAMT] and [memory.EngineSyncMap] one write each left the
	// writers far enough apart that most rounds saw no overlap at all, and the
	// defect went unseen on the tables where a write costs the most. Several
	// places and several writes each keeps more than one writer inside the
	// window whatever the table costs.
	race := func(t *testing.T, build func() boundedStore, evicts bool) {
		t.Helper()
		for round := range rounds {
			s, refused := buildOrRefuse(build)
			if refused != "" {
				t.Fatalf("the constructor refused a store it had already built: %s", refused)
			}
			// A store that keeps its bound by evicting is filled past it rather
			// than up to it, and that is the whole of what makes this arm a
			// guard; see the comment above the evicting assertions below.
			fill := bound - free
			if evicts {
				fill = 2 * bound
			}
			for i := range fill {
				err := s.Set(ctx, "filler"+strconv.Itoa(i), []byte("v"))
				if err != nil && !evicts {
					t.Fatalf("filling to one short of the bound failed at key %d: %v", i, err)
				}
			}
			if evicts {
				// Asserted from inside the arm, because an arm that never
				// reached the bound is an arm with nothing to guard. What has
				// to have happened is that the table ran out of room and made
				// some, which is the exact state a front-end gate would have
				// refused in, and an eviction is the store saying so. The
				// entry count is not asked instead, because a policy holding
				// one place short of the bound is a policy working and this arm
				// is not about that.
				if st := s.Stats(); st.Evicted == 0 {
					t.Fatalf("round %d: filling to twice the bound evicted nothing and left the store "+
						"holding %d of %d, so the gate this arm exists to catch would have had nothing to refuse",
						round, st.Entries, bound)
				}
			}

			// Waited for by spinning rather than on a channel, because closing
			// a channel wakes the waiters one after another and that is enough
			// of a stagger to let some tables through the window a writer at a
			// time. Each writer says it has arrived and then spins, so the
			// release is one store to a word every writer is already reading.
			var ready, go_ atomic.Int64
			var wg sync.WaitGroup
			for w := range writers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					ready.Add(1)
					for go_.Load() == 0 {
						runtime.Gosched()
					}
					for j := range each {
						// Not asserted on here: which writer got which free
						// place is the scheduler's business, and how many of
						// them did is asserted below from the store's own
						// counters.
						_ = s.Set(ctx, "racer"+strconv.Itoa(w)+"-"+strconv.Itoa(j), []byte("v"))
					}
				}()
			}
			for ready.Load() < writers {
				runtime.Gosched()
			}
			go_.Store(1)
			wg.Wait()

			n, err := s.Len(ctx)
			st := s.Stats()
			_ = s.Close()
			if err != nil {
				t.Fatal(err)
			}

			if evicts {
				// The table keeps the bound by discarding and the store's own
				// gate is off. A refusal is that gate standing in front of a
				// policy that had victims to offer, and the store holding
				// anything but its bound is the policy not keeping it.
				//
				// The store is filled to twice its bound before the writers are
				// released, and without that this arm guards nothing at all. An
				// evicting table divides its bound across its shards and keeps
				// it per shard, so a store offered exactly its bound in distinct
				// keys settles below it: the keys do not land evenly and the
				// shards that are short have evicted nothing. Measured on the
				// default cache at a bound of 1024, one write per place left it
				// holding 916 and nothing refused, and a front-end gate at 1024
				// therefore never fired. Switching the gate back on and running
				// this passed three times over. At twice the bound every shard
				// is full, the store is at the number its descriptor publishes,
				// and the gate refuses the next write: with the gate switched
				// back on the same fill is refused 560 times before the writers
				// are even released.
				if st.Rejected != 0 {
					t.Fatalf("round %d: a store whose table keeps its own bound refused %d writes, "+
						"so something in front of the policy is deciding admission",
						round, st.Rejected)
				}
				if n > bound {
					t.Fatalf("round %d: %d writers left a store whose table keeps its own bound of %d holding %d",
						round, writers, bound, n)
				}
				continue
			}

			if n != bound {
				t.Fatalf("round %d: %d writers racing for the %d free places in a store bounded at %d left it holding %d",
					round, writers, free, bound, n)
			}
			if st.Entries != bound {
				t.Fatalf("round %d: the store reports %d entries against a bound of %d, and %d are visible",
					round, st.Entries, bound, n)
			}
			if want := uint64(writers*each - free); st.Rejected != want {
				t.Fatalf("round %d: %d of %d racing writes were refused, want %d: %d places were free, so %d writes were taken and the rest had nowhere to go",
					round, st.Rejected, writers*each, want, free, free)
			}
		}
	}

	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			// Both configurations that reach a table, for the reason
			// TestEveryEngineKeepsTheConfiguredEntryBound tries both: the
			// evicting table will not be built without a policy, and no other
			// table will be built with one.
			for name, base := range map[string]memory.Config{
				"no policy": {MaxEntries: bound},
				"a policy":  {MaxEntries: bound, Eviction: memory.EvictionPolicies()[0]},
			} {
				cfg := base
				cfg.Engine = kind
				for how, build := range map[string]func() boundedStore{
					"NewReadMostly": func() boundedStore { return memory.NewReadMostly(cfg) },
					"NewBalanced":   func() boundedStore { return memory.NewBalanced(cfg) },
				} {
					t.Run(name+" through "+how, func(t *testing.T) {
						probe, refused := buildOrRefuse(build)
						if refused != "" {
							t.Skipf("refused at construction: %s", refused)
						}
						evicts := probe.Descriptor().Retention == iqkvs.MayEvict
						_ = probe.Close()
						race(t, build, evicts)
					})
				}
			}
		})
	}
}

// A batch and the writers beside it must not both be given the last place.
//
// A batch claims its places inside the table's update callback and a single-key
// write claims its own before entering the table, against the same counter, so
// this is the one arrangement where the two mechanisms have to agree. It used
// to be the arrangement that showed how far past the bound a store could go:
// with the claim kept inside the batch rather than shared, one batch alone
// walked hundreds of entries past the bound, and with the single-key path
// asking rather than claiming the store settled one place per writer above it.
//
// The bound is asserted exactly, and the demand is far more than the store can
// hold in every arm, so a store that ends anywhere but at its bound has either
// taken a place it was not given or lost one it was.
//
// Default configuration but for the bound, and the writers all wait on one
// channel so that the window they contend over is forced rather than hoped for.
func TestABatchAndTheWritersBesideItCannotCrossTheBound(t *testing.T) {
	const (
		limit  = 100
		each   = 400
		rounds = 32
	)
	ctx := testutil.CleanupContext(t)

	for _, singles := range []int{1, 2, 4, 8} {
		t.Run(strconv.Itoa(singles)+" single-key writers and a batch", func(t *testing.T) {
			for round := range rounds {
				s := memory.NewBalanced(memory.Config{MaxEntries: limit})
				start := make(chan struct{})
				var wg sync.WaitGroup
				for w := range singles {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						for i := range each {
							// Not asserted on, for the reason the racing test
							// above gives.
							_ = s.Set(ctx, "w"+strconv.Itoa(w)+"k"+strconv.Itoa(i), []byte("v"))
						}
					}()
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					items := boundItems(0, each)
					<-start
					_ = s.SetMany(ctx, items)
				}()
				close(start)
				wg.Wait()

				n, err := s.Len(ctx)
				_ = s.Close()
				if err != nil {
					t.Fatal(err)
				}
				if n != limit {
					t.Fatalf("round %d: %d single-key writers and a batch, all creating entries at once, left a store bounded at %d holding %d",
						round, singles, limit, n)
				}
			}
		})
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

// A capacity refusal is explained by the entries the store reports.
//
// This is the defect from the caller's side rather than the store's. A bound is
// kept against the store's own count of slots and [iqkvs.Stats.Entries] is the
// table's, and while those two could disagree a caller who was refused for
// capacity and read the second to find out how full the store was got told the
// opposite of the truth: a store bounded at four, refusing every write, holding
// nothing at all, reported zero entries. There is no third number to check that
// against, so the property is the implication. If the store refuses for
// capacity then it is at its bound, and if it is not at its bound then it does
// not refuse.
//
// The state is reached by deleting entries the caller could not see, which is
// where the two counts used to part company; [frozen] says why the clock is
// injected and the sweep interval is an hour.
func TestACapacityRefusalIsExplainedByTheEntriesTheStoreReports(t *testing.T) {
	const bound = 4
	ctx := context.Background()

	for _, tc := range frozen(bound) {
		t.Run(tc.name, func(t *testing.T) {
			defer closeStore(t, tc.store)

			for i := range bound {
				if err := tc.store.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			tc.clock.Advance(2 * time.Minute)
			for i := range bound {
				if err := tc.store.Delete(ctx, "k"+strconv.Itoa(i)); err != nil {
					t.Fatal(err)
				}
			}

			for i := range bound * 2 {
				err := tc.store.Set(ctx, "fresh"+strconv.Itoa(i), []byte("v"))
				held := tc.store.Stats().Entries
				switch {
				case errors.Is(err, iqkvs.ErrCapacity) && held < bound:
					t.Fatalf("the store refused write %d for capacity while reporting %d entries "+
						"against a bound of %d: a caller reading Entries to find out why is holding "+
						"a number that says the store has room", i+1, held, bound)
				case err == nil && held > bound:
					t.Fatalf("the store took write %d while reporting %d entries against a bound of "+
						"%d", i+1, held, bound)
				case err != nil && !errors.Is(err, iqkvs.ErrCapacity):
					t.Fatal(err)
				}
			}
		})
	}
}

// creatingDoorsFor is [creatingDoors] as functions of the key, so that several
// of them can be run at once and each write its own.
//
// It is the same enumeration and it is deliberately not derived from the other
// one: what each of these is for is a door into the store that can bring a new
// entry into existence, and a door added to the package without being added
// here is a door nothing holds to the bound.
func creatingDoorsFor(ctx context.Context, s boundedStore) map[string]func(key string) error {
	return map[string]func(key string) error{
		"Set":         func(k string) error { return s.Set(ctx, k, []byte("v")) },
		"SetString":   func(k string) error { return s.SetString(ctx, k, "v") },
		"StoreString": func(k string) error { return s.StoreString(k, "v") },
		// An hour, so that nothing in the arm this door is in expires while it
		// runs: the assertions compare what an operation can see against what
		// the store is holding, and those part company for an entry whose
		// deadline has passed and which no sweep has reached.
		"SetTTL": func(k string) error { return s.SetTTL(ctx, k, []byte("v"), time.Hour) },
		"Create": func(k string) error {
			_, err := s.Create(ctx, k, []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"Swap": func(k string) error {
			_, _, err := s.Swap(ctx, k, []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"CompareAndSwap": func(k string) error {
			_, _, err := s.CompareAndSwap(ctx, k, iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
			return err
		},
		"Increment": func(k string) error {
			_, err := s.Increment(ctx, k, 1, 0)
			return err
		},
		"SetMany": func(k string) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		},
		"AtomicSetMany": func(k string) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		},
	}
}

// replaceableStore is a store that can be emptied and refilled wholesale as
// well as written to a key at a time.
type replaceableStore interface {
	boundedStore
	Clear(ctx context.Context) error
	DeleteMany(ctx context.Context, keys []string) error
	LoadImage(ctx context.Context, r io.Reader) error
}

// imageOfSize returns an image holding n entries, written by a store of the
// default kind.
//
// The kind does not matter and that is the point: an image is a portable
// encoding of contents rather than of a table, so one donor serves every arm
// and the evicting kinds, which cannot be built without a bound and so cannot
// write an image larger than one, are served too.
func imageOfSize(t *testing.T, n int) []byte {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	donor := memory.NewBalanced(memory.Config{})
	defer func() { _ = donor.Close() }()
	for i := range n {
		if err := donor.Set(ctx, "image"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	if err := donor.SaveImage(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// A bounded store keeps its bound while the whole of it is being replaced.
//
// # The property
//
// [memory.Config.MaxEntries] is a promise about the store and not about one
// write path: a store that says it does not evict holds at most that many
// entries, and holds exactly that many once it has been offered more. The
// assertion here is the second half as well as the first, made after everything
// has gone quiet: the store is asked for keys until it refuses, and what it
// takes must be exactly the places it had left. A store one place looser takes
// one key too many, a store one place tighter takes one too few, and both are
// the same defect seen from opposite sides. Nothing here reads the store's
// internal count, because a count that agrees with itself is not the property;
// what the store will accept is.
//
// # What varies and why
//
// Three things vary together, and each of them has hidden the defect from a
// test that held it still.
//
// The whole-store operation varies, because there are two of them and they were
// wrong in opposite directions. A clear stated that the store held nothing,
// which was true of the writes that had finished and false of every write
// between claiming a place and filling it, so the store came out of each clear
// holding entries it had forgotten: around two hundred and fifty places lost
// over four hundred clears with sixteen writers beside them, at a bound of two
// hundred and fifty-six, in twenty runs out of twenty. A load decided that the
// image fitted and then let every key created while it enumerated survive
// alongside it, so an image of exactly the bound finished over the bound in
// nineteen rounds out of thirty, by as much as two hundred and twenty-eight
// entries. A test that ran one of them would have said nothing about the other.
//
// The door varies, and every door runs at once rather than one arm per door,
// because what is being raced is the store rather than the door: a place lost
// is lost whichever caller lost it, and running them together puts far more
// writes into the window than any single door reaches. The batch doors are in
// there beside the single-key ones because the two take their places by
// different mechanisms and the whole-store operations have to hold both.
// Deletes run too, since a delete gives a place back and giving one back to a
// store that has just been replaced is the same error in the other direction.
//
// The engine varies, over every registered kind and through every constructor
// that will build one, because the bound belongs to the front end while the
// slots belong to the table and the front end decides both from what the table
// reports about them. A table that answered wrongly about whether a slot was
// physically occupied would be caught here on any engine and was caught by the
// front end's own bound tests only on the two that the default constructors
// build; see TestEveryEngineKeepsTheConfiguredEntryBound for the other half of
// that sweep.
//
// Nothing is pinned that the defect can hide behind. The clock is not swept,
// because no deadline is set here that any arm can reach and so no arm asks the
// clock anything the others do not; the expiry sweeper is not swept for the
// same reason, and the reclamation strategies have their own sweep in
// TestABoundedStoreTakesAWriteAfterItsEntriesExpire. The bound and the engine
// are the only configuration moved from the defaults.
//
// A store whose table keeps its own bound by evicting is raced too, and held to
// the promise its descriptor makes instead: it may discard, so what it holds is
// asserted as a ceiling, and it may not refuse, because refusing is the front
// end's gate standing in front of a policy with victims to offer.
func TestABoundedStoreKeepsItsBoundAcrossEveryWholeStoreOperation(t *testing.T) {
	const bound = 256
	ctx := testutil.CleanupContext(t)

	full := imageOfSize(t, bound)
	half := imageOfSize(t, bound/2)

	// The operations that replace everything the store holds. Each is run many
	// times rather than once, because what it has to survive is a writer being
	// inside the window at the moment it runs, and one crossing is a coin flip
	// however many writers there are.
	//
	// Rounds and runs are split between them because the two want opposite
	// shapes. A clear is cheap and the window it opens is one writer wide, so
	// what finds it is many clears in one round. A load is expensive and its
	// window is only open while the store still has room, which is true of the
	// first load into a fresh store and of no later one, so what finds it is
	// many rounds of a few loads.
	//
	// The clears are what makes this test long on a small machine. Each one
	// takes every shard's lock in turn while more than twenty writers want the
	// same locks, and with two processors under the race detector the default
	// engine's arm alone took thirteen minutes at two hundred clears a round.
	// Short mode uses a tenth of the clears to bound the run time.
	clears := 200
	if testing.Short() {
		clears = 20
	}
	replacements := map[string]struct {
		rounds, runs int
		do           func(s replaceableStore) error
	}{
		"Clear": {rounds: 2, runs: clears, do: func(s replaceableStore) error { return s.Clear(ctx) }},
		"LoadImage at the bound": {rounds: 10, runs: 3, do: func(s replaceableStore) error {
			return s.LoadImage(ctx, bytes.NewReader(full))
		}},
		"LoadImage under the bound": {rounds: 10, runs: 3, do: func(s replaceableStore) error {
			return s.LoadImage(ctx, bytes.NewReader(half))
		}},
	}

	race := func(t *testing.T, build func() replaceableStore, rounds, runs int, do func(replaceableStore) error, evicts bool) {
		t.Helper()
		for round := range rounds {
			s := build()
			doors := creatingDoorsFor(ctx, s)

			var stop atomic.Bool
			var wg sync.WaitGroup
			for name, door := range doors {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; !stop.Load(); i++ {
						// Not asserted on: which writer got which place is the
						// scheduler's business, and what the store ends up
						// holding is asserted below.
						_ = door(name + "-" + strconv.Itoa(round) + "-" + strconv.Itoa(i))
					}
				}()
				wg.Add(1)
				go

				// The same door again, on one key of its own rather than on a
				// fresh key each time, so that every door is exercised against
				// a slot that is already occupied as well as against an empty
				// one. Those are the two answers a table gives about the
				// physical view, and a store that reads either of them wrongly
				// claims a place for a write that reuses a slot, or gives none
				// back for a delete that frees one. Without this arm a store
				// whose table always reported a slot empty passed on the tables
				// whose walk is cheap, because nothing here ever wrote twice to
				// one key.
				func() {
					defer wg.Done()
					key := "resident-" + name + "-" + strconv.Itoa(round)
					for !stop.Load() {
						_ = door(key)
						_ = s.Delete(ctx, key)
					}
				}()
			}
			wg.Add(1)
			go

			// One goroutine giving places back, so that the count is being
			// moved in both directions while the store is replaced.
			func() {
				defer wg.Done()
				for i := 0; !stop.Load(); i++ {
					_ = s.DeleteMany(ctx, []string{
						"Set-" + strconv.Itoa(round) + "-" + strconv.Itoa(i),
						"image" + strconv.Itoa(i%bound),
					})
				}
			}()

			var failed error
			for range runs {
				if err := do(s); err != nil {
					// A cache divides its bound across its shards and refuses a
					// load whose keys land unevenly, having evicted nothing on
					// the way; that refusal is the store working and it is what
					// TestALoadTooLargeForACacheLeavesTheCacheAsItWas is about.
					// Anything else, and any refusal at all from a store that
					// does not evict, is this property failing.
					if evicts && errors.Is(err, iqkvs.ErrCapacity) {
						break
					}
					failed = err
					break
				}
			}
			stop.Store(true)
			wg.Wait()

			if failed != nil {
				_ = s.Close()
				t.Fatalf("round %d: the whole-store operation returned %v", round, failed)
			}

			// Quiescent from here. What the store will accept now is the whole
			// of what the bound has left, so this is the count and the table
			// held to each other through the front door.
			held, err := s.Len(ctx)
			if err != nil {
				_ = s.Close()
				t.Fatal(err)
			}
			took := 0
			for i := range bound * 4 {
				if err := s.Set(ctx, "after-"+strconv.Itoa(round)+"-"+strconv.Itoa(i), []byte("v")); err != nil {
					break
				}
				took++
			}
			settled, err := s.Len(ctx)
			rejected := s.Stats().Rejected
			_ = s.Close()
			if err != nil {
				t.Fatal(err)
			}

			if evicts {
				if settled > bound {
					t.Fatalf("round %d: a store whose table keeps its own bound of %d settled at %d",
						round, bound, settled)
				}
				if took == 0 {
					t.Fatalf("round %d: a store that evicts refused every one of the %d keys it was then offered",
						round, bound*4)
				}
				continue
			}
			if settled > bound {
				t.Fatalf("round %d: the store settled at %d entries against a bound of %d, having refused %d writes",
					round, settled, bound, rejected)
			}
			if want := bound - held; int64(took) != want {
				t.Fatalf("round %d: the store held %d entries and then took %d more before refusing, want %d: "+
					"it is %d places out, and a store that is out by any is out for ever",
					round, held, took, want, int64(took)-want)
			}
			if settled != bound {
				t.Fatalf("round %d: the store settled at %d after being filled, want the bound of %d",
					round, settled, bound)
			}
		}
	}

	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			built := 0
			for name, base := range map[string]memory.Config{
				"no policy": {MaxEntries: bound},
				"a policy":  {MaxEntries: bound, Eviction: memory.EvictionPolicies()[0]},
			} {
				cfg := base
				cfg.Engine = kind
				for how, build := range map[string]func() replaceableStore{
					"NewReadMostly":      func() replaceableStore { return memory.NewReadMostly(cfg) },
					"NewBalanced":        func() replaceableStore { return memory.NewBalanced(cfg) },
					"NewReadMostlyCache": func() replaceableStore { return memory.NewReadMostlyCache(cfg) },
					"NewBalancedCache":   func() replaceableStore { return memory.NewBalancedCache(cfg) },
				} {
					probe, refused := buildOrRefuseReplaceable(build)
					if refused != "" {
						continue
					}
					built++
					evicts := probe.Descriptor().Retention == iqkvs.MayEvict
					_ = probe.Close()
					for op, r := range replacements {
						t.Run(name+" through "+how+" during "+op, func(t *testing.T) {
							race(t, build, r.rounds, r.runs, r.do, evicts)
						})
					}
				}
			}
			if built == 0 {
				t.Fatalf("%s built no store through any constructor, so it is registered and unreachable", kind)
			}
		})
	}
}

// buildOrRefuseReplaceable is [buildOrRefuse] for the wider interface this
// property needs.
func buildOrRefuseReplaceable(build func() replaceableStore) (s replaceableStore, refused string) {
	defer func() {
		if r := recover(); r != nil {
			s, refused = nil, fmt.Sprint(r)
		}
	}()
	return build(), ""
}

// A load waits for the writes already inside the table before it walks it.
//
// # The property
//
// A load bars new claims, waits for the writes already admitted, walks the
// table to decide what to remove, and swaps. The wait is the whole of what
// makes the walk complete: a write that was inside the table's critical section
// when the bar went up has already been promised a place under the bound, and
// its entry is published inside that section, so a walk that overtakes it does
// not enumerate the entry, the swap does not remove it, and the store finishes
// holding one entry more than its bound for every write that was in that gap.
// Nothing else notices, because the survivor is counted and the count stays
// exact: the store refuses at a bound it is already over.
//
// So what is asserted is what a caller can see. The store is filled after
// everything has gone quiet and what it takes is held against what it was
// already holding, which catches a store that is loose and a store that is
// tight with the same arithmetic.
//
// # What varies and why
//
// The engine varies over every registered kind, because the wait belongs to the
// front end and the critical sections belong to the table. This is the defect
// that made the sweep necessary: the front end used to wait by probing one key
// per value of the hash's shard function, which enters every section of every
// table that locks per shard and a fraction of the sections of the one that
// locks per bucket, whose partitions are a stride over a bucket array that the
// hash's shard function says nothing about. Every registered kind that keeps a
// bound of its own held it under this; the bucket-locked one settled above its
// bound, and does not any more.
// Which section a table locks is now the table's own answer; the case that
// holds each table to it one section at a time is FenceCoversEverySection in
// enginetest.Run, and this is the same property seen from the front door.
//
// The constructor varies over the two that build a store keeping a bound of its
// own. A configuration that names an eviction policy is not run here: such a
// store hands the bound to a table that evicts, the front end's gate stands
// down, and there is no wait to test. TestABoundedStoreKeepsItsBoundAcrossEvery-
// WholeStoreOperation covers those arms, and the bound they keep.
//
// The image is exactly the bound and the store starts empty, because that is
// the only shape in which the window is open. A store already at its bound
// refuses every writer beside the load, so nothing is created while the load is
// reading; a store still filling admits them, and each one still inside the
// table when the walk runs is an entry the image is then stacked on top of. The
// writers only create, and never delete, because a survivor its own writer
// deleted afterwards is a survivor this assertion cannot see.
func TestALoadWaitsForTheWritesInsideTheTableBeforeItWalks(t *testing.T) {
	const (
		bound   = 4096
		rounds  = 24
		writers = 64
	)
	ctx := testutil.CleanupContext(t)
	full := imageOfSize(t, bound)

	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			built := 0
			for how, build := range map[string]func() replaceableStore{
				"NewReadMostly": func() replaceableStore {
					return memory.NewReadMostly(memory.Config{Engine: kind, MaxEntries: bound})
				},
				"NewBalanced": func() replaceableStore {
					return memory.NewBalanced(memory.Config{Engine: kind, MaxEntries: bound})
				},
			} {
				probe, refused := buildOrRefuseReplaceable(build)
				if refused != "" {
					continue
				}
				evicts := probe.Descriptor().Retention == iqkvs.MayEvict
				_ = probe.Close()
				if evicts {
					// Its table keeps the bound by discarding, so the front end
					// claims nothing, bars nothing and waits for nothing.
					continue
				}
				built++
				t.Run(how, func(t *testing.T) {
					for round := range rounds {
						s := build()

						var stop atomic.Bool
						var wg sync.WaitGroup
						for w := range writers {
							wg.Add(1)
							go func() {
								defer wg.Done()
								for i := 0; !stop.Load(); i++ {
									// Not asserted on: which writer got which
									// place is the scheduler's business.
									_ = s.Set(ctx, "racer"+strconv.Itoa(w)+"-"+strconv.Itoa(i), []byte("v"))
								}
							}()
						}
						err := s.LoadImage(ctx, bytes.NewReader(full))
						stop.Store(true)
						wg.Wait()
						if err != nil {
							_ = s.Close()
							t.Fatalf("round %d: loading an image of exactly the bound returned %v", round, err)
						}

						// Quiescent from here.
						held, err := s.Len(ctx)
						if err != nil {
							_ = s.Close()
							t.Fatal(err)
						}
						took := 0
						for i := range bound {
							if err := s.Set(ctx, "after-"+strconv.Itoa(round)+"-"+strconv.Itoa(i), []byte("v")); err != nil {
								break
							}
							took++
						}
						settled, err := s.Len(ctx)
						_ = s.Close()
						if err != nil {
							t.Fatal(err)
						}
						if held > bound {
							t.Fatalf("round %d: the store holds %d entries after loading an image of exactly its bound of %d, "+
								"so %d write(s) that were inside the table survived the walk that was meant to enumerate them",
								round, held, bound, held-bound)
						}
						if want := int64(bound) - held; int64(took) != want {
							t.Fatalf("round %d: the store held %d entries and then took %d more before refusing, want %d",
								round, held, took, want)
						}
						if settled != bound {
							t.Fatalf("round %d: the store settled at %d after being filled, want the bound of %d",
								round, settled, bound)
						}
					}
				})
			}
			if built == 0 {
				t.Skipf("%s builds no store that keeps a bound of its own, so there is no wait here to test", kind)
			}
		})
	}
}
