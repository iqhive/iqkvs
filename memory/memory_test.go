package memory_test

import (
	"errors"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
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
	}, kvtest.WithClock(clock))
}

func TestBalancedConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return memory.NewBalanced(memory.Config{
			Clock:      clockAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	}, kvtest.WithClock(clock))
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
	}, kvtest.WithClock(clock))
}

// The promise the whole package rests on: a store that never sets an expiry
// starts nothing in the background.
func TestNoGoroutineUntilExpiryIsUsed(t *testing.T) {
	before := runtime.NumGoroutine()

	s := memory.NewReadMostly(memory.Config{})
	ctx := testContext(t)

	count := 100
	for i := 0; i < count; i++ {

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

	ctx := testContext(t)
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

	ctx := testContext(t)
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	before := s.Stats()

	for remaining := 10_000; remaining > 0; remaining-- {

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

	ctx := testContext(t)
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for remaining2 := 10; remaining2 > 0; remaining2-- {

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
	ctx := testContext(t)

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
	ctx := testContext(t)

	count2 := 3
	for i := 0; i < count2; i++ {

		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}

	}

	err := s.Set(ctx, "one-too-many", []byte("v"))
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("a write past the limit returned %v, want ErrCapacity", err)
	}

	count3 :=

		// Nothing was discarded to make room: the store rejects rather than
		// evicting, which is why its descriptor still says it does not evict.
		3
	for i := 0; i < count3; i++ {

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
		cfg := cfg
		{
			t.Run(name, func(t *testing.T) {
				defer func() {
					if recover() == nil {
						t.Error("the constructor accepted a configuration that cannot work")
					}
				}()
				memory.NewReadMostly(cfg)
			})
		}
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
	ctx := testContext(t)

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
