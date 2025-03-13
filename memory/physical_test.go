package memory_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// physicalStore is the shape the two tests below need from a front end.
//
// Both front ends are asked for it, and every engine kind is run through both,
// because the last four rounds have each turned up something that was true of
// one table and not the others under a front end that had just been corrected.
type physicalStore interface {
	Set(ctx context.Context, key string, value []byte) error
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	DeleteMany(ctx context.Context, keys []string) error
	AtomicDeleteMany(ctx context.Context, keys []string) error
	Len(ctx context.Context) (int64, error)
	Stats() iqkvs.Stats
	Close() error
}

// physicalCase is one engine kind built through one front end, over a clock the
// test drives.
type physicalCase struct {
	name  string
	kind  memory.EngineKind
	store physicalStore
	clock *kvtest.Clock
	// evicts says the table keeps the bound by discarding entries rather than
	// by refusing writes, which is a different outcome for the same workload
	// and so a different assertion.
	evicts bool
}

// physicalCases builds every engine kind that can serve, through both front
// ends, bounded at n and over a clock the test drives.
//
// The two settings it forces are the state under examination rather than a
// convenience: an injected clock puts entries past their deadline at an instant
// the test chooses, and a sweep interval of an hour means no pass can have run,
// so the entries are still physically there when the test acts on them. One
// shard makes the bound exact, because a bound is divided across the shards and
// with sixty-four of them a store bounded at eight holds at most one entry in
// each.
func physicalCases(t *testing.T, n int64) []physicalCase {
	t.Helper()
	var out []physicalCase
	for _, kind := range memory.EngineKinds() {
		build := func(c *kvtest.Clock) memory.Config {
			cfg := memory.Config{
				Engine:     kind,
				Shards:     1,
				MaxEntries: n,
				Clock:      clockAdapter{c},
				Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
			}
			if cfg.Validate(memory.EngineStriped) != nil {
				// The kind discards entries, so it must be told what to
				// discard. Which kind that is comes from Validate rather than
				// from a name written here, so a second evicting candidate is
				// covered on the day it is registered.
				cfg.Eviction = memory.EvictionPolicies()[0]
			}
			return cfg
		}
		for _, fe := range []struct {
			name string
			role memory.EngineKind
			open func(memory.Config) physicalStore
		}{
			{"read-mostly", memory.EngineCOW, func(c memory.Config) physicalStore { return memory.NewReadMostly(c) }},
			{"balanced", memory.EngineStriped, func(c memory.Config) physicalStore { return memory.NewBalanced(c) }},
		} {
			c := kvtest.NewClock()
			cfg := build(c)
			if cfg.Validate(fe.role) != nil {
				// Not every kind can serve every role; the role's own tests
				// cover which, and this one covers the ones that can.
				continue
			}
			s := fe.open(cfg)
			t.Cleanup(func() { _ = s.Close() })
			out = append(out, physicalCase{
				name:   kind.String() + "/" + fe.name,
				kind:   kind,
				store:  s,
				clock:  c,
				evicts: cfg.Eviction != "",
			})
		}
	}
	if len(out) == 0 {
		t.Fatal("no engine kind could be built, so nothing was checked")
	}
	return out
}

// A batch that names one key twice takes one place under the bound.
//
// The store moves its count by what each position of a batch reports about the
// slot, so a table that hands the later occurrences of a repeated key the state
// from before the batch moves the count once per occurrence where one slot
// changed hands. It goes wrong in both directions and neither shows up in Len.
// One engine lost a place per repeated write, so a store bounded at eight
// holding one entry took six of the seven places it had left; two gave the same
// place back per repeated delete, so a store bounded at eight finished holding
// nine entries and went on climbing. The table half of this is held in
// enginetest.Run, which every candidate runs; this is the outcome a caller sees
// and it is asked of every kind through both front ends.
//
// The store is filled to refusal afterwards rather than having its count read,
// because how many keys a bounded store will still take is the only thing a
// caller can act on, and it is wrong in whichever direction the count drifted.
//
// See [physicalCases] for why this is not the default configuration.
func TestABatchThatNamesOneKeyTwiceTakesOnePlace(t *testing.T) {
	const bound = 8
	ctx := context.Background()

	scenarios := []struct {
		name string
		// run performs the batch under examination and returns how many places
		// the store should have left afterwards.
		run func(t *testing.T, tc physicalCase) int
	}{
		{"SetMany", func(t *testing.T, tc physicalCase) int {
			items := []iqkvs.SetItem{{Key: "k", Value: []byte("a")}, {Key: "k", Value: []byte("b")}}
			if err := tc.store.SetMany(ctx, items); err != nil {
				t.Fatal(err)
			}
			return bound - 1
		}},
		{"AtomicSetMany", func(t *testing.T, tc physicalCase) int {
			items := []iqkvs.SetItem{{Key: "k", Value: []byte("a")}, {Key: "k", Value: []byte("b")}}
			if err := tc.store.AtomicSetMany(ctx, items); err != nil {
				t.Fatal(err)
			}
			return bound - 1
		}},
		{"DeleteMany", func(t *testing.T, tc physicalCase) int {
			seedTwoKeys(t, tc)
			if err := tc.store.DeleteMany(ctx, []string{"a", "a", "a"}); err != nil {
				t.Fatal(err)
			}
			return bound - 1
		}},
		{"AtomicDeleteMany", func(t *testing.T, tc physicalCase) int {
			seedTwoKeys(t, tc)
			if err := tc.store.AtomicDeleteMany(ctx, []string{"a", "a", "a"}); err != nil {
				t.Fatal(err)
			}
			return bound - 1
		}},
		{"AtomicDeleteManyOverAnEntryNobodyCanSee", func(t *testing.T, tc physicalCase) int {
			if err := tc.store.Set(ctx, "permanent", []byte("v")); err != nil {
				t.Fatal(err)
			}
			if err := tc.store.SetTTL(ctx, "doomed", []byte("v"), time.Minute); err != nil {
				t.Fatal(err)
			}
			tc.clock.Advance(2 * time.Minute)
			if n := tc.store.Stats().Entries; n != 2 {
				t.Fatalf("the store is physically holding %d entries, want 2: nothing has swept the "+
					"expired one yet, so this test is not in the state it is about", n)
			}
			if err := tc.store.AtomicDeleteMany(ctx, []string{"doomed", "doomed"}); err != nil {
				t.Fatal(err)
			}
			return bound - 1
		}},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			for _, tc := range physicalCases(t, bound) {
				t.Run(tc.name, func(t *testing.T) {
					left := sc.run(t, tc)
					if tc.evicts {
						// A table that keeps the bound by discarding entries
						// never refuses, so what it is held to is that it
						// settles at the bound rather than above it.
						fillWithoutRefusal(t, tc, bound)
						if n := tc.store.Stats().Entries; n != bound {
							t.Errorf("an evicting store is holding %d entries against a bound of %d",
								n, bound)
						}
						return
					}
					took := fillUntilRefused(t, tc, bound+1)
					if took != left {
						t.Errorf("the store took %d more keys and then refused, want %d: the batch "+
							"was counted %d place(s) away from the one slot it moved",
							took, left, took-left)
					}
					if n := tc.store.Stats().Entries; n != bound {
						t.Errorf("the store is physically holding %d entries against a bound of %d",
							n, bound)
					}
					if n, err := tc.store.Len(ctx); err != nil || n != bound {
						t.Errorf("Len is %d (err %v), want the bound of %d", n, err, bound)
					}
				})
			}
		})
	}
}

// seedTwoKeys writes two permanent keys, so that a batch of deletions has
// something to delete and the store is never empty.
func seedTwoKeys(t *testing.T, tc physicalCase) {
	t.Helper()
	for _, k := range []string{"a", "b"} {
		if err := tc.store.Set(context.Background(), k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
}

// fillUntilRefused writes fresh keys until the store refuses one, and reports
// how many it took. It gives up after limit keys, so a store whose bound has
// stopped biting fails rather than runs for ever.
func fillUntilRefused(t *testing.T, tc physicalCase, limit int) int {
	t.Helper()
	ctx := context.Background()
	for i := range limit {
		err := tc.store.Set(ctx, "fresh"+strconv.Itoa(i), []byte("v"))
		if errors.Is(err, iqkvs.ErrCapacity) {
			return i
		}
		if err != nil {
			t.Fatalf("writing fresh key %d: %v", i, err)
		}
	}
	t.Fatalf("the store took %d fresh keys and never refused one, so its bound has stopped biting "+
		"altogether", limit)
	return 0
}

// fillWithoutRefusal writes n fresh keys and fails if any of them is refused,
// which is what an evicting store promises.
func fillWithoutRefusal(t *testing.T, tc physicalCase, n int64) {
	t.Helper()
	ctx := context.Background()
	for i := range int(n) {
		if err := tc.store.Set(ctx, "fresh"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatalf("an evicting store refused fresh key %d: %v", i, err)
		}
	}
}

// A write over the store's own expired entry is admitted rather than refused.
//
// The slot is already occupied, so the write needs no room at all, and the
// admission callback is now told so: [engine.UpdateFunc] carries the physical
// view alongside the visible one, which is the view a decision about space has
// to be taken on. Before it did, this write was refused inside the table's
// critical section, the store reclaimed to withdraw the refusal and tried
// again. The outcome was the same and the route was not, and the route is
// visible to a caller: the reclamation counted every entry it took under
// Stats().Expired and announced each one to subscribers, where reusing the slot
// counts and announces nothing.
//
// A table that keeps its own bound by evicting is left out, because the store's
// admission gate stands down for one of those and the reclamation is then the
// table's own business rather than this front end's; newStore says so.
//
// See [physicalCases] for why this is not the default configuration.
func TestAWriteOverAnExpiredEntryNeitherRefusesNorReclaims(t *testing.T) {
	const bound = 4
	ctx := context.Background()

	for _, tc := range physicalCases(t, bound) {
		if tc.evicts {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			for i := range bound {
				if err := tc.store.SetTTL(ctx, key(i), []byte("v"), time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			tc.clock.Advance(2 * time.Minute)
			if n := tc.store.Stats().Entries; n != bound {
				t.Fatalf("the store is physically holding %d entries, want the %d it is meant to be "+
					"full of", n, bound)
			}
			before := tc.store.Stats()

			for i := range bound {
				if err := tc.store.Set(ctx, key(i), []byte("w")); err != nil {
					t.Fatalf("rewriting key %d, which is already holding one of the %d slots: %v",
						i, bound, err)
				}
			}

			after := tc.store.Stats()
			if after.Expired != before.Expired {
				t.Errorf("the store reclaimed %d entries to make room for writes that reused the "+
					"slots they were already in; a subscriber was told each of them expired",
					after.Expired-before.Expired)
			}
			if after.Rejected != before.Rejected {
				t.Errorf("the store counted %d rejections for writes it went on to accept",
					after.Rejected-before.Rejected)
			}
			if n, err := tc.store.Len(ctx); err != nil || n != bound {
				t.Errorf("Len is %d (err %v) after the store's own keys were rewritten permanent, "+
					"want %d", n, err, bound)
			}
			if n := tc.store.Stats().Entries; n != bound {
				t.Errorf("the store is physically holding %d entries, want %d", n, bound)
			}
		})
	}
}

// What a bounded store pays to write over its own entry.
//
// The expired arm is the path the widened seam removes rather than adds. The
// slot is already occupied, so the write needs no room; while the admission
// callback could only see that the entry was invisible, it refused, the store
// reclaimed the shard the write was aimed at and tried the write again, and
// every write of this shape paid for all three. Now the callback is told the
// slot is occupied and the write goes straight through.
//
// Each arm asserts the state it is named for, before the timed loop and after
// it. The expired arm requires a slot per key and none of them visible on the
// way in, and requires nothing visible and no growth on the way out; the live
// arm requires every one of them visible at both ends. An arm that drifted into
// the other state would be measuring the other branch and stops rather than
// reporting a number for the path it is named after.
//
// Each arm also reports how many entries the store reclaimed per write. That is
// the discriminator between the two routes as well as a rate: a write that
// reuses the slot it is aimed at reclaims nothing, and a write that is refused
// and then withdraws the refusal reclaims whatever the pass gave back. It is
// reported rather than asserted because it is the number under examination, and
// a benchmark that required it to be zero could not be run against the route
// this replaced.
//
// The clock is exact rather than coarse so that an expiry of one nanosecond has
// really passed by the next iteration; a coarse clock rounds it up to the tick
// and the expired arm quietly becomes the live one.
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkAWriteUnderABoundOverItsOwnEntry(b *testing.B) {
	const bound = 4096
	ctx := context.Background()

	for _, fe := range []struct {
		name string
		open func(memory.Config) expiringStore
	}{
		{"read-mostly", func(c memory.Config) expiringStore { return memory.NewReadMostly(c) }},
		{"balanced", func(c memory.Config) expiringStore { return memory.NewBalanced(c) }},
	} {
		b.Run(fe.name, func(b *testing.B) {
			for _, arm := range []struct {
				name string
				ttl  time.Duration
				// visible is how many of the store's own entries an operation
				// can see once the seeding is done, which is what tells the two
				// arms apart.
				visible int64
			}{
				{"expired", time.Nanosecond, 0},
				{"live", time.Hour, bound},
			} {
				b.Run(arm.name, func(b *testing.B) {
					s := fe.open(memory.Config{
						MaxEntries: bound,
						Expiration: memory.ExpirationConfig{
							ClockResolution: -1,
							// An interval no run reaches, so a background pass
							// is never what these writes are queueing behind.
							SweepInterval: time.Hour,
						},
					})
					defer func() { _ = s.Close() }()

					for i := range bound {
						if err := s.SetTTL(ctx, key(i), []byte("v"), arm.ttl); err != nil {
							b.Fatal(err)
						}
					}
					requireArmState(b, ctx, s, bound, arm.visible, "before the timed loop")
					before := s.Stats().Expired

					iterations := 0
					b.ReportAllocs()
					b.ResetTimer()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if err := s.SetTTL(ctx, key(i%bound), []byte("v"), arm.ttl); err != nil {
							b.Fatal(err)
						}
						iterations++
					}
					b.StopTimer()

					b.StopTimer()

					requireArmState(b, ctx, s, bound, arm.visible, "after the timed loop")
					if iterations > 0 {
						b.ReportMetric(float64(s.Stats().Expired-before)/float64(iterations),
							"reclaims/op")
					}
				})
			}
		})
	}
}

// requireArmState holds one arm of [BenchmarkAWriteUnderABoundOverItsOwnEntry]
// to the state its name claims, so that an arm which drifted into the other
// branch stops rather than reporting a number for a path it did not take.
//
// The store may hold fewer slots than the bound while a route that refuses and
// then reclaims is in use, because such a pass gives back entries the write was
// not aimed at. It may never hold more, and what an operation can see may never
// be anything but the arm's own figure: that is what separates writing over an
// entry nobody can see from writing over a live one.
func requireArmState(b *testing.B, ctx context.Context, s expiringStore, bound, visible int64, when string) {
	b.Helper()
	if n := s.Stats().Entries; n > bound {
		b.Fatalf("%s the store is holding %d slots against a bound of %d", when, n, bound)
	}
	n, err := s.Len(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if n != visible {
		b.Fatalf("%s Len is %d, want %d: this arm is in the other branch's state", when, n, visible)
	}
}
