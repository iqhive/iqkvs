package memory_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
)

// A cache store is whichever of the two bounded front ends a test is exercising.
//
// The two constructors resolve to the same table today, so every property below
// is asserted against both rather than against whichever one was written first:
// that is what would catch one of them being wired differently, which is the
// only way they could ever disagree.
type cacheStore interface {
	iqkvs.Store

	SetString(ctx context.Context, key, value string) error
	GetString(ctx context.Context, key string) (string, bool, error)
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error]
	Len(ctx context.Context) (int64, error)
	Descriptor() iqkvs.Descriptor
	Stats() iqkvs.Stats
}

// caches returns one store from each bounded constructor, built alike.
//
// It is a function rather than a table for the reason the package's own
// EngineKinds is: a package-level slice is mutable global state whatever the
// intention, and a test that appended to it would change what every later test
// saw.
func caches(cfg memory.Config) []struct {
	name  string
	store cacheStore
} {
	return []struct {
		name  string
		store cacheStore
	}{
		{"read-mostly", memory.NewReadMostlyCache(cfg)},
		{"balanced", memory.NewBalancedCache(cfg)},
	}
}

// oneShard is the configuration every counting test below uses.
//
// A single shard is what makes the arithmetic exact. The bound is divided
// across the shards, so with the default shard count a store bounded at eight
// entries holds at most one entry in each of sixty-four shards, and how many
// evictions a run of writes causes then depends on how the hash spread the keys.
// With one shard, a write that finds the shard full evicts exactly one entry,
// so the number of evictions is the number of writes past the bound and a test
// can assert it rather than assert that it is roughly right.
func oneShard(maxEntries int64) memory.Config {
	return memory.Config{Shards: 1, MaxEntries: maxEntries}
}

func key(i int) string { return "k" + strconv.Itoa(i) }

// A bounded store evicts to make room; it does not refuse the write. That
// distinction is the whole of bounded mode, and it is not free to get right:
// the store's own admission gate refuses a new entry once the store holds
// MaxEntries of them, it fires inside the same shard lock and before the table
// is ever asked to make room, and a cache that left it switched on would reject
// every new key while its policy sat underneath with victims to offer. Counting
// the rejections as well as the evictions is what tells the two apart, because
// a store that rejected everything past the bound would also report the right
// number of entries.
func TestACacheEvictsRatherThanRefusingAWriteAtItsBound(t *testing.T) {
	t.Parallel()

	const bound, writes = 8, 20

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx := context.Background()

				count := writes
				for i := 0; i < count; i++ {

					if err := c.store.SetString(ctx, key(i), "v"); err != nil {
						t.Fatalf("write %d of %d was refused: %v", i+1, writes, err)
					}

				}

				st := c.store.Stats()
				if st.Rejected != 0 {
					t.Errorf("the store rejected %d writes; a cache makes room instead of refusing", st.Rejected)
				}
				if want := uint64(writes - bound); st.Evicted != want {
					t.Errorf("the store evicted %d entries, want %d: every write past the bound displaces exactly one",
						st.Evicted, want)
				}

				n, err := c.store.Len(ctx)
				if err != nil {
					t.Fatalf("Len: %v", err)
				}
				if n != bound {
					t.Errorf("the store holds %d entries, want %d: the bound is the promise", n, bound)
				}
			})
		}
	}
}

// An overwrite is not a new entry, so a full cache must absorb one without
// discarding anything. Getting this wrong would make a store that rewrites the
// same small key set churn through its contents while never exceeding its
// bound, and the entry count would look perfectly healthy throughout.
func TestOverwritingAKeyInAFullCacheEvictsNothing(t *testing.T) {
	t.Parallel()

	const bound = 8

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx := context.Background()

				count2 := bound
				for i := 0; i < count2; i++ {

					if err := c.store.SetString(ctx, key(i), "v"); err != nil {
						t.Fatalf("filling the store: %v", err)
					}

				}

				if got := c.store.Stats().Evicted; got != 0 {
					t.Fatalf("filling the store to its bound evicted %d entries, want none", got)
				}

				for remaining := 3; remaining > 0; remaining-- {

					count3 := bound
					for i := 0; i < count3; i++ {

						if err := c.store.SetString(ctx, key(i), "w"); err != nil {
							t.Fatalf("overwriting: %v", err)
						}

					}

				}

				if got := c.store.Stats().Evicted; got != 0 {
					t.Errorf("rewriting the keys already stored evicted %d entries, want none", got)
				}

				count4 := bound
				for i := 0; i < count4; i++ {

					v, ok, err := c.store.GetString(ctx, key(i))
					if err != nil || !ok {
						t.Fatalf("%s is gone after being rewritten (ok=%v, err=%v)", key(i), ok, err)
					}
					if v != "w" {
						t.Errorf("%s reads back %q, want the rewritten value", key(i), v)
					}

				}

			})
		}
	}
}

// The descriptor is how a caller who cannot lose a key finds out, and the three
// fields bounded mode changes are the three this checks. A store arrives in a
// program of any size as an iqkvs.Store from somewhere else, so the constructor's
// name is not available at the point where the decision has to be made.
func TestACacheDescribesItselfAsACacheThatMayEvict(t *testing.T) {
	t.Parallel()

	const bound = 512

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				d := c.store.Descriptor()

				if d.Retention != iqkvs.MayEvict {
					t.Errorf("retention is %v, want %v: this store discards entries on its own",
						d.Retention, iqkvs.MayEvict)
				}
				if d.Profile != iqkvs.ProfileCache {
					t.Errorf("profile is %v, want %v: values may disappear through intentional eviction",
						d.Profile, iqkvs.ProfileCache)
				}
				if d.Limits.MaxEntries != bound {
					t.Errorf("the published entry limit is %d, want %d: a bound that is kept but not "+
						"published is one a caller cannot plan against", d.Limits.MaxEntries, bound)
				}
				if d.Capabilities&iqkvs.CapSnapshot != 0 {
					t.Error("the descriptor claims snapshots, which the evicting table cannot produce")
				}
			})
		}
	}
}

// iqkvs.Require is the mechanism a caller who requires no eviction uses, and it
// reads the descriptor rather than the method set. This checks both directions,
// because a check that only ever fails would also pass if the requirement were
// never satisfiable.
func TestRequireNoEvictionRefusesACacheAndAcceptsAnUnboundedStore(t *testing.T) {
	t.Parallel()

	req := iqkvs.Requirements{NoEviction: true}

	for _, c := range caches(oneShard(512)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				err := iqkvs.Require(c.store, req)
				if err == nil {
					t.Fatal("a caller who requires no eviction was handed an evicting store without being told")
				}
				if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
					t.Errorf("the refusal is %v, which does not unwrap to ErrRequirementsNotMet", err)
				}
			})
		}
	}

	for _, s := range []struct {
		name  string
		store iqkvs.Store
	}{
		{"read-mostly", memory.NewReadMostly(memory.Config{})},
		{"balanced", memory.NewBalanced(memory.Config{})},
	} {
		s := s
		{
			t.Run("unbounded/"+s.name, func(t *testing.T) {
				if err := iqkvs.Require(s.store, req); err != nil {
					t.Errorf("a store that never evicts was refused: %v", err)
				}
			})
		}
	}
}

// A caller who leaves the bound and the policy unset has still asked for a
// cache, because that is what the constructor's name means, so both are filled
// in rather than demanded. What matters is that the store runs the policy its
// descriptor names and keeps the bound its descriptor publishes: a store that
// defaulted the two independently could report one and keep the other.
func TestACacheFillsInTheBoundAndThePolicyItWasNotGiven(t *testing.T) {
	t.Parallel()

	for _, c := range caches(memory.Config{}) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				d := c.store.Descriptor()
				if d.Limits.MaxEntries != bounded.DefaultMaxEntries {
					t.Errorf("the published entry limit is %d, want the table's own default of %d",
						d.Limits.MaxEntries, bounded.DefaultMaxEntries)
				}
				if !strings.Contains(d.Implementation, bounded.DefaultPolicy) {
					t.Errorf("the implementation is %q, which does not name the default policy %q",
						d.Implementation, bounded.DefaultPolicy)
				}
			})
		}
	}
}

// A cache constructor and a non-evicting engine are a caller who has asked for
// two incompatible things, and the failure has to be at construction. A store
// that quietly kept every key while its descriptor said it might drop them
// would be wrong in the one direction nobody checks for.
func TestACacheConstructorRefusesANonEvictingEngine(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		build func(memory.Config)
	}{
		{"read-mostly", func(cfg memory.Config) { memory.NewReadMostlyCache(cfg) }},
		{"balanced", func(cfg memory.Config) { memory.NewBalancedCache(cfg) }},
	} {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				defer func() {
					if recover() == nil {
						t.Error("a cache constructor accepted an engine that never evicts")
					}
				}()
				tc.build(memory.Config{Engine: memory.EngineStriped, MaxEntries: 8})
			})
		}
	}
}

// --- eviction on the watch stream -------------------------------------------

// An eviction is not a deletion and not an expiry. A subscriber that saw a
// deletion would conclude somebody asked for the key to go, which is the
// opposite of what happened: the key was not supposed to go away, and it did.
//
// Exactly once per evicted entry is the property, so this checks the count
// against what the store says it evicted and checks the keys against what is
// actually missing. A count alone would pass if one entry were announced twice
// and another not at all.
func TestEvictionReachesTheWatchStreamOncePerEvictedEntry(t *testing.T) {
	t.Parallel()

	const bound, writes = 8, 20

	for _, c := range caches(oneShard(bound)) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				// Subscribing registers the subscriber before Watch returns, so
				// every event below is published into a ring that already exists.
				// The buffer is larger than the run so that nothing is dropped:
				// this test is about what is published, not about what a slow
				// subscriber loses.
				seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 4 * writes})

				count5 := writes
				for i := 0; i < count5; i++ {

					if err := c.store.SetString(ctx, key(i), "v"+strconv.Itoa(i)); err != nil {
						t.Fatalf("write %d: %v", i+1, err)
					}

				}

				// One put per write, and one eviction per write past the bound.
				events := drain(ctx, t, seq, writes+(writes-bound))

				evicted := map[string]int{}
				for _, e := range events {
					switch e.Type {
					case iqkvs.EventEvict:
						evicted[e.Key]++
						if len(e.Prev) == 0 {
							t.Errorf("the eviction of %s carried no previous value, so a subscriber "+
								"cannot see what it lost", e.Key)
						}
					case iqkvs.EventDelete, iqkvs.EventExpire:
						t.Errorf("%s was reported as %v; an entry the policy chose is an eviction",
							e.Key, e.Type)
					case iqkvs.EventPut, iqkvs.EventLagged, iqkvs.EventReset, iqkvs.EventResyncRequired:
					}
				}

				if got := uint64(len(evicted)); got != c.store.Stats().Evicted {
					t.Errorf("%d keys were announced as evicted but the store evicted %d",
						got, c.store.Stats().Evicted)
				}
				for k, n := range evicted {
					if n != 1 {
						t.Errorf("%s was announced as evicted %d times, want once", k, n)
					}
				}

				count6 :=

					// The announcement and the store must agree about which keys went.
					writes
				for i := 0; i < count6; i++ {

					_, present, err := c.store.GetString(ctx, key(i))
					if err != nil {
						t.Fatalf("reading back %s: %v", key(i), err)
					}
					if _, announced := evicted[key(i)]; announced == present {
						t.Errorf("%s: present=%v but announced as evicted=%v", key(i), present, announced)
					}

				}

			})
		}
	}
}

// The batch path is a second copy of the reasoning the single-key path already
// got right, and in this package a defect that lives only in a batch path has
// been found four separate times. An atomic batch does not evict through the
// same code as a single write does: it prices the whole plan first and reserves
// room for all of it at once, so the eviction that a batch causes has its own
// call site and needs its own test.
func TestEvictionFromABatchReachesTheWatchStream(t *testing.T) {
	t.Parallel()

	const bound, added = 8, 4

	for _, atomicBatch := range []bool{false, true} {
		atomicBatch := atomicBatch
		{
			name := "SetMany"
			if atomicBatch {
				name = "AtomicSetMany"
			}
			t.Run(name, func(t *testing.T) {
				for _, c := range caches(oneShard(bound)) {
					c := c
					{
						t.Run(c.name, func(t *testing.T) {
							ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							defer cancel()

							count7 :=

								// The store is filled one key at a time, so that every
								// eviction the batch causes is the batch's own.
								bound
							for i := 0; i < count7; i++ {

								if err := c.store.SetString(ctx, key(i), "v"); err != nil {
									t.Fatalf("filling the store: %v", err)
								}

							}

							if got := c.store.Stats().Evicted; got != 0 {
								t.Fatalf("filling the store to its bound evicted %d entries, want none", got)
							}

							seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 64})

							items := make([]iqkvs.SetItem, added)
							for i := range items {
								items[i] = iqkvs.SetItem{Key: key(bound + i), Value: []byte("b")}
							}
							write := c.store.SetMany
							if atomicBatch {
								write = c.store.AtomicSetMany
							}
							if err := write(ctx, items); err != nil {
								t.Fatalf("the batch was refused: %v", err)
							}

							events := drain(ctx, t, seq, added+added)

							evicted := map[string]int{}
							for _, e := range events {
								if e.Type == iqkvs.EventEvict {
									evicted[e.Key]++
								}
							}
							if len(evicted) != added {
								t.Errorf("the batch added %d keys to a full store and announced %d evictions, want %d",
									added, len(evicted), added)
							}
							for k, n := range evicted {
								if n != 1 {
									t.Errorf("%s was announced as evicted %d times, want once", k, n)
								}
							}
							if got := c.store.Stats().Evicted; got != uint64(added) {
								t.Errorf("the store counted %d evictions, want %d", got, added)
							}
						})
					}
				}
			})
		}
	}
}

// Concurrent writers are what the bound has to hold under, and the callback that
// publishes an eviction runs inside the shard's write lock while the subscriber
// reads from another goroutine. This exists mainly to be run under the race
// detector: the assertion at the end is weak on purpose, because with several
// writers no exact count is available, and the property that matters here is
// that the bound holds and nothing races.
func TestACacheKeepsItsBoundUnderConcurrentWriters(t *testing.T) {
	t.Parallel()

	const bound, writers, each = 64, 8, 200

	for _, c := range caches(memory.Config{Shards: 4, MaxEntries: bound}) {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true})
				watching := make(chan struct{})
				go func() {
					defer close(watching)

					advance, finish := sequtil.

						// Draining is the point: a subscriber that never reads
						// would only exercise the ring overflowing.
						Pull2(seq)
					defer finish()
					for {
						_, _, available := advance()
						if !available {
							break
						}
						{

							_ = 0
						}
					}
					finish()

				}()

				var wg sync.WaitGroup

				count8 := writers
				for w := 0; w < count8; w++ {
					w := w
					wg.Add(1)
					go func() {
						defer wg.Done()

						count9 := each
						for i := 0; i < count9; i++ {

							if err := c.store.SetString(ctx, key(w*each+i), "v"); err != nil {
								t.Errorf("writer %d: %v", w, err)
								return
							}

						}

					}()

				}

				wg.Wait()
				cancel()
				<-watching

				n, err := c.store.Len(context.Background())
				if err != nil {
					t.Fatalf("Len: %v", err)
				}
				if n > bound {
					t.Errorf("the store holds %d entries, above its bound of %d", n, bound)
				}
				if got := c.store.Stats().Evicted; got == 0 {
					t.Error("writing far more keys than the bound evicted nothing")
				}
			})
		}
	}
}

// drain reads want events from a subscription, or fails.
//
// It stops at want rather than reading to the end because a live subscription
// has no end: the alternative is waiting for a timeout on every call, which
// would put seconds into a test that has nothing to wait for.
func drain(ctx context.Context, t *testing.T, seq iqkvs.PairVisitor[iqkvs.Event, error], want int) []iqkvs.Event {
	t.Helper()

	events := make([]iqkvs.Event, 0, want)

	advance2, finish2 := sequtil.Pull2(seq)
	defer finish2()
	for {
		e, err, available2 := advance2()
		if !available2 {
			break
		}

		if err != nil {
			t.Fatalf("the subscription failed after %d of %d events: %v", len(events), want, err)
		}
		if e.Type == iqkvs.EventLagged {
			t.Fatalf("the subscriber lost %d events; the buffer is too small for this test", e.Dropped)
		}
		events = append(events, e)
		if len(events) == want {
			return events
		}

	}
	finish2()

	if err := ctx.Err(); err != nil {
		t.Fatalf("only %d of %d events arrived before the subscription ended: %v", len(events), want, err)
	}
	t.Fatalf("the subscription ended after %d of %d events", len(events), want)
	return nil
}
