package memory_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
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
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	GetString(ctx context.Context, key string) (string, bool, error)
	Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error]
	LoadImage(ctx context.Context, r io.Reader) error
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
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			for i := range writes {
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

// An overwrite is not a new entry, so a full cache must absorb one without
// discarding anything. Getting this wrong would make a store that rewrites the
// same small key set churn through its contents while never exceeding its
// bound, and the entry count would look perfectly healthy throughout.
func TestOverwritingAKeyInAFullCacheEvictsNothing(t *testing.T) {
	t.Parallel()

	const bound = 8

	for _, c := range caches(oneShard(bound)) {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			for i := range bound {
				if err := c.store.SetString(ctx, key(i), "v"); err != nil {
					t.Fatalf("filling the store: %v", err)
				}
			}
			if got := c.store.Stats().Evicted; got != 0 {
				t.Fatalf("filling the store to its bound evicted %d entries, want none", got)
			}

			for range 3 {
				for i := range bound {
					if err := c.store.SetString(ctx, key(i), "w"); err != nil {
						t.Fatalf("overwriting: %v", err)
					}
				}
			}

			if got := c.store.Stats().Evicted; got != 0 {
				t.Errorf("rewriting the keys already stored evicted %d entries, want none", got)
			}
			for i := range bound {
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

// The descriptor is how a caller who cannot lose a key finds out, and the three
// fields bounded mode changes are the three this checks. A store arrives in a
// program of any size as an iqkvs.Store from somewhere else, so the constructor's
// name is not available at the point where the decision has to be made.
func TestACacheDescribesItselfAsACacheThatMayEvict(t *testing.T) {
	t.Parallel()

	const bound = 512

	for _, c := range caches(oneShard(bound)) {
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

// iqkvs.Require is the mechanism a caller who requires no eviction uses, and it
// reads the descriptor rather than the method set. This checks both directions,
// because a check that only ever fails would also pass if the requirement were
// never satisfiable.
func TestRequireNoEvictionRefusesACacheAndAcceptsAnUnboundedStore(t *testing.T) {
	t.Parallel()

	req := iqkvs.Requirements{NoEviction: true}

	for _, c := range caches(oneShard(512)) {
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

	for _, s := range []struct {
		name  string
		store iqkvs.Store
	}{
		{"read-mostly", memory.NewReadMostly(memory.Config{})},
		{"balanced", memory.NewBalanced(memory.Config{})},
	} {
		t.Run("unbounded/"+s.name, func(t *testing.T) {
			if err := iqkvs.Require(s.store, req); err != nil {
				t.Errorf("a store that never evicts was refused: %v", err)
			}
		})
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
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// Subscribing registers the subscriber before Watch returns, so
			// every event below is published into a ring that already exists.
			// The buffer is larger than the run so that nothing is dropped:
			// this test is about what is published, not about what a slow
			// subscriber loses.
			seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 4 * writes})

			for i := range writes {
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

			// The announcement and the store must agree about which keys went.
			for i := range writes {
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
		name := "SetMany"
		if atomicBatch {
			name = "AtomicSetMany"
		}
		t.Run(name, func(t *testing.T) {
			for _, c := range caches(oneShard(bound)) {
				t.Run(c.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()

					// The store is filled one key at a time, so that every
					// eviction the batch causes is the batch's own.
					for i := range bound {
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
		})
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
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true})
			watching := make(chan struct{})
			go func() {
				defer close(watching)
				for range seq {
					// Draining is the point: a subscriber that never reads
					// would only exercise the ring overflowing.
					_ = 0
				}
			}()

			var wg sync.WaitGroup
			for w := range writers {
				goutil.StartGroup(&wg, func() {
					for i := range each {
						if err := c.store.SetString(ctx, key(w*each+i), "v"); err != nil {
							t.Errorf("writer %d: %v", w, err)
							return
						}
					}
				})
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

// drain reads want events from a subscription, or fails.
//
// It stops at want rather than reading to the end because a live subscription
// has no end: the alternative is waiting for a timeout on every call, which
// would put seconds into a test that has nothing to wait for.
func drain(ctx context.Context, t *testing.T, seq iter.Seq2[iqkvs.Event, error], want int) []iqkvs.Event {
	t.Helper()

	events := make([]iqkvs.Event, 0, want)
	for e, err := range seq {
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
	if err := ctx.Err(); err != nil {
		t.Fatalf("only %d of %d events arrived before the subscription ended: %v", len(events), want, err)
	}
	t.Fatalf("the subscription ended after %d of %d events", len(events), want)
	return nil
}

// --- the batch that could never fit -----------------------------------------

// A bounded table makes room for an atomic batch by evicting until the batch's
// new entries fit, and finds out that they never will by running out of entries
// to evict. What that leaves behind is the failure this protects against: an
// operation that reports it wrote nothing, having emptied the shard it was
// aimed at. An atomic batch promises that a failure leaves no trace, and an
// eviction is the one thing it cannot put back, because the policy has already
// forgotten the entry.
//
// One shard, so the arithmetic is exact: the shard's capacity is the whole
// bound, and a batch of one key more than that can never fit however much is
// discarded for it.
func TestAnAtomicBatchTooLargeForTheStoreIsRefusedBeforeItEvicts(t *testing.T) {
	t.Parallel()

	const bound = 8

	for _, c := range caches(oneShard(bound)) {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			for i := range bound {
				if err := c.store.SetString(ctx, key(i), "v"); err != nil {
					t.Fatalf("filling the store: %v", err)
				}
			}

			items := make([]iqkvs.SetItem, bound+1)
			for i := range items {
				items[i] = iqkvs.SetItem{Key: key(100 + i), Value: []byte("b")}
			}
			err := c.store.AtomicSetMany(ctx, items)
			if err == nil {
				t.Fatal("a batch of more keys than the store can hold was accepted")
			}
			if !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("the refusal is %v, which does not unwrap to ErrCapacity", err)
			}

			// The whole of the point: what the store still holds.
			if got := c.store.Stats().Evicted; got != 0 {
				t.Errorf("the refused batch evicted %d entries; a batch that wrote nothing "+
					"must have discarded nothing", got)
			}
			n, err := c.store.Len(ctx)
			if err != nil {
				t.Fatalf("Len: %v", err)
			}
			if n != bound {
				t.Errorf("the store holds %d entries after a refused batch, want the %d it held before",
					n, bound)
			}
			for i := range bound {
				if _, ok, err := c.store.GetString(ctx, key(i)); err != nil || !ok {
					t.Errorf("%s went missing during a batch that reported it wrote nothing", key(i))
				}
			}
		})
	}
}

// The same batch is not refused when it is not atomic, because a batch that
// promises nothing about all-or-nothing has not broken a promise by evicting
// its way through. Without this the guard above would be free to refuse every
// large batch and still look correct.
func TestABatchLargerThanTheStoreStillEvictsItsWayThroughWhenItIsNotAtomic(t *testing.T) {
	t.Parallel()

	const bound = 8

	for _, c := range caches(oneShard(bound)) {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()

			items := make([]iqkvs.SetItem, bound+1)
			for i := range items {
				items[i] = iqkvs.SetItem{Key: key(i), Value: []byte("v")}
			}
			if err := c.store.SetMany(ctx, items); err != nil {
				t.Fatalf("a batch that is allowed to evict was refused: %v", err)
			}

			n, err := c.store.Len(ctx)
			if err != nil {
				t.Fatalf("Len: %v", err)
			}
			if n != bound {
				t.Errorf("the store holds %d entries, want the bound of %d", n, bound)
			}
			if got := c.store.Stats().Evicted; got != 1 {
				t.Errorf("writing one key past the bound evicted %d entries, want 1", got)
			}
		})
	}
}

// twoShardHasher sends a key to a shard its first byte chooses, so that a test
// can put an exact number of keys in an exact shard.
//
// The shard a key lands in is decided by the top bits of its hash, so the top
// bit is what this sets and the rest of the hash is left to spread the keys
// inside the shard. Without it a test of one shard's capacity would depend on
// how a randomly seeded hash happened to divide its keys, which is not a test.
type twoShardHasher struct{}

// String returns the hash of s, in the upper half of the range when s begins
// with 'b' and the lower half otherwise.
func (twoShardHasher) String(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(s) {
		h = (h ^ uint64(s[i])) * 1099511628211
	}
	if s != "" && s[0] == 'b' {
		return h | 1<<63
	}
	return h &^ (1 << 63)
}

// Bytes returns the hash of b, which must equal String(string(b)).
func (h twoShardHasher) Bytes(b []byte) uint64 { return h.String(string(b)) }

// shardKey returns the ith key belonging to the shard prefix names.
func shardKey(prefix string, i int) string { return prefix + strconv.Itoa(i) }

// The bound is divided across the shards with the remainder spread over the
// first of them, so with nine entries and two shards one shard holds five and
// the other four. The front end has to know that division to recognise a batch
// no eviction could fit, and it is told the bound and the shard count rather
// than the division, so it restates it.
//
// This holds the restatement to the table from both sides, which is the only
// way a restated number stays right: a batch that exactly fills the larger
// share must be accepted and evict what it displaces, and one key more into the
// smaller share must be refused with everything still there. A front end that
// thought both shards held four would fail the first; one that thought both
// held five would fail the second, and would fail it by emptying a shard.
func TestAnAtomicBatchIsMeasuredAgainstTheShardItLandsIn(t *testing.T) {
	t.Parallel()

	// Nine over two shards: five in the first, four in the second.
	const bound, larger, smaller = 9, 5, 4

	cfg := memory.Config{Shards: 2, MaxEntries: bound, Hasher: twoShardHasher{}}

	fill := func(t *testing.T, s cacheStore) {
		t.Helper()
		ctx := context.Background()
		for i := range larger {
			if err := s.SetString(ctx, shardKey("a", i), "v"); err != nil {
				t.Fatalf("filling the larger shard: %v", err)
			}
		}
		for i := range smaller {
			if err := s.SetString(ctx, shardKey("b", i), "v"); err != nil {
				t.Fatalf("filling the smaller shard: %v", err)
			}
		}
		if got := s.Stats().Evicted; got != 0 {
			t.Fatalf("filling the store to its bound evicted %d entries, want none: "+
				"the keys were placed one per shard's share", got)
		}
	}

	batch := func(prefix string, n int) []iqkvs.SetItem {
		items := make([]iqkvs.SetItem, n)
		for i := range items {
			items[i] = iqkvs.SetItem{Key: shardKey(prefix, 100+i), Value: []byte("b")}
		}
		return items
	}

	for _, c := range caches(cfg) {
		t.Run(c.name+"/fills the larger share", func(t *testing.T) {
			ctx := context.Background()
			fill(t, c.store)

			if err := c.store.AtomicSetMany(ctx, batch("a", larger)); err != nil {
				t.Fatalf("a batch that exactly fills a shard was refused: %v", err)
			}
			for i := range larger {
				if _, ok, err := c.store.GetString(ctx, shardKey("a", 100+i)); err != nil || !ok {
					t.Errorf("%s is missing after the batch that wrote it", shardKey("a", 100+i))
				}
			}
			if got := c.store.Stats().Evicted; got != larger {
				t.Errorf("the batch evicted %d entries, want the %d it displaced", got, larger)
			}
			n, err := c.store.Len(ctx)
			if err != nil {
				t.Fatalf("Len: %v", err)
			}
			if n != bound {
				t.Errorf("the store holds %d entries, want %d: the other shard was not the batch's",
					n, bound)
			}
		})
	}

	for _, c := range caches(cfg) {
		t.Run(c.name+"/overfills the smaller share", func(t *testing.T) {
			ctx := context.Background()
			fill(t, c.store)

			err := c.store.AtomicSetMany(ctx, batch("b", smaller+1))
			if err == nil {
				t.Fatal("a batch of more keys than its shard can hold was accepted")
			}
			if !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("the refusal is %v, which does not unwrap to ErrCapacity", err)
			}
			if got := c.store.Stats().Evicted; got != 0 {
				t.Errorf("the refused batch evicted %d entries; a batch that wrote nothing "+
					"must have discarded nothing", got)
			}
			for i := range smaller {
				if _, ok, err := c.store.GetString(ctx, shardKey("b", i)); err != nil || !ok {
					t.Errorf("%s went missing during a batch that reported it wrote nothing",
						shardKey("b", i))
				}
			}
			n, err := c.store.Len(ctx)
			if err != nil {
				t.Fatalf("Len: %v", err)
			}
			if n != bound {
				t.Errorf("the store holds %d entries after a refused batch, want the %d it held before",
					n, bound)
			}
		})
	}
}

// --- the other way to ask for eviction --------------------------------------

// Naming a policy in Config.Eviction alongside MaxEntries selects the evicting
// table on any constructor, which is what both fields' documentation describes.
// It used to reach that table by a second route that wired none of what bounded
// mode adds: no eviction callback, so no events, no entry accounting, and a
// descriptor reporting no bound at all, while the store underneath quietly
// discarded keys. A documented configuration doing something different from the
// constructor named for it is worse than either behaviour, so this asserts the
// two are the same store.
//
// The comparison is against the cache constructor rather than against constants,
// because what is being protected is that there is one wiring and not two.
func TestEvictionAskedForByConfigurationIsWiredLikeTheCacheConstructor(t *testing.T) {
	t.Parallel()

	const bound, writes = 8, 20

	cfg := memory.Config{Shards: 1, MaxEntries: bound, Eviction: "lru"}

	for _, s := range []struct {
		name  string
		store cacheStore
	}{
		{"NewBalanced with a policy", memory.NewBalanced(cfg)},
		{"NewBalancedCache", memory.NewBalancedCache(cfg)},
	} {
		t.Run(s.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			d := s.store.Descriptor()
			if d.Limits.MaxEntries != bound {
				t.Errorf("the published entry limit is %d, want %d: a bound that is kept but not "+
					"published is one a caller cannot plan against", d.Limits.MaxEntries, bound)
			}
			if d.Retention != iqkvs.MayEvict {
				t.Errorf("retention is %v, want %v: this store discards entries on its own",
					d.Retention, iqkvs.MayEvict)
			}
			if d.Profile != iqkvs.ProfileCache {
				t.Errorf("profile is %v, want %v", d.Profile, iqkvs.ProfileCache)
			}

			seq := s.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 4 * writes})
			for i := range writes {
				if err := s.store.SetString(ctx, key(i), "v"); err != nil {
					t.Fatalf("write %d: %v", i+1, err)
				}
			}

			// One put per write and one eviction per write past the bound. A
			// store with no callback publishes the puts and nothing else, so
			// this waits for events that never arrive rather than counting the
			// wrong ones.
			events := drain(ctx, t, seq, writes+(writes-bound))
			evicted := 0
			for _, e := range events {
				if e.Type == iqkvs.EventEvict {
					evicted++
				}
			}
			if want := writes - bound; evicted != want {
				t.Errorf("%d evictions reached the subscriber, want %d", evicted, want)
			}
			if got, want := s.store.Stats().Evicted, uint64(writes-bound); got != want {
				t.Errorf("the store counted %d evictions, want %d", got, want)
			}

			n, err := s.store.Len(ctx)
			if err != nil {
				t.Fatalf("Len: %v", err)
			}
			if n != bound {
				t.Errorf("the store holds %d entries, want its bound of %d", n, bound)
			}
		})
	}
}

// --- the entry that had already expired -------------------------------------

// steppedClock is a clock a test moves by hand, so that an entry can be made to
// expire at an exact moment without waiting for one.
type steppedClock struct{ nanos atomic.Int64 }

// Now returns the current fake time.
func (c *steppedClock) Now() time.Time { return time.Unix(0, c.nanos.Load()) }

// advance moves the clock forward.
func (c *steppedClock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

// An entry whose expiry has passed and which no sweep has reached is absent to
// every operation and is still occupying a slot and a place in the policy. When
// the policy picks that entry as its victim, the removal is real but the loss is
// not: nothing a caller could still have read has gone.
//
// Reported as an eviction it misled twice. It handed the subscriber a value that
// had already expired under an event type that means the bound displaced it,
// and it raised the counter that says a bound is too small for its key set on
// behalf of an entry the key set had already finished with. This asserts the
// counters and the event together, because either alone would pass while the
// other was still wrong.
func TestAnExpiredEntryThePolicyDiscardsIsAnExpiryRatherThanAnEviction(t *testing.T) {
	t.Parallel()

	clk := &steppedClock{}
	clk.nanos.Store(time.Now().UnixNano())

	cfg := memory.Config{
		Shards: 1, MaxEntries: 1, Clock: clk,
		// Precise, so the expiry falls at the instant this test names, and a
		// sweep interval no test run reaches, so the entry is still physically
		// there when the policy comes to choose.
		Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
	}

	for _, c := range caches(cfg) {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			seq := c.store.Watch(ctx, iqkvs.WatchOptions{PrevValue: true, Buffer: 16})

			if err := c.store.SetTTL(ctx, "doomed", []byte("v"), time.Minute); err != nil {
				t.Fatalf("writing the entry that will expire: %v", err)
			}
			clk.advance(2 * time.Minute)

			// The store is at its bound, so this write is what asks the policy
			// for a victim, and the only candidate is the entry that has
			// expired without being swept.
			if err := c.store.SetString(ctx, "live", "v"); err != nil {
				t.Fatalf("the write that makes room: %v", err)
			}

			events := drain(ctx, t, seq, 3)
			var expired, evicted int
			for _, e := range events {
				switch e.Type {
				case iqkvs.EventExpire:
					expired++
					if e.Key != "doomed" {
						t.Errorf("%s was announced as expired; the expired entry was doomed", e.Key)
					}
				case iqkvs.EventEvict:
					evicted++
				case iqkvs.EventPut, iqkvs.EventDelete, iqkvs.EventLagged,
					iqkvs.EventReset, iqkvs.EventResyncRequired:
				}
			}
			if expired != 1 || evicted != 0 {
				t.Errorf("the subscriber was told of %d expiries and %d evictions, want 1 and 0: "+
					"an entry that had already expired was not displaced by the bound",
					expired, evicted)
			}

			st := c.store.Stats()
			if st.Evicted != 0 {
				t.Errorf("the store counted %d evictions, want none: nothing a caller could still "+
					"read was discarded", st.Evicted)
			}
			if st.Expired != 1 {
				t.Errorf("the store counted %d expiries, want 1: the entry the policy discarded "+
					"had expired, and something has to count it", st.Expired)
			}

			if _, ok, err := c.store.GetString(ctx, "doomed"); err != nil || ok {
				t.Error("the expired entry is still readable after the policy discarded it")
			}
		})
	}
}

// --- what a refusal tells the caller ----------------------------------------

// Every error out of this package is an iqkvs.OpError naming the operation and
// classifying the failure, which is what lets a caller decide whether to retry
// without knowing which engine it is talking to. A table raises the bare
// sentinel, because a table knows nothing about operations, and that sentinel
// was reaching callers unwrapped: a caller matching on the kind saw nothing and
// a caller reading the operation had no operation to read.
//
// The reject policy is what makes a table refuse rather than evict, which is the
// only way to reach the table's own capacity error at all. The batch paths are
// checked separately from the single-key ones on purpose: in this package a
// defect that lives only in a batch path has been found five times, and here it
// was exactly the batch path that was returning the sentinel bare.
func TestACapacityRefusalFromTheTableNamesTheOperation(t *testing.T) {
	t.Parallel()

	const bound = 2

	for _, c := range caches(memory.Config{Shards: 1, MaxEntries: bound, Eviction: "reject"}) {
		ctx := context.Background()
		for i := range bound {
			if err := c.store.SetString(ctx, key(i), "v"); err != nil {
				t.Fatalf("filling the store: %v", err)
			}
		}

		for _, refused := range []struct {
			name string
			op   iqkvs.Operation
			call func() error
		}{
			{"Set", iqkvs.OpSet, func() error {
				return c.store.SetString(ctx, "new", "v")
			}},
			{"SetMany", iqkvs.OpSetMany, func() error {
				return c.store.SetMany(ctx, []iqkvs.SetItem{{Key: "new", Value: []byte("v")}})
			}},
			{"AtomicSetMany", iqkvs.OpSetMany, func() error {
				return c.store.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "new", Value: []byte("v")}})
			}},
			{"Increment", iqkvs.OpIncrement, func() error {
				_, err := c.store.Increment(ctx, "counter", 1, 0)
				return err
			}},
		} {
			t.Run(c.name+"/"+refused.name, func(t *testing.T) {
				err := refused.call()
				if err == nil {
					t.Fatal("a store whose policy refuses to make room accepted a new key")
				}
				if !errors.Is(err, iqkvs.ErrCapacity) {
					t.Fatalf("the refusal is %v, which does not unwrap to ErrCapacity", err)
				}

				var opErr *iqkvs.OpError
				if !errors.As(err, &opErr) {
					t.Fatalf("the refusal is %v, which is not an OpError: a caller cannot ask "+
						"what failed or whether to retry", err)
				}
				if opErr.Operation != refused.op {
					t.Errorf("the refusal names operation %v, want %v", opErr.Operation, refused.op)
				}
				if opErr.Kind != iqkvs.KindCapacity {
					t.Errorf("the refusal is classified %v, want %v: a full store is not a "+
						"caller mistake", opErr.Kind, iqkvs.KindCapacity)
				}
				if opErr.Retry != iqkvs.RetryBackoff {
					t.Errorf("the refusal advises %v, want %v: room may be made by whoever "+
						"holds the entries", opErr.Retry, iqkvs.RetryBackoff)
				}
			})
		}
	}
}

// A key a batch writes twice occupies one entry and not two, so a batch that
// fits only once its repeats are discounted has to be accepted. The guard above
// counts keys before it counts distinct keys, because almost no batch has
// repeats and the discount costs a second pass; a guard that stopped at the
// first count would refuse a batch the store can hold, which is the same defect
// as the one it exists to prevent, only in the other direction.
func TestAnAtomicBatchIsChargedForKeysAndNotForWrites(t *testing.T) {
	t.Parallel()

	const bound = 4

	for _, c := range caches(oneShard(bound)) {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()

			// More writes than the store can hold, over exactly as many keys as
			// it can hold.
			items := make([]iqkvs.SetItem, 0, 2*bound)
			for pass := range 2 {
				for i := range bound {
					items = append(items, iqkvs.SetItem{
						Key: key(i), Value: []byte("pass" + strconv.Itoa(pass)),
					})
				}
			}
			if err := c.store.AtomicSetMany(ctx, items); err != nil {
				t.Fatalf("a batch of %d writes over %d keys was refused by a store holding %d: %v",
					len(items), bound, bound, err)
			}

			n, err := c.store.Len(ctx)
			if err != nil {
				t.Fatalf("Len: %v", err)
			}
			if n != bound {
				t.Errorf("the store holds %d entries, want %d", n, bound)
			}
			for i := range bound {
				v, ok, err := c.store.GetString(ctx, key(i))
				if err != nil || !ok {
					t.Fatalf("%s is missing after the batch that wrote it twice", key(i))
				}
				if v != "pass1" {
					t.Errorf("%s holds %q, want the second write's value", key(i), v)
				}
			}
		})
	}
}

// The property: a subscriber that asked for the previous value is never handed
// a removal without one.
//
// A cache's removals are the only thing some keys are ever announced by, so
// what one carries is the whole of what a subscriber learns about the entry it
// lost. [cache.publishRemoval] used to ask the hub two separate questions from
// two separate loads, whether anybody was listening and then whether anybody
// wanted the previous value, and to deliver to whoever was listening by the
// time it published. A subscriber that asked for the previous value and joined
// between the last question and the delivery was therefore delivered to on
// terms settled before it existed, and was handed an eviction carrying nothing.
// Every entry in this store holds a value when it is evicted, so an empty
// previous value here is fabricated rather than genuinely empty, and a
// subscriber rebuilding state records the key as having held nothing.
//
// The window is the width of building one event, so the load carries the weight
// rather than the schedule: subscribers join a store that is evicting on every
// write and read their first events, which are the ones a publisher decided
// about before they joined. Reverted, with the two questions asked separately
// again, this failed in every run tried, in the default build, with the hook
// tag and under the race detector alike; how many fabricated empty values one
// run turns up depends on the machine, so no count of them is written down. The
// race detector sees nothing wrong here of its own accord, because there is no
// data race in it: what is wrong is the order two correct reads happen in.
// The forced counterpart of this test is
// TestASubscriberJoiningWhileAnEvictionIsPublishedIsNeverHandedItEmpty, which
// needs the hook tag; this one guards the property in the default build.
//
// The bound is sixty-four at the default shard count, so every shard holds one
// entry and every write of a new key evicts, which is what makes the removals
// dense enough to sample in a fraction of a second.
func TestAJoiningSubscriberIsNeverHandedARemovalWithNoPreviousValue(t *testing.T) {
	const (
		writers = 8
		joins   = 60
		// Enough events per join to be sure the subscription was live and few
		// enough that the join ends rather than reading a store being written
		// to as fast as it can be. The events a publisher decided about before
		// the join are the first ones it is handed, so a bounded read is where
		// the defect lives and not a place it could hide from.
		perJoin = 256
	)

	for _, c := range caches(memory.Config{MaxEntries: 64}) {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			// One subscriber on the default options, which ask for neither
			// value. It is what makes a publisher decide there is no previous
			// value worth copying, and it is the ordinary subscription rather
			// than an unusual one.
			quietSeq := c.store.Watch(ctx, iqkvs.WatchOptions{})
			quiet := make(chan struct{})
			go func() {
				defer close(quiet)
				for _, err := range quietSeq {
					if err != nil {
						return
					}
				}
			}()

			stop := make(chan struct{})
			var writing sync.WaitGroup
			for w := range writers {
				goutil.StartGroup(&writing, func() {
					// A key space of its own, so that the writers evict each
					// other's entries rather than overwriting one key, and a
					// value on every write, so that an empty previous value in
					// an event cannot have come from the entry.
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
						}
						for range 64 {
							i++
							key := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
							if err := c.store.SetString(ctx, key, "value"); err != nil {
								t.Error(err)
								return
							}
						}
					}
				})
			}

			var removals, empty int
			for range joins {
				joinCtx, joinCancel := context.WithCancel(ctx)
				seq := c.store.Watch(joinCtx, iqkvs.WatchOptions{PrevValue: true})
				var counted sync.WaitGroup
				goutil.StartGroup(&counted, func() {
					seen := 0
					for e, err := range seq {
						if err != nil {
							return
						}
						switch e.Type {
						case iqkvs.EventEvict, iqkvs.EventExpire:
							removals++
							if len(e.Prev) == 0 {
								empty++
							}
						case iqkvs.EventPut, iqkvs.EventDelete, iqkvs.EventLagged,
							iqkvs.EventReset, iqkvs.EventResyncRequired:
						}
						if seen++; seen == perJoin {
							return
						}
					}
				})
				counted.Wait()
				joinCancel()
			}

			close(stop)
			writing.Wait()
			cancel()
			<-quiet

			if empty > 0 {
				t.Errorf("%d of %d removals delivered to subscribers that asked for the previous value carried "+
					"none, and every entry held one when it went: a subscriber that joins is told what it "+
					"asked for or is not told at all", empty, removals)
			}
			if removals == 0 {
				t.Error("no removal reached any of the joining subscribers, so nothing here was tested")
			}
		})
	}
}

// The same property under a forced schedule rather than under load, so that the
// window is entered on purpose rather than waited for.
//
// The load above cannot place the join inside the window, only make it likely,
// and the window is the width of building one event. This puts it there: the
// publisher of an eviction is parked with its event built and not yet
// delivered, a subscriber asking for the previous value joins while it waits,
// and the publisher is let go. Either outcome is correct as far as the
// subscription boundary goes, because a subscription describes the store from
// the moment it exists, so the joiner may be handed that eviction or may be too
// late for it. What it may never be handed is that eviction stripped of the
// previous value it asked for.
//
// Reverted, with the subscriber set read once for the terms and again for the
// delivery, this fails every run on the first eviction the joiner is handed.
// The hook site does not move with the fix: it sits between deciding what the
// event carries and delivering it, which is a point both versions have.
//
// One shard rather than the default, for the reason the counting tests here use
// one: it makes the eviction exact. With the default shard count the bound is
// divided across the shards and which write evicts depends on how the hash
// spread the keys, so the write that must be parked in the eviction path might
// not evict at all.
func TestASubscriberJoiningWhileAnEvictionIsPublishedIsNeverHandedItEmpty(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to park a publisher between building a removal and delivering it")
	}

	const bound = 2

	for _, c := range caches(oneShard(bound)) {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			for i := range bound {
				if err := c.store.SetString(ctx, key(i), "v"+strconv.Itoa(i)); err != nil {
					t.Fatal(err)
				}
			}

			// The subscriber that makes the publisher decide there is no
			// previous value worth copying: the default options ask for
			// neither value.
			quietSeq := c.store.Watch(ctx, iqkvs.WatchOptions{})
			quiet := make(chan struct{})
			go func() {
				defer close(quiet)
				for _, err := range quietSeq {
					if err != nil {
						return
					}
				}
			}()

			built := testhook.NewBarrier("watch.removalBuilt")
			defer built.Close()
			parked := setInBackground(t, c.store, key(bound), "v"+strconv.Itoa(bound))
			built.Wait(1)

			joinCtx, joinCancel := context.WithCancel(ctx)
			seq := c.store.Watch(joinCtx, iqkvs.WatchOptions{PrevValue: true})

			built.Release()
			<-parked

			// A second eviction, caused after the join is visible to everyone,
			// so that a run in which the joiner was too late for the first one
			// still shows it receiving a removal. Without it a subscription
			// that received nothing at all would read as success.
			if err := c.store.SetString(ctx, key(bound+1), "v"+strconv.Itoa(bound+1)); err != nil {
				t.Fatal(err)
			}

			// Cancelled before the stream is read. Nothing is writing any
			// more, so the subscriber yields what it holds and then returns on
			// the cancelled context, which is what ends the loop.
			joinCancel()

			var removals, empty int
			for e, err := range seq {
				if err != nil {
					break
				}
				switch e.Type {
				case iqkvs.EventEvict, iqkvs.EventExpire:
					removals++
					if len(e.Prev) == 0 {
						empty++
					}
				case iqkvs.EventPut, iqkvs.EventDelete, iqkvs.EventLagged,
					iqkvs.EventReset, iqkvs.EventResyncRequired:
				}
			}

			cancel()
			<-quiet

			if empty > 0 {
				t.Errorf("%d of %d removals reached a subscriber that asked for the previous value carrying "+
					"none: what a publisher copies has to be decided for the subscribers it is about to "+
					"deliver to", empty, removals)
			}
			if removals == 0 {
				t.Error("the joining subscriber received no removal at all, so nothing here was tested")
			}
		})
	}
}

// setInBackground starts a write and returns a channel closed when it returns,
// so that a test can park the publisher inside it and still know when it has
// finished.
func setInBackground(t *testing.T, s cacheStore, key, value string) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.SetString(context.Background(), key, value); err != nil {
			t.Errorf("writing %q: %v", key, err)
		}
	}()
	return done
}

// waitUntilEvicting blocks until the store is evicting again, which is the
// precondition every load in [TestARemovalIsSilencedWhileTheStoreIsBeingReplaced]
// rests on: the silence a load opens is only worth measuring if there are
// evicting writes running inside it.
//
// The image holds the bound, so the store is full the moment a load finishes
// and the writer's next write evicts. This waits for the store to say so, which
// costs nothing when it already is and is the difference between a run that
// measures the property and one that measures a refill. The version before this
// loaded an image of sixty-four entries into a store bounded at a thousand and
// slept twenty milliseconds between loads: enough on an idle host, and on a
// loaded one a run reported three and a half thousand writes that evicted
// nothing, a hundred that evicted outside a silence and not one inside, because
// every load had opened its silence over a store still being refilled. The test
// caught that itself and failed rather than passing vacuously, which is the
// behaviour to keep; what is fixed is the schedule it was left to.
//
// The patience is long because it bounds a machine being slow, not a property
// being false. A store that is not evicting after it is one nothing in this test
// can measure, and saying so is more use than a timeout that reads as a failure
// of the code.
func waitUntilEvicting(t *testing.T, s cacheStore, patience time.Duration) {
	t.Helper()

	start := s.Stats().Evicted
	deadline := time.Now().Add(patience)
	for time.Now().Before(deadline) {
		if s.Stats().Evicted > start {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("the store evicted nothing in %s, so it is still below its bound and a load's silence "+
		"would have no evicting write in it to measure", patience)
}

// The property: a removal is suspended while the store is being replaced
// wholesale, exactly as every other per key event is.
//
// A load replaces the contents and announces that with one [iqkvs.EventReset],
// and the per key events of the replacement itself are silenced while it
// happens, because a subscriber following them would rebuild a state the store
// never had. [cache.publishRemoval] was not silenced: it asked only whether
// anybody was listening, so the evictions a concurrent writer caused during a
// load were announced from inside the silence that exists to stop exactly that,
// and they describe a store the reset immediately following them tells the
// subscriber to forget. Moving the site onto the same snapshot the rest of the
// publication path reads is what closes it, and this is the half of that change
// which is a change in behaviour rather than a repair.
//
// The accounting is what makes this observable without a schedule. Every write
// here evicts or does not, and both facts are counted by the store, so the
// writer reads the eviction count and the delivered-event count either side of
// each of its own writes and classifies what it did: an evicting write that
// delivered nothing was silenced in both halves, one that delivered two events
// published both halves, and one that delivered exactly one published half of
// itself, which is the defect.
//
// Three deliveries per load can produce that count without the defect, and the
// bound asserted below is what they add up to. A load publishes exactly one
// reset, and a reset is one delivery that can land between a write's two
// readings. Each of the load's two silence edges can fall between a write's own
// two publications, so the write has one half announced and the other silenced
// through no fault of the publication path: one such write as the silence
// opens, one as it closes. Three per load is therefore what a run can show for
// reasons that are not the defect, and it is why the number of loads is small
// while the number of writes is not. The margin is not fine: reverted, every
// evicting write inside every silence is a split, which this shape puts in the
// hundreds against a bound of sixty.
//
// Reverted, with the removal published on a bare question about whether anybody
// is listening again, this fails on both front ends in every run, under the race
// detector as well as without it: removals are announced from inside every
// load's silence, far past the bound of one per load that the counting allows,
// and not one evicting write is silenced in either half, where the fixed tree
// silences evicting writes in both halves and stays inside the bound.
//
// What keeps the store at its bound between loads is that the image holds the
// bound too, so a load leaves the store full and the write after it evicts.
// [waitUntilEvicting] is the guard that this actually holds before each load
// rather than an assumption that it does, and why it is a wait rather than a
// sleep is written there.
func TestARemovalIsSilencedWhileTheStoreIsBeingReplaced(t *testing.T) {
	const (
		bound = 1024
		loads = 20
		// How long a load waits for the store to be evicting before giving
		// up. It is a patience rather than a schedule: see
		// [waitUntilEvicting].
		evictingPatience = 30 * time.Second
	)

	ctx := context.Background()

	// The image holds exactly the bound, so that a load leaves the store at
	// its bound rather than far below it. One shard is what lets it: a load
	// is admitted shard by shard, so with the default count an image anywhere
	// near the bound is refused as soon as the hashing puts more of it into
	// one shard than that shard's share, which is the subject of
	// TestALoadTooLargeForACacheLeavesTheCacheAsItWas. That is what makes the write after
	// a load an evicting write, and an evicting write is the only kind this
	// test can measure. An image of sixty-four entries into a store bounded
	// at a thousand left a gap the writer had to refill before anything it
	// did evicted, and on a loaded host it never closed that gap: a run
	// reported three and a half thousand writes that evicted nothing and not
	// one that landed inside a load's silence.
	source := memory.NewReadMostly(memory.Config{})
	for i := range bound {
		if err := source.SetString(ctx, "img"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	var image bytes.Buffer
	if err := source.SaveImage(ctx, &image); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}

	for _, c := range caches(oneShard(bound)) {
		t.Run(c.name, func(t *testing.T) {
			for i := range bound {
				if err := c.store.SetString(ctx, "fill"+strconv.Itoa(i), "value"); err != nil {
					t.Fatal(err)
				}
			}

			watchCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			// A ring nothing can overflow, because the accounting below reads
			// the delivered count and an event dropped from a full ring is one
			// this test would read as half a write published. The run checks
			// afterwards that nothing was dropped rather than assuming it.
			seq := c.store.Watch(watchCtx, iqkvs.WatchOptions{PrevValue: true, Buffer: 1 << 20})
			var resets atomic.Int64
			drained := make(chan struct{})
			go func() {
				defer close(drained)
				for e, err := range seq {
					if err != nil {
						return
					}
					if e.Type == iqkvs.EventReset {
						resets.Add(1)
					}
				}
			}()

			var silenced, published, split, noEviction int
			stop := make(chan struct{})
			var writing sync.WaitGroup
			goutil.StartGroup(&writing, func() {
				// One writer, because the counters it reads are the store's
				// and a second writer would be putting its own events between
				// this one's two readings.
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					before := c.store.Stats()
					if err := c.store.SetString(ctx, "hot"+strconv.Itoa(i), "value"); err != nil {
						t.Error(err)
						return
					}
					after := c.store.Stats()
					switch events := after.EventsDelivered - before.EventsDelivered; {
					case after.Evicted == before.Evicted:
						noEviction++
					case events == 0:
						silenced++
					case events == 2:
						published++
					default:
						split++
					}
				}
			})

			for range loads {
				waitUntilEvicting(t, c.store, evictingPatience)
				if err := c.store.LoadImage(ctx, bytes.NewReader(image.Bytes())); err != nil {
					t.Fatalf("load: %v", err)
				}
			}

			close(stop)
			writing.Wait()
			cancel()
			<-drained

			// Three per load: the reset itself, and one write straddling
			// each of the silence's two edges. The reasoning is above the
			// test, and the margin against a reverted tree is two orders.
			if bound := 3 * loads; split > bound {
				t.Errorf("%d evicting writes published one half of themselves and silenced the other, which "+
					"%d loads can account for at most %d of: a removal has to be suspended by the "+
					"replacement like every other per key event (%d silenced, %d published, %d evicted "+
					"nothing)", split, loads, bound, silenced, published, noEviction)
			}
			if silenced == 0 {
				t.Errorf("no evicting write landed inside a load's silence in %d loads, so this run tested "+
					"nothing (%d published, %d evicted nothing)", loads, published, noEviction)
			}
			if published == 0 {
				t.Errorf("no evicting write outside a load was announced at all, so the counting this test "+
					"rests on is not measuring what it thinks (%d silenced, %d evicted nothing)",
					silenced, noEviction)
			}
			if got := resets.Load(); got == 0 {
				t.Errorf("the subscriber was given no reset for %d loads, so the loads it is counting "+
					"around did not reach it", loads)
			}
			if dropped := c.store.Stats().EventsDropped; dropped > 0 {
				t.Errorf("%d events were dropped from a ring of a million, so a write counted here as half "+
					"published may only have been half delivered and the accounting is not sound", dropped)
			}
		})
	}
}

// --- the bound and the count it is kept against -----------------------------

// expiringStore is the shape these tests need, which boundedStore has not got:
// Delete, because a delete is one of the two directions the count moves in, and
// Stats, because the count the bound is kept against is the one Stats reports.
type expiringStore interface {
	Set(ctx context.Context, key string, value []byte) error
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Len(ctx context.Context) (int64, error)
	Sweep()
	Stats() iqkvs.Stats
	Close() error
}

// refusing returns one store from each non-evicting constructor, built alike.
//
// Both, because four rounds of this checkpoint have turned up something that
// was true of one front end and not the other, and these two share every line
// of the accounting and differ only in the table underneath.
func refusing(cfg memory.Config) []struct {
	name  string
	store expiringStore
} {
	return []struct {
		name  string
		store expiringStore
	}{
		{"read-mostly", memory.NewReadMostly(cfg)},
		{"balanced", memory.NewBalanced(cfg)},
	}
}

// The reproduction that says this is not a corner case.
//
// A bounded store whose keys are rewritten with a short expiry is an ordinary
// cache-shaped workload, and on the default configuration it used to run out of
// room and stay out of it. Two hundred distinct keys, rewritten every round,
// against a bound of a thousand: the store never holds more than two hundred
// entries and never will, and it was refused with the capacity error part way
// through. What moved was the store's own count and not the store: writing over
// an entry whose deadline had passed and which no sweep had reached took a
// second place for a slot the write had reused, so the count climbed by the
// whole key set every round while the table held the key set once. Which round
// it crosses the bound on depends on how quickly the sweeper gets there, so no
// round is named here; the rounds are sized so that it certainly does.
//
// Everything here is the default configuration but for the bound, which has to
// be set for there to be a bound to cross: a real clock, the default sweep
// interval, the default shard count, no strategy named. The rounds are the
// point. One round of writes cannot show it, because the count only overtakes
// the bound after enough rounds have each added the whole key set to it.
func TestABoundedStoreKeepsTakingWritesWhileItsKeysExpireAndAreRewritten(t *testing.T) {
	const (
		bound  = 1000
		keys   = 200
		rounds = 20
		ttl    = time.Millisecond
	)
	ctx := context.Background()

	for _, tc := range refusing(memory.Config{MaxEntries: bound}) {
		t.Run(tc.name, func(t *testing.T) {
			defer closeStore(t, tc.store)

			for round := 1; round <= rounds; round++ {
				for i := range keys {
					if err := tc.store.SetTTL(ctx, key(i), []byte("v"), ttl); err != nil {
						n, _ := tc.store.Len(ctx)
						t.Fatalf("round %d, key %d: %v; the store holds %d visible and %d physical "+
							"entries against a bound of %d, so it refused on room nobody is using",
							round, i, err, n, tc.store.Stats().Entries, bound)
					}
				}
				// Long enough that the round's entries are certainly expired
				// before the next round rewrites them, which is the state the
				// defect needed and the state a caller with a short expiry is
				// in continuously.
				time.Sleep(2 * ttl)
			}

			if r := tc.store.Stats().Rejected; r != 0 {
				t.Errorf("the store rejected %d writes; it never held more than %d entries against a "+
					"bound of %d", r, keys, bound)
			}
			if n := tc.store.Stats().Entries; n > keys {
				t.Errorf("the store is physically holding %d entries for a key set of %d", n, keys)
			}
		})
	}
}

// frozen builds one store per non-evicting constructor over a clock the test
// drives, and hands back the clock with it.
//
// The two settings it forces are the state under examination and not a
// convenience. An injected clock puts the entries past their deadline at an
// instant the test chooses, so the assertion is exact rather than generous, and
// it will still be exact on a machine a year from now. A sweep interval of an
// hour means no pass can have run: an entry whose deadline has passed and which
// no sweep has reached is what every test below is about, and on a default
// store that state lasts only until the sweeper arrives.
func frozen(bound int64) []struct {
	name  string
	store expiringStore
	clock *kvtest.Clock
} {
	build := func(name string, open func(memory.Config) expiringStore) struct {
		name  string
		store expiringStore
		clock *kvtest.Clock
	} {
		c := kvtest.NewClock()
		return struct {
			name  string
			store expiringStore
			clock *kvtest.Clock
		}{name, open(memory.Config{
			MaxEntries: bound,
			Clock:      clockAdapter{c},
			Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
		}), c}
	}
	return []struct {
		name  string
		store expiringStore
		clock *kvtest.Clock
	}{
		build("read-mostly", func(c memory.Config) expiringStore { return memory.NewReadMostly(c) }),
		build("balanced", func(c memory.Config) expiringStore { return memory.NewBalanced(c) }),
	}
}

// Deleting an entry nobody can see gives its place back.
//
// The entry is physically there and invisible, so the removal follows what is
// physically there and the count of slots has to follow the removal. It used to
// follow what the caller could see, which is absent, so the delete freed the
// slot and kept the place: a store bounded at four, holding nothing at all,
// refused the next four writes with the capacity error, and nothing repaired
// it, because the entries were already out of the table and the escape from
// Config.MaxEntries had nothing left to give back.
//
// See [frozen] for why this is not the default configuration.
func TestDeletingAnEntryNobodyCanSeeGivesItsPlaceBack(t *testing.T) {
	const bound = 4
	ctx := context.Background()

	for _, tc := range frozen(bound) {
		t.Run(tc.name, func(t *testing.T) {
			defer closeStore(t, tc.store)

			for i := range bound {
				if err := tc.store.SetTTL(ctx, key(i), []byte("v"), time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			tc.clock.Advance(2 * time.Minute)

			// Invisible, and still holding four slots. Both halves are asserted
			// because the test means nothing if the entries have gone.
			if n, err := tc.store.Len(ctx); err != nil || n != 0 {
				t.Fatalf("Len is %d (err %v) past the deadline, want 0: the entries are meant to be "+
					"invisible here", n, err)
			}
			if n := tc.store.Stats().Entries; n != bound {
				t.Fatalf("the store is physically holding %d entries, want %d: nothing has swept them "+
					"yet, so this test is not in the state it is about", n, bound)
			}

			for i := range bound {
				if err := tc.store.Delete(ctx, key(i)); err != nil {
					t.Fatal(err)
				}
			}
			if n := tc.store.Stats().Entries; n != 0 {
				t.Fatalf("the store is physically holding %d entries after deleting all of them", n)
			}

			for i := range bound {
				if err := tc.store.Set(ctx, "fresh"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatalf("a store holding nothing refused write %d of %d with %v", i+1, bound, err)
				}
			}
			if r := tc.store.Stats().Rejected; r != 0 {
				t.Errorf("the store rejected %d writes into an empty store", r)
			}
		})
	}
}

// Writing over an entry nobody can see takes no new place.
//
// The write reuses the slot, so the count of slots must not move. It used to
// move: the previous value was not found, because it had expired, so the write
// was accounted as a creation. Eight keys overwritten once while invisible took
// the count from eight to sixteen while the table held eight, and a store
// bounded at sixteen then had nothing left to give.
//
// The rewrite here is permanent, so the store ends holding eight live entries
// and eight free places under the bound. That matters: it leaves nothing
// expired for the escape from Config.MaxEntries to reclaim, so what the store
// takes afterwards is decided by the count alone and not by a reclamation
// covering for it.
//
// See [frozen] for why this is not the default configuration.
func TestWritingOverAnEntryNobodyCanSeeTakesNoNewPlace(t *testing.T) {
	const (
		bound = 16
		keys  = bound / 2
	)
	ctx := context.Background()

	for _, tc := range frozen(bound) {
		t.Run(tc.name, func(t *testing.T) {
			defer closeStore(t, tc.store)

			for i := range keys {
				if err := tc.store.SetTTL(ctx, key(i), []byte("v"), time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			tc.clock.Advance(2 * time.Minute)
			if n, err := tc.store.Len(ctx); err != nil || n != 0 {
				t.Fatalf("Len is %d (err %v) past the deadline, want 0", n, err)
			}

			for i := range keys {
				if err := tc.store.Set(ctx, key(i), []byte("v")); err != nil {
					t.Fatalf("rewriting key %d over its own expired entry: %v", i, err)
				}
			}
			if n := tc.store.Stats().Entries; n != keys {
				t.Fatalf("the store is physically holding %d entries after %d keys were rewritten "+
					"over their own slots, want %d", n, keys, keys)
			}

			for i := range bound - keys {
				if err := tc.store.Set(ctx, "fresh"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatalf("the store took %d of the %d places it had left under a bound of %d "+
						"before refusing with %v", i, bound-keys, bound, err)
				}
			}
			if n := tc.store.Stats().Entries; n != bound {
				t.Errorf("the store is physically holding %d entries, want the bound of %d", n, bound)
			}
			if err := tc.store.Set(ctx, "past the bound", []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("a full store took another key: %v; the count is now short rather than long, "+
					"which is the direction a bound may not be wrong in", err)
			}
		})
	}
}

// A bounded store takes a write over its own expired entry.
//
// Every slot is held by an entry whose deadline has passed, so a write to one
// of those keys needs no room at all. The outcome is that it gets in, and this
// holds it to that.
//
// How it gets in is now the same on both front ends and this still does not
// assert which, because the outcome is what a caller depends on. Both decide
// admission on what is physically in the slot and write straight through; this
// one used to decide it on what the operation could see, be refused, reclaim
// and try again. TestAWriteOverAnExpiredEntryNeitherRefusesNorReclaims is where
// the route is asserted, over every engine kind rather than the two defaults.
//
// See [frozen] for why this is not the default configuration.
func TestABoundedStoreTakesAWriteOverItsOwnExpiredEntry(t *testing.T) {
	const bound = 4
	ctx := context.Background()

	for _, tc := range frozen(bound) {
		t.Run(tc.name, func(t *testing.T) {
			defer closeStore(t, tc.store)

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

			for i := range bound {
				if err := tc.store.Set(ctx, key(i), []byte("w")); err != nil {
					t.Fatalf("rewriting key %d, which is already holding one of the %d slots: %v",
						i, bound, err)
				}
			}
			if n, err := tc.store.Len(ctx); err != nil || n != bound {
				t.Errorf("Len is %d (err %v) after the store's own keys were rewritten permanent, "+
					"want %d", n, err, bound)
			}
		})
	}
}

// The store's own count and the table's agree after every shape of write.
//
// The bound is kept against the store's count and Stats().Entries is the
// table's, and a caller who is refused for capacity and reads the second to
// find out why is holding the wrong number the moment the two disagree. They
// are not reachable separately from out here, so the bound reads the first out:
// a store bounded at N and holding M slots has exactly N-M places left, and how
// many keys it will take says what its count holds.
//
// The workload is every shape that moves either count, including the two that
// used to move only one of them, and a sweep is taken by hand afterwards so
// that nothing is left expired for a reclamation to cover the difference with.
// A sweep cannot repair the drift this is looking for: the entries it came from
// are already out of the table, so a pass finds nothing to give back.
//
// See [frozen] for why this is not the default configuration.
func TestTheStoresOwnCountAndTheTablesAgreeAfterEveryShapeOfWrite(t *testing.T) {
	const bound = 64
	ctx := context.Background()

	for _, tc := range frozen(bound) {
		t.Run(tc.name, func(t *testing.T) {
			defer closeStore(t, tc.store)

			// Four groups of four, each taken to a different state, and one
			// group left permanent throughout so the store is never empty.
			for i := range 16 {
				if err := tc.store.SetTTL(ctx, key(i), []byte("v"), time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			for i := 16; i < 20; i++ {
				if err := tc.store.Set(ctx, key(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			tc.clock.Advance(2 * time.Minute)

			// Deleted while invisible: four slots freed.
			for i := range 4 {
				if err := tc.store.Delete(ctx, key(i)); err != nil {
					t.Fatal(err)
				}
			}
			// Rewritten permanent while invisible: four slots reused.
			for i := 4; i < 8; i++ {
				if err := tc.store.Set(ctx, key(i), []byte("w")); err != nil {
					t.Fatal(err)
				}
			}
			// Deleted while visible, having been rewritten permanent first.
			for i := 8; i < 12; i++ {
				if err := tc.store.Set(ctx, key(i), []byte("w")); err != nil {
					t.Fatal(err)
				}
				if err := tc.store.Delete(ctx, key(i)); err != nil {
					t.Fatal(err)
				}
			}
			// Left expired and untouched: four slots still held, and the sweep
			// below is what takes them.
			tc.store.Sweep()

			held := tc.store.Stats().Entries
			if held == 0 || held >= bound {
				t.Fatalf("the store is physically holding %d entries of a bound of %d, which is not a "+
					"state this test can read a count out of", held, bound)
			}

			took := int64(0)
			for i := range bound {
				err := tc.store.Set(ctx, "fill"+strconv.Itoa(i), []byte("v"))
				if errors.Is(err, iqkvs.ErrCapacity) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				took++
			}
			if want := bound - held; took != want {
				t.Errorf("a store physically holding %d entries under a bound of %d took %d more keys, "+
					"want %d: the count the bound is kept against and the count Stats reports are %d "+
					"apart, so one of them is describing a store that does not exist",
					held, bound, took, want, want-took)
			}
		})
	}
}

// The write path, on the branch this change is about and on the one beside it.
//
// What changed on the write path is which of two views the occupancy count is
// moved by, and a field on the result every table returns by value. Both arms
// write one key each iteration on an unbounded store, so the admission gate is
// not in the way and what is left is the table, the result and the accounting.
//
// The arm that names the branch has to prove it took it, or it is measuring the
// other one: BenchmarkWriteOverAnExpiredEntry asserts afterwards that the store
// is holding a slot per key and that none of them is visible, which is the
// state where the two views disagree and the only state that exercises this at
// all. BenchmarkWriteCreatingAnEntry is the other side of the same branch and
// asserts that the store grew by the keys it wrote.
//
// The clock is exact rather than coarse so that an expiry of one nanosecond has
// really passed by the next iteration; a coarse clock would round it up to the
// tick and the arm would silently become an overwrite of a live entry, which is
// the branch it is not for.
func BenchmarkWriteOverAnExpiredEntry(b *testing.B) {
	const keys = 64
	ctx := context.Background()

	for _, tc := range benchStores() {
		b.Run(tc.name, func(b *testing.B) {
			s := tc.open(memory.Config{
				Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
			})
			defer func() { _ = s.Close() }()

			for i := range keys {
				if err := s.SetTTL(ctx, key(i), []byte("v"), time.Nanosecond); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				if err := s.SetTTL(ctx, key(i%keys), []byte("v"), time.Nanosecond); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()

			if n := s.Stats().Entries; n != keys {
				b.Fatalf("the store is holding %d slots for %d keys, so the writes were not landing "+
					"on slots that were already occupied", n, keys)
			}
			if n, err := s.Len(ctx); err != nil || n != 0 {
				b.Fatalf("Len is %d (err %v), want 0: the entries this arm overwrites are meant to be "+
					"invisible, and if they are visible this measured the wrong branch", n, err)
			}
		})
	}
}

// BenchmarkWriteCreatingAnEntry is the branch beside it: every write takes a
// slot that was not occupied, which is the arm the accounting increments on.
func BenchmarkWriteCreatingAnEntry(b *testing.B) {
	ctx := context.Background()

	for _, tc := range benchStores() {
		b.Run(tc.name, func(b *testing.B) {
			s := tc.open(memory.Config{})
			defer func() { _ = s.Close() }()

			b.ReportAllocs()
			b.ResetTimer()
			n := 0
			for i := 0; b.Loop(); i++ {
				if err := s.Set(ctx, key(i), []byte("v")); err != nil {
					b.Fatal(err)
				}
				n++
			}
			b.StopTimer()

			if held := s.Stats().Entries; held != int64(n) {
				b.Fatalf("the store is holding %d slots after %d writes of distinct keys, so they "+
					"were not all creations", held, n)
			}
		})
	}
}

// benchStores names the two non-evicting front ends for a benchmark, which
// takes its configuration per arm rather than at construction.
func benchStores() []struct {
	name string
	open func(memory.Config) expiringStore
} {
	return []struct {
		name string
		open func(memory.Config) expiringStore
	}{
		{"read-mostly", func(c memory.Config) expiringStore { return memory.NewReadMostly(c) }},
		{"balanced", func(c memory.Config) expiringStore { return memory.NewBalanced(c) }},
	}
}

// The escape from the bound must not hand one place to two writers.
//
// A write refused for want of room gives back what has expired and tries again,
// and the second attempt has to claim a place of its own. The pass that made
// the room made it for whoever reaches it first and not for the writer that ran
// it, so a retry that carried the first attempt's answer forward would let
// every refused writer through on one reclaimed slot. This is the racing form
// of that path, and it is a different path from the one
// TestTheEntryBoundHoldsWhenWritersRace covers: there the bound refuses and
// stays refused, here it refuses, reclaims and serves.
//
// The escape is asserted to have run, from [iqkvs.Stats.Expired], because an
// arm where nothing expired would be the ordinary refusal wearing this test's
// name. The clock is injected and the sweep interval is an hour so that the
// write path's own escape is the only thing that can reclaim; [frozen] is the
// same arrangement and says so.
func TestTheEscapeFromTheBoundHoldsWhenWritersRace(t *testing.T) {
	const (
		bound   = 256
		writers = 32
		each    = 16
		rounds  = 8
	)
	ctx := context.Background()

	for round := range rounds {
		for _, tc := range frozen(bound) {
			t.Run(strconv.Itoa(round)+"/"+tc.name, func(t *testing.T) {
				defer closeStore(t, tc.store)

				for i := range bound {
					if err := tc.store.SetTTL(ctx, key(i), []byte("v"), time.Minute); err != nil {
						t.Fatal(err)
					}
				}
				// Every entry is now invisible and every slot is still taken,
				// so the store is full of memory nobody is using and the next
				// creating write has to reclaim before it can be served.
				tc.clock.Advance(2 * time.Minute)

				var ready, go_ atomic.Int64
				var wg sync.WaitGroup
				for w := range writers {
					goutil.StartGroup(&wg, func() {
						ready.Add(1)
						for go_.Load() == 0 {
							runtime.Gosched()
						}
						for j := range each {
							// Not asserted on: more keys are offered than the
							// store can hold and which of them found a place is
							// the scheduler's business.
							_ = tc.store.Set(ctx, "fresh"+strconv.Itoa(w)+"-"+strconv.Itoa(j), []byte("v"))
						}
					})
				}
				for ready.Load() < writers {
					runtime.Gosched()
				}
				go_.Store(1)
				wg.Wait()

				st := tc.store.Stats()
				if st.Entries > bound {
					t.Fatalf("%d writers escaping the bound left the store holding %d entries against a bound of %d",
						writers, st.Entries, bound)
				}
				if st.Expired == 0 {
					t.Fatal("nothing was reclaimed, so this measured an ordinary refusal rather than the escape")
				}
				if st.Sets == 0 {
					t.Fatal("no write was taken, so the escape never served anybody")
				}
			})
		}
	}
}

// A bounded write that takes no place must give the place back.
//
// The place a bounded write claims is claimed against the entry count itself,
// so a path that claims one and does not hand it back does not merely lose a
// number: it shrinks the store by one slot, for good, every time it is taken.
// Such a store would keep its bound, pass every test that counts what it holds,
// and quietly refuse everything in the end.
//
// The shapes that claim a place and do not fill it are all here: an overwrite
// of a key the store already holds, a condition that does not hold, a
// compare-and-swap whose version does not match, a write whose own arithmetic
// fails, and a write refused for want of room. Each is done many times over,
// and the store is then asked for the room it should still have, at the bound
// and after a deletion at the bound, because a drift of one slot per write
// would be invisible in any single one of them.
//
// The bound is the only thing moved from the defaults, and it is small so that
// a single leaked place would be the difference between filling the store and
// not.
func TestABoundedWriteThatTakesNoPlaceGivesItBack(t *testing.T) {
	const (
		bound    = 64
		resident = 16
		repeats  = 200
	)
	ctx := context.Background()

	// Both non-evicting front ends, built alike, because they share every line
	// of this accounting and differ only in the table underneath.
	stores := map[string]boundedStore{
		"read-mostly": memory.NewReadMostly(memory.Config{MaxEntries: bound}),
		"balanced":    memory.NewBalanced(memory.Config{MaxEntries: bound}),
	}

	for name, s := range stores {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(func() { _ = s.Close() })

			for i := range resident {
				if err := s.Set(ctx, key(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}

			// Every one of these leaves the store holding exactly what it held
			// before, so every place any of them claimed has to come back.
			for range repeats {
				if err := s.Set(ctx, key(0), []byte("again")); err != nil {
					t.Fatalf("overwriting a resident key: %v", err)
				}
				if created, err := s.Create(ctx, key(0), []byte("v"), iqkvs.WriteOptions{}); err != nil || created {
					t.Fatalf("Create over a resident key returned (%v, %v), want (false, nil)", created, err)
				}
				if replaced, err := s.Replace(ctx, "absent", []byte("v"), iqkvs.WriteOptions{}); err != nil || replaced {
					t.Fatalf("Replace of an absent key returned (%v, %v), want (false, nil)", replaced, err)
				}
				// The zero version means "only if absent", and this key is
				// present, so the swap does not happen.
				if swapped, _, err := s.CompareAndSwap(ctx, key(0), iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{}); err != nil || swapped {
					t.Fatalf("CompareAndSwap expecting absence of a resident key returned (%v, %v), want (false, nil)", swapped, err)
				}
				if _, err := s.Increment(ctx, key(0), 1, 0); err == nil {
					t.Fatal("Increment of a key holding something that is not a counter returned no error")
				}
				if _, _, err := s.Swap(ctx, key(0), []byte("v"), iqkvs.WriteOptions{}); err != nil {
					t.Fatalf("Swap over a resident key: %v", err)
				}
			}

			if n, _ := s.Len(ctx); n != resident {
				t.Fatalf("the store holds %d entries after writes that created nothing, want the %d it started with",
					n, resident)
			}

			// The room the store should still have, taken one key at a time
			// until it is refused. A leaked place shows up as a store that
			// fills short of its bound.
			taken := 0
			for i := resident; i < bound*2; i++ {
				err := s.Set(ctx, key(i), []byte("v"))
				if errors.Is(err, iqkvs.ErrCapacity) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				taken++
			}
			if want := bound - resident; taken != want {
				t.Fatalf("the store took %d more keys before refusing, want %d: the places its earlier writes claimed were not all given back",
					taken, want)
			}

			// And at the bound, where every write is refused and the refusal
			// itself claims and gives back.
			for i := range repeats {
				if err := s.Set(ctx, "refused"+strconv.Itoa(i), []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
					t.Fatalf("a full store took a write: %v", err)
				}
			}
			if err := s.Delete(ctx, key(0)); err != nil {
				t.Fatal(err)
			}
			if err := s.Set(ctx, "after-the-delete", []byte("v")); err != nil {
				t.Fatalf("a store with one slot freed refused the write that fills it: %v", err)
			}
			if n, _ := s.Len(ctx); n != bound {
				t.Fatalf("the store holds %d entries, want its bound of %d", n, bound)
			}
		})
	}
}

// What a bound costs the write path when it is not biting.
//
// This is the arm the bound is paid for on. A store with a bound of its own
// claims the place a write is about to fill from inside the table's own
// critical section, at the moment the write is decided to be a creation, so a
// write that creates pays a compare-and-swap on one word that every shard's
// writers share, made with the shard held, and a write that reuses a slot pays
// nothing at all. A store with no bound claims nothing and is the control
// beside it, because what matters is not the absolute figure but what asking
// for a bound costs a store that is nowhere near it.
//
// The bound is far above what these arms reach, so no write here is refused and
// none of them reaches the escape from Config.MaxEntries: what is being priced
// is the claim and the wrapper the accounting needs, and nothing else. Both are
// compared against the same arm on an unbounded store, and both are run alone
// and again under contention, because the shared word is the whole of what a
// bound costs and contention is where it costs it. The parallel arm is the one
// that moved most when the claim moved into the section, and it moved in the
// direction that says why: the word is now contended by one writer per shard
// rather than by every writer in the store.
//
// Each arm asserts the branch it is named for from the inside. The creating
// arms count the entries the store gained against the writes they made, the
// overwriting arms hold the store's occupancy still, and every arm holds its
// rejections at nothing, so an arm that quietly became a refusal, an overwrite
// or a creation says so rather than reporting a number for the wrong path.
func BenchmarkBoundedWrite(b *testing.B) {
	// High enough that no arm below comes near it, so the claim always finds a
	// place and the refusal is never the thing being measured.
	const (
		bound    = 1 << 26
		resident = 4096
	)
	ctx := context.Background()

	bounds := map[string]int64{"bounded": bound, "unbounded": 0}

	for _, tc := range benchStores() {
		for limitName, limit := range bounds {
			b.Run(tc.name+"/"+limitName, func(b *testing.B) {
				b.Run("creating", func(b *testing.B) {
					s := tc.open(memory.Config{MaxEntries: limit})
					defer func() { _ = s.Close() }()

					b.ReportAllocs()
					b.ResetTimer()
					n := 0
					for i := 0; b.Loop(); i++ {
						if err := s.Set(ctx, key(i), []byte("v")); err != nil {
							b.Fatal(err)
						}
						n++
					}
					b.StopTimer()

					if held := s.Stats().Entries; held != int64(n) {
						b.Fatalf("the store holds %d slots after %d writes of distinct keys, so they were not all creations",
							held, n)
					}
					if r := s.Stats().Rejected; r != 0 {
						b.Fatalf("%d writes were refused, so this arm priced a refusal", r)
					}
				})

				b.Run("overwriting", func(b *testing.B) {
					s := tc.open(memory.Config{MaxEntries: limit})
					defer func() { _ = s.Close() }()
					for i := range resident {
						if err := s.Set(ctx, key(i), []byte("v")); err != nil {
							b.Fatal(err)
						}
					}

					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; b.Loop(); i++ {
						if err := s.Set(ctx, key(i%resident), []byte("v")); err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()

					if held := s.Stats().Entries; held != resident {
						b.Fatalf("the store holds %d slots for %d keys, so the writes were not all overwrites",
							held, resident)
					}
					if r := s.Stats().Rejected; r != 0 {
						b.Fatalf("%d writes were refused, so this arm priced a refusal", r)
					}
				})

				b.Run("overwriting in parallel", func(b *testing.B) {
					s := tc.open(memory.Config{MaxEntries: limit})
					defer func() { _ = s.Close() }()
					for i := range resident {
						if err := s.Set(ctx, key(i), []byte("v")); err != nil {
							b.Fatal(err)
						}
					}

					var writes atomic.Int64
					b.ReportAllocs()
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						i := 0
						for pb.Next() {
							if err := s.Set(ctx, key(i%resident), []byte("v")); err != nil {
								b.Error(err)
								return
							}
							i++
						}
						writes.Add(int64(i))
					})
					b.StopTimer()

					if writes.Load() == 0 {
						b.Fatal("no goroutine wrote anything, so this arm measured nothing")
					}
					if held := s.Stats().Entries; held != resident {
						b.Fatalf("the store holds %d slots for %d keys after %d writes, so they were not all overwrites",
							held, resident, writes.Load())
					}
					if r := s.Stats().Rejected; r != 0 {
						b.Fatalf("%d of %d writes were refused, so this arm priced a refusal",
							r, writes.Load())
					}
				})
			})
		}
	}
}

// The path a bounded store under pressure takes.
//
// The bound is kept against the count this change moved, and a place under it
// is claimed by every write that may create an entry. Both arms are
// bounded and neither uses an expiry, so nothing can reclaim and the escape
// from Config.MaxEntries leaves at its first comparison: what is left is the
// gate, the counter it reads and the table.
//
// Each arm asserts the branch it is named for. The refused arm counts one
// rejection per iteration, and the admitted arm counts none and holds its bound
// throughout, so neither can quietly become the other.
func BenchmarkWriteUnderABound(b *testing.B) {
	const bound = 4096
	ctx := context.Background()

	for _, tc := range benchStores() {
		b.Run(tc.name, func(b *testing.B) {
			b.Run("admitted", func(b *testing.B) {
				s := tc.open(memory.Config{MaxEntries: bound})
				defer func() { _ = s.Close() }()
				for i := range bound {
					if err := s.Set(ctx, key(i), []byte("v")); err != nil {
						b.Fatal(err)
					}
				}

				before := s.Stats().Rejected
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if err := s.Set(ctx, key(i%bound), []byte("v")); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()

				if r := s.Stats().Rejected - before; r != 0 {
					b.Fatalf("%d writes were refused in the arm that is meant to be admitted", r)
				}
				if n := s.Stats().Entries; n != bound {
					b.Fatalf("the store is holding %d entries rather than its bound of %d, so the "+
						"writes were not all overwrites", n, bound)
				}
			})

			b.Run("refused", func(b *testing.B) {
				s := tc.open(memory.Config{MaxEntries: bound})
				defer func() { _ = s.Close() }()
				for i := range bound {
					if err := s.Set(ctx, key(i), []byte("v")); err != nil {
						b.Fatal(err)
					}
				}

				before := s.Stats().Rejected
				n := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; b.Loop(); i++ {
					if err := s.Set(ctx, "new"+strconv.Itoa(i), []byte("v")); !errors.Is(err, iqkvs.ErrCapacity) {
						b.Fatalf("a full store took a write: %v", err)
					}
					n++
				}
				b.StopTimer()

				if r := s.Stats().Rejected - before; r != uint64(n) {
					b.Fatalf("%d of %d refusals were counted, so this arm is not measuring the gate",
						r, n)
				}
			})
		})
	}
}

// The conformance suite against a store that keeps its bound by evicting.
//
// It is here rather than beside the unbounded runs because what it adds is the
// bounded factory: [kvtest.Conformance] only checks a maximum entry count when
// it is given a way to ask for one, and a cache is the store whose answer to
// that promise is the opposite of every other store's. It may discard and it
// must refuse nothing, and the suite's own cases are what say so, so a change
// that put the front end's admission gate back in front of the policy is caught
// here by the portable suite as well as by
// TestTheEntryBoundHoldsWhenWritersRace.
//
// The bound the factory is given is the suite's, not the default, which is the
// whole point of the option: the cases fill the store to it several times over
// and a default of many thousands would make them slow for no gain.
func TestBalancedCacheConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return memory.NewBalancedCache(memory.Config{
			Clock:      clockAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	}, kvtest.WithClock(clock), kvtest.WithBoundedStore(func(tb testing.TB, maxEntries int64) iqkvs.Store {
		return memory.NewBalancedCache(memory.Config{MaxEntries: maxEntries})
	}))
}
