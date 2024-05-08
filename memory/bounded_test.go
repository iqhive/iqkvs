package memory_test

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/kvtest"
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
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
	GetString(ctx context.Context, key string) (string, bool, error)
	Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
	SetMany(ctx context.Context, items []iqkvs.SetItem) error
	AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error
	Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error]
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
			for w := range writers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range each {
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

// The conformance suite against a store that keeps its bound by evicting.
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
