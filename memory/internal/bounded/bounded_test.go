package bounded_test

import (
	"errors"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	ihash "github.com/iqhive/iqkvs/internal/hash"

	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/evict"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(_ *testing.T) engine.Engine {
		return bounded.New(bounded.Config{Shards: 4})
	})
}

func TestSingleShardTable(t *testing.T) {
	// One shard maximises contention, which is where a lock-ordering mistake
	// shows up rather than hiding behind luck.
	enginetest.Run(t, func(_ *testing.T) engine.Engine {
		return bounded.New(bounded.Config{Shards: 1})
	})
}

// Every policy is selectable by name, so every policy has to answer the same
// contract. A policy that only works because the default one was tested is a
// policy the bake-off cannot run.
func TestEveryPolicyPassesTheEngineSuite(t *testing.T) {
	for _, name := range bounded.PolicyNames() {
		t.Run(name, func(t *testing.T) {
			enginetest.Run(t, func(_ *testing.T) engine.Engine {
				return bounded.New(bounded.Config{Shards: 4, Policy: name})
			})
		})
	}
}

// An unknown policy name must not fall back to the default. A store that
// reported one policy in its descriptor and ran another would make every
// eviction number in the bake-off a measurement of the wrong thing.
func TestAnUnknownPolicyIsRefused(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("an unknown policy name was accepted")
		}
	}()
	bounded.New(bounded.Config{Shards: 1, Policy: "no-such-policy"})
}

// This table cannot offer a snapshot, and must not claim to: a snapshot of a
// structure that is mutated in place would either be a copy of everything or a
// lie.
func TestNoSnapshotIsClaimed(t *testing.T) {
	var e engine.Engine = bounded.New(bounded.Config{Shards: 4})
	if _, ok := e.(engine.Snapshotter); ok {
		t.Error("the bounded table claims snapshots it cannot provide consistently")
	}
	tr := e.Traits()
	if tr.Snapshot || tr.Ordered || tr.RangeIsConsistent {
		t.Errorf("the traits claim capabilities this table does not have: %+v", tr)
	}
}

// A caller who must not lose a key has to be able to tell that this store drops
// them, from the descriptor alone and without knowing which engine it got. Two
// things say so: the bound, and the name.
func TestTraitsSayTheStoreEvicts(t *testing.T) {
	e := bounded.New(bounded.Config{Shards: 4, MaxEntries: 1000})
	tr := e.Traits()
	if tr.MaxEntries != 1000 {
		t.Errorf("Traits reports MaxEntries %d, want 1000", tr.MaxEntries)
	}
	if len(tr.Name) < 8 || tr.Name[:8] != "evicting" {
		t.Errorf("the name %q does not begin by saying that the store evicts", tr.Name)
	}

	// The shard capacities have to add up to the bound. A remainder dropped
	// when the bound was divided would make the store keep a promise slightly
	// smaller than the one it was given, and nothing else would say so.
	if held := fill(t, e, 2000, ""); held > 1000 {
		t.Errorf("the store holds %d entries with a bound of 1000", held)
	}
}

// The count of pointers per entry decides how mark time scales, and it is
// reported rather than measured because Go exposes no way to count it at run
// time. That makes it exactly the number an engine can flatter itself with, so
// it is counted here from the structures the engine actually allocates instead
// of being asserted as a constant.
func TestGCPointersPerEntryIsCountedFromTheLayout(t *testing.T) {
	// What the swiss table stores under each key.
	inEntry := pointerWords(bounded.EntryTypeForTest())
	// The key itself, which the swiss table stores beside the value. Its type
	// is unexported in another package, so the header is counted directly:
	// one string, one pointer.
	inKey := pointerWords(reflect.TypeFor[string]())
	// The identifier map's value, which is how an evicted identifier becomes a
	// deletion. Its key is a uint64 and traces nothing.
	inOwner := pointerWords(bounded.OwnerTypeForTest())

	counted := inEntry + inKey + inOwner
	if counted != bounded.ClaimedGCPointersPerEntry {
		t.Errorf("the layout traces %d pointers per entry (%d in the entry, %d in the key, %d in the identifier map) "+
			"and the engine claims %d", counted, inEntry, inKey, inOwner, bounded.ClaimedGCPointersPerEntry)
	}
	if got := bounded.New(bounded.Config{Shards: 1}).Traits().GCPointersPerEntry; got != float64(counted) {
		t.Errorf("Traits reports %v pointers per entry, and the layout has %d", got, counted)
	}
}

// pointerWords counts the words of a type that the garbage collector has to
// trace, which is what "pointers per entry" means.
func pointerWords(typ reflect.Type) int {
	switch typ.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map, reflect.Func,
		reflect.String, reflect.Slice:
		return 1
	case reflect.Interface:
		return 2
	case reflect.Array:
		return typ.Len() * pointerWords(typ.Elem())
	case reflect.Struct:
		n := 0
		{
			fieldType := typ

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount;

			// The front end publishes an eviction as an event, so an eviction that is
			// reported twice is a duplicate event and one that is not reported at all is a
			// key that vanished with no record of why. FIFO is used because its order is
			// exact, so the test can name the victims rather than count them.
			fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				n += pointerWords(f.Type)

			}

		}
		return n
	default:
		return 0
	}
}

func TestEachEvictionIsReportedExactlyOnce(t *testing.T) {
	const (
		capacity = 8
		writes   = 20
	)

	var (
		mu      sync.Mutex
		evicted []string
		values  = make(map[string]string)
	)
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: capacity,
		Policy:     "fifo",
		OnEvict: func(key string, r engine.Record) {
			mu.Lock()
			defer mu.Unlock()
			evicted = append(evicted, key)
			values[key] = r.Val
		},
	})

	for i := range writes {
		put(t, e, "k"+strconv.Itoa(i), "v"+strconv.Itoa(i), 0)
	}

	if len(evicted) != writes-capacity {
		t.Fatalf("%d evictions reported for %d writes into a store of %d", len(evicted), writes, capacity)
	}
	seen := make(map[string]int, len(evicted))
	for _, k := range evicted {
		seen[k]++
	}
	for k, n := range seen {
		if n != 1 {
			t.Errorf("%q was reported evicted %d times", k, n)
		}
	}
	for i := range writes - capacity {
		k := "k" + strconv.Itoa(i)
		if seen[k] != 1 {
			t.Errorf("%q was not reported evicted, and first-in-first-out says it should have been", k)
		}
		if _, ok := e.Get(e.Hash(k), k, 0); ok {
			t.Errorf("%q was reported evicted and is still in the table", k)
		}
		if values[k] != "v"+strconv.Itoa(i) {
			t.Errorf("%q was reported evicted carrying %q", k, values[k])
		}
	}
	for i := writes - capacity; i < writes; i++ {
		k := "k" + strconv.Itoa(i)
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Errorf("%q was not evicted and is not in the table", k)
		}
	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	if stats.Evicted != uint64(len(evicted)) {
		t.Errorf("Stats reports %d evictions and the callback saw %d", stats.Evicted, len(evicted))
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// An entry whose expiry has passed is invisible and is still occupying a slot
// and a place in the eviction policy. If the bound were charged against what a
// caller can see rather than against what is there, a store full of expired
// entries would keep admitting writes until it ran out of memory, and the
// bound this engine exists to keep would not be kept.
func TestExpiredEntriesStillOccupyTheBound(t *testing.T) {
	const capacity = 4

	var evicted []string
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: capacity,
		Policy:     "fifo",
		OnEvict:    func(key string, _ engine.Record) { evicted = append(evicted, key) },
	})

	for i := range capacity {
		put(t, e, "old"+strconv.Itoa(i), "v", 100)
	}
	// Past every expiry, with no sweep in between.
	put(t, e, "new", "v", 0)

	if len(evicted) != 1 {
		t.Fatalf("%d evictions when writing into a store full of expired entries, want 1: "+
			"an expired entry that no sweep has reached is still occupying space", len(evicted))
	}
	if n := e.Len(); n != capacity {
		t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// The reject policy is the whole reason Update can fail. A store configured with
// it must refuse the write rather than drop somebody else's key, and refusing
// must change nothing at all.
func TestRejectRefusesRatherThanEvicting(t *testing.T) {
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: 2,
		Policy:     "reject",
		OnEvict:    func(string, engine.Record) { t.Error("the reject policy evicted an entry") },
	})
	put(t, e, "a", "1", 0)
	put(t, e, "b", "2", 0)

	_, err := e.Update(e.Hash("c"), "c", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "3"}, engine.ActionSet, nil
	})
	if err == nil {
		t.Fatal("a write into a full reject-mode store was accepted")
	}
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("the write failed with %v, want %v", err, iqkvs.ErrCapacity)
	}
	if _, ok := e.Get(e.Hash("c"), "c", 0); ok {
		t.Error("a refused write created a key")
	}
	if n := e.Len(); n != 2 {
		t.Errorf("a refused write left the store holding %d entries", n)
	}
	// Overwriting an existing key needs no room and must still be accepted.
	put(t, e, "a", "1-changed", 0)
	if r, _ := e.Get(e.Hash("a"), "a", 0); r.Val != "1-changed" {
		t.Errorf("an overwrite of an existing key in a full store was refused: %q", r.Val)
	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	if stats.Rejected != 1 {
		t.Errorf("Stats reports %d rejected writes, want 1", stats.Rejected)
	}
}

// Clearing is what the caller asked for, and eviction is what the store does to
// a caller who asked for something else. Reporting the first as the second would
// bury the events that mean something under one per entry.
func TestClearFiresNoEvictionCallback(t *testing.T) {
	var clearing bool
	e := bounded.New(bounded.Config{
		Shards:     2,
		MaxEntries: 64,
		OnEvict: func(key string, _ engine.Record) {
			if clearing {
				t.Errorf("Clear reported %q as an eviction", key)
			}
		},
	})
	fill(t, e, 32, "")
	clearing = true
	e.Clear()
	clearing = false
	if n := e.Len(); n != 0 {
		t.Errorf("the store holds %d entries after Clear", n)
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
	// A cleared store must still evict correctly, which it will not if the
	// policy was left holding the identifiers of entries that have gone.
	fill(t, e, 200, "")
	if n := e.Len(); n > 64 {
		t.Errorf("the store holds %d entries after Clear and a refill, with a bound of 64", n)
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// A scan must not promote what it touches. A cache whose Range counted as a read
// would have its whole working set reordered by one enumeration, which is the
// pollution an admission policy is chosen to survive; exact recency makes the
// consequence nameable rather than statistical.
func TestRangeDoesNotPromote(t *testing.T) {
	const capacity = 4

	var evicted []string
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: capacity,
		Policy:     "lru",
		OnEvict:    func(key string, _ engine.Record) { evicted = append(evicted, key) },
	})
	for i := range capacity {
		put(t, e, "k"+strconv.Itoa(i), "v", 0)
	}

	// k0 is the least recently used until it is read, after which k1 is.
	if _, ok := e.Get(e.Hash("k0"), "k0", 0); !ok {
		t.Fatal("k0 was not stored")
	}
	e.Range(0, func(string, engine.Record) bool { return true })

	put(t, e, "new", "v", 0)
	if len(evicted) != 1 || evicted[0] != "k1" {
		t.Errorf("the victim was %v, want [k1]: a Range reordered the recency it walked over", evicted)
	}
}

// The bound has to hold under churn, and the table, the identifier map and the
// policy have to stay in step while it does. A divergence between them is
// silent: the store keeps answering and the policy starts naming victims that
// are not there.
func TestTheBoundIsKeptUnderChurn(t *testing.T) {
	for _, name := range bounded.PolicyNames() {
		t.Run(name, func(t *testing.T) {
			const (
				capacity = 128
				keys     = 512
				rounds   = 20
			)
			e := bounded.New(bounded.Config{Shards: 4, MaxEntries: capacity, Policy: name})

			for round := range rounds {
				for i := range keys {
					k := "k" + strconv.Itoa((round*7+i*13)%keys)
					_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: "v"}, engine.ActionSet, nil
					})
					// The reject policy refuses once it is full, which is not a
					// failure but the whole of its behaviour.
					if err != nil && name != "reject" {
						t.Fatalf("write failed: %v", err)
					}
					if i%5 == 0 {
						e.Get(e.Hash(k), k, 0)
					}
					if i%17 == 0 {
						_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
							return engine.Record{}, engine.ActionDelete, nil
						})
						if err != nil {
							t.Fatalf("delete failed: %v", err)
						}
					}
				}
				if n := e.Len(); n > capacity {
					t.Fatalf("round %d: the store holds %d entries with a bound of %d", round, n, capacity)
				}
				if err := e.CheckInvariantsForTest(); err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
				checkBytesAgainstContents(t, e)
			}
		})
	}
}

// Expiry and eviction remove entries by different routes, and both have to
// leave the table, the identifier map, the policy and the byte counter
// agreeing. This runs them against each other: a store whose entries expire
// while it is also evicting is where a removal that updates three of the four
// shows up.
func TestExpiryAndEvictionTogether(t *testing.T) {
	const (
		capacity = 64
		keys     = 400
	)
	e := bounded.New(bounded.Config{Shards: 4, MaxEntries: capacity})

	now := int64(1)
	for i := range keys {
		k := "k" + strconv.Itoa(i)
		exp := int64(0)
		if i%3 == 0 {
			exp = now + 10
		}
		_, err := e.Update(e.Hash(k), k, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "value-" + strconv.Itoa(i), Exp: exp}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		now++

		if i%16 == 0 {
			for shard := range e.Shards() {
				e.SweepShard(shard, now, 4, nil)
			}
			if err := e.CheckInvariantsForTest(); err != nil {
				t.Fatalf("after write %d and a sweep: %v", i, err)
			}
		}
	}

	// Sweep everything that has expired, then check the accounting against what
	// is actually there. Range skips expired entries and Bytes counts them, so
	// the two only have to agree once nothing expired is left.
	for range 4 {
		for shard := range e.Shards() {
			e.SweepShard(shard, now+1000, capacity, nil)
		}
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Fatal(err)
	}
	checkBytesAgainstContents(t, e)
	if n := e.Len(); n > capacity {
		t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
	}
}

// An atomic batch decides before it applies, and making room for it happens
// between the two. That is the one place where the batch's own accounting can
// go wrong, because eviction may remove a key the batch was about to overwrite.
func TestBatchIntoAFullStore(t *testing.T) {
	const capacity = 8
	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: capacity, Policy: "fifo"})
	for i := range capacity {
		put(t, e, "k"+strconv.Itoa(i), "value", 0)
	}
	keys := []string{"k0", "batch-a", "batch-b"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = e.Hash(k)
	}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "value"}, engine.ActionSet, nil
	}, true)
	if err != nil {
		t.Fatal(err)
	}

	if n := e.Len(); n != capacity {
		t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
	}
	// A key counted twice by the batch, or a key whose eviction was accounted
	// for and then written again, shows up here and nowhere else.
	checkBytesAgainstContents(t, e)
	for _, k := range keys {
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Errorf("%q was written by the batch and is not there", k)
		}
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// An atomic batch either happens or it does not. The bound is what used to
// break that: room was reserved for the batch's net gain, while the writes were
// charged against the bound one at a time in the order they were given, so a
// batch whose sets came before its deletes went over the bound in the middle
// and was refused half applied. The defect left "a" written, "p0" and "p1"
// still there and ErrCapacity returned, which is three ways of saying the batch
// was not atomic.
//
// Reject is the policy that shows it, because it is the one that cannot cover a
// mispriced batch by evicting something.
func TestAnAtomicBatchIsWhollyAppliedWhenItsDeletesPayForItsSets(t *testing.T) {
	const capacity = 10
	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: capacity, Policy: "reject"})
	for i := range capacity - 1 {
		put(t, e, "p"+strconv.Itoa(i), "v", 0)
	}

	keys := []string{"a", "b", "p0", "p1"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = e.Hash(k)
	}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		if i < 2 {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}
		return engine.Record{}, engine.ActionDelete, nil
	}, true)
	// Reported rather than fatal, so that a run against the defect shows the
	// half-applied store as well as the refusal.
	if err != nil {
		t.Errorf("a batch that deletes as many keys as it adds was refused: %v", err)
	}

	for _, k := range []string{"a", "b"} {
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Errorf("%q was set by the batch and is not there", k)
		}
	}
	for _, k := range []string{"p0", "p1"} {
		if _, ok := e.Get(e.Hash(k), k, 0); ok {
			t.Errorf("%q was deleted by the batch and is still there", k)
		}
	}
	if n := e.Len(); n != capacity-1 {
		t.Errorf("the store holds %d entries after a batch that left it with %d", n, capacity-1)
	}
	checkBytesAgainstContents(t, e)
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// The other half of the same promise: a batch that genuinely does not fit has
// to be refused before it writes anything, not after. Pricing the batch on what
// it leaves behind must not turn into pricing it on nothing at all.
func TestAnAtomicBatchThatCannotFitLeavesNoTrace(t *testing.T) {
	const capacity = 10
	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: capacity, Policy: "reject"})
	for i := range capacity {
		put(t, e, "p"+strconv.Itoa(i), "v", 0)
	}

	keys := []string{"a", "b"}
	hs := []uint64{e.Hash("a"), e.Hash("b")}
	_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "v"}, engine.ActionSet, nil
	}, true)
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("a batch of two new keys into a full store that never evicts returned %v", err)
	}

	for _, k := range keys {
		if _, ok := e.Get(e.Hash(k), k, 0); ok {
			t.Errorf("%q was written by a batch that was refused", k)
		}
	}
	for i := range capacity {
		k := "p" + strconv.Itoa(i)
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Errorf("%q was lost to a batch that was refused", k)
		}
	}
	if n := e.Len(); n != capacity {
		t.Errorf("the store holds %d entries after a refused batch and held %d before it", n, capacity)
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// A batch that trades one key for another must not cost a third. Charging the
// bound step by step made a full store evict its oldest key to admit the
// batch's new one and then delete the key the batch was trading it for, so the
// store came back one live entry below its bound with nothing having asked for
// that key to go. On a hit-rate comparison that is a silent subtraction from
// the number being measured.
func TestAnAtomicBatchThatTradesOneKeyForAnotherEvictsNothing(t *testing.T) {
	const capacity = 10
	var evicted []string
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: capacity,
		Policy:     "fifo",
		OnEvict:    func(k string, _ engine.Record) { evicted = append(evicted, k) },
	})
	for i := range capacity {
		put(t, e, "p"+strconv.Itoa(i), "v", 0)
	}

	keys := []string{"a", "p9"}
	hs := []uint64{e.Hash("a"), e.Hash("p9")}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		if i == 0 {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}
		return engine.Record{}, engine.ActionDelete, nil
	}, true)
	if err != nil {
		t.Fatalf("a batch that adds one key and removes one was refused: %v", err)
	}

	if len(evicted) != 0 {
		t.Errorf("a batch that freed as much room as it took evicted %v", evicted)
	}
	if _, ok := e.Get(e.Hash("p0"), "p0", 0); !ok {
		t.Error("the oldest key was evicted for a batch that needed no room")
	}
	if n := e.Len(); n != capacity {
		t.Errorf("the store holds %d entries with a bound of %d after trading one key for another", n, capacity)
	}
	checkBytesAgainstContents(t, e)
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// A key the batch adds and then removes again costs the bound nothing, and a
// batch is priced on what it leaves behind rather than on every step it takes.
// Counting the steps instead charges this batch for an entry that is gone by
// the time the batch is over, and a full store with a policy that never evicts
// then refuses a batch that fits.
func TestAnAtomicBatchIsPricedOnWhatItLeavesBehind(t *testing.T) {
	const capacity = 10
	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: capacity, Policy: "reject"})
	for i := range capacity {
		put(t, e, "p"+strconv.Itoa(i), "v", 0)
	}

	keys := []string{"a", "a"}
	hs := []uint64{e.Hash("a"), e.Hash("a")}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		if i == 0 {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}
		return engine.Record{}, engine.ActionDelete, nil
	}, true)
	if err != nil {
		t.Fatalf("a batch that adds a key and removes it again was refused: %v", err)
	}

	if _, ok := e.Get(e.Hash("a"), "a", 0); ok {
		t.Error(`"a" was deleted by the last step of the batch and is still there`)
	}
	if n := e.Len(); n != capacity {
		t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
	}
	checkBytesAgainstContents(t, e)
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// Mixed atomic batches are the case the shared engine suite does not exercise,
// and the bound arithmetic that decides whether one of them is atomic lives
// nowhere else. This walks random ones over every policy and holds each to the
// whole of the promise: whatever the batch's steps are and whatever order they
// come in, what the store holds afterwards is what it held before, minus the
// keys the policy evicted, plus the batch's own writes when it succeeded and
// nothing at all when it was refused.
//
// It is written against the outcome rather than against the mechanism, so that
// a later change to how room is priced is judged by what it leaves in the store
// rather than by whether it still counts the way this one does.
func TestRandomMixedAtomicBatchesAreAllOrNothing(t *testing.T) {
	const (
		capacity = 24
		keyspace = 40
		rounds   = 400
	)
	for _, name := range bounded.PolicyNames() {
		t.Run(name, func(t *testing.T) {
			var evicted []string
			e := bounded.New(bounded.Config{
				Shards:     4,
				MaxEntries: capacity,
				Policy:     name,
				PolicySeed: 1,
				// A seeded hasher, so that a batch that breaks this can be
				// replayed: which shard a key lands in decides which shard has
				// to make room.
				Hasher:  ihash.NewWyHashSeeded(1),
				OnEvict: func(k string, _ engine.Record) { evicted = append(evicted, k) },
			})
			// The prefill tolerates a refusal, because a store of twenty-four
			// over four shards with a policy that never evicts fills some
			// shards before others and the starting state is not what this test
			// is about.
			for i := range keyspace {
				k := "k" + strconv.Itoa(i)
				if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "v0"}, engine.ActionSet, nil
				}); err != nil && !errors.Is(err, iqkvs.ErrCapacity) {
					t.Fatalf("filling with %q: %v", k, err)
				}
			}

			rng := rand.New(rand.NewPCG(1, 2))
			for round := range rounds {
				n := rng.IntN(6) + 1
				keys := make([]string, 0, n)
				actions := make([]engine.Action, 0, n)
				vals := make([]string, 0, n)
				for range n {
					keys = append(keys, "k"+strconv.Itoa(rng.IntN(keyspace)))
					// Sets twice as often as deletes, so that the store spends
					// most of its time at the bound, which is where a batch has
					// to make room and where the arithmetic matters.
					actions = append(actions, []engine.Action{
						engine.ActionSet, engine.ActionSet, engine.ActionDelete, engine.ActionNone,
					}[rng.IntN(4)])
					vals = append(vals, "v"+strconv.Itoa(round))
				}
				hs := make([]uint64, len(keys))
				for i, k := range keys {
					hs[i] = e.Hash(k)
				}

				before := contents(e)
				evicted = evicted[:0]
				_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: vals[i]}, actions[i], nil
				}, true)
				refused := err != nil
				if refused && !errors.Is(err, iqkvs.ErrCapacity) {
					t.Fatalf("round %d: batch %v returned %v", round, keys, err)
				}

				// The eviction comes first because it is what made room for the
				// batch, so a key the policy discarded and the batch then wrote
				// is there at the end.
				want := before
				for _, k := range evicted {
					delete(want, k)
				}
				if !refused {
					for i, k := range keys {
						switch actions[i] {
						case engine.ActionSet:
							want[k] = vals[i]
						case engine.ActionDelete:
							delete(want, k)
						case engine.ActionNone:
						}
					}
				}
				if got := contents(e); !maps.Equal(got, want) {
					t.Fatalf("round %d: batch %v with actions %v (refused=%v, evicted %v) left %v, want %v",
						round, keys, actions, refused, evicted, got, want)
				}
				if n := e.Len(); n > capacity {
					t.Fatalf("round %d: the store holds %d entries with a bound of %d", round, n, capacity)
				}
				if err := e.CheckInvariantsForTest(); err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
			}
		})
	}
}

// contents reads the whole store into a map, which is what a batch's effect has
// to be judged against: the store's own counters cannot say which keys moved.
func contents(e engine.Engine) map[string]string {
	m := make(map[string]string)
	e.Range(0, func(k string, r engine.Record) bool {
		m[k] = r.Val
		return true
	})
	return m
}

// Get calls the eviction policy outside the shard lock on purpose, but the
// policy itself has to be taken out of the shard under the lock, because Clear
// replaces that field. An interface value is two words written one after the
// other, so a reader that caught the field between the two would call one
// policy's method on another policy's data. The defect this protects against
// read the field after the read lock had already been released; nothing in the
// store's answers shows it, so it is the race detector that fails this test.
func TestGetTakesThePolicyOutOfTheShardUnderTheLock(t *testing.T) {
	const (
		readers = 4
		keys    = 4
		rounds  = 5000
	)
	// One shard, so that every reader and the clear are working on the same
	// policy field rather than spread over sixty-four of them, and a bound
	// large enough that nothing here is about eviction.
	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: 64})
	name := func(i int) string { return "k" + strconv.Itoa(i) }
	refill := func() {
		for i := range keys {
			put(t, e, name(i), "v", 0)
		}
	}
	refill()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := name(i % keys)
				e.Get(e.Hash(k), k, 0)
			}
		}()
	}

	for range rounds {
		e.Clear()
		refill()
	}
	close(stop)
	wg.Wait()

	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// The read path calls into the eviction policy outside the shard lock, so the
// policy is being driven concurrently with the writes that evict from it. This
// is where that goes wrong under the race detector if it is going to.
func TestConcurrentReadsWritesAndEvictions(t *testing.T) {
	const (
		capacity = 256
		writers  = 4
		readers  = 8
		rounds   = 2000
	)
	var evictions atomic.Int64
	e := bounded.New(bounded.Config{
		Shards:     4,
		MaxEntries: capacity,
		OnEvict:    func(string, engine.Record) { evictions.Add(1) },
	})

	var writeWG, readWG sync.WaitGroup
	stop := make(chan struct{})
	var failures atomic.Int64

	for w := range writers {
		writeWG.Add(1)
		go func() {
			defer writeWG.Done()
			for i := range rounds {
				k := "k" + strconv.Itoa((w*rounds+i)%1024)
				_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: strconv.Itoa(i)}, engine.ActionSet, nil
				})
				if err != nil {
					failures.Add(1)
					return
				}
			}
		}()
	}
	for range readers {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := range 1024 {
					k := "k" + strconv.Itoa(i)
					// The value must be whole: a torn read would show a value
					// that was never written.
					if r, ok := e.Get(e.Hash(k), k, 0); ok {
						if _, err := strconv.Atoi(r.Val); err != nil {
							failures.Add(1)
							return
						}
					}
				}
			}
		}()
	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := failures.Load(); n != 0 {
		t.Errorf("%d concurrent operation(s) produced a value that was never written or failed", n)
	}
	if n := e.Len(); n > capacity {
		t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
	}
	if evictions.Load() == 0 {
		t.Error("a store of 256 given a thousand keys evicted nothing")
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

func put(t *testing.T, e engine.Engine, key, value string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// checkBytesAgainstContents holds the byte counters to what the store actually
// holds. They are maintained by hand on six paths, one of which is eviction,
// and an error in them is invisible: the store keeps answering and reports a
// size no operation can explain.
//
// Both halves are checked apart, because an eviction gives back a key and a
// value together and one that gave back the key's bytes twice, or not at all,
// would leave the sum right for exactly as long as the two errors matched.
func checkBytesAgainstContents(t *testing.T, e engine.Engine) {
	t.Helper()
	var wantKeys, wantValues int64
	e.Range(0, func(k string, r engine.Record) bool {
		wantKeys += int64(len(k))
		wantValues += int64(len(r.Val))
		return true
	})
	if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
		t.Errorf("the table reports %d bytes of keys and %d of values, and the entries in the "+
			"store come to %d and %d", keys, values, wantKeys, wantValues)
	}
}

// fill writes n keys and reports how many the store still holds.
func fill(t *testing.T, e engine.Engine, n int, prefix string) int64 {
	t.Helper()
	for i := range n {
		put(t, e, prefix+"k"+strconv.Itoa(i), "v", 0)
	}
	return e.Len()
}

// A batch is priced on what it leaves behind, so a batch that deletes as much as
// it adds needs no room and is given none. What it must not do is take the room
// anyway while it runs. Running every set in a batch before every delete let one
// shard reach twice its bound in the middle of a batch, and the table underneath
// grows to hold whatever it is asked to hold and never gives that memory back:
// a store of a thousand entries, given one such batch, kept an index sized for
// two thousand for the rest of its life. Nothing else in the store said so,
// because the entry count came back to the bound as soon as the batch was over.
//
// Both shapes are here because they fail differently. The first deletes the keys
// that were already there, which is the reported one; the second deletes the
// keys the batch itself has just added, which is a batch that leaves the store
// exactly as it found it and so is the clearest statement that the peak is not
// the price.
func TestAnAtomicBatchDoesNotLeaveTheIndexAtItsPeak(t *testing.T) {
	const capacity = 1000
	for _, tc := range []struct {
		name    string
		deletes func(i int) string
	}{
		{"deleting the keys that were there", func(i int) string { return "p" + strconv.Itoa(i) }},
		{"deleting the keys it just added", func(i int) string { return "n" + strconv.Itoa(i) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var evicted int
			e := bounded.New(bounded.Config{
				Shards: 1, MaxEntries: capacity, Policy: "fifo",
				OnEvict: func(string, engine.Record) { evicted++ },
			})
			for i := range capacity {
				put(t, e, "p"+strconv.Itoa(i), "v", 0)
			}
			var before iqkvs.Stats
			e.Stats(&before)

			// Every set first and every delete after, which is the order that
			// costs the most and the order a caller is most likely to give.
			keys := make([]string, 0, 2*capacity)
			for i := range capacity {
				keys = append(keys, "n"+strconv.Itoa(i))
			}
			for i := range capacity {
				keys = append(keys, tc.deletes(i))
			}
			hs := make([]uint64, len(keys))
			for i, k := range keys {
				hs[i] = e.Hash(k)
			}
			_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
				if i < capacity {
					return engine.Record{Val: "v"}, engine.ActionSet, nil
				}
				return engine.Record{}, engine.ActionDelete, nil
			}, true)
			if err != nil {
				t.Fatalf("a batch that deletes as many keys as it adds was refused: %v", err)
			}

			var after iqkvs.Stats
			e.Stats(&after)
			if after.IndexBytes > before.IndexBytes {
				t.Errorf("the index went from %d bytes to %d for a batch that left the store the size it found it",
					before.IndexBytes, after.IndexBytes)
			}
			if n := e.Len(); n != capacity {
				t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
			}
			if evicted != 0 {
				t.Errorf("a batch that freed as much room as it took evicted %d entries", evicted)
			}
			checkBytesAgainstContents(t, e)
			if err := e.CheckInvariantsForTest(); err != nil {
				t.Error(err)
			}
		})
	}
}

// Pricing a batch costs the same whether or not the policy's victims are the
// batch's own keys.
//
// The reservation prices the shard, evicts, and prices it again, because the
// policy may name a victim the batch had counted on finding. Pricing it by
// reading the whole batch again made that a read of the batch per round of
// eviction, and a round is a single eviction when every victim is one of the
// batch's own keys, so the reservation became a read of the batch per entry
// evicted. It is the write path of a store at its bound, which is the case this
// engine exists for.
//
// The provoking batch overwrites the very keys FIFO is about to discard, so each
// eviction takes a key the batch had counted on and leaves the shard needing one
// more. The control is the same size into the same store and evicts the same
// number of entries, and differs only in that its keys are new, which is a
// single round. Anything the two have in common cancels.
//
// A threshold rather than a number, because a number from this machine is
// provisional. Measured on a busy sixty-four core machine: the two are within a
// third of each other with the reservation as it is, and the provoking batch
// costs between five and ten times the control when the reservation reads the
// batch again, which is what this used to do.
func TestPricingABatchDoesNotCostAReadOfItPerEviction(t *testing.T) {
	// Three is four times clear of the worst reading either way, which is the
	// margin that keeps this from failing for the wrong reason.
	const ratioLimit = 3.0

	control := batchCost(t, false)
	provoking := batchCost(t, true)
	ratio := float64(provoking) / float64(control)
	t.Logf("a batch of new keys took %v and a batch of the keys about to be evicted took %v, %.2f times as long",
		control, provoking, ratio)
	if ratio > ratioLimit {
		t.Errorf("pricing a batch whose own keys are evicted cost %.2f times pricing one whose keys are not,"+
			" against a limit of %.1f", ratio, ratioLimit)
	}
}

// batchCost is the fastest one atomic batch of a thousand sets into a full
// store is, over a fresh store each time.
//
// When hostile, the batch's keys are the oldest keys in the store, which under
// FIFO are exactly the ones eviction is about to take, so every entry the
// reservation frees is one the batch was relying on. Otherwise they are keys the
// store has never seen, and one round of eviction settles the whole batch.
//
// The fastest rather than the average, for the reason
// TestWheelStepCostsItsBudgetAndNotItsBacklog gives: a run interrupted by
// another process is slower and never faster, so the minimum over several
// samples is the closest reading to the work itself that a busy machine gives.
func batchCost(t *testing.T, hostile bool) time.Duration {
	t.Helper()
	const (
		capacity = 2048
		batch    = 1024
	)
	best := time.Duration(1) << 62
	for range 7 {
		e := bounded.New(bounded.Config{
			Shards: 1, MaxEntries: capacity, Policy: "fifo",
			// A seeded hasher and one shard, so that the store's FIFO order is
			// the order the keys were written and the batch can name it.
			Hasher: ihash.NewWyHashSeeded(1), ExpectedEntries: capacity,
		})
		old := make([]string, capacity)
		for i := range old {
			old[i] = "old" + strconv.Itoa(i)
			put(t, e, old[i], "v", 0)
		}
		keys := make([]string, batch)
		for i := range keys {
			// One key the store has not got, whatever the shape, so that the
			// batch needs room at all and the reservation runs.
			if hostile && i < batch-1 {
				keys[i] = old[i]
			} else {
				keys[i] = "new" + strconv.Itoa(i)
			}
		}
		hs := make([]uint64, batch)
		for i, k := range keys {
			hs[i] = e.Hash(k)
		}

		start := time.Now()
		_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}, true)
		best = min(best, time.Since(start))
		if err != nil {
			t.Fatalf("a batch of %d keys into a store of %d was refused: %v", batch, capacity, err)
		}
	}
	return best
}

// The property: Stats adds this table's rejections to the count it was given
// rather than assigning over it. Rejected is one number with two contributors,
// the store in front of this table and this table, and the snapshot arrives here
// with the front end's contribution already in it.
//
// The defect this was written for: it assigned. That silently discarded whatever
// the front end had counted, which is the writes it turned away at its own
// admission gate and the atomic batches no eviction could have made room for. The
// front end compensated by adding the field back to itself around the call, and
// because sixteen of the seventeen engines leave the field alone, on all of those
// the front end's own count survived the call and was then doubled. Measured with
// that pair in place: a store bounded at two, given four keys and refusing two,
// reported four. Assigning is the half of the pair that lives here, and adding is
// what lets the other half be nothing at all.
//
// One shard, because the property is about arithmetic and not about placement:
// with one shard the second key into a store bounded at one is refused because
// the store is full, rather than because of which shard it hashed into, so the
// number this adds is known exactly and the assertion can be an equality.
func TestStatsAddsItsRejectionsToTheOnesItWasGiven(t *testing.T) {
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: 1,
		Policy:     "reject",
	})
	put(t, e, "a", "1", 0)

	_, err := e.Update(e.Hash("b"), "b", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "2"}, engine.ActionSet, nil
	})
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("a write into a full reject-mode store failed with %v, want %v", err, iqkvs.ErrCapacity)
	}

	// The seven stands for what a front end had already counted before it handed
	// the snapshot down. Any number this table did not produce would do; a number
	// that is not one makes an assignment and an addition tell different stories.
	const alreadyCounted = 7
	dst := iqkvs.Stats{Rejected: alreadyCounted}
	e.Stats(&dst)

	if dst.Rejected != alreadyCounted+1 {
		t.Errorf("Stats was given %d rejections and one of its own and reports %d, want %d",
			alreadyCounted, dst.Rejected, alreadyCounted+1)
	}
}

// criterion 10 ranks the eviction policies and the admission filters
// together, because a doorkeeper in front of a cheap policy and an expensive
// policy on its own are two ways of buying the same thing rather than
// alternatives to nothing. The tests from here to the end of the file are what
// hold [bounded.Config.Admission] to what its doc comment promises: that the
// filter decides on a write which would displace a resident entry and on no
// other write, that it never decides on a read, and that a candidate it turns
// away leaves the store exactly as it was.

// An unknown filter name must not fall back to no filter, nor to another one. A
// store that reported one filter in its descriptor and ran another would make
// every admission number in the bake-off a measurement of the wrong thing,
// which is why an unknown policy name panics as well.
func TestAnUnknownAdmissionFilterIsRefused(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("an unknown admission filter name was accepted")
		}
	}()
	bounded.New(bounded.Config{Shards: 1, Admission: "clairvoyant"})
}

// Every filter the evict package has must be selectable by name here, and a
// store that has one must say so in its traits.
//
// The traits are what the front end builds a descriptor from, and the
// descriptor is the only place a caller can see that this store refuses writes
// that the same store without a filter would take. A filter that existed and
// could not be named from a configuration would be unreachable; one that could
// be named without moving the traits would be invisible.
func TestEveryFilterIsSelectableAndIsNamedInTheTraits(t *testing.T) {
	plain := bounded.New(bounded.Config{Shards: 2}).Traits().Name
	if strings.Contains(plain, "admission") {
		t.Errorf("a store with no filter describes itself as %q", plain)
	}
	for _, name := range evict.AdmissionNames() {
		t.Run(name, func(t *testing.T) {
			// The register has to be honest in both directions: the name a
			// configuration gives is what the traits report, so a name that
			// built some other filter would be reported as the filter it is
			// not.
			filter, ok := evict.NewAdmission(name, evict.Config{Capacity: 16})
			if !ok {
				t.Fatalf("%q is one of AdmissionNames and NewAdmission does not build it", name)
			}
			if filter.Name() != name {
				t.Errorf("%q builds a filter that calls itself %q", name, filter.Name())
			}
			got := bounded.New(bounded.Config{Shards: 2, Admission: name}).Traits().Name
			if !strings.Contains(got, name) {
				t.Errorf("a store filtering by %q describes itself as %q", name, got)
			}
			if got == plain {
				t.Errorf("a store with a filter and one without both describe themselves as %q", got)
			}
		})
	}
}

// A filter must not change what the engine does with the operations that have
// nothing to do with admission. The suite fills a store far below its bound, so
// nothing is ever displaced and the gate is never asked; what it checks is that
// the bookkeeping the gate added to the write path left every other promise
// alone.
func TestEveryFilterPassesTheEngineSuite(t *testing.T) {
	for _, name := range evict.AdmissionNames() {
		t.Run(name, func(t *testing.T) {
			enginetest.Run(t, func(_ *testing.T) engine.Engine {
				return bounded.New(bounded.Config{Shards: 4, Admission: name})
			})
		})
	}
}

// The filter is asked about a write that would displace a resident entry and
// about no other write. A store below its bound displaces nothing, so there is
// nothing to weigh a candidate against, and a filter must not turn away a write
// the store has room for however cold the key looks.
//
// The store is driven past its bound first, so that the shard has a bar and a
// gate asked on every write would have something to refuse with. Room is then
// made by deleting, which is the case a gate placed one line higher gets wrong:
// the deletions leave the shard below its bound, so the writes that follow cost
// nobody their place. The last write is the other half of the same property:
// once the shard is full again the gate is armed, so a test that only showed
// writes being accepted would also pass on a store that had no filter at all.
func TestTheFilterIsAskedOnlyWhenAWriteWouldDisplaceSomething(t *testing.T) {
	const capacity = 8
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: capacity,
		Policy:     "fifo",
		Admission:  "tinylfu",
	})
	for i := range capacity {
		put(t, e, "old-"+strconv.Itoa(i), "v", 0)
	}
	// One write past the bound, which is admitted without being weighed because
	// this shard has given nothing up yet, and which leaves behind the entry
	// every later candidate is weighed against.
	put(t, e, "old-8", "v", 0)

	del(t, e, "old-1")
	del(t, e, "old-2")

	before := stats(e)
	for _, k := range []string{"new-0", "new-1"} {
		if _, err := e.Update(e.Hash(k), k, 0, setTo("v")); err != nil {
			t.Fatalf("%q was refused although the store was below its bound: %v", k, err)
		}
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Errorf("%q was accepted and is not in the table", k)
		}
	}
	if after := stats(e); after.Rejected != before.Rejected {
		t.Errorf("%d writes into a store with room were refused",
			after.Rejected-before.Rejected)
	}

	// The shard is full again, so this one does displace something and is
	// weighed. It is a key nobody has asked for before, and the bar is a key
	// that was written, so a tie goes to the incumbent.
	if _, err := e.Update(e.Hash("cold"), "cold", 0, setTo("v")); !errors.Is(err, bounded.ErrNotAdmitted) {
		t.Errorf("a cold key into a full store was answered with %v, want %v",
			err, bounded.ErrNotAdmitted)
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// This is what the filter is for. A pass over keys nobody will ask for again
// empties a cache that took hours to fill, because to an eviction policy every
// new key looks as good as the entry it is pushing out; a filter answers the
// other half of the question and the resident set survives.
//
// Both arms run the same workload, so the comparison is between a store with a
// filter and the same store without one rather than against a number. The
// shapes they are held to are the two ends of that comparison: without a filter
// a scan of many times the bound takes the store, and with one the store keeps
// what it was holding. No figure is asserted, because how many stragglers get
// in depends on the sketch's collisions, which depend on its seed.
//
// The shard count is the default, and the bound is small enough that the
// default divides into it, so the property is not one that holds only on a
// single shard.
func TestAScanDoesNotTakeAWorkingSetTheFilterHasSeen(t *testing.T) {
	const (
		working = 1024
		scan    = 20 * working
	)
	survivors := func(filter string) (resident, left int) {
		e := bounded.New(bounded.Config{
			MaxEntries: working,
			Policy:     "fifo",
			Admission:  filter,
			// Seeded, so that which shard each key lands in, and therefore how
			// much of the bound the imbalance wastes, is the same in both arms.
			Hasher: ihash.NewWyHashSeeded(1),
		})
		keys := make([]string, working)
		for i := range keys {
			keys[i] = "work-" + strconv.Itoa(i)
		}
		// Twice, because a working set is by definition asked for more than
		// once, and because a store that has only ever seen a key once cannot
		// tell it from a key it is seeing for the first time.
		for range 2 {
			for _, k := range keys {
				// A refusal here is legitimate: the bound is per shard, so a
				// shard that has taken more than its share is full while the
				// store is not, and the filter defends what it already holds.
				_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
			}
		}
		for _, k := range keys {
			if _, ok := e.Get(e.Hash(k), k, 0); ok {
				resident++
			}
		}
		for i := range scan {
			k := "scan-" + strconv.Itoa(i)
			_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
		}
		for _, k := range keys {
			if _, ok := e.Get(e.Hash(k), k, 0); ok {
				left++
			}
		}
		if err := e.CheckInvariantsForTest(); err != nil {
			t.Error(err)
		}
		return resident, left
	}

	openResident, openLeft := survivors("")
	if openLeft*4 >= openResident {
		t.Fatalf("without a filter a scan of %d keys left %d of %d residents, so this workload does not "+
			"threaten the store and the other half of this test proves nothing", scan, openLeft, openResident)
	}
	filtered, left := survivors("tinylfu")
	if left*2 <= filtered {
		t.Errorf("with a filter a scan of %d keys left %d of %d residents; without one it left %d of %d",
			scan, left, filtered, openLeft, openResident)
	}
}

// A candidate the filter turns away is not an eviction and it is not an expiry.
// It is the new entry not being stored, and every number and every event the
// store produces has to say that: nothing was discarded, so the eviction
// callback stays silent and the eviction count stands still, and no change was
// applied, so no subscriber hears about one. What did happen is a write refused
// for want of capacity, which is what the rejection count is.
//
// The error says which of the two refusals it is. A caller who tests for
// [iqkvs.ErrCapacity] is unaffected, because this wraps it; a caller who wants
// to know whether to raise the bound or to stop writing keys nobody asks for
// twice can tell the difference.
func TestACandidateTheFilterTurnsAwayIsNotAnEvictionAndNotAnExpiry(t *testing.T) {
	const capacity = 4

	var evicted, changed int
	e := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: capacity,
		Policy:     "fifo",
		Admission:  "tinylfu",
		OnEvict:    func(string, engine.Record) { evicted++ },
	})
	e.SetChangeHook(func(string, engine.Result) { changed++ })

	for i := range capacity {
		put(t, e, "old-"+strconv.Itoa(i), "v", 0)
	}
	put(t, e, "old-4", "v", 0)

	before, wasEvicted, wasChanged := stats(e), evicted, changed
	held := make(map[string]string, capacity)
	e.Range(0, func(k string, r engine.Record) bool { held[k] = r.Val; return true })

	_, err := e.Update(e.Hash("cold"), "cold", 0, setTo("v"))
	switch {
	case !errors.Is(err, bounded.ErrNotAdmitted):
		t.Fatalf("the refusal is %v, which is not %v", err, bounded.ErrNotAdmitted)
	case !errors.Is(err, iqkvs.ErrCapacity):
		t.Errorf("the refusal is %v, which does not unwrap to ErrCapacity", err)
	}

	after := stats(e)
	switch {
	case evicted != wasEvicted:
		t.Errorf("%d eviction callbacks fired for a candidate that displaced nothing", evicted-wasEvicted)
	case changed != wasChanged:
		t.Errorf("%d changes were published for a write that stored nothing", changed-wasChanged)
	case after.Evicted != before.Evicted:
		t.Errorf("the eviction count moved from %d to %d for a candidate that displaced nothing",
			before.Evicted, after.Evicted)
	case after.Expired != before.Expired:
		t.Errorf("the expiry count moved from %d to %d for a candidate nothing expired for",
			before.Expired, after.Expired)
	case after.Rejected != before.Rejected+1:
		t.Errorf("the rejection count moved from %d to %d, want one more", before.Rejected, after.Rejected)
	}

	if _, ok := e.Get(e.Hash("cold"), "cold", 0); ok {
		t.Error("the candidate the filter turned away is in the table")
	}
	now := make(map[string]string, capacity)
	e.Range(0, func(k string, r engine.Record) bool { now[k] = r.Val; return true })
	if !maps.Equal(held, now) {
		t.Errorf("the store held %v before the refusal and %v after it", held, now)
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// A defect that lives only in a batch path has been found repeatedly in this
// phase, so the gate is exercised through a plain batch and an atomic one as
// well as through a single key.
//
// The two batches fail differently and both are right. A plain batch is a
// sequence of single writes and stops at the first refusal; an atomic batch is
// applied entirely or not at all, so one key the filter will not admit refuses
// the whole of it, and because the filter is asked before the reservation
// evicts, a refused atomic batch has not even discarded anything. The third
// case is the one a gate on every set in the plan gets wrong: a batch whose
// deletes pay for its sets displaces nothing, so its new keys are never weighed
// however cold they are.
func TestTheFilterAppliesThroughAPlainBatchAndAnAtomicOne(t *testing.T) {
	const capacity = 16

	// full returns a store at its bound with a bar to weigh candidates against,
	// and the keys it is holding.
	full := func(t *testing.T, shards int, evicted, changed *int) (*bounded.Table, []string) {
		t.Helper()
		e := bounded.New(bounded.Config{
			Shards:     shards,
			MaxEntries: capacity,
			Policy:     "fifo",
			Admission:  "tinylfu",
			Hasher:     ihash.NewWyHashSeeded(1),
			OnEvict:    func(string, engine.Record) { *evicted++ },
		})
		e.SetChangeHook(func(string, engine.Result) { *changed++ })
		for i := range capacity * 3 {
			_, _ = e.Update(e.Hash("old-"+strconv.Itoa(i)), "old-"+strconv.Itoa(i), 0, setTo("v"))
		}
		var held []string
		e.Range(0, func(k string, _ engine.Record) bool { held = append(held, k); return true })
		return e, held
	}

	cold := func(n int) ([]uint64, []string) {
		keys := make([]string, n)
		for i := range keys {
			keys[i] = "cold-" + strconv.Itoa(i)
		}
		return nil, keys
	}

	for _, shards := range []int{1, 8} {
		for _, atomicBatch := range []bool{false, true} {
			t.Run("shards="+strconv.Itoa(shards)+"/atomic="+strconv.FormatBool(atomicBatch), func(t *testing.T) {
				var evicted, changed int
				e, held := full(t, shards, &evicted, &changed)
				_, keys := cold(capacity)
				hs := make([]uint64, len(keys))
				for i, k := range keys {
					hs[i] = e.Hash(k)
				}
				before := stats(e)
				evicted, changed = 0, 0

				_, err := e.UpdateMany(hs, keys, 0, setNth("v"), atomicBatch)
				if !errors.Is(err, bounded.ErrNotAdmitted) {
					t.Fatalf("a batch of cold keys into a full store was answered with %v, want %v",
						err, bounded.ErrNotAdmitted)
				}
				if atomicBatch {
					var now []string
					e.Range(0, func(k string, _ engine.Record) bool { now = append(now, k); return true })
					slices.Sort(held)
					slices.Sort(now)
					if !slices.Equal(held, now) {
						t.Errorf("a refused atomic batch left the store holding %v, and it held %v", now, held)
					}
					if evicted != 0 {
						t.Errorf("a refused atomic batch discarded %d entries", evicted)
					}
					if changed != 0 {
						t.Errorf("a refused atomic batch published %d changes", changed)
					}
				}
				for i, k := range keys {
					if _, ok := e.Get(hs[i], k, 0); ok && i > 0 {
						t.Errorf("%q was stored by a batch that was refused at an earlier key", k)
					}
				}
				if after := stats(e); after.Rejected == before.Rejected {
					t.Error("a batch refused by the filter was not counted as a rejection")
				}
				if err := e.CheckInvariantsForTest(); err != nil {
					t.Error(err)
				}
			})
		}
	}

	t.Run("a batch that displaces nothing is not weighed", func(t *testing.T) {
		var evicted, changed int
		e, held := full(t, 1, &evicted, &changed)
		if len(held) < 2 {
			t.Fatalf("the store is holding %d entries, which is too few to trade", len(held))
		}
		keys := []string{held[0], held[1], "cold-a", "cold-b"}
		hs := make([]uint64, len(keys))
		for i, k := range keys {
			hs[i] = e.Hash(k)
		}
		evicted = 0
		_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			if i < 2 {
				return engine.Record{}, engine.ActionDelete, nil
			}
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}, true)
		if err != nil {
			t.Fatalf("a batch that gives back as many slots as it takes was refused: %v", err)
		}
		for _, k := range []string{"cold-a", "cold-b"} {
			if _, ok := e.Get(e.Hash(k), k, 0); !ok {
				t.Errorf("%q was not stored by a batch that displaced nothing", k)
			}
		}
		if evicted != 0 {
			t.Errorf("a batch that displaced nothing discarded %d entries", evicted)
		}
		if err := e.CheckInvariantsForTest(); err != nil {
			t.Error(err)
		}
	})
}

// A write is one sighting whichever path it arrives by, so the same stream of
// keys must be admitted and refused identically whether each write is a single
// update or a batch of one.
//
// This is what holds the two halves of the gate to each other. The filter counts
// the candidate itself when it weighs one, so the write that follows an
// admission must not count it again; the single-key path and the batch path
// carry that fact separately, and a path that forgot it would give a key which
// fought its way in one sighting more than a key that walked in, which shows up
// later as a different entry being kept.
//
// The stream is skewed rather than a round robin, and that is the whole reason
// this test can see anything: a round robin gives every key the same number of
// sightings, so an error of one applied to every key alike moves no comparison
// at all and the two paths agree however badly they are counting. A hot set
// against a long cold tail does not, because the keys being compared have
// different histories.
//
// The stores are seeded alike and given the same stream, so the path is the only
// thing that differs between them and the assertion is that nothing does.
func TestAWriteIsOneSightingByWhicheverPathItArrives(t *testing.T) {
	const (
		writes = 4000
		hot    = 32
		cold   = 2000
	)
	stream := func(seed uint64) []string {
		r := rand.New(rand.NewPCG(seed, seed^1))
		out := make([]string, writes)
		for i := range out {
			if r.IntN(5) < 3 {
				out[i] = "hot-" + strconv.Itoa(r.IntN(hot))
			} else {
				out[i] = "cold-" + strconv.Itoa(r.IntN(cold))
			}
		}
		return out
	}
	drive := func(batched bool, capacity int64, keys []string) []bool {
		e := bounded.New(bounded.Config{
			Shards:     1,
			MaxEntries: capacity,
			Policy:     "fifo",
			Admission:  "tinylfu",
			Hasher:     ihash.NewWyHashSeeded(3),
			// Seeded, so that the sketch's collisions are the same in both arms
			// and cannot be what a difference is.
			PolicySeed: 5,
		})
		accepted := make([]bool, len(keys))
		for i, k := range keys {
			var err error
			if batched {
				_, err = e.UpdateMany([]uint64{e.Hash(k)}, []string{k}, 0, setNth("v"), true)
			} else {
				_, err = e.Update(e.Hash(k), k, 0, setTo("v"))
			}
			accepted[i] = err == nil
		}
		return accepted
	}

	for _, capacity := range []int64{2, 8} {
		for _, seed := range []uint64{1, 2} {
			t.Run("bound="+strconv.FormatInt(capacity, 10)+"/stream="+strconv.FormatUint(seed, 10), func(t *testing.T) {
				keys := stream(seed)
				single, batched := drive(false, capacity, keys), drive(true, capacity, keys)
				refused := 0
				for _, ok := range single {
					if !ok {
						refused++
					}
				}
				switch {
				case refused == 0:
					t.Fatal("nothing was refused, so this stream never reaches the gate and proves nothing")
				case refused == len(single):
					t.Fatal("everything was refused, so this stream never gets past the gate and proves nothing")
				}
				for i := range single {
					if single[i] != batched[i] {
						t.Fatalf("write %d of %d of the same stream, of key %q, was %s as a single "+
							"update and %s as a batch of one",
							i, len(keys), keys[i], verdict(single[i]), verdict(batched[i]))
					}
				}
			})
		}
	}
}

// verdict names what the gate did, for a failure message.
func verdict(accepted bool) string {
	if accepted {
		return "admitted"
	}
	return "refused"
}

// The filter sees reads, and this is what says so from outside the package. Two
// identical stores are given identical writes; one of them is read hard in
// between, and the one that was read must turn away candidates that got into
// the one that was not.
//
// This is what a filter is for. A store that counted writes alone ranked a
// resident nobody had stopped asking for level with a key written once, so a
// read-through cache, which writes its working set once and reads it for ever,
// had no defence at all: this test's own setup is the demonstration, because
// the candidates are asked for twice and under a write-only filter that beat
// every resident however hard it was read.
//
// The policy is the one whose Access does nothing at all. With any policy that
// records reads, the policy's own ring would be a second explanation for a
// difference between the two stores, and the test would be about the ring
// rather than about the filter. The shard count is the default.
func TestAReadIsEvidenceTheFilterCanSee(t *testing.T) {
	const (
		working    = 512
		candidates = 200
		rounds     = 40
	)
	run := func(withReads bool) []string {
		e := bounded.New(bounded.Config{
			MaxEntries: working,
			Policy:     "fifo",
			Admission:  "tinylfu",
			Hasher:     ihash.NewWyHashSeeded(7),
			// Seeded, so that the sketch's collisions are the same in both
			// arms and cannot be what the difference is.
			PolicySeed: 99,
		})
		keys := make([]string, working)
		for i := range keys {
			keys[i] = "work-" + strconv.Itoa(i)
		}
		for _, k := range keys {
			_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
		}
		if withReads {
			for range rounds {
				for _, k := range keys {
					_, _ = e.Get(e.Hash(k), k, 0)
				}
			}
		}
		for range 2 {
			for i := range candidates {
				k := "cand-" + strconv.Itoa(i)
				_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
			}
		}
		var held []string
		e.Range(0, func(k string, _ engine.Record) bool { held = append(held, k); return true })
		slices.Sort(held)
		return held
	}

	quiet, read := run(false), run(true)
	admitted := func(held []string) int {
		n := 0
		for _, k := range held {
			if strings.HasPrefix(k, "cand-") {
				n++
			}
		}
		return n
	}
	if admitted(quiet) == 0 {
		t.Fatal("no candidate was admitted even without the reads, so this test would pass on a " +
			"store that refused every write and proves nothing")
	}
	// Strictly fewer rather than none, because the sampling is deliberately
	// lossy and the sketch deliberately approximate. What must not happen is
	// the two arms agreeing, which is what they did while a read was invisible
	// to the filter.
	if admitted(read) >= admitted(quiet) {
		t.Errorf("reading %d residents %d times each changed nothing about what the store "+
			"admitted: %d of %d candidates got in without the reads and %d with them, so the "+
			"filter cannot see a read",
			working, rounds, admitted(quiet), candidates, admitted(read))
	}
}

// Clearing a store gives its filter and its bar back the state of a new one,
// because a cleared store cannot differ from a new one: the entry the policy
// last gave up went with everything else, and a key that was popular before the
// clear has no claim on a store that is holding nothing.
//
// The two halves fail for different reasons and both matter, which is why they
// are two stores rather than one sequence. A bar that survived the clear names
// an entry the store no longer holds, and the way to see it is to make that
// entry look popular again, because a filter that was rebuilt at the same time
// has no opinion about it and would admit past a stale bar without noticing.
// Frequencies that survived the clear are seen the other way round, by asking
// the store to take a key it used to be asked for constantly.
func TestClearGivesTheFilterAndItsBarTheStateOfANewStore(t *testing.T) {
	const capacity = 4
	warm := func(t *testing.T) *bounded.Table {
		t.Helper()
		e := bounded.New(bounded.Config{
			Shards:     1,
			MaxEntries: capacity,
			Policy:     "fifo",
			Admission:  "tinylfu",
		})
		for i := range capacity {
			put(t, e, "old-"+strconv.Itoa(i), "v", 0)
		}
		for range 10 {
			put(t, e, "old-0", "v", 0)
		}
		// Past the bound, so that the shard has given something up and has a
		// bar, and the entry it gives up is the popular one.
		put(t, e, "old-4", "v", 0)
		if _, err := e.Update(e.Hash("cold"), "cold", 0, setTo("v")); !errors.Is(err, bounded.ErrNotAdmitted) {
			t.Fatalf("the bar is not armed before the clear: a cold key was answered with %v", err)
		}
		e.Clear()
		return e
	}

	t.Run("the bar it weighed against is gone", func(t *testing.T) {
		e := warm(t)
		// The key the old bar names, made popular again, so that a bar which
		// survived the clear is a high one rather than an identifier the
		// rebuilt filter has never heard of.
		for range 5 {
			put(t, e, "old-0", "v", 0)
		}
		for i := 1; i < capacity; i++ {
			put(t, e, "fresh-"+strconv.Itoa(i), "v", 0)
		}
		if _, err := e.Update(e.Hash("after"), "after", 0, setTo("v")); err != nil {
			t.Errorf("the first write past the bound of a cleared store was refused with %v, and a "+
				"cleared store has given nothing up to weigh it against", err)
		}
		if err := e.CheckInvariantsForTest(); err != nil {
			t.Error(err)
		}
	})

	t.Run("the frequencies it counted are gone", func(t *testing.T) {
		e := warm(t)
		for i := range capacity {
			put(t, e, "fresh-"+strconv.Itoa(i), "v", 0)
		}
		// Unweighed, because this shard has given nothing up since the clear,
		// and it leaves behind a bar the filter has seen exactly once.
		put(t, e, "fresh-4", "v", 0)
		if _, err := e.Update(e.Hash("old-0"), "old-0", 0, setTo("v")); !errors.Is(err, bounded.ErrNotAdmitted) {
			t.Errorf("a key that was written many times before the clear was answered with %v; a "+
				"cleared store is not supposed to remember that anybody asked for it", err)
		}
		if err := e.CheckInvariantsForTest(); err != nil {
			t.Error(err)
		}
	})
}

// The gate sits between the policy and the table on the write path, which is
// where the three of them are kept in step by hand. This runs the store at its
// bound under concurrent writers, readers and deleters with a filter in front
// of it and checks afterwards that the table, the identifier map, the policy
// and the bound still agree.
func TestTheFilterKeepsTheTableAndItsPolicyInStep(t *testing.T) {
	const (
		capacity = 512
		writers  = 8
		each     = 2000
	)
	e := bounded.New(bounded.Config{
		MaxEntries: capacity,
		Admission:  "tinylfu",
	})
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 1))
			for i := range each {
				k := "k" + strconv.Itoa(r.IntN(capacity*4))
				switch i % 4 {
				case 0, 1:
					_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
				case 2:
					_, _ = e.Get(e.Hash(k), k, 0)
				case 3:
					_, _ = e.Update(e.Hash(k), k, 0,
						func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
							return engine.Record{}, engine.ActionDelete, nil
						})
				}
			}
		}()
	}
	wg.Wait()
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
	if n := e.Len(); n > capacity {
		t.Errorf("the store holds %d entries with a bound of %d", n, capacity)
	}
}

// setTo returns an update that stores a value.
func setTo(value string) engine.UpdateFunc {
	return func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	}
}

// setNth is setTo for a batch.
func setNth(value string) func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
	return func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	}
}

// del removes a key.
func del(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// stats snapshots a table's counters.
func stats(e *bounded.Table) iqkvs.Stats {
	var s iqkvs.Stats
	e.Stats(&s)
	return s
}

// A key the store has just evicted must be writable again straight away.
//
// Read miss, fetch, write back is the commonest write a cache takes, and the
// key it takes it for is very often the one the shard last gave up. The gate
// weighs a candidate against that key, so when they are the same key it weighs
// a frequency estimate against itself, a tie goes to the incumbent, and the
// write is refused. Nothing then evicts, so the bar does not move and the same
// write is refused again for as long as the store runs; worse, each refusal
// counts another sighting of the candidate, which is also the bar, so the shard
// closes against every other key too. Before the fix that was every policy that
// evicts, and for as many attempts as anyone cared to make.
func TestAKeyTheStoreJustEvictedCanBeWrittenBack(t *testing.T) {
	for _, policy := range bounded.PolicyNames() {
		if policy == "reject" {
			// Reject discards nothing, so it has no last victim and the pair is
			// refused at construction.
			continue
		}
		t.Run(policy, func(t *testing.T) {
			const capacity = 256
			var evicted string
			e := bounded.New(bounded.Config{
				Shards: 1, MaxEntries: capacity,
				Hasher: ihash.NewWyHashSeeded(1),
				Policy: policy, Admission: "tinylfu",
				OnEvict: func(key string, _ engine.Record) { evicted = key },
			})
			for i := range 2 * capacity {
				// Not put, because the whole point of the fix is that some of
				// these are refused and a refusal here is not the failure.
				_, _ = e.Update(e.Hash("k"+strconv.Itoa(i)), "k"+strconv.Itoa(i), 0, setTo("v"))
			}
			// Held, because the hook keeps moving as the write-back evicts in
			// its turn.
			victim := evicted
			if victim == "" {
				t.Fatal("the store evicted nothing, so there is no last victim to write back")
			}
			if _, ok := e.Get(e.Hash(victim), victim, 0); ok {
				t.Fatalf("%q is still resident, so it is not the key the shard gave up", victim)
			}

			if _, err := e.Update(e.Hash(victim), victim, 0, setTo("back")); err != nil {
				t.Fatalf("writing back the key the shard had just evicted: %v", err)
			}
			got, ok := e.Get(e.Hash(victim), victim, 0)
			if !ok || got.Val != "back" {
				t.Errorf("after writing %q back the store holds %q, present %v", victim, got.Val, ok)
			}
		})
	}
}

// A resident set that is read must survive a scan that writes each cold key
// more than once.
//
// This is the whole of what an admission filter is for, and a filter that
// counted writes alone did not deliver it: a read-through cache writes its
// working set once and reads it for ever, so under a write-only filter every
// resident looked exactly like a key written once, and a scan whose keys were
// written twice beat all of them. Before the fix the resident set did not
// survive this at all, which is what having no filter does.
//
// The bound is deliberately far above the sampling rate times the number of
// residents, because the evidence a resident gathers is one read in sixteen and
// a resident read fewer than that many times may gather none.
func TestAResidentSetSurvivesAScanThatWritesEachKeyTwice(t *testing.T) {
	const (
		capacity      = 512
		readsPerKey   = 100
		scanMultiple  = 20
		writesPerScan = 2
	)
	for _, policy := range []string{"lru", "fifo"} {
		// Two policies with no scan resistance of their own, so that what
		// survives is the filter's doing and not the policy's.
		t.Run(policy, func(t *testing.T) {
			e := bounded.New(bounded.Config{
				Shards: 4, MaxEntries: capacity,
				Hasher: ihash.NewWyHashSeeded(1),
				Policy: policy, Admission: "tinylfu",
			})
			for i := range capacity {
				// Not put, because a shard that takes more than its share of
				// the keys evicts during the fill and the gate then has a bar;
				// a refusal here is the store working, not the test failing.
				k := "w" + strconv.Itoa(i)
				_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
			}
			resident := make([]string, 0, capacity)
			for i := range capacity {
				k := "w" + strconv.Itoa(i)
				if _, ok := e.Get(e.Hash(k), k, 0); ok {
					resident = append(resident, k)
				}
			}
			for range readsPerKey {
				for _, k := range resident {
					e.Get(e.Hash(k), k, 0)
				}
			}

			for i := range scanMultiple * capacity {
				k := "s" + strconv.Itoa(i)
				for range writesPerScan {
					_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
				}
			}

			kept := 0
			for _, k := range resident {
				if _, ok := e.Get(e.Hash(k), k, 0); ok {
					kept++
				}
			}
			// Half, because the sampling is deliberately lossy and the sketch
			// is deliberately approximate, so the property is that most of the
			// resident set survives rather than all of it. Without reads as
			// evidence this number was zero.
			if kept*2 < len(resident) {
				t.Errorf("a scan of %d keys written %d times each left %d of %d residents; "+
					"reads are not counting as evidence",
					scanMultiple*capacity, writesPerScan, kept, len(resident))
			}
		})
	}
}

// A store whose policy never evicts must not be given a filter.
//
// Reject gives no slot up, so the gate never arms, the filter refuses nothing,
// and the traits would still name it. A caller reading that descriptor would be
// shown a defence that is not there, which is worse than being told the pair is
// meaningless.
func TestTheRejectPolicyRefusesAnAdmissionFilter(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("a filter was accepted alongside a policy that never discards an entry")
		}
	}()
	bounded.New(bounded.Config{Shards: 1, Policy: "reject", Admission: "tinylfu"})
}

// The refusals a filter makes are counted apart from the refusals a bound
// makes, because the two are answered differently: one wants a larger bound or
// a policy that evicts, the other wants a key the workload asks for more than
// once. They are counted as well as rather than instead of, so that a caller
// watching Rejected alone still sees every write the store turned away.
func TestAFilterRefusalIsCountedUnderNotAdmittedAndUnderRejected(t *testing.T) {
	const capacity = 16
	e := bounded.New(bounded.Config{
		Shards: 1, MaxEntries: capacity, Hasher: ihash.NewWyHashSeeded(1),
		Policy: "lru", Admission: "tinylfu",
	})
	for i := range capacity {
		put(t, e, "w"+strconv.Itoa(i), "v", 0)
	}
	for range 200 {
		for i := range capacity {
			k := "w" + strconv.Itoa(i)
			e.Get(e.Hash(k), k, 0)
		}
	}
	refused := 0
	for i := range 1000 {
		k := "cold-" + strconv.Itoa(i)
		if _, err := e.Update(e.Hash(k), k, 0, setTo("v")); err != nil {
			if !errors.Is(err, bounded.ErrNotAdmitted) {
				t.Fatalf("writing %q was refused with %v, which is not the filter's refusal", k, err)
			}
			refused++
		}
	}
	if refused == 0 {
		t.Fatal("the filter refused nothing, so there is no count to check")
	}
	st := stats(e)
	if st.NotAdmitted != uint64(refused) {
		t.Errorf("the filter refused %d writes and NotAdmitted is %d", refused, st.NotAdmitted)
	}
	if st.Rejected < st.NotAdmitted {
		t.Errorf("Rejected is %d and NotAdmitted is %d, so a filter refusal is missing from the "+
			"total a caller watches", st.Rejected, st.NotAdmitted)
	}
}

// Clearing a store must clear what its filter believes.
//
// The filter is reset rather than replaced, because reads reach it with no lock
// held and an interface value swapped under a lock its readers do not take is a
// data race. So the forgetting has to happen inside the filter, and this is
// what says it happened: a key that was the most popular thing in the store
// before the clear has no claim at all on the store that comes after, and a
// filter that still remembered it would let it walk past keys the new store has
// actually been asked for.
func TestClearingAStoreForgetsWhatTheFilterBelieved(t *testing.T) {
	const capacity = 16
	e := bounded.New(bounded.Config{
		Shards: 1, MaxEntries: capacity, Hasher: ihash.NewWyHashSeeded(1),
		Policy: "lru", Admission: "tinylfu",
	})
	// Read far past the sketch's four-bit ceiling, so that the old resident set
	// is as popular as this filter can record and the difference between
	// remembering and forgetting it is as large as it can be.
	for i := range capacity {
		put(t, e, "old"+strconv.Itoa(i), "v", 0)
	}
	for range 2000 {
		for i := range capacity {
			k := "old" + strconv.Itoa(i)
			e.Get(e.Hash(k), k, 0)
		}
	}

	e.Clear()

	// Past the bound, so that the shard has given something up and the gate has
	// a bar to weigh against; the bar is a key of the new set, written once and
	// never read.
	for i := range 2 * capacity {
		k := "new" + strconv.Itoa(i)
		_, _ = e.Update(e.Hash(k), k, 0, setTo("v"))
	}

	// The old favourite, offered to the store that replaced it. Its estimate is
	// one, because the clear forgot it; a filter that had not forgotten would
	// rank it at the ceiling and let it displace a resident.
	_, err := e.Update(e.Hash("old0"), "old0", 0, setTo("v"))
	if !errors.Is(err, bounded.ErrNotAdmitted) {
		t.Errorf("a key that was popular before the clear was admitted over a resident of the "+
			"store that came after: %v", err)
	}
}

// A store whose entries have all expired must take writes again.
//
// The bound counts what is physically held, expired entries included, and it is
// right to: the slots are occupied until something reclaims them. What must not
// be built on that count is a refusal, because a refusal is a result and a
// result follows what an operation can see. Every entry here is absent to every
// operation, so a caller writing into this store is writing into an empty one,
// and both refusals this table can make were being made on its behalf: the
// filter's gate weighed a candidate against a resident that is not there to any
// caller, and the reject policy's capacity refusal counted slots that nothing
// is using. A filtered store refused a hundred fresh keys out of a hundred on
// every policy, and the reject policy did the same with no filter at all, for
// as long as the store lived.
//
// The clock is the now the table is handed, so there is no timing here and
// nothing to lose on a slow machine.
func TestAStoreFullOfExpiredEntriesTakesWritesAgain(t *testing.T) {
	const (
		capacity = 8
		deadline = 100
		past     = 200
	)
	for _, policy := range bounded.PolicyNames() {
		for _, filter := range []string{"", "tinylfu"} {
			if policy == bounded.RejectPolicy && filter != "" {
				// Refused at construction: a policy that gives no slot up poses
				// the filter no question.
				continue
			}
			t.Run(policy+"/filter="+filter, func(t *testing.T) {
				e := bounded.New(bounded.Config{
					Shards: 1, MaxEntries: capacity,
					Policy: policy, Admission: filter,
					Hasher: ihash.NewWyHashSeeded(1),
				})
				for i := range 2 * capacity {
					k := "old" + strconv.Itoa(i)
					// A refusal here is the store working: it is full of live
					// entries and the candidate is a key it has never seen.
					_, _ = e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: "v", Exp: deadline}, engine.ActionSet, nil
					})
				}
				for i := range 2 * capacity {
					k := "old" + strconv.Itoa(i)
					if _, ok := e.Get(e.Hash(k), k, past); ok {
						t.Fatalf("%q is still visible past its expiry", k)
					}
				}

				// The whole bound's worth, because a store nothing can see an
				// entry in has room for every one of them without displacing
				// anything a caller could have read.
				for i := range capacity {
					k := "new" + strconv.Itoa(i)
					_, err := e.Update(e.Hash(k), k, past, setTo("v"))
					if err != nil {
						t.Fatalf("write %d of %d into a store whose entries have all expired: %v",
							i+1, capacity, err)
					}
				}
				// Accepted is the property. Which of them the store still holds
				// afterwards is the policy's business and not this one's: a
				// policy names its victims without knowing what has expired, so
				// one that names an entry this loop has just written is a cache
				// dropping a key it took, which is what a cache does.
				kept := 0
				for i := range capacity {
					k := "new" + strconv.Itoa(i)
					if _, ok := e.Get(e.Hash(k), k, past); ok {
						kept++
					}
				}
				if kept == 0 {
					t.Errorf("all %d writes were accepted and the store holds none of them", capacity)
				}
				if err := e.CheckInvariantsForTest(); err != nil {
					t.Error(err)
				}
			})
		}
	}
}

// The escape must not disarm the thing it is escaping from. A store that is
// full of entries a caller can see must go on refusing, because there the
// refusal is about a resident entry that really would be displaced.
func TestAStoreFullOfLiveEntriesStillRefuses(t *testing.T) {
	const capacity = 8
	for _, policy := range []string{"fifo", bounded.RejectPolicy} {
		filter := "tinylfu"
		if policy == bounded.RejectPolicy {
			filter = ""
		}
		t.Run(policy, func(t *testing.T) {
			e := bounded.New(bounded.Config{
				Shards: 1, MaxEntries: capacity,
				Policy: policy, Admission: filter,
				Hasher: ihash.NewWyHashSeeded(1),
			})
			// Written with a deadline that has not passed, so the shard holds
			// exactly what the reclamation would have looked for and none of it
			// is reclaimable.
			for i := range capacity {
				put(t, e, "live"+strconv.Itoa(i), "v", 1000)
			}
			refused := 0
			for i := range 100 {
				k := "new" + strconv.Itoa(i)
				if _, err := e.Update(e.Hash(k), k, 500, setTo("v")); err != nil {
					if !errors.Is(err, iqkvs.ErrCapacity) {
						t.Fatalf("writing %q: %v", k, err)
					}
					refused++
				}
			}
			// Most of them, rather than all: the filter admits a candidate it
			// has just discarded unweighed, and the store may evict for one it
			// admits.
			if refused < 50 {
				t.Errorf("a store full of live entries refused %d of 100 writes under %q",
					refused, policy)
			}
		})
	}
}

// The batch path makes the same two refusals from the same count, so it needs
// the same escape: an atomic batch is decided against every shard it touches at
// once, and a shard that is full of entries nothing can see has room for it.
func TestAnAtomicBatchIntoAStoreFullOfExpiredEntriesIsApplied(t *testing.T) {
	const (
		capacity = 8
		deadline = 100
		past     = 200
	)
	for _, filter := range []string{"", "tinylfu"} {
		t.Run("filter="+filter, func(t *testing.T) {
			e := bounded.New(bounded.Config{
				Shards: 1, MaxEntries: capacity,
				Policy: "fifo", Admission: filter,
				Hasher: ihash.NewWyHashSeeded(1),
			})
			for i := range 2 * capacity {
				k := "old" + strconv.Itoa(i)
				_, _ = e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "v", Exp: deadline}, engine.ActionSet, nil
				})
			}

			keys := make([]string, capacity)
			hs := make([]uint64, capacity)
			for i := range keys {
				keys[i] = "new" + strconv.Itoa(i)
				hs[i] = e.Hash(keys[i])
			}
			if _, err := e.UpdateMany(hs, keys, past, setNth("v"), true); err != nil {
				t.Fatalf("an atomic batch into a store whose entries have all expired: %v", err)
			}
			for i, k := range keys {
				if _, ok := e.Get(hs[i], k, past); !ok {
					t.Errorf("%q was in a batch that was applied and is not there", k)
				}
			}
			if err := e.CheckInvariantsForTest(); err != nil {
				t.Error(err)
			}
		})
	}
}

// A store that named no filter must pay nothing for the feature on its read
// path, and a store that named one must actually be paying what its
// documentation says it is.
//
// The sampling has to vary per read, and on a path every reader of a shard
// shares that means a word written per read. This is the structural half of
// that statement: the word is untouched by a store with no filter, however many
// times it is read, and it moves for one that has a filter.
// BenchmarkGetWithAndWithoutAnAdmissionFilter is the half that is a number.
func TestOnlyAFilteredStorePaysForTheReadSampling(t *testing.T) {
	const (
		keys  = 64
		times = 16
	)
	for _, filter := range []string{"", "tinylfu"} {
		t.Run("filter="+filter, func(t *testing.T) {
			e := bounded.New(bounded.Config{
				Shards: 4, MaxEntries: 4 * keys,
				Policy: "fifo", Admission: filter,
				Hasher: ihash.NewWyHashSeeded(1),
			})
			for i := range keys {
				put(t, e, "k"+strconv.Itoa(i), "v", 0)
			}
			for range times {
				for i := range keys {
					k := "k" + strconv.Itoa(i)
					if _, ok := e.Get(e.Hash(k), k, 0); !ok {
						t.Fatalf("%q is missing from a store far below its bound", k)
					}
				}
			}

			got := e.SamplingForTest()
			switch {
			case filter == "" && got != 0:
				t.Errorf("a store with no filter advanced its sampling %d times: "+
					"the read path is writing for a feature this store did not ask for", got)
			case filter != "" && got == 0:
				t.Error("a filtered store's reads advanced nothing, so no read can be evidence")
			case got > keys*times:
				t.Errorf("%d reads advanced the sampling %d times", keys*times, got)
			}
		})
	}
}

// One write is one sighting, on the batch's escape as on the single key's.
//
// The filter's whole job is to compare how often two keys have been asked for,
// so a path that counts one of them twice is not a path that runs the filter
// slightly warm: it is the comparison being made about a candidate the store
// has invented evidence for, on the very path where the answer decides whether
// the write lands. The batch's escape asks the filter to admit the candidate,
// which counts it, and then reclaims the room and lets the write through, and
// the write counted it again. The single-key gate reports its counting back so
// that the write which follows does not repeat it; this is the batch saying the
// same thing.
//
// One sighting reads as an estimate of one and two as an estimate of two,
// because a first sighting stays in the doorkeeper and only the second reaches
// the counters.
func TestTheBatchEscapeCountsACandidateOnce(t *testing.T) {
	const (
		capacity = 8
		deadline = 100
		past     = 200
	)
	e := bounded.New(bounded.Config{
		Shards: 1, MaxEntries: capacity,
		Policy: "fifo", Admission: "tinylfu",
		// Seeded, so that the sketch's collisions and the shard the keys land
		// in are the same on every run.
		Hasher: ihash.NewWyHashSeeded(1),
	})

	// Twice each, so that the resident set is worth two sightings and the
	// candidate below, worth one, loses the comparison it is about to be put
	// through. A tie would go to the incumbent as well, but a tie is settled by
	// the arithmetic rather than by the evidence and would not show a candidate
	// being counted twice.
	for range 2 {
		for i := range capacity {
			put(t, e, "old"+strconv.Itoa(i), "v", deadline)
		}
	}
	// The gate weighs a candidate against the entry the policy discarded most
	// recently, so the shard has to have discarded one. This write is taken
	// before the filter is consulted at all, because a shard that has never
	// evicted has no bar to weigh anything against.
	put(t, e, "victim maker", "v", deadline)

	cand := "candidate"
	ch := e.Hash(cand)
	if got := e.FilterEstimateForTest(ch); got != 0 {
		t.Fatalf("the filter has seen the candidate %d times before the test wrote it", got)
	}

	// Past every deadline, so the shard is full of entries no operation can see
	// and the batch's refusal is one the escape withdraws.
	if _, err := e.UpdateMany([]uint64{ch}, []string{cand}, past, setNth("v"), true); err != nil {
		t.Fatalf("an atomic batch into a store whose entries have all expired: %v", err)
	}
	if _, ok := e.Get(ch, cand, past); !ok {
		t.Fatal("the batch reported success and the key it wrote is not there")
	}

	if got := e.FilterEstimateForTest(ch); got != 1 {
		t.Errorf("one write of the candidate left the filter thinking it had been asked for %d times", got)
	}
}

// The batch's capacity refusal has the same escape the batch's filter refusal
// has, and this is the arm that reaches it.
//
// Two things can refuse a batch for want of room, and they answer in different
// places: the filter answers before anything is evicted, and the reservation
// answers after the policy has given up everything it will. A store whose
// policy refuses to evict at all reaches the second without ever reaching the
// first, and a store whose slots are held by entries no operation can see has
// the room the reservation is about to say it has not got. Nothing covered that
// arm: the batch tests that existed either named a filter, which refuses
// earlier, or a policy that evicts, which reaches the room without ever asking.
func TestAnAtomicBatchRefusedForCapacityTakesBackExpiredRoom(t *testing.T) {
	const (
		capacity = 8
		deadline = 100
		past     = 200
	)
	// The reject policy and no filter, because that is the one configuration in
	// which the reservation is the thing that refuses. A filter is refused
	// alongside this policy at construction, which is why the arm has only the
	// one shape.
	e := bounded.New(bounded.Config{
		Shards: 1, MaxEntries: capacity,
		Policy: bounded.RejectPolicy,
		Hasher: ihash.NewWyHashSeeded(1),
	})
	for i := range capacity {
		put(t, e, "old"+strconv.Itoa(i), "v", deadline)
	}

	keys := make([]string, capacity)
	hs := make([]uint64, capacity)
	for i := range keys {
		keys[i] = "new" + strconv.Itoa(i)
		hs[i] = e.Hash(keys[i])
	}
	if _, err := e.UpdateMany(hs, keys, past, setNth("v"), true); err != nil {
		t.Fatalf("an atomic batch into a store whose every slot is held by an entry nothing "+
			"can see: %v", err)
	}
	for i, k := range keys {
		if _, ok := e.Get(hs[i], k, past); !ok {
			t.Errorf("%q was in a batch that was applied and is not there", k)
		}
	}
	if err := e.CheckInvariantsForTest(); err != nil {
		t.Error(err)
	}
}

// The escape must not disarm the refusal it escapes from, on this path either:
// a store whose slots are held by entries a caller can still see has really run
// out of room, and the reservation must go on saying so.
func TestAnAtomicBatchIntoAFullRejectingStoreIsStillRefused(t *testing.T) {
	const (
		capacity = 8
		deadline = 1000
		now      = 500
	)
	e := bounded.New(bounded.Config{
		Shards: 1, MaxEntries: capacity,
		Policy: bounded.RejectPolicy,
		Hasher: ihash.NewWyHashSeeded(1),
	})
	for i := range capacity {
		put(t, e, "live"+strconv.Itoa(i), "v", deadline)
	}

	keys := make([]string, capacity)
	hs := make([]uint64, capacity)
	for i := range keys {
		keys[i] = "new" + strconv.Itoa(i)
		hs[i] = e.Hash(keys[i])
	}
	_, err := e.UpdateMany(hs, keys, now, setNth("v"), true)
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("a batch into a store full of live entries under a policy that will not evict: %v", err)
	}
	for i, k := range keys {
		if _, ok := e.Get(hs[i], k, now); ok {
			t.Errorf("%q was in a batch that was refused and is there", k)
		}
	}
}
