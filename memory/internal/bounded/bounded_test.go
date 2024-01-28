package bounded_test

import (
	"errors"
	"maps"
	"math/rand"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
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
		name := name
		{
			t.Run(name, func(t *testing.T) {
				enginetest.Run(t, func(_ *testing.T) engine.Engine {
					return bounded.New(bounded.Config{Shards: 4, Policy: name})
				})
			})
		}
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
	inKey := pointerWords(goutil.TypeFor[string]())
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

	count := writes
	for i := 0; i < count; i++ {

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

	count2 := writes - capacity
	for i := 0; i < count2; i++ {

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

	count3 := capacity
	for i := 0; i <

		// Past every expiry, with no sweep in between.
		count3; i++ {

		put(t, e, "old"+strconv.Itoa(i), "v", 100)

	}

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

	_, err := e.Update(e.Hash("c"), "c", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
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

	count4 := capacity
	for i := 0; i <

		// k0 is the least recently used until it is read, after which k1 is.
		count4; i++ {

		put(t, e, "k"+strconv.Itoa(i), "v", 0)

	}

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
		name := name
		{
			t.Run(name, func(t *testing.T) {
				const (
					capacity = 128
					keys     = 512
					rounds   = 20
				)
				e := bounded.New(bounded.Config{Shards: 4, MaxEntries: capacity, Policy: name})

				count5 := rounds
				for round := 0; round < count5; round++ {

					count6 := keys
					for i := 0; i < count6; i++ {

						k := "k" + strconv.Itoa((round*7+i*13)%keys)
						_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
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
							_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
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

	count7 := keys
	for i := 0; i < count7; i++ {
		i := i

		k := "k" + strconv.Itoa(i)
		exp := int64(0)
		if i%3 == 0 {
			exp = now + 10
		}
		_, err := e.Update(e.Hash(k), k, now, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "value-" + strconv.Itoa(i), Exp: exp}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		now++

		if i%16 == 0 {

			count8 := e.Shards()
			for shard := 0; shard < count8; shard++ {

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

	for remaining := 4; remaining > 0; remaining-- {

		count9 := e.Shards()
		for shard := 0; shard < count9; shard++ {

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

	count10 := capacity
	for i := 0; i < count10; i++ {

		put(t, e, "k"+strconv.Itoa(i), "value", 0)

	}

	keys := []string{"k0", "batch-a", "batch-b"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = e.Hash(k)
	}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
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

	count11 := capacity - 1
	for i := 0; i < count11; i++ {

		put(t, e, "p"+strconv.Itoa(i), "v", 0)

	}

	keys := []string{"a", "b", "p0", "p1"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = e.Hash(k)
	}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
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

	count12 := capacity
	for i := 0; i < count12; i++ {

		put(t, e, "p"+strconv.Itoa(i), "v", 0)

	}

	keys := []string{"a", "b"}
	hs := []uint64{e.Hash("a"), e.Hash("b")}
	_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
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

	count13 := capacity
	for i := 0; i < count13; i++ {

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

	count14 := capacity
	for i := 0; i < count14; i++ {

		put(t, e, "p"+strconv.Itoa(i), "v", 0)

	}

	keys := []string{"a", "p9"}
	hs := []uint64{e.Hash("a"), e.Hash("p9")}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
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

	count15 := capacity
	for i := 0; i < count15; i++ {

		put(t, e, "p"+strconv.Itoa(i), "v", 0)

	}

	keys := []string{"a", "a"}
	hs := []uint64{e.Hash("a"), e.Hash("a")}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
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
		name := name
		{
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

				count16 :=
					// The prefill tolerates a refusal, because a store of twenty-four
					// over four shards with a policy that never evicts fills some
					// shards before others and the starting state is not what this test
					// is about.
					keyspace
				for i := 0; i < count16; i++ {

					k := "k" + strconv.Itoa(i)
					if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: "v0"}, engine.ActionSet, nil
					}); err != nil && !errors.Is(err, iqkvs.ErrCapacity) {
						t.Fatalf("filling with %q: %v", k, err)
					}

				}

				rng := rand.New(rand.NewSource(int64(1)))

				count17 := rounds
				for round := 0; round < count17; round++ {

					n := rng.Intn(6) + 1
					keys := make([]string, 0, n)
					actions := make([]engine.Action, 0, n)
					vals := make([]string, 0, n)

					for remaining2 := n; remaining2 > 0; remaining2-- { // Sets twice as often as deletes, so that the store spends
						// most of its time at the bound, which is where a batch has
						// to make room and where the arithmetic matters.

						keys = append(keys, "k"+strconv.Itoa(rng.Intn(keyspace)))

						actions = append(actions, []engine.Action{
							engine.ActionSet, engine.ActionSet, engine.ActionDelete, engine.ActionNone,
						}[rng.Intn(4)])
						vals = append(vals, "v"+strconv.Itoa(round))

					}

					hs := make([]uint64, len(keys))
					for i, k := range keys {
						hs[i] = e.Hash(k)
					}

					before := contents(e)
					evicted = evicted[:0]
					_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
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

		count18 := keys
		for i := 0; i < count18; i++ {

			put(t, e, name(i), "v", 0)

		}

	}
	refill()

	stop := make(chan struct{})
	var wg sync.WaitGroup

	for remaining3 := readers; remaining3 > 0; remaining3-- {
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

	for remaining4 := rounds; remaining4 > 0; remaining4-- {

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

	count19 := writers
	for w := 0; w < count19; w++ {
		w := w
		writeWG.Add(1)
		go func() {
			defer writeWG.Done()

			count20 := rounds
			for i := 0; i < count20; i++ {
				i := i

				k := "k" + strconv.Itoa((w*rounds+i)%1024)
				_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: strconv.Itoa(i)}, engine.ActionSet, nil
				})
				if err != nil {
					failures.Add(1)
					return
				}

			}

		}()

	}

	for remaining5 := readers; remaining5 > 0; remaining5-- {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				count21 := 1024
				for i := 0;

				// The value must be whole: a torn read would show a value
				// that was never written.
				i < count21; i++ {

					k := "k" + strconv.Itoa(i)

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
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// checkBytesAgainstContents holds the byte counter to what the store actually
// holds. The counter is maintained by hand on six paths, one of which is
// eviction, and an error in it is invisible: the store keeps answering and
// reports a size no operation can explain.
func checkBytesAgainstContents(t *testing.T, e engine.Engine) {
	t.Helper()
	var want int64
	e.Range(0, func(k string, r engine.Record) bool {
		want += int64(len(k) + len(r.Val))
		return true
	})
	if got := e.Bytes(); got != want {
		t.Errorf("Bytes is %d and the entries in the store come to %d", got, want)
	}
}

// fill writes n keys and reports how many the store still holds.
func fill(t *testing.T, e engine.Engine, n int, prefix string) int64 {
	t.Helper()

	count22 := n
	for i := 0; i < count22;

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
	i++ {

		put(t, e, prefix+"k"+strconv.Itoa(i), "v", 0)

	}

	return e.Len()
}

func TestAnAtomicBatchDoesNotLeaveTheIndexAtItsPeak(t *testing.T) {
	const capacity = 1000
	for _, tc := range []struct {
		name    string
		deletes func(i int) string
	}{
		{"deleting the keys that were there", func(i int) string { return "p" + strconv.Itoa(i) }},
		{"deleting the keys it just added", func(i int) string { return "n" + strconv.Itoa(i) }},
	} {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				var evicted int
				e := bounded.New(bounded.Config{
					Shards: 1, MaxEntries: capacity, Policy: "fifo",
					OnEvict: func(string, engine.Record) { evicted++ },
				})

				count23 := capacity
				for i := 0; i < count23; i++ {

					put(t, e, "p"+strconv.Itoa(i), "v", 0)

				}

				var before iqkvs.Stats
				e.Stats(&before)

				// Every set first and every delete after, which is the order that
				// costs the most and the order a caller is most likely to give.
				keys := make([]string, 0, 2*capacity)

				count24 := capacity
				for i := 0; i < count24; i++ {

					keys = append(keys, "n"+strconv.Itoa(i))

				}

				count25 := capacity
				for i := 0; i < count25; i++ {

					keys = append(keys, tc.deletes(i))

				}

				hs := make([]uint64, len(keys))
				for i, k := range keys {
					hs[i] = e.Hash(k)
				}
				_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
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

	for remaining6 := 7; remaining6 > 0; remaining6-- {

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
		_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}, true)
		best = min(best, time.Since(start))
		if err != nil {
			t.Fatalf("a batch of %d keys into a store of %d was refused: %v", batch, capacity, err)
		}

	}

	return best
}
