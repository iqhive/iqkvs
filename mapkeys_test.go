package iqkvs_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// mapKeysReversing stores a key reversed behind a marker, and can undo it.
//
// It preserves neither order nor prefixes, which is the point of it: a wrapper
// that passed a caller's prefix, range or limit through to the store
// underneath, or leaned on the stored keys' order, answers visibly wrongly with
// it, where a mapper that only added a prefix would hide the mistake by
// preserving both.
type mapKeysReversing struct {
	// refuse is one key the mapper will not accept, standing in for a
	// backend's key rules, so that a test can see what a refusal does.
	refuse string
}

func (r mapKeysReversing) To(key string) (string, error) {
	if r.refuse != "" && key == r.refuse {
		return "", errors.New("the mapper refuses this key")
	}
	return "r:" + mapKeysReverse(key), nil
}

func (mapKeysReversing) From(stored string) (string, bool) {
	rest, ok := strings.CutPrefix(stored, "r:")
	if !ok {
		return "", false
	}
	return mapKeysReverse(rest), true
}

func (mapKeysReversing) Name() string { return "reverse" }

func mapKeysReverse(s string) string {
	b := []byte(s)
	slices.Reverse(b)
	return string(b)
}

// mapKeysHashing stores a digest of the key, which cannot be undone, so a store
// over it has to give up enumeration and watching.
type mapKeysHashing struct{}

func (mapKeysHashing) To(key string) (string, error) {
	sum := sha256.Sum256([]byte(key))
	return "h:" + hex.EncodeToString(sum[:]), nil
}

func (mapKeysHashing) From(string) (string, bool) { return "", false }

func (mapKeysHashing) Name() string { return "sha256" }

func mapKeysMappers() []iqkvs.KeyMapper {
	return []iqkvs.KeyMapper{mapKeysReversing{}, mapKeysHashing{}}
}

// mapKeysInner is a store for the mapped store to wrap, built on a clock the
// test controls so that the expiry cases are immediate.
type mapKeysInner struct {
	name string
	new  func(clock *kvtest.Clock) iqkvs.Store
}

// mapKeysInners are the stores the mapped store is checked over.
//
// More than one, because what this wrapper offers is a function of what the
// store underneath has rather than a property of the wrapper: the fake has
// every interface, the two memory front ends differ in whether an enumeration
// is a snapshot and whether it may miss, and the last has the expiring write
// and nothing else of its group.
func mapKeysInners() []mapKeysInner {
	return []mapKeysInner{
		{"fake", func(c *kvtest.Clock) iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: c})
		}},
		{"memory-read-mostly", func(c *kvtest.Clock) iqkvs.Store {
			return memory.NewReadMostly(memory.Config{
				Clock: c, Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})
		}},
		{"memory-balanced", func(c *kvtest.Clock) iqkvs.Store {
			return memory.NewBalanced(memory.Config{
				Clock: c, Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})
		}},
		{"expiring-only", func(c *kvtest.Clock) iqkvs.Store { return newMapKeysExpiringOnly(c) }},
	}
}

// mapKeysExpiringOnly has the expiring write and none of the rest of its group:
// no Touch, no Persist, no GetAndTouch and no Expiration.
//
// It is the store that shows whether the mapped store offers only the members
// of a group the store underneath can perform, because every store in this
// repository that has one member of the expiry group has all five.
type mapKeysExpiringOnly struct {
	fake *kvtest.Fake
	desc iqkvs.Descriptor
}

func newMapKeysExpiringOnly(clock *kvtest.Clock) *mapKeysExpiringOnly {
	fake := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	desc := iqkvs.RebuildDescriptor(fake, iqkvs.Rebuild{
		Wrapper: "expiring-only",
		Drop:    ^(iqkvs.CapTTL | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey),
	})
	return &mapKeysExpiringOnly{fake: fake, desc: desc}
}

func (s *mapKeysExpiringOnly) Descriptor() iqkvs.Descriptor { return s.desc }

func (s *mapKeysExpiringOnly) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.fake.Get(ctx, key)
}

func (s *mapKeysExpiringOnly) Set(ctx context.Context, key string, value []byte) error {
	return s.fake.Set(ctx, key, value)
}

func (s *mapKeysExpiringOnly) Delete(ctx context.Context, key string) error {
	return s.fake.Delete(ctx, key)
}

func (s *mapKeysExpiringOnly) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.fake.SetTTL(ctx, key, value, ttl)
}

func (s *mapKeysExpiringOnly) Close() error { return s.fake.Close() }

// mapKeysKind returns the kind and operation of an error, so that a test can
// say which failure it expected rather than only that there was one.
func mapKeysKind(err error) (iqkvs.ErrorKind, iqkvs.Operation) {
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		return iqkvs.KindUnknown, iqkvs.OpUnknown
	}
	return op.Kind, op.Operation
}

// The whole portable contract, over every store underneath and both mappers,
// with nothing allowed: no capability may be advertised and then refused. Over
// kvtest's fake the wrapper used to advertise thirteen capabilities with no
// method behind them, and this run was not in the tree to say so.
func TestMapKeysConformance(t *testing.T) {
	for _, inner := range mapKeysInners() {
		for _, mapper := range mapKeysMappers() {
			t.Run(inner.name+"/"+mapper.Name(), func(t *testing.T) {
				clock := kvtest.NewClock()
				kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
					return iqkvs.MapKeys(inner.new(clock), mapper)
				}, kvtest.WithClock(clock))
			})
		}
	}
}

// The consistency check on its own, over the same stores, because it names
// each capability that disagrees where the conformance run names a failing
// case. Before this change it named batch, atomic batch, conditional, version,
// value CAS, swap, watch, len, bytes, clear, flush, transactions and view over
// kvtest's fake: each advertised by the descriptor, forwarded from the store
// underneath, and backed by no method, so a caller who checked the capability
// failed at the call and one who asked the feature set was told it was absent.
func TestMapKeysDescriptorAgreesWithItsMethods(t *testing.T) {
	for _, inner := range mapKeysInners() {
		for _, mapper := range mapKeysMappers() {
			t.Run(inner.name+"/"+mapper.Name(), func(t *testing.T) {
				st := iqkvs.MapKeys(inner.new(kvtest.NewClock()), mapper)
				if err := iqkvs.CheckDescriptorConsistency(st); err != nil {
					t.Error(err)
				}
			})
		}
	}
}

// Len, Bytes and Clear ask about the store underneath as a whole, and it may
// hold keys this mapper did not produce: its count is not this store's count
// and its Clear removes keys this store never wrote. They are dropped rather
// than forwarded, from the method set as well as the descriptor, so that a type
// assertion cannot find them either. Order goes too, and the scan descriptor
// has to say so as well as the capability, or a caller reading the descriptor
// relies on an order the reversing mapper does not keep.
func TestMapKeysDropsWhatAsksAboutTheWholeStore(t *testing.T) {
	st := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), mapKeysReversing{})
	d := st.Descriptor()

	for _, c := range []iqkvs.Capability{
		iqkvs.CapLen, iqkvs.CapExactLen, iqkvs.CapBytes, iqkvs.CapExactBytes, iqkvs.CapClear,
		iqkvs.CapImage, iqkvs.CapPrefixDelete, iqkvs.CapPrefixLen, iqkvs.CapOrderedScan,
	} {
		if d.Capabilities.HasAny(c) {
			t.Errorf("%v survived a key mapping", c)
		}
	}
	var s iqkvs.Store = st
	if _, ok := s.(iqkvs.Sizer); ok {
		t.Error("the mapped store has Len and Bytes, which would count keys it never wrote")
	}
	if _, ok := s.(iqkvs.Clearer); ok {
		t.Error("the mapped store has Clear, which would remove keys it never wrote")
	}
	if d.Scan.Ordered || d.Ordering != iqkvs.Unordered {
		t.Errorf("the scan descriptor claims an order (ordered %v, ordering %v) the capability set dropped",
			d.Scan.Ordered, d.Ordering)
	}
}

// A mapper that cannot map a stored key back costs the store its enumeration
// and its watches, and the descriptor has always said so. The methods did not:
// Scan and Keys were still there for a type assertion to find, forwarded to the
// store underneath and skipped every key it yielded, so a caller who asserted
// rather than consulted the feature set was told the store was empty. Every
// enumeration and the watch refuse now, as the descriptor says they should.
func TestMapKeysWithAnIrreversibleMapperRefusesToEnumerateOrWatch(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	st := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), mapKeysHashing{})
	if err := st.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	f := iqkvs.FeaturesOf(st)
	if _, ok := f.Scanner(); ok {
		t.Error("the feature set offers a scanner")
	}
	if _, ok := f.IteratorScanner(); ok {
		t.Error("the feature set offers an iterator")
	}
	if _, ok := f.Watcher(); ok {
		t.Error("the feature set offers a watcher")
	}

	advance, finish := sequtil.Pull2(st.Scan(ctx, iqkvs.ScanOptions{Limit: 10}))
	defer finish()
	for {
		_, nextValue, available := advance()
		if !available {
			break
		}
		err := nextValue
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("Scan yielded %v, want an unsupported error", err)
			}
			break
		}
	}
	finish()

	advance2, finish2 := sequtil.Pull2(st.Keys(ctx, iqkvs.ScanOptions{Limit: 10}))
	defer finish2()
	for {
		_, nextValue2, available2 := advance2()
		if !available2 {
			break
		}
		err := nextValue2
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("Keys yielded %v, want an unsupported error", err)
			}
			break
		}
	}
	finish2()

	if _, err := st.NewIterator(ctx, iqkvs.ScanOptions{Limit: 10}); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("NewIterator returned %v, want an unsupported error", err)
	}

	advance3, finish3 := sequtil.Pull2(st.Watch(ctx, iqkvs.WatchOptions{}))
	defer finish3()
	for {
		_, nextValue3, available3 := advance3()
		if !available3 {
			break
		}
		err := nextValue3
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("Watch yielded %v, want an unsupported error", err)
			}
			break
		}
	}
	finish3(

	// A batch read echoes each key so that a caller can match results without
	// relying on position, and iqkvs.GetMap builds its map from those keys. The
	// store underneath echoes the stored spelling, so a wrapper that forwarded its
	// results untouched would hand back keys the caller never asked about, and a
	// map with none of the caller's keys in it. The irreversible mapper is here
	// because mapping the stored key back is not available to it, so the caller's
	// key has to be restored by position.
	)

}

func TestMapKeysBatchResultsCarryTheCallersKeys(t *testing.T) {
	for _, mapper := range mapKeysMappers() {
		t.Run(mapper.Name(), func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			st := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), mapper)
			for _, k := range []string{"a", "b"} {
				if err := st.Set(ctx, k, []byte("value of "+k)); err != nil {
					t.Fatal(err)
				}
			}

			// The buffer already holds a result, which the batch must append
			// after rather than overwrite.
			buf := append(make([]iqkvs.GetResult, 0, 8), iqkvs.GetResult{Key: "earlier"})
			keys := []string{"a", "missing", "b", "a"}
			results, err := st.GetMany(ctx, keys, buf)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != 1+len(keys) || results[0].Key != "earlier" {
				t.Fatalf("got %+v, want the earlier result followed by one per key", results)
			}
			for i, r := range results[1:] {
				if r.Key != keys[i] {
					t.Errorf("result %d is for %q, want the caller's %q", i, r.Key, keys[i])
				}
				if want := keys[i] != "missing"; r.Found != want || r.Err != nil {
					t.Errorf("result %d: found=%v err=%v, want found=%v", i, r.Found, r.Err, want)
				}
				if r.Found && string(r.Value) != "value of "+keys[i] {
					t.Errorf("result %d carries %q", i, r.Value)
				}
			}

			got, err := iqkvs.GetMap(ctx, st, []string{"a", "b", "missing"})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 2 || string(got["a"]) != "value of a" || string(got["b"]) != "value of b" {
				t.Errorf("GetMap returned %q, want the caller's two keys", got)
			}
		})
	}
}

// A key the mapper will not accept is a failure of that key. In a batch read it
// fails in its own result and the other keys are still read, because a batch
// read promises that one failing key does not discard the rest. In a batch
// write it refuses the whole batch before anything is written, as a store does
// with an item it can reject from the items alone, and in an atomic batch that
// is the only answer there is.
func TestMapKeysBatchRefusals(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	st := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), mapKeysReversing{refuse: "bad"})
	if err := st.Set(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}

	results, err := st.GetMany(ctx, []string{"a", "bad", "missing"}, nil)
	if err != nil {
		t.Fatalf("a refused key failed the whole batch read: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results for three keys", len(results))
	}
	if r := results[0]; r.Key != "a" || !r.Found || string(r.Value) != "1" || r.Err != nil {
		t.Errorf("the key before the refused one: %+v", r)
	}
	switch r := results[1]; {
	case r.Key != "bad" || r.Found:
		t.Errorf("the refused key: %+v", r)
	default:
		if kind, op := mapKeysKind(r.Err); kind != iqkvs.KindInvalid || op != iqkvs.OpGetMany {
			t.Errorf("the refused key failed with %v (%v, %v), want an invalid get_many", r.Err, kind, op)
		}
	}
	if r := results[2]; r.Key != "missing" || r.Found || r.Err != nil {
		t.Errorf("the key after the refused one: %+v", r)
	}

	items := []iqkvs.SetItem{{Key: "x", Value: []byte("x")}, {Key: "bad", Value: []byte("x")}}
	if kind, op := mapKeysKind(st.SetMany(ctx, items)); kind != iqkvs.KindInvalid || op != iqkvs.OpSetMany {
		t.Errorf("SetMany over a refused key: %v, %v", kind, op)
	}
	if kind, _ := mapKeysKind(st.AtomicSetMany(ctx, items)); kind != iqkvs.KindInvalid {
		t.Errorf("AtomicSetMany over a refused key: %v", kind)
	}
	if _, found, _ := st.Get(ctx, "x"); found {
		t.Error("a batch refused for one key wrote another")
	}
	if kind, _ := mapKeysKind(st.DeleteMany(ctx, []string{"a", "bad"})); kind != iqkvs.KindInvalid {
		t.Errorf("DeleteMany over a refused key: %v", kind)
	}
	if kind, _ := mapKeysKind(st.AtomicDeleteMany(ctx, []string{"a", "bad"})); kind != iqkvs.KindInvalid {
		t.Errorf("AtomicDeleteMany over a refused key: %v", kind)
	}
	if _, found, _ := st.Get(ctx, "a"); !found {
		t.Error("a batch delete refused for one key removed another")
	}
}

// mapKeysFailingBatch has a batch read that always fails, and returns nil with
// the failure rather than the slice it was given, which the batch read's
// contract does not forbid.
type mapKeysFailingBatch struct {
	iqkvs.Store
	desc iqkvs.Descriptor
}

func (s mapKeysFailingBatch) Descriptor() iqkvs.Descriptor { return s.desc }

func (mapKeysFailingBatch) GetMany(context.Context, []string, []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return nil, errors.New("the batch failed as a whole")
}

// A batch read that fails as a whole describes no key, so the caller is given
// back its own slice, holding what it held before, rather than anything the
// store underneath appended under the stored spelling of the caller's keys.
// The store here returns nil with its failure, because slicing the store's
// result back to the caller's length would panic on it.
func TestMapKeysAFailedBatchReadReturnsTheCallersSlice(t *testing.T) {
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	inner := mapKeysFailingBatch{Store: fake, desc: iqkvs.RebuildDescriptor(fake, iqkvs.Rebuild{
		Wrapper: "failing-batch",
		Drop:    ^(iqkvs.CapBatch | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey),
	})}
	st := iqkvs.MapKeys(inner, mapKeysReversing{})

	got, err := st.GetMany(testutil.CleanupContext(t), []string{"a"}, []iqkvs.GetResult{{Key: "earlier"}})
	if err == nil {
		t.Fatal("a failed batch read reported no error")
	}
	if len(got) != 1 || got[0].Key != "earlier" {
		t.Errorf("a failed batch read returned %+v, want the caller's slice as it was", got)
	}
}

// mapKeysFirstEvent returns the first event a subscription delivers, failing
// the test rather than hanging when none arrives.
func mapKeysFirstEvent(t *testing.T, cancel context.CancelFunc, events func(func(iqkvs.Event, error) bool)) iqkvs.Event {
	t.Helper()
	type delivery struct {
		event iqkvs.Event
		err   error
	}
	first := make(chan delivery, 1)
	go func() {

		advance4, finish4 := sequtil.Pull2(events)
		defer finish4()
		for {
			e, err, available4 := advance4()
			if !available4 {
				break
			}

			first <- delivery{e, err}
			return

		}
		finish4()

	}()
	select {
	case d := <-first:
		if d.err != nil {
			t.Fatalf("the subscription failed: %v", d.err)
		}
		return d.event
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("no event arrived within two seconds")
		return iqkvs.Event{}
	}
}

// A watch has to do what Scan does: map each stored key back, skip one the
// mapper did not produce, and apply the caller's prefix after mapping back,
// because the prefix means nothing in the transformed keyspace. The foreign
// keys written here include the empty one, because an event about the empty
// key looks like an event about the subscription unless its type is asked, and
// passing it through unmapped would hand the caller a key it never wrote.
func TestMapKeysWatchYieldsTheCallersKeysAndSkipsForeignOnes(t *testing.T) {
	t.Run("Prefix", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()
		fake := kvtest.NewFake(kvtest.FakeOptions{})
		st := iqkvs.MapKeys(fake, mapKeysReversing{})

		// The fake registers a subscription when Watch is called rather than
		// when it is first read, so every write below is seen by it.
		events := st.Watch(ctx, iqkvs.WatchOptions{Prefix: "user:", WithValues: true})

		for _, foreign := range []string{"", "user:1"} {
			if err := fake.Set(ctx, foreign, []byte("foreign")); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.Set(ctx, "other:1", []byte("outside the prefix")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, "user:2", []byte("wanted")); err != nil {
			t.Fatal(err)
		}

		e := mapKeysFirstEvent(t, cancel, events)
		if e.Type != iqkvs.EventPut || e.Key != "user:2" || string(e.Value) != "wanted" {
			t.Errorf("the first event was %v of %q carrying %q, want the put of the caller's user:2",
				e.Type, e.Key, e.Value)
		}
	})

	t.Run("Keys", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()
		fake := kvtest.NewFake(kvtest.FakeOptions{})
		st := iqkvs.MapKeys(fake, mapKeysReversing{})

		// The keys named are the caller's, and the store underneath has to be
		// asked about their stored spelling or it reports nothing at all.
		events := st.Watch(ctx, iqkvs.WatchOptions{Keys: []string{"wanted"}, WithValues: true})

		if err := fake.Set(ctx, "wanted", []byte("foreign")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, "unwanted", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, "wanted", []byte("mine")); err != nil {
			t.Fatal(err)
		}

		e := mapKeysFirstEvent(t, cancel, events)
		if e.Type != iqkvs.EventPut || e.Key != "wanted" || string(e.Value) != "mine" {
			t.Errorf("the first event was %v of %q carrying %q, want the put of the caller's key",
				e.Type, e.Key, e.Value)
		}
	})
}

// A transaction names its keys through the Tx it is handed, and a Tx from the
// store underneath takes stored keys, so without a Tx of the wrapper's own a
// transaction would read and write the caller's spelling in the stored
// keyspace: its writes invisible to this store's reads, and its reads blind to
// this store's writes.
func TestMapKeysTransactionWritesLandUnderMappedKeys(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	mapper := mapKeysReversing{refuse: "bad"}
	st := iqkvs.MapKeys(fake, mapper)

	for k, v := range map[string]string{"existing": "before", "doomed": "x"} {
		if err := st.Set(ctx, k, []byte(v)); err != nil {
			t.Fatal(err)
		}
	}

	err := st.Txn(ctx, func(tx iqkvs.Tx) error {
		value, found, err := tx.Get("existing")
		if err != nil {
			return err
		}
		if !found || string(value) != "before" {
			t.Errorf("the transaction read %q found=%v, want this store's own write", value, found)
		}
		if err := tx.Set("written", []byte("in the transaction"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		return tx.Delete("doomed")
	})
	if err != nil {
		t.Fatal(err)
	}

	stored, err := mapper.To("written")
	if err != nil {
		t.Fatal(err)
	}
	if value, found, _ := fake.Get(ctx, stored); !found || string(value) != "in the transaction" {
		t.Errorf("the stored key holds %q found=%v, want the transaction's write", value, found)
	}
	if _, found, _ := fake.Get(ctx, "written"); found {
		t.Error("the transaction wrote the caller's spelling into the stored keyspace")
	}
	if _, found, _ := st.Get(ctx, "doomed"); found {
		t.Error("the transaction's delete did not reach the mapped key")
	}

	// A key the mapper refuses is an error from the call that named it, and
	// returning that error aborts the transaction with nothing written.
	err = st.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("kept-out", []byte("x"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		return tx.Set("bad", []byte("x"), iqkvs.WriteOptions{})
	})
	if kind, op := mapKeysKind(err); kind != iqkvs.KindInvalid || op != iqkvs.OpTxn {
		t.Errorf("a transaction naming a refused key returned %v (%v, %v)", err, kind, op)
	}
	if _, found, _ := st.Get(ctx, "kept-out"); found {
		t.Error("a transaction aborted by a refused key left a write behind")
	}
}

// The store underneath may hold keys this mapper did not produce, which is why
// Scan skips them and why the sizes are dropped, and every read path this store
// has must agree. A caller asking about a key reads its own mapped key and
// never a stored key that happens to share the caller's spelling, and an
// enumeration neither yields a foreign key nor lets one use up the caller's
// limit or satisfy the caller's range. The last two are defects this wrapper
// had: the limit and the range were passed to the store underneath, which
// applied them to stored keys, so over foreign keys that sorted first a scan
// for one entry yielded nothing, and a range yielded only foreign keys, which
// were then skipped.
func TestMapKeysForeignKeysAreInvisible(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	// Every one of these sorts before every key the mapper produces.
	foreign := []string{"", "a", "b:1", "k"}
	for _, k := range foreign {
		if err := fake.SetTTL(ctx, k, []byte("foreign"), time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	st := iqkvs.MapKeys(fake, mapKeysReversing{})

	t.Run("PointReads", func(t *testing.T) {
		if _, found, err := st.Get(ctx, "k"); err != nil || found {
			t.Errorf("Get: found=%v err=%v", found, err)
		}
		if r, err := st.GetMany(ctx, []string{"k"}, nil); err != nil || len(r) != 1 || r[0].Found {
			t.Errorf("GetMany: %+v err=%v", r, err)
		}
		if _, found, err := st.GetVersioned(ctx, "k"); err != nil || found {
			t.Errorf("GetVersioned: found=%v err=%v", found, err)
		}
		if _, found, err := st.Revision(ctx, "k"); err != nil || found {
			t.Errorf("Revision: found=%v err=%v", found, err)
		}
		if found, err := st.View(ctx, "k", func([]byte) error { return nil }); err != nil || found {
			t.Errorf("View: found=%v err=%v", found, err)
		}
		if _, found, err := st.GetAndTouch(ctx, "k", time.Minute); err != nil || found {
			t.Errorf("GetAndTouch: found=%v err=%v", found, err)
		}
		if info, err := st.Expiration(ctx, "k"); err != nil || info.State != iqkvs.ExpirationMissing {
			t.Errorf("Expiration: %v err=%v", info.State, err)
		}
		if found, err := st.Exists(ctx, "k"); err != nil || found {
			t.Errorf("Exists: found=%v err=%v", found, err)
		}
		err := st.Txn(ctx, func(tx iqkvs.Tx) error {
			_, found, err := tx.Get("k")
			if found {
				t.Error("Tx.Get found a foreign key")
			}
			return err
		})
		if err != nil {
			t.Errorf("Txn: %v", err)
		}
	})

	t.Run("Writes", func(t *testing.T) {
		// Both write the caller's own keys, which the foreign ones must not
		// have looked like: a swap finds nothing before it, and a create finds
		// the key absent.
		if _, found, err := st.Swap(ctx, "k", []byte("mine"), iqkvs.WriteOptions{}); err != nil || found {
			t.Errorf("Swap: found=%v err=%v", found, err)
		}
		if created, err := st.Create(ctx, "b:1", []byte("mine"), iqkvs.WriteOptions{}); err != nil || !created {
			t.Errorf("Create: created=%v err=%v", created, err)
		}
		for _, k := range foreign {
			if value, _, _ := fake.Get(ctx, k); string(value) != "foreign" {
				t.Errorf("the foreign key %q now holds %q", k, value)
			}
		}
	})

	t.Run("Enumeration", func(t *testing.T) {
		// The two keys the writes above made are the caller's whole keyspace.
		keys := func(o iqkvs.ScanOptions) []string {
			t.Helper()
			var got []string

			advance5, finish5 := sequtil.Pull2(st.Keys(ctx, o))
			defer finish5()
			for {
				k, err, available5 := advance5()
				if !available5 {
					break
				}

				if err != nil {
					t.Fatal(err)
				}
				got = append(got, k)

			}
			finish5()

			slices.Sort(got)
			return got
		}
		if got := keys(iqkvs.ScanOptions{Limit: 10}); !slices.Equal(got, []string{"b:1", "k"}) {
			t.Errorf("Keys yielded %q, want the caller's two keys", got)
		}
		if got := keys(iqkvs.ScanOptions{Limit: 1}); len(got) != 1 {
			t.Errorf("Keys limited to one yielded %q", got)
		}
		if got := keys(iqkvs.ScanOptions{Prefix: "b:", Limit: 1}); !slices.Equal(got, []string{"b:1"}) {
			t.Errorf("Keys under a prefix, limited to one, yielded %q", got)
		}

		advance6,
			// A range is refused, as a reverse scan is: the caller's keys come
			// back in no order of theirs, so a range has no first key.
			finish6 := sequtil.Pull2(st.Keys(ctx, iqkvs.ScanOptions{Start: "b", End: "c", Limit: 10}))
		defer finish6()
		for {
			_, nextValue4, available6 := advance6()
			if !available6 {
				break
			}
			err := nextValue4
			{
				if !errors.Is(err, iqkvs.ErrUnsupported) {
					t.Errorf("Keys over a range yielded %v, want it refused", err)
				}
				break
			}
		}
		finish6()

		n := 0

		advance7, finish7 := sequtil.Pull2(st.Scan(ctx, iqkvs.ScanOptions{Limit: 1, Values: true}))
		defer finish7()
		for {
			entry, err, available7 := advance7()
			if !available7 {
				break
			}

			if err != nil {
				t.Fatal(err)
			}
			if string(entry.Value) != "mine" {
				t.Errorf("Scan yielded %q holding %q", entry.Key, entry.Value)
			}
			n++

		}
		finish7()

		if n != 1 {
			t.Errorf("Scan limited to one yielded %d entries", n)
		}

		it, err := st.NewIterator(ctx, iqkvs.ScanOptions{Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		defer it.Close()
		n = 0
		for it.Next(ctx) {
			if k := it.Key(); k != "b:1" && k != "k" {
				t.Errorf("the iterator yielded %q", k)
			}
			n++
		}
		if err := it.Err(); err != nil || n != 1 {
			t.Errorf("the iterator limited to one yielded %d entries, err=%v", n, err)
		}
	})
}

// A reverse enumeration asks for an order, and this store has none to offer: a
// wrapper that passed the direction through would reverse the stored keys'
// order, which the caller never sees. The direction is refused, as the scan
// options say a store without an order must refuse it.
func TestMapKeysRefusesAReverseEnumeration(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	st := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), mapKeysReversing{})

	advance8, finish8 := sequtil.Pull2(st.Keys(ctx, iqkvs.ScanOptions{Limit: 10, Direction: iqkvs.Reverse}))
	defer finish8()
	for {
		_, nextValue5, available8 := advance8()
		if !available8 {
			break
		}
		err := nextValue5
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("a reverse enumeration yielded %v, want an unsupported error", err)
			}
			break
		}
	}
	finish8(

	// Expiry is one capability and five interfaces, and a store may have the
	// expiring write without the others. This wrapper implements all five so that
	// a caller holding the capability can find each, and so it has to take the
	// ones the store underneath lacks out of its feature set, or the set hands a
	// caller a Touch that can only refuse. The conformance run over the same store
	// asserts the same thing by exercising every member it is offered.
	)

}

func TestMapKeysOffersOnlyTheGroupMembersTheStoreUnderneathHas(t *testing.T) {
	st := iqkvs.MapKeys(newMapKeysExpiringOnly(kvtest.NewClock()), mapKeysReversing{})
	f := iqkvs.FeaturesOf(st)

	if _, ok := f.TTLWriter(); !ok {
		t.Error("the expiring write the store underneath has is missing")
	}
	if _, ok := f.Toucher(); ok {
		t.Error("the feature set offers Touch, which the store underneath lacks")
	}
	if _, ok := f.Persister(); ok {
		t.Error("the feature set offers Persist, which the store underneath lacks")
	}
	if _, ok := f.GetToucher(); ok {
		t.Error("the feature set offers GetAndTouch, which the store underneath lacks")
	}
	if _, ok := f.ExpirationReader(); ok {
		t.Error("the feature set offers Expiration, which the store underneath lacks")
	}

	// The method is still there for a type assertion to find, so it has to
	// refuse rather than pretend.
	if _, err := st.Touch(testutil.CleanupContext(t), "k", time.Minute); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Touch over a store without it returned %v, want an unsupported error", err)
	}
}

// A bounded scan must not become an unbounded one. The limit moved to this side
// of the mapping because it counts what the caller receives, and asking the
// store underneath for everything was how that was first made to work: a limit
// of one over a hundred thousand keys then read the whole keyspace, copying
// every value on the way, which is the failure ScanOptions' bounded-by-default
// rule exists to prevent.
//
// What is measured is what the store underneath was asked for, because that is
// what decides the cost and counting what came back does not: a sequence stops
// being pulled once this side has enough, while the store underneath has
// already built the whole answer, which is what both memory engines and the
// fake do before they yield anything.
func TestMapKeysAsksTheStoreUnderneathForNoMoreThanItNeeds(t *testing.T) {
	const keys = 1000
	counted := &countingScanner{inner: kvtest.NewFake(kvtest.FakeOptions{})}
	m := iqkvs.MapKeys(counted, mapKeysReversing{})
	ctx := testutil.CleanupContext(t)
	for i := range keys {
		if err := m.Set(ctx, fmt.Sprintf("k%04d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	counted.asks = nil
	got := 0

	advance9, finish9 := sequtil.Pull2(m.Scan(ctx, iqkvs.ScanOptions{Limit: 10}))
	defer finish9()
	for {
		entry, err, available9 := advance9()
		if !available9 {
			break
		}

		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := m.Get(ctx, entry.Key); err != nil || !found {
			t.Fatalf("a scanned key is not readable through the same store: %q", entry.Key)
		}
		got++

	}
	finish9()

	if got != 10 {
		t.Fatalf("the scan yielded %d entries for a limit of 10", got)
	}
	if len(counted.asks) == 0 {
		t.Fatal("the store underneath was not asked for anything")
	}
	for i, ask := range counted.asks {
		if ask.Unbounded || ask.Limit != 10 {
			t.Errorf("ask %d of the store underneath was limit=%d unbounded=%v, for a caller's "+
				"limit of 10: a bounded scan reads the whole keyspace",
				i, ask.Limit, ask.Unbounded)
		}
	}
}

// The saving must not cost an answer. A store holding keys this mapper did not
// produce makes the first page short, and the enumeration then has to read on
// rather than hand back what happened to be in that page.
func TestMapKeysStillFillsALimitPastForeignKeys(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	m := iqkvs.MapKeys(inner, mapKeysReversing{})
	ctx := testutil.CleanupContext(t)

	// Foreign keys first in the store's order, more of them than the limit, so
	// a page of the caller's limit holds none of the caller's own keys.
	for i := range 20 {
		if err := inner.Set(ctx, fmt.Sprintf("!foreign%02d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 5 {
		if err := m.Set(ctx, fmt.Sprintf("k%02d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	var got []string

	advance10, finish10 := sequtil.Pull2(m.Keys(ctx, iqkvs.ScanOptions{Limit: 3}))
	defer finish10()
	for {
		key, err, available10 := advance10()
		if !available10 {
			break
		}

		if err != nil {
			t.Fatal(err)
		}
		got = append(got, key)

	}
	finish10()

	if len(got) != 3 {
		t.Errorf("a limit of 3 over 5 of the caller's keys yielded %d: %q", len(got), got)
	}
	for _, key := range got {
		if _, found, err := m.Get(ctx, key); err != nil || !found {
			t.Errorf("the scan yielded %q, which this store cannot read", key)
		}
	}
}

// countingScanner records how many entries the store underneath yielded, which
// is what a bounded scan through the mapping must not turn into the whole
// keyspace.
type countingScanner struct {
	inner iqkvs.Store
	// asks records the options each enumeration was made with, in order.
	asks []iqkvs.ScanOptions
}

func (c *countingScanner) Descriptor() iqkvs.Descriptor { return iqkvs.Inspect(c.inner) }

func (c *countingScanner) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return c.inner.Get(ctx, key)
}

func (c *countingScanner) Set(ctx context.Context, key string, value []byte) error {
	return c.inner.Set(ctx, key, value)
}

func (c *countingScanner) Delete(ctx context.Context, key string) error {
	return c.inner.Delete(ctx, key)
}

func (c *countingScanner) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(c) }

func (c *countingScanner) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, _ := iqkvs.FeaturesOf(c.inner).Scanner()
	c.asks = append(c.asks, o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {

		advance11, finish11 := sequtil.Pull2(sc.Scan(ctx, o))
		defer finish11()
		for {
			entry, err, available11 := advance11()
			if !available11 {
				break
			}

			if !yield(entry, err) {
				return
			}

		}
		finish11()

	}
}

func (c *countingScanner) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, _ := iqkvs.FeaturesOf(c.inner).Scanner()
	c.asks = append(c.asks, o)
	return func(yield func(string, error) bool) {

		advance12, finish12 := sequtil.Pull2(sc.Keys(ctx, o))
		defer finish12()
		for {
			key, err, available12 :=

				// A mapper decides for itself what it accepts, and From alone is not enough to
				// decide that a stored key is one this mapper produced. An escape-style mapper,
				// which is what a caller writes when a backend forbids some bytes, accepts
				// spellings its own To never produces: unescaping reads %2f and %2F alike. A
				// scan that admits both hands the caller a key whose Get reads a different
				// stored key, and the same caller key twice, in a store whose descriptor says an
				// enumeration never repeats one.
				advance12()
			if !available12 {
				break
			}

			if !yield(key, err) {
				return
			}

		}
		finish12()

	}
}

func TestMapKeysYieldsOnlyKeysItsOwnMapperWouldProduce(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	m := iqkvs.MapKeys(inner, caseFoldingMapper{})
	ctx := testutil.CleanupContext(t)

	if err := m.Set(ctx, "k", []byte("mine")); err != nil {
		t.Fatal(err)
	}
	// The same caller key in the spelling this mapper never writes, put into
	// the store underneath directly.
	if err := inner.Set(ctx, "MAP:K", []byte("somebody else's")); err != nil {
		t.Fatal(err)
	}

	var keys []string

	advance13, finish13 := sequtil.Pull2(m.Keys(ctx, iqkvs.ScanOptions{Limit: 10}))
	defer finish13()
	for {
		key, err, available13 := advance13()
		if !available13 {
			break
		}

		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)

	}
	finish13()

	if len(keys) != 1 || keys[0] != "k" {
		t.Errorf("the scan yielded %q; only the key this mapper wrote is the caller's", keys)
	}
	for _, key := range keys {
		value, found, err := m.Get(ctx, key)
		if err != nil || !found {
			t.Fatalf("the scan yielded %q, which this store cannot read: %v", key, err)
		}
		if string(value) != "mine" {
			t.Errorf("reading the scanned key %q gave %q, so it named a different stored key",
				key, value)
		}
	}
}

// An event about the subscription rather than about a key always reaches the
// subscriber, as it does in the reference model and in the in-memory store. One
// dropped because its key did not map back is a subscriber that is not told
// about a gap it has to act on.
func TestMapKeysDeliversEveryEventAboutTheSubscription(t *testing.T) {
	m := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), mapKeysReversing{})

	events := []iqkvs.Event{
		{Type: iqkvs.EventLagged, Key: "a stored key nothing maps back", Dropped: 7},
		{Type: iqkvs.EventResyncRequired, Key: "another", Compacted: true},
		{Type: iqkvs.EventReset},
	}
	for _, e := range events {
		out, kept := iqkvs.MappedEventForTest(m, e, "prefix-the-caller-asked-for")
		if !kept {
			t.Errorf("an event of type %v was dropped", e.Type)
			continue
		}
		if out.Key != "" {
			t.Errorf("an event of type %v carried the stored key %q to the caller", e.Type, out.Key)
		}
		if e.Type == iqkvs.EventLagged && out.Dropped != 7 {
			t.Errorf("the lag count was lost: %d", out.Dropped)
		}
	}
}

// The published key limit describes stored keys, and a caller validating their
// own keys against it is holding them to the wrong number: a mapper changes a
// key's length. What this store knows is that there is a limit and that it
// depends on the mapper, which is what ConfigDependent says. The key rules go
// for the same reason.
func TestMapKeysPublishesNoLimitItCannotKnow(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{
		Limits: &iqkvs.Limits{MaxKeyBytes: 16, MaxValueBytes: 1 << 20},
	})
	if !iqkvs.Inspect(inner).Capabilities.Has(iqkvs.CapBinaryKey) {
		t.Skip("the fake does not advertise binary keys, so the rules below would prove nothing")
	}
	d := iqkvs.MapKeys(inner, mapKeysReversing{}).Descriptor()

	if d.Limits.MaxKeyBytes != 0 {
		t.Errorf("the mapped store publishes a key limit of %d, which is the stored keys'",
			d.Limits.MaxKeyBytes)
	}
	if !d.Limits.ConfigDependent {
		t.Error("the limits do not say they depend on how this store was built")
	}
	if d.Capabilities.Has(iqkvs.CapEmptyKey) || d.Capabilities.Has(iqkvs.CapBinaryKey) {
		t.Error("the key rules of the store underneath are published as this store's")
	}
	if d.Limits.MaxValueBytes != 1<<20 {
		t.Errorf("the value limit changed to %d, and a mapper maps keys", d.Limits.MaxValueBytes)
	}
}

// A mapper's refusal is the natural place to quote the key that was refused, and
// OpError promises a message that never includes one. The mapper's own error
// stays reachable for errors.Is and errors.As.
func TestMapKeysDoesNotPrintTheKeyItsMapperRefused(t *testing.T) {
	m := iqkvs.MapKeys(kvtest.NewFake(kvtest.FakeOptions{}), quotingMapper{})
	err := m.Set(testutil.CleanupContext(t), "secret-looking-key", []byte("v"))
	if err == nil {
		t.Fatal("the mapper's refusal did not reach the caller")
	}
	if text := err.Error(); strings.Contains(text, "secret-looking-key") {
		// The message itself is not printed, because the condition above has
		// just found that it carries the key, and this repository's own rule
		// about failure messages applies to its tests as well as to its code.
		t.Errorf("the error prints the key its mapper refused; the message is %d bytes long", len(text))
	}
	if !errors.Is(err, errQuotingMapper) {
		t.Errorf("the mapper's own error is not in the chain: %v", err)
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the refusal is not an invalid argument: %v", err)
	}
}

// caseFoldingMapper maps a key to a lowercase stored form and accepts either
// case on the way back, which is the shape of an escaping mapper that reads
// more spellings than it writes.
type caseFoldingMapper struct{}

func (caseFoldingMapper) To(key string) (string, error) { return "map:" + strings.ToLower(key), nil }

func (caseFoldingMapper) From(stored string) (string, bool) {
	rest, ok := strings.CutPrefix(strings.ToLower(stored), "map:")
	return rest, ok
}

func (caseFoldingMapper) Name() string { return "case-folding" }

// errQuotingMapper is what quotingMapper refuses with, quoting the key as the
// natural implementation does.
var errQuotingMapper = errors.New("this mapper refuses that key")

type quotingMapper struct{}

func (quotingMapper) To(key string) (string, error) {
	return "", fmt.Errorf("%w: %q", errQuotingMapper, key)
}

func (quotingMapper) From(stored string) (string, bool) { return stored, true }

func (quotingMapper) Name() string { return "quoting" }
