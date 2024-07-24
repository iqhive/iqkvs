package failover_test

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/failover"
)

// memoryClock hands the memory engine the suite's clock and nothing else of
// it.
type memoryClock struct{ c *kvtest.Clock }

func (m memoryClock) Now() time.Time { return m.c.Now() }

// unorderedStore is a store with no order and no consistent scan: the memory
// engine at its default, which refuses a range, a reverse walk and a
// consistent scan itself.
func unorderedStore(clock *kvtest.Clock) iqkvs.Store {
	return memory.NewBalanced(memory.Config{
		Clock:      memoryClock{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
}

// TestConformanceOverAMixedOrderPair asks the suite of a pair whose stores
// differ in order: the primary enumerates in bytewise order and has a
// consistent scan, the secondary has neither. The pair publishes neither, so
// the suite requires it to refuse a range and a reverse walk.
func TestConformanceOverAMixedOrderPair(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return failover.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(clock))
	}, kvtest.WithClock(clock))
}

// TestAPairWithoutAnOrderRefusesARangeOnEitherStore is the switch-over that
// used to change the answer. Over an ordered primary and an unordered
// secondary, a range was answered while the primary was current and refused
// once the secondary was. It is refused on both now, by the pair, before
// either store sees it; and what the pair does offer is answered on both.
func TestAPairWithoutAnOrderRefusesARangeOnEitherStore(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	secondary := kvtest.NewFaulty(unorderedStore(clock), kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	d := store.Descriptor()
	if d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered ||
		d.Capabilities.Has(iqkvs.CapConsistentScan) {
		t.Fatalf("over an unordered secondary the pair publishes ordered=%v (%v) and consistent=%v",
			d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered, d.Capabilities.Has(iqkvs.CapConsistentScan))
	}
	refusedOnEitherStore(t, primary, secondary, store, map[string]iqkvs.ScanOptions{
		"a range":           {Start: "b", End: "d", Limit: 10},
		"a lower bound":     {Start: "b", Limit: 10},
		"an upper bound":    {End: "c", Limit: 10},
		"a reverse walk":    {Direction: iqkvs.Reverse, Limit: 10},
		"a consistent scan": {Consistent: true, Limit: 10},
		"a cursor":          {Cursor: "b", Limit: 10},
	}, nil)
}

// otherOrder is a store with an order that is not bytewise: the reference
// fake publishing [iqkvs.CustomOrder]. No store in this repository has such an
// order, and a driver outside it may.
type otherOrder struct{ *kvtest.Fake }

func (o otherOrder) Descriptor() iqkvs.Descriptor {
	d := o.Fake.Descriptor().Clone()
	d.Ordering = iqkvs.CustomOrder
	return d
}

// TestStoresOrderedDifferentlyRefuseARangeOnEitherStore is a pair whose two
// stores each have an order, and not the same one. The intersection its
// descriptor is built from keeps no ordered scan from such stores, and the
// pair passed a range and a reverse walk to the current store all the same:
// they were answered in the primary's order before a switch-over and in the
// secondary's after it. The pair refuses both now on either store, and what
// the two stores do share, a consistent scan here, is still answered.
func TestStoresOrderedDifferentlyRefuseARangeOnEitherStore(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	secondary := kvtest.NewFaulty(otherOrder{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	d := store.Descriptor()
	if d.Ordering != iqkvs.Unordered || d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered {
		t.Errorf("over stores ordered differently the pair publishes ordering %v, the ordered-scan capability %v "+
			"and Scan.Ordered %v, want unordered, false and false",
			d.Ordering, d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered)
	}
	refusedOnEitherStore(t, primary, secondary, store, map[string]iqkvs.ScanOptions{
		"a range":        {Start: "b", End: "d", Limit: 10},
		"a lower bound":  {Start: "b", Limit: 10},
		"an upper bound": {End: "c", Limit: 10},
		"a reverse walk": {Direction: iqkvs.Reverse, Limit: 10},
		"a cursor":       {Cursor: "b", Limit: 10},
	}, map[string]iqkvs.ScanOptions{"a consistent scan": {Consistent: true, Limit: 10}})
}

type resumable struct{ *kvtest.Fake }

func (r resumable) Descriptor() iqkvs.Descriptor {
	d := r.Fake.Descriptor().Clone()
	d.Scan.Resumable = true
	return d
}

// Features is this type's own method set, so that a caller reaching the
// enumeration through the feature set reaches the methods below rather than
// the fake's.
func (r resumable) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

// resume turns a cursor into the lower bound just past it.
func resume(o iqkvs.ScanOptions) iqkvs.ScanOptions {
	if o.Cursor != "" {
		o.Start, o.Cursor = o.Cursor+"\x00", ""
	}
	return o
}

func (r resumable) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	return r.Fake.Scan(ctx, resume(o))
}

func (r resumable) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	return r.Fake.Keys(ctx, resume(o))
}

func (r resumable) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return r.Fake.NewIterator(ctx, resume(o))
}

// TestAPairResumesNoEnumeration is a pair of stores that can each resume an
// enumeration from a cursor. A cursor belongs to the store that produced it,
// and the pair produces none, so a cursor a caller holds came from elsewhere,
// at best from one of the two stores directly, and the pair cannot tell which;
// the one used here was produced by neither. It used to be passed to whichever
// store was current, which after a switch-over was the other one. The pair
// publishes no resumable enumeration now, whatever its stores publish, and
// refuses a cursor on either store before it reaches one; what the two stores
// share, a range here, is still answered.
func TestAPairResumesNoEnumeration(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
	secondary := kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	if !iqkvs.Inspect(primary).Scan.Resumable || !iqkvs.Inspect(secondary).Scan.Resumable {
		t.Fatal("the stores do not publish a resumable enumeration, so this case cannot show it dropped")
	}
	if store.Descriptor().Scan.Resumable {
		t.Error("over two resumable stores the pair publishes a resumable enumeration")
	}
	refusedOnEitherStore(t, primary, secondary, store, map[string]iqkvs.ScanOptions{
		"a cursor": {Cursor: "b", Limit: 10},
	}, map[string]iqkvs.ScanOptions{"a range": {Start: "b", End: "d", Limit: 10}})
}

// refusedOnEitherStore seeds both stores, then requires each of refused to be
// refused as unsupported through all three entry points without reaching a
// store, and each of answered and a prefix scan to be answered, first with the
// primary current and again after a switch-over to the secondary.
func refusedOnEitherStore(t *testing.T, primary, secondary *kvtest.Faulty, store *failover.Store,
	refused, answered map[string]iqkvs.ScanOptions,
) {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	answered = maps.Clone(answered)
	if answered == nil {
		answered = map[string]iqkvs.ScanOptions{}
	}
	answered["a prefix scan"] = iqkvs.ScanOptions{Prefix: "a", Limit: 10}
	for _, k := range []string{"a", "b", "c", "d"} {
		for _, s := range []iqkvs.Store{primary, secondary} {
			if err := s.Set(ctx, k, []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
	}

	check := func(where string) {
		t.Helper()
		calls, _ := primary.Counts()
		before := calls[iqkvs.OpScan]
		calls, _ = secondary.Counts()
		before += calls[iqkvs.OpScan]

		for name, o := range refused {
			for via, err := range enumerations(t, store, o) {
				if !errors.Is(err, iqkvs.ErrUnsupported) {
					t.Errorf("with the %s current, %s through %s returned %v, want it refused as unsupported",
						where, name, via, err)
				}
			}
		}
		calls, _ = primary.Counts()
		after := calls[iqkvs.OpScan]
		calls, _ = secondary.Counts()
		after += calls[iqkvs.OpScan]
		if after != before {
			t.Errorf("with the %s current, %d refused enumerations reached a store", where, after-before)
		}

		for name, o := range answered {
			for via, err := range enumerations(t, store, o) {
				if err != nil {
					t.Errorf("with the %s current, %s through %s returned %v", where, name, via, err)
				}
			}
		}
	}

	check("primary")

	primary.Partition()
	if _, _, err := store.Get(ctx, "a"); err != nil {
		t.Fatalf("the read that should switch over failed: %v", err)
	}
	if !store.OnSecondary() {
		t.Fatal("the wrapper did not switch to the secondary")
	}
	check("secondary")
}

// enumerations runs o through each of the three ways into an enumeration and
// returns the first error each of them gave, or nil.
func enumerations(t *testing.T, store *failover.Store, o iqkvs.ScanOptions) map[string]error {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	out := map[string]error{}

	var err error

	advance, finish := sequtil.Pull2(store.Scan(ctx, o))
	defer finish()
	for {
		_, nextValue, available := advance()
		if !available {
			break
		}
		e := nextValue
		{
			if e != nil {
				err = e
				break
			}
		}
	}
	finish()

	out["Scan"] = err

	err = nil

	advance2, finish2 := sequtil.Pull2(store.Keys(ctx, o))
	defer finish2()
	for {
		_, nextValue2, available2 := advance2()
		if !available2 {
			break
		}
		e := nextValue2
		{
			if e != nil {
				err = e
				break
			}
		}
	}
	finish2()

	out["Keys"] = err

	it, err := store.NewIterator(ctx, o)
	if err == nil {
		for it.Next(ctx) {
		}
		err = errors.Join(it.Err(), it.Close())
	}
	out["NewIterator"] = err
	return out
}

// TestAClosedPairSaysItIsClosed is what the pair's own refusal must not hide.
// It judges an enumeration before either store sees it, so were the refusal
// ahead of the closed check, after Close a range, a reverse walk, a consistent
// scan, a cursor and malformed options would be refused as unsupported or
// invalid, which tells a caller to change a request when what has to change is
// when it is made. Each of them says the store is closed, through all three
// entry points, over a pair that refuses them and over one that answers the
// range, the reverse walk and the consistent scan.
func TestAClosedPairSaysItIsClosed(t *testing.T) {
	asked := map[string]iqkvs.ScanOptions{
		"a range":           {Start: "b", End: "d", Limit: 10},
		"a reverse walk":    {Direction: iqkvs.Reverse, Limit: 10},
		"a consistent scan": {Consistent: true, Limit: 10},
		"a cursor":          {Cursor: "b", Limit: 10},
		"no limit":          {Limit: 0},
		"a plain scan":      {Limit: 10},
	}
	pairs := map[string]func(*kvtest.Clock) (iqkvs.Store, iqkvs.Store){
		"a mixed-order pair": func(c *kvtest.Clock) (iqkvs.Store, iqkvs.Store) {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: c}), unorderedStore(c)
		},
		"an ordered pair": func(c *kvtest.Clock) (iqkvs.Store, iqkvs.Store) {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: c}), kvtest.NewFake(kvtest.FakeOptions{Clock: c})
		},
	}
	for pair, build := range pairs {
		t.Run(pair, func(t *testing.T) {
			store := failover.Wrap(build(kvtest.NewClock()))
			if err := store.Close(); err != nil {
				t.Fatalf("closing: %v", err)
			}
			for name, o := range asked {
				for via, err := range enumerations(t, store, o) {
					if !errors.Is(err, iqkvs.ErrClosed) {
						t.Errorf("after Close, %s through %s returned %v, want it closed", name, via, err)
					}
				}
			}
			if err := store.Close(); err != nil {
				t.Errorf("closing a second time: %v", err)
			}
		})
	}
}

// TestAPairSaysItsContextIsNilOrDoneBeforeItRefusesAWalk is the pair's
// refusal answering in a store's place. A walk the pair refuses reaches no
// store, and the memory engines at their default, asked for one, report a nil
// context, then a closed store, then a cancelled context, before they judge
// it. A pair that judged the walk first would answer a caller who passed no
// context, or who had given up, with unsupported, which tells them to change
// the request, and the portable API contract says a nil context is an invalid
// argument. So the pair reports the three ahead of its refusal, in the
// engines' order, through Scan, Keys and NewIterator itself: open, and after
// Close, where a walk it would pass on is answered by the pair as well.
func TestAPairSaysItsContextIsNilOrDoneBeforeItRefusesAWalk(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context

	clock := kvtest.NewClock()
	store := failover.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(clock))
	refused := map[string]struct {
		o    iqkvs.ScanOptions
		want error // what a live context gets from an open pair
	}{
		"a range":           {iqkvs.ScanOptions{Start: "b", End: "d", Limit: 10}, iqkvs.ErrUnsupported},
		"a reverse walk":    {iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10}, iqkvs.ErrUnsupported},
		"a consistent scan": {iqkvs.ScanOptions{Consistent: true, Limit: 10}, iqkvs.ErrUnsupported},
		"a cursor":          {iqkvs.ScanOptions{Cursor: "b", Limit: 10}, iqkvs.ErrUnsupported},
		"no limit":          {iqkvs.ScanOptions{}, iqkvs.ErrInvalidArgument},
		// Malformed as well as unoffered: the options are refused as invalid
		// ahead of the walk.
		"a reverse walk with no limit": {iqkvs.ScanOptions{Direction: iqkvs.Reverse}, iqkvs.ErrInvalidArgument},
	}
	for name, w := range refused {
		// Refused with a live context, or the cases after it would prove
		// nothing about a refusal.
		wantEach(t, "on an open pair with a live context", name, refusalOf(testutil.CleanupContext(t), store, w.o), w.want)
		wantEach(t, "on an open pair with a cancelled context", name, refusalOf(cancelled, store, w.o), context.Canceled)
		wantEach(t, "on an open pair with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrInvalidArgument)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	// A plain scan, which the pair passes on while it is open, is answered by
	// the pair after Close, on the same terms.
	closed := map[string]iqkvs.ScanOptions{"a plain scan": {Limit: 10}}
	for name, w := range refused {
		closed[name] = w.o
	}
	for name, o := range closed {
		wantEach(t, "after Close with a live context", name, refusalOf(testutil.CleanupContext(t), store, o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a cancelled context", name, refusalOf(cancelled, store, o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a nil context", name, refusalOf(nilCtx, store, o), iqkvs.ErrInvalidArgument)
	}
}

// wantEach requires every error in got to wrap want, and none of them to
// wrap [iqkvs.ErrUnsupported] unless want is that.
func wantEach(t *testing.T, where, name string, got map[string]error, want error) {
	t.Helper()
	for via, err := range got {
		if !errors.Is(err, want) || (!errors.Is(want, iqkvs.ErrUnsupported) && errors.Is(err, iqkvs.ErrUnsupported)) {
			t.Errorf("%s, %s through %s returned %v, want %v", where, name, via, err, want)
		}
	}
}

// refusalOf asks store for o under ctx, which may be nil or done, through
// Scan, Keys and NewIterator, and returns the error each gave: the first a
// sequence yielded, and the one NewIterator itself returned, nil where it
// created an iterator, which is closed unread.
func refusalOf(ctx context.Context, store *failover.Store, o iqkvs.ScanOptions) map[string]error {
	out := map[string]error{"Scan": nil, "Keys": nil, "NewIterator": nil}

	advance3, finish3 := sequtil.Pull2(store.Scan(ctx, o))
	defer finish3()
	for {
		_, nextValue3, available3 := advance3()
		if !available3 {
			break
		}
		err := nextValue3
		{
			if err != nil {
				out["Scan"] = err
				break
			}
		}
	}
	finish3()

	advance4, finish4 := sequtil.Pull2(store.Keys(ctx, o))
	defer finish4()
	for {
		_, nextValue4, available4 := advance4()
		if !available4 {
			break
		}
		err := nextValue4
		{
			if err != nil {
				out["Keys"] = err
				break
			}
		}
	}
	finish4()

	it, err := store.NewIterator(ctx, o)
	if err == nil {
		_ = it.Close()
	}
	out["NewIterator"] = err
	return out
}
