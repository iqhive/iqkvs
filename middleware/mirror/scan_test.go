package mirror_test

import (
	"context"
	"errors"
	"iter"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/mirror"
)

// memoryClock hands the memory engine the suite's clock and nothing else of
// it.
type memoryClock struct{ c *kvtest.Clock }

func (m memoryClock) Now() time.Time { return m.c.Now() }

// unorderedStore is a store with no order and no consistent scan: the memory
// engine at its default, which refuses a range, a reverse walk and a
// consistent scan itself. A mirror borrows its members and leaves them open,
// so the test closes it.
func unorderedStore(tb testing.TB, clock *kvtest.Clock) iqkvs.Store {
	s := memory.NewBalanced(memory.Config{
		Clock:      memoryClock{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
	tb.Cleanup(func() {
		if err := s.Close(); err != nil {
			tb.Errorf("closing the secondary: %v", err)
		}
	})
	return s
}

// TestConformanceOverAMixedOrderPair asks the suite of a migration from a
// store without an order to one with it: the primary enumerates in bytewise
// order and has a consistent scan, the secondary has neither. The pair
// publishes neither, so the suite requires it to refuse a range and a reverse
// walk, although the primary alone would answer them.
func TestConformanceOverAMixedOrderPair(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return mirror.New(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(tb, clock))
	}, kvtest.WithClock(clock))
}

// TestAPairWithoutAnOrderRefusesARange is the pair serving an order its
// descriptor says it does not have. Enumeration is the primary's, and the
// primary here has an order, so a range, a reverse walk and a consistent scan
// used to be answered by it; they are refused now, by the pair, before the
// primary sees them. What the pair does offer is still answered.
func TestAPairWithoutAnOrderRefusesARange(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	store := mirror.New(primary, unorderedStore(t, clock))
	defer closeStore(t, store)

	d := store.Descriptor()
	if d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered ||
		d.Capabilities.Has(iqkvs.CapConsistentScan) {
		t.Fatalf("over an unordered secondary the pair publishes ordered=%v (%v) and consistent=%v",
			d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered, d.Capabilities.Has(iqkvs.CapConsistentScan))
	}
	refusedByThePair(t, primary, store, map[string]iqkvs.ScanOptions{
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

// TestMembersOrderedDifferentlyRefuseARange is a pair whose two members each
// have an order, and not the same one. The intersection its descriptor is
// built from keeps no ordered scan from such members, and the pair passed a
// range and a reverse walk to the primary all the same, which answered them in
// its own order. The pair refuses both now, and what the two members do share,
// a consistent scan here, is still answered.
func TestMembersOrderedDifferentlyRefuseARange(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	store := mirror.New(primary, otherOrder{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})})
	defer closeStore(t, store)

	d := store.Descriptor()
	if d.Ordering != iqkvs.Unordered || d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered {
		t.Errorf("over members ordered differently the pair publishes ordering %v, the ordered-scan capability %v "+
			"and Scan.Ordered %v, want unordered, false and false",
			d.Ordering, d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered)
	}
	refusedByThePair(t, primary, store, map[string]iqkvs.ScanOptions{
		"a range":        {Start: "b", End: "d", Limit: 10},
		"a lower bound":  {Start: "b", Limit: 10},
		"an upper bound": {End: "c", Limit: 10},
		"a reverse walk": {Direction: iqkvs.Reverse, Limit: 10},
		"a cursor":       {Cursor: "b", Limit: 10},
	}, map[string]iqkvs.ScanOptions{"a consistent scan": {Consistent: true, Limit: 10}})
}

// resumable is a store with a resumable enumeration, standing in for a driver
// such as etcd, which publishes one: the reference fake publishing
// Scan.Resumable and reading a cursor as the key its walk resumes after.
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

func (r resumable) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return r.Fake.Scan(ctx, resume(o))
}

func (r resumable) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return r.Fake.Keys(ctx, resume(o))
}

func (r resumable) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return r.Fake.NewIterator(ctx, resume(o))
}

// TestACursorNeedsBothMembersToResume is the cursor judged by the pair's
// descriptor, as a range is. Over a primary that resumes enumerations and a
// secondary that does not, the pair publishes no resumable enumeration, and a
// cursor used to reach the primary, which resumed from it; it is refused now
// before the primary sees it. Over two members that both resume, the pair
// publishes a resumable enumeration and a cursor goes to the primary, whose
// enumeration the pair's is, and resumes there.
func TestACursorNeedsBothMembersToResume(t *testing.T) {
	clock := kvtest.NewClock()
	cursor := iqkvs.ScanOptions{Cursor: "b", Limit: 10}

	t.Run("OneMemberResumes", func(t *testing.T) {
		primary := kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
		store := mirror.New(primary, kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
		defer closeStore(t, store)
		if !iqkvs.Inspect(primary).Scan.Resumable {
			t.Fatal("the primary does not publish a resumable enumeration, so this case cannot show the refusal")
		}
		if store.Descriptor().Scan.Resumable {
			t.Error("over a secondary that cannot resume the pair publishes a resumable enumeration")
		}
		refusedByThePair(t, primary, store, map[string]iqkvs.ScanOptions{"a cursor": cursor}, nil)
	})

	t.Run("BothMembersResume", func(t *testing.T) {
		primary := kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
		store := mirror.New(primary, resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})})
		defer closeStore(t, store)
		if !store.Descriptor().Scan.Resumable {
			t.Error("over two members that resume the pair publishes no resumable enumeration")
		}
		ctx := t.Context()
		for _, k := range []string{"a", "b", "c", "d"} {
			if err := store.Set(ctx, k, []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		calls, _ := primary.Counts()
		before := calls[iqkvs.OpScan]
		keys, err := iqkvs.CollectKeys(store.Keys(ctx, cursor), 10)
		if err != nil {
			t.Fatalf("resuming through the pair: %v", err)
		}
		if want := []string{"c", "d"}; !slices.Equal(keys, want) {
			t.Errorf("resuming through the pair yielded %d keys other than the %d after the cursor", len(keys), len(want))
		}
		if calls, _ = primary.Counts(); calls[iqkvs.OpScan] == before {
			t.Error("the resumed enumeration did not reach the primary")
		}
	})
}

// refusedByThePair seeds the pair, then requires each of refused to be
// refused as unsupported through all three entry points without reaching the
// primary, and each of answered and a prefix scan to be answered.
func refusedByThePair(t *testing.T, primary *kvtest.Faulty, store *mirror.Store,
	refused, answered map[string]iqkvs.ScanOptions,
) {
	t.Helper()
	ctx := t.Context()
	answered = maps.Clone(answered)
	if answered == nil {
		answered = map[string]iqkvs.ScanOptions{}
	}
	answered["a prefix scan"] = iqkvs.ScanOptions{Prefix: "a", Limit: 10}
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := store.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	calls, _ := primary.Counts()
	before := calls[iqkvs.OpScan]
	for name, o := range refused {
		for via, err := range enumerations(t, store, o) {
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("%s through %s returned %v, want it refused as unsupported", name, via, err)
			}
		}
	}
	calls, _ = primary.Counts()
	if n := calls[iqkvs.OpScan] - before; n != 0 {
		t.Errorf("%d refused enumerations reached the primary", n)
	}

	for name, o := range answered {
		for via, err := range enumerations(t, store, o) {
			if err != nil {
				t.Errorf("%s through %s returned %v", name, via, err)
			}
		}
	}
}

// enumerations runs o through each of the three ways into an enumeration and
// returns the first error each of them gave, or nil.
func enumerations(t *testing.T, store *mirror.Store, o iqkvs.ScanOptions) map[string]error {
	t.Helper()
	ctx := t.Context()
	out := map[string]error{}

	var err error
	for _, e := range store.Scan(ctx, o) {
		if e != nil {
			err = e
			break
		}
	}
	out["Scan"] = err

	err = nil
	for _, e := range store.Keys(ctx, o) {
		if e != nil {
			err = e
			break
		}
	}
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

// TestAClosedPairSaysItIsClosed holds the order of the mirror's two refusals:
// closed first, then what the pair does not offer. The pair's own refusal
// reaches no member, so a range, a reverse walk, a consistent scan, a cursor
// or malformed options refused by it after Close would say unsupported or
// invalid, which tells a caller to change a request when what has to change
// is when it is made.
func TestAClosedPairSaysItIsClosed(t *testing.T) {
	clock := kvtest.NewClock()
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(t, clock))
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	for name, o := range map[string]iqkvs.ScanOptions{
		"a range":           {Start: "b", End: "d", Limit: 10},
		"a reverse walk":    {Direction: iqkvs.Reverse, Limit: 10},
		"a consistent scan": {Consistent: true, Limit: 10},
		"a cursor":          {Cursor: "b", Limit: 10},
		"no limit":          {Limit: 0},
		"a plain scan":      {Limit: 10},
	} {
		for via, err := range enumerations(t, store, o) {
			if !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("after Close, %s through %s returned %v, want it closed", name, via, err)
			}
		}
	}
}

// TestAPairSaysItsContextIsNilOrDoneBeforeItRefusesAWalk is the pair's
// refusal answering in the primary's place. A walk the pair refuses reaches no
// member, and the memory engines at their default, asked for one, report a nil
// context and then a cancelled one before they judge it. A pair that judged
// the walk first would answer a caller who passed no context, or who had given
// up, with unsupported, which tells them to change the request, and
// DESIGN §7 says a nil context is an invalid argument. So the pair
// reports the two ahead of its refusal, in the engines' order, through Scan,
// Keys and NewIterator itself. A closed pair says so first, whatever the
// context, as it does for every operation it offers.
func TestAPairSaysItsContextIsNilOrDoneBeforeItRefusesAWalk(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context

	clock := kvtest.NewClock()
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(t, clock))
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
		wantEach(t, "on an open pair with a live context", name, refusalOf(t.Context(), store, w.o), w.want)
		wantEach(t, "on an open pair with a cancelled context", name, refusalOf(cancelled, store, w.o), context.Canceled)
		wantEach(t, "on an open pair with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrInvalidArgument)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	for name, w := range refused {
		wantEach(t, "after Close with a live context", name, refusalOf(t.Context(), store, w.o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a cancelled context", name, refusalOf(cancelled, store, w.o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrClosed)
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
func refusalOf(ctx context.Context, store *mirror.Store, o iqkvs.ScanOptions) map[string]error {
	out := map[string]error{"Scan": nil, "Keys": nil, "NewIterator": nil}
	for _, err := range store.Scan(ctx, o) {
		if err != nil {
			out["Scan"] = err
			break
		}
	}
	for _, err := range store.Keys(ctx, o) {
		if err != nil {
			out["Keys"] = err
			break
		}
	}
	it, err := store.NewIterator(ctx, o)
	if err == nil {
		_ = it.Close()
	}
	out["NewIterator"] = err
	return out
}
