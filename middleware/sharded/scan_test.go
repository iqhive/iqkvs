package sharded_test

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// resumable is a member with a resumable enumeration, standing in for a driver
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

// TestACursorReachesNoMember is the router refusing what its descriptor says
// it does not offer, a resumable enumeration, over members that each offer
// one. A cursor used to be passed to every member in turn, and each of these
// resumed from it in its own keys, so the answer was a concatenation of the
// members' readings of one token; it is refused now, through each of the three
// ways into an enumeration, before any member sees it. A range and a reverse
// walk are refused the same way, and a prefix scan is still answered.
func TestACursorReachesNoMember(t *testing.T) {
	clock := kvtest.NewClock()
	parts := make([]*kvtest.Faulty, 3)
	stores := make([]iqkvs.Store, len(parts))
	for i := range parts {
		parts[i] = kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
		stores[i] = parts[i]
	}
	store := sharded.New(stores)
	defer closeStore(t, store)
	ctx := t.Context()

	if !iqkvs.Inspect(stores[0]).Scan.Resumable {
		t.Fatal("the members do not publish a resumable enumeration, so this case cannot show the refusal")
	}
	if store.Descriptor().Scan.Resumable {
		t.Fatal("the router publishes a resumable enumeration")
	}
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		if err := store.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	reached := func() int {
		n := 0
		for _, p := range parts {
			calls, _ := p.Counts()
			n += calls[iqkvs.OpScan]
		}
		return n
	}
	before := reached()
	for name, o := range map[string]iqkvs.ScanOptions{
		"a cursor":       {Cursor: "b", Limit: 10},
		"a range":        {Start: "b", End: "d", Limit: 10},
		"a reverse walk": {Direction: iqkvs.Reverse, Limit: 10},
	} {
		for via, err := range enumerations(t, store, o) {
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("%s through %s returned %v, want it refused as unsupported", name, via, err)
			}
		}
	}
	if n := reached() - before; n != 0 {
		t.Errorf("%d refused enumerations reached a member", n)
	}

	for via, err := range enumerations(t, store, iqkvs.ScanOptions{Prefix: "a", Limit: 10}) {
		if err != nil {
			t.Errorf("a prefix scan through %s returned %v", via, err)
		}
	}
}

// enumerations runs o through each of the three ways into an enumeration and
// returns the first error each of them gave, or nil.
func enumerations(t *testing.T, store *sharded.Store, o iqkvs.ScanOptions) map[string]error {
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

// TestARouterSaysItsContextIsNilOrDoneBeforeItRefusesAWalk is the router's
// refusal answering in the members' place. A walk the router refuses reaches
// no member, and the memory engines at their default, asked for one, report a
// nil context and then a cancelled one before they judge it. A router that
// judged the walk first would answer a caller who passed no context, or who
// had given up, with unsupported, which tells them to change the request, and
// DESIGN §7 says a nil context is an invalid argument. So the router
// reports the two ahead of its refusal, in the engines' order, through Scan,
// Keys and NewIterator itself. A closed router says so first, whatever the
// context, as it does for every operation it offers.
func TestARouterSaysItsContextIsNilOrDoneBeforeItRefusesAWalk(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context

	clock := kvtest.NewClock()
	store := sharded.New([]iqkvs.Store{
		kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
		kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
	})
	refused := map[string]struct {
		o    iqkvs.ScanOptions
		want error // what a live context gets from an open router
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
		wantEach(t, "on an open router with a live context", name, refusalOf(t.Context(), store, w.o), w.want)
		wantEach(t, "on an open router with a cancelled context", name, refusalOf(cancelled, store, w.o), context.Canceled)
		wantEach(t, "on an open router with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrInvalidArgument)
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
func refusalOf(ctx context.Context, store *sharded.Store, o iqkvs.ScanOptions) map[string]error {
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
