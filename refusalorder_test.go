package iqkvs_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/namespace"
)

// refusingWrapper is a wrapper that refuses, itself, a walk its descriptor does
// not offer, rather than passing it to the store underneath.
type refusingWrapper struct {
	name  string
	build func(tb testing.TB) iqkvs.ManagedStore
}

// refusingWrappers are the three such wrappers in this module,
// namespace.Prefix, MapKeys and DefaultTTL; the mirror, the failover and the
// sharded router also refuse a walk themselves, and are tested in their own
// modules. Each of the three here is over the balanced memory engine at its
// default, which offers no ordered walk, no consistent one and no resumable
// one, and so refuses all four walks in unofferedWalks. DefaultTTL refuses one
// itself only over a store with no iterator of its own, so the engine's is
// hidden from it.
func refusingWrappers() []refusingWrapper {
	return []refusingWrapper{
		{"namespace", func(testing.TB) iqkvs.ManagedStore {
			return namespace.Prefix(memory.NewBalanced(memory.Config{}), "ns")
		}},
		{"mapkeys", func(testing.TB) iqkvs.ManagedStore {
			return iqkvs.MapKeys(memory.NewBalanced(memory.Config{}), mapKeysReversing{})
		}},
		{"defaultttl", func(tb testing.TB) iqkvs.ManagedStore {
			return mustDefaultTTL(tb, ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{})})
		}},
	}
}

// unofferedWalks are the four walks the balanced engine at its default does not
// offer.
func unofferedWalks() []struct {
	name string
	o    iqkvs.ScanOptions
} {
	return []struct {
		name string
		o    iqkvs.ScanOptions
	}{
		{"a resumed walk", iqkvs.ScanOptions{Cursor: "x", Limit: 10}},
		{"a consistent walk", iqkvs.ScanOptions{Consistent: true, Limit: 10}},
		{"a range", iqkvs.ScanOptions{Start: "a", End: "b", Limit: 10}},
		{"a reverse walk", iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10}},
	}
}

// refusalOf asks s for o through Keys, Scan and NewIterator, and returns the
// error each gave, NewIterator's from NewIterator itself and nil where it
// created an iterator.
func refusalOf(ctx context.Context, s iqkvs.Store, o iqkvs.ScanOptions) map[string]error {
	f := iqkvs.FeaturesOf(s)
	sc, _ := f.Scanner()
	out := map[string]error{"Keys": nil, "Scan": nil, "NewIterator": nil}

	advance, finish := sequtil.Pull2(sc.Keys(ctx, o))
	defer finish()
	for {
		_, nextValue, available := advance()
		if !available {
			break
		}
		err := nextValue
		{
			if err != nil {
				out["Keys"] = err
				break
			}
		}
	}
	finish()

	advance2, finish2 := sequtil.Pull2(sc.Scan(ctx, o))
	defer finish2()
	for {
		_, nextValue2, available2 := advance2()
		if !available2 {
			break
		}
		err := nextValue2
		{
			if err != nil {
				out["Scan"] = err
				break
			}
		}
	}
	finish2()

	is, ok := f.IteratorScanner()
	if !ok {
		out["NewIterator"] = errors.New("the wrapper offers no iterator")
		return out
	}
	it, err := is.NewIterator(ctx, o)
	if err == nil {
		_ = it.Close()
	}
	out["NewIterator"] = err
	return out
}

// A wrapper that refuses a walk itself answers in place of the store
// underneath, which, asked, would have said first that it was closed or that
// the context was nil or done: the memory engines at their default check all
// three before they judge a walk. A wrapper that judged the walk before it
// asked whether it was closed would say unsupported, which tells the caller of
// a closed store to change the request when what has to change is when it is
// made, and ManagedStore says an operation after Close reports ErrClosed.
// MapKeys did so for a range and a reverse walk before it kept a record of its
// own Close. namespace.Prefix, MapKeys and DefaultTTL over a store with only a
// sequence each report a closed store, and a nil or cancelled context, ahead
// of the refusal, through NewIterator itself as well as Keys and Scan, and
// where two of the three apply at once they report them in the engines'
// order: nil, then closed, then cancelled.
func TestAWrapperSaysItIsClosedBeforeItRefusesAWalk(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context

	for _, w := range refusingWrappers() {
		t.Run(w.name, func(t *testing.T) {
			for _, walk := range unofferedWalks() {
				// Refused on an open store with a live context, or the cases
				// below would prove nothing about a refusal.
				open := w.build(t)
				for via, err := range refusalOf(testutil.CleanupContext(t), open, walk.o) {
					if !errors.Is(err, iqkvs.ErrUnsupported) {
						t.Fatalf("%s through %s returned %v on an open store, want it refused as unsupported",
							walk.name, via, err)
					}
				}

				for via, err := range refusalOf(cancelled, open, walk.o) {
					if !errors.Is(err, context.Canceled) {
						t.Errorf("%s through %s with a cancelled context returned %v, want context.Canceled",
							walk.name, via, err)
					}
				}
				for via, err := range refusalOf(nilCtx, open, walk.o) {
					if !errors.Is(err, iqkvs.ErrInvalidArgument) {
						t.Errorf("%s through %s with a nil context returned %v, want ErrInvalidArgument",
							walk.name, via, err)
					}
				}
				if err := open.Close(); err != nil {
					t.Fatal(err)
				}

				for via, err := range refusalOf(testutil.CleanupContext(t), open, walk.o) {
					if !errors.Is(err, iqkvs.ErrClosed) {
						t.Errorf("%s through %s after Close returned %v, want ErrClosed", walk.name, via, err)
					}
				}

				// Two of the three at once, which is where the order shows: a
				// closed store is reported ahead of a cancelled context, and a
				// nil context ahead of a closed store.
				for via, err := range refusalOf(cancelled, open, walk.o) {
					if !errors.Is(err, iqkvs.ErrClosed) {
						t.Errorf("%s through %s after Close with a cancelled context returned %v, want ErrClosed",
							walk.name, via, err)
					}
				}
				for via, err := range refusalOf(nilCtx, open, walk.o) {
					if !errors.Is(err, iqkvs.ErrInvalidArgument) {
						t.Errorf("%s through %s after Close with a nil context returned %v, want ErrInvalidArgument",
							walk.name, via, err)
					}
				}
			}
		})
	}
}

// The same order holds for options [iqkvs.ScanOptions.Validate] refuses, which
// all three used to refuse ahead of a closed store and a cancelled context:
// namespace.Prefix and DefaultTTL from NewIterator, MapKeys through Keys, Scan
// and NewIterator. A closed store, and a cancelled context, are reported ahead
// of the invalid options, through NewIterator as well as Keys and Scan. A nil
// context is left out here, because it is refused as an invalid argument too
// and could not be told apart from the options.
func TestAWrapperSaysItIsClosedBeforeItRefusesInvalidOptions(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	// No limit, and not Unbounded.
	invalid := iqkvs.ScanOptions{}
	if invalid.Validate() == nil {
		t.Fatal("the options this test calls invalid are valid")
	}

	for _, w := range refusingWrappers() {
		t.Run(w.name, func(t *testing.T) {
			open := w.build(t)
			for via, err := range refusalOf(testutil.CleanupContext(t), open, invalid) {
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Fatalf("invalid options through %s returned %v on an open store, want ErrInvalidArgument",
						via, err)
				}
			}
			for via, err := range refusalOf(cancelled, open, invalid) {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("invalid options through %s with a cancelled context returned %v, want context.Canceled",
						via, err)
				}
			}
			if err := open.Close(); err != nil {
				t.Fatal(err)
			}
			for via, err := range refusalOf(testutil.CleanupContext(t), open, invalid) {
				if !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("invalid options through %s after Close returned %v, want ErrClosed", via, err)
				}
			}
			for via, err := range refusalOf(cancelled, open, invalid) {
				if !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("invalid options through %s after Close with a cancelled context returned %v, want ErrClosed",
						via, err)
				}
			}
		})
	}
}

// Options [iqkvs.ScanOptions.Validate] refuses are reported as invalid ahead of
// a walk the wrapper does not offer, as refusedScan and namespace's refuseScan
// document, and as the balanced engine at its default answers through
// namespace.Prefix's Keys and Scan, which pass the walk on to it. Each
// unoffered walk with no limit, and not Unbounded, is asked of an open store
// with a live context through Keys, Scan and NewIterator. The invalid-options
// test above asks for no walk these wrappers withhold, so it could not tell
// the two orders apart.
func TestAWrapperSaysOptionsAreInvalidBeforeItRefusesAWalk(t *testing.T) {
	for _, w := range refusingWrappers() {
		t.Run(w.name, func(t *testing.T) {
			for _, walk := range unofferedWalks() {
				o := walk.o
				o.Limit = 0
				if o.Validate() == nil {
					t.Fatalf("%s with no limit is valid, so this case proves nothing", walk.name)
				}
				open := w.build(t)
				for via, err := range refusalOf(testutil.CleanupContext(t), open, o) {
					if !errors.Is(err, iqkvs.ErrInvalidArgument) || errors.Is(err, iqkvs.ErrUnsupported) {
						t.Errorf("%s with no limit through %s returned %v, want ErrInvalidArgument",
							walk.name, via, err)
					}
				}
				if err := open.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
