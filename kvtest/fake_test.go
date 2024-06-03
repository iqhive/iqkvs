package kvtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

func TestTheFakeRefusesAWithheldQualifier(t *testing.T) {
	ctx := testutil.CleanupContext(t)

	// Asked of the fake's methods and of the ones its feature set hands out,
	// which is where the conformance suite and most callers find them.
	refusedAs := func(t *testing.T, st *Fake, ctx context.Context, want error, what string, o iqkvs.ScanOptions) {
		t.Helper()
		sc, ok := iqkvs.FeaturesOf(st).Scanner()
		is, ok2 := iqkvs.FeaturesOf(st).IteratorScanner()
		if !ok || !ok2 {
			t.Fatal("the fake's feature set has no enumeration although it withholds none")
		}
		type door struct {
			via      string
			scanner  iqkvs.Scanner
			iterator iqkvs.IteratorScanner
		}
		for _, d := range []door{{"the fake", st, st}, {"the feature set", sc, is}} {
			it, iterErr := d.iterator.NewIterator(ctx, o)
			if it != nil {
				_ = it.Close()
			}
			for method, err := range map[string]error{
				"Scan":        firstErr(d.scanner.Scan(ctx, o)),
				"Keys":        firstErr(d.scanner.Keys(ctx, o)),
				"NewIterator": iterErr,
			} {
				if !errors.Is(err, want) {
					t.Errorf("%s through %s answered %s with %v, want %v", method, d.via, what, err, want)
				}
			}
		}
	}
	refused := func(t *testing.T, st *Fake, what string, o iqkvs.ScanOptions) {
		t.Helper()
		refusedAs(t, st, ctx, iqkvs.ErrUnsupported, what, o)
	}
	answered := func(t *testing.T, st *Fake, what string, o iqkvs.ScanOptions) {
		t.Helper()
		n := 0

		advance, finish := sequtil.Pull2(st.Keys(ctx, o))
		defer finish()
		for {
			_, nextValue, available := advance()
			if !available {
				break
			}
			err := nextValue
			{
				if err != nil {
					t.Fatalf("%s failed: %v", what, err)
				}
				n++
			}
		}
		finish()

		if n != 3 {
			t.Errorf("%s yielded %d keys of 3", what, n)
		}
	}
	populated := func(t *testing.T, withhold iqkvs.Capability) *Fake {
		t.Helper()
		st := NewFake(FakeOptions{Clock: NewClock(), Withhold: withhold})
		for _, k := range []string{"a", "b", "c"} {
			if err := st.Set(ctx, k, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		return st
	}

	t.Run("Order", func(t *testing.T) {
		st := populated(t, iqkvs.CapOrderedScan)
		d := st.Descriptor()
		if d.Scan.Ordered || d.Ordering != iqkvs.Unordered {
			t.Errorf("withholding the order left the scan descriptor ordered=%v and the ordering %v", d.Scan.Ordered, d.Ordering)
		}
		refused(t, st, "a reverse walk", iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10})
		refused(t, st, "a range with a start", iqkvs.ScanOptions{Start: "b", Limit: 10})
		refused(t, st, "a range with an end", iqkvs.ScanOptions{End: "b", Limit: 10})
		answered(t, st, "a forward walk", iqkvs.ScanOptions{Limit: 10})
		answered(t, st, "a consistent walk", iqkvs.ScanOptions{Consistent: true, Limit: 10})
	})

	t.Run("PointInTime", func(t *testing.T) {
		st := populated(t, iqkvs.CapConsistentScan)
		if st.Descriptor().Scan.Snapshot {
			t.Error("withholding the consistent scan left the scan descriptor claiming one point in time")
		}
		refused(t, st, "a consistent walk", iqkvs.ScanOptions{Consistent: true, Limit: 10})
		answered(t, st, "a forward walk", iqkvs.ScanOptions{Limit: 10})
		answered(t, st, "a reverse walk", iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10})
	})

	t.Run("ChecksBeforeRefusing", func(t *testing.T) {
		for _, c := range []struct {
			name     string
			withhold iqkvs.Capability
			what     string
			invalid  iqkvs.ScanOptions
			valid    iqkvs.ScanOptions
		}{
			{
				name:     "ReverseWalk",
				withhold: iqkvs.CapOrderedScan,
				what:     "a reverse walk with no limit",
				invalid:  iqkvs.ScanOptions{Direction: iqkvs.Reverse},
				valid:    iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10},
			},
			{
				name:     "Range",
				withhold: iqkvs.CapOrderedScan,
				what:     "a range whose start is after its end",
				invalid:  iqkvs.ScanOptions{Start: "b", End: "a", Limit: 10},
				valid:    iqkvs.ScanOptions{Start: "a", End: "b", Limit: 10},
			},
			{
				name:     "ConsistentWalk",
				withhold: iqkvs.CapConsistentScan,
				what:     "a consistent walk with no limit",
				invalid:  iqkvs.ScanOptions{Consistent: true},
				valid:    iqkvs.ScanOptions{Consistent: true, Limit: 10},
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				st := populated(t, c.withhold)
				refusedAs(t, st, ctx, iqkvs.ErrInvalidArgument, c.what, c.invalid)

				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				refusedAs(t, st, cancelled, context.Canceled, "an enumeration it withholds under a cancelled context", c.valid)

				if err := st.Close(); err != nil {
					t.Fatal(err)
				}
				refusedAs(t, st, ctx, iqkvs.ErrClosed, "an enumeration it withholds after it was closed", c.valid)
			})
		}
	})

	// A withheld CapScan has no enumeration whose options could be checked,
	// so it is refused before anything else, as every withheld method is. It
	// takes the order with it: the descriptor kept the model's bytewise
	// ordering for a fake that enumerated nothing.
	t.Run("NoEnumeration", func(t *testing.T) {
		st := NewFake(FakeOptions{Clock: NewClock(), Withhold: iqkvs.CapScan})
		if d := st.Descriptor(); d.Ordering != iqkvs.Unordered || d.Scan != (iqkvs.ScanDescriptor{}) {
			t.Errorf("withholding the scan left the ordering %v and the scan descriptor %+v", d.Ordering, d.Scan)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		if err := firstErr(st.Keys(ctx, iqkvs.ScanOptions{Direction: iqkvs.Reverse})); !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("a closed fake withholding the scan answered an invalid reverse walk with %v, want it refused as unsupported", err)
		}
	})
}

// The fake's feature set used to be the model's, so a string, or a value with
// an expiry, written through it was held to none of the limits the fake
// publishes and Set enforces.
func TestTheFakesFeatureSetIsTheFake(t *testing.T) {
	st := NewFake(FakeOptions{Limits: &iqkvs.Limits{MaxKeyBytes: 4}})
	w, ok := iqkvs.FeaturesOf(st).StringWriter()
	if !ok {
		t.Fatal("the fake's feature set has no string writer, which the model it stands in front of has")
	}
	if err := w.SetString(testutil.CleanupContext(t), "longer than four", "v"); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("a string write through the feature set with a key over the published limit returned %v", err)
	}
	ttl, ok := iqkvs.FeaturesOf(st).TTLWriter()
	if !ok {
		t.Fatal("the fake's feature set has no expiring writer, which the model it stands in front of has")
	}
	if err := ttl.SetTTL(testutil.CleanupContext(t), "longer than four", []byte("v"), time.Minute); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("a write with an expiry through the feature set with a key over the published limit returned %v", err)
	}
	if _, ok := iqkvs.FeaturesOf(st).AppendReader(); !ok {
		t.Error("the fake's feature set has no append reader, which the model it stands in front of has")
	}
	if got, want := iqkvs.FeaturesOf(st).Capabilities(), iqkvs.FeaturesOf(st.Model()).Capabilities(); got != want {
		t.Errorf("the fake withholding nothing implies %v and its model %v", got, want)
	}
}

// The whole suite over the fake withholding each qualifier: its range and
// reverse-walk cases hold a store without an order to refusing both, which the
// fake did not, and its Descriptor case holds every statement to the others.
func TestConformanceOfTheFakeWithoutAQualifier(t *testing.T) {
	for _, withhold := range []iqkvs.Capability{iqkvs.CapOrderedScan, iqkvs.CapConsistentScan} {
		t.Run(withhold.String(), func(t *testing.T) {
			clock := NewClock()
			Conformance(t, func(testing.TB) iqkvs.Store {
				return NewFake(FakeOptions{Clock: clock, Withhold: withhold})
			}, WithClock(clock))
		})
	}
}

// firstErr returns the first error an enumeration yields, or nil.
func firstErr[T any](seq iqkvs.PairVisitor[T, error]) error {

	advance2, finish2 := sequtil.Pull2(seq)
	defer finish2()
	for {
		_, nextValue2, available2 := advance2()
		if !available2 {
			break
		}
		err := nextValue2
		{
			if err != nil {
				return err
			}
		}
	}
	finish2()

	return nil
}
