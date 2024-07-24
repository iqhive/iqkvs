package failover_test

import (
	"context"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/failover"
)

// TestTheDescriptorIsNotTheIntersectionAlone is the sentence this part of the
// wrapper exists for.
//
// IntersectDescriptors computes the floor and it is necessary and not
// sufficient: it answers what is true of both stores, and what weakens a
// failover is not a difference between the backends but the fact that the
// caller can be moved between them without being told. Two stores that each
// promise more than eventual consistency intersect to something stronger than
// eventual, and a failover between them is not that, because a value written to
// the primary and read from the secondary after a switch is not there at all.
func TestTheDescriptorIsNotTheIntersectionAlone(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.Linearizable,
		Durability:  iqkvs.Replicated,
		Retention:   iqkvs.NoEviction,
	})
	secondary := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.ProcessLinearizable,
		Durability:  iqkvs.Fsynced,
		Retention:   iqkvs.NoEviction,
	})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	floor := iqkvs.IntersectDescriptors(primary.Descriptor(), secondary.Descriptor())
	got := store.Descriptor()

	// Consistency: the floor is the stronger of the two stores' promises being
	// cut to the weaker, which is still process-linearizable. What this wrapper
	// publishes is the consistency of neither input.
	if floor.Consistency != iqkvs.ProcessLinearizable {
		t.Fatalf("the intersection of the two stores is %v, so this case cannot show the difference",
			floor.Consistency)
	}
	if got.Consistency != iqkvs.Eventual {
		t.Errorf("the failover publishes %v", got.Consistency)
	}

	// Retention: neither store evicts, and the pair is reported as evicting,
	// because a switch takes data out of the caller's view with nothing having
	// evicted it.
	if floor.Retention != iqkvs.NoEviction {
		t.Fatalf("the intersection reports retention %v, so this case cannot show the difference",
			floor.Retention)
	}
	if got.Retention != iqkvs.MayEvict {
		t.Errorf("the failover reports retention %v", got.Retention)
	}

	// Durability: the weaker of the two, which the intersection already gives,
	// so this wrapper does not weaken it further and the assertion is that it
	// did not invent anything.
	if got.Durability != iqkvs.Fsynced {
		t.Errorf("the failover publishes durability %v, and the weaker store promises %v",
			got.Durability, iqkvs.Fsynced)
	}

	notes := strings.Join(got.Notes, "\n")
	for _, want := range []string{"nothing is written to both", "ambiguous", "pinged"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// TestTheCapabilitiesAreTheIntersectionLessWhatCannotSurviveASwitch holds the
// descriptor to what the package documentation says, capability by capability.
func TestTheCapabilitiesAreTheIntersectionLessWhatCannotSurviveASwitch(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	floor := iqkvs.IntersectDescriptors(primary.Descriptor(), secondary.Descriptor())
	got := store.Descriptor().Capabilities

	if want := floor.Capabilities &^ failover.Dropped; got != want {
		t.Errorf("the capabilities are %v and the intersection less what is dropped is %v", got, want)
	}
	for _, dropped := range []struct {
		name string
		cap  iqkvs.Capability
	}{
		{"watching", iqkvs.CapWatch},
		{"versions", iqkvs.CapVersion},
		{"value compare-and-swap", iqkvs.CapValueCAS},
		{"conditional writes", iqkvs.CapConditional},
		{"counting", iqkvs.CapLen},
		{"sizing", iqkvs.CapBytes},
		{"clearing", iqkvs.CapClear},
		{"flushing", iqkvs.CapFlush},
		{"transactions", iqkvs.CapTxn},
		{"images", iqkvs.CapImage},
	} {
		if !floor.Capabilities.Has(dropped.cap) {
			t.Fatalf("neither store offers %s, so this case cannot show it being dropped", dropped.name)
		}
		if got.Has(dropped.cap) {
			t.Errorf("the failover still advertises %s", dropped.name)
		}
	}

	// What is kept is what survives a switch with its meaning intact.
	for _, kept := range []struct {
		name string
		cap  iqkvs.Capability
	}{
		{"expiry", iqkvs.CapTTL},
		{"counters", iqkvs.CapCounter},
		{"batches", iqkvs.CapBatch},
		{"enumeration", iqkvs.CapScan},
		{"borrowed reads", iqkvs.CapView},
		{"prefix deletion", iqkvs.CapPrefixDelete},
	} {
		if floor.Capabilities.Has(kept.cap) && !got.Has(kept.cap) {
			t.Errorf("the failover dropped %s", kept.name)
		}
	}
}

// TestADroppedCapabilityIsAbsentFromBothViews is 4.1a's gate asked of this
// wrapper directly: a capability that is gone is gone from the descriptor and
// from the feature set, and the method behind it refuses.
func TestADroppedCapabilityIsAbsentFromBothViews(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store := failover.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{}),
		kvtest.NewFake(kvtest.FakeOptions{}),
	)
	defer closePair(t, store)

	descriptor := store.Descriptor().Capabilities
	features := store.Features()

	if descriptor&failover.Dropped != 0 {
		t.Errorf("the descriptor advertises %v", descriptor&failover.Dropped)
	}
	for name, present := range map[string]bool{
		"watcher":                   hasWatcher(features),
		"versioned reader":          hasVersioned(features),
		"compare-and-swapper":       hasCAS(features),
		"value compare-and-swapper": hasValueCAS(features),
		"conditional writer":        hasConditional(features),
		"sizer":                     hasSizer(features),
		"clearer":                   hasClearer(features),
		"flusher":                   hasFlusher(features),
		"transactor":                hasTransactor(features),
		"imager":                    hasImager(features),
	} {
		if present {
			t.Errorf("the feature set still offers a %s", name)
		}
	}

	// And every one of them refuses rather than doing something.
	for name, err := range map[string]error{
		"create":        func() error { _, e := store.Create(ctx, "k", nil, iqkvs.WriteOptions{}); return e }(),
		"replace":       func() error { _, e := store.Replace(ctx, "k", nil, iqkvs.WriteOptions{}); return e }(),
		"get versioned": func() error { _, _, e := store.GetVersioned(ctx, "k"); return e }(),
		"revision":      func() error { _, _, e := store.Revision(ctx, "k"); return e }(),
		"compare-and-swap": func() error {
			_, _, e := store.CompareAndSwap(ctx, "k", iqkvs.Version{}, nil, iqkvs.WriteOptions{})
			return e
		}(),
		"compare-and-delete":     func() error { _, e := store.CompareAndDelete(ctx, "k", iqkvs.Version{}); return e }(),
		"compare-and-swap value": func() error { _, e := store.CompareAndSwapValue(ctx, "k", nil, nil, iqkvs.WriteOptions{}); return e }(),
		"len":                    func() error { _, e := store.Len(ctx); return e }(),
		"bytes":                  func() error { _, e := store.Bytes(ctx); return e }(),
		"len prefix":             func() error { _, e := store.LenPrefix(ctx, "p"); return e }(),
		"clear":                  store.Clear(ctx),
		"flush":                  store.Flush(ctx),
		"txn":                    store.Txn(ctx, func(iqkvs.Tx) error { return nil }),
		"save image":             store.SaveImage(ctx, nil),
		"load image":             store.LoadImage(ctx, nil),
	} {
		if !isUnsupported(err) {
			t.Errorf("%s answered %v", name, err)
		}
	}

	advance,

		// The watch refuses through the sequence it returns, which is the only
		// place a PairVisitor can carry an error.
		finish := sequtil.Pull2(store.Watch(ctx, iqkvs.WatchOptions{}))
	defer finish()
	for {
		_, nextValue, available := advance()
		if !available {
			break
		}
		err := nextValue
		{
			if !isUnsupported(err) {
				t.Errorf("watch answered %v", err)
			}
			break
		}
	}
	finish()

}

func isUnsupported(err error) bool {
	return err != nil && strings.Contains(err.Error(), "unsupported")
}

func hasWatcher(f iqkvs.FeatureSet) bool     { _, ok := f.Watcher(); return ok }
func hasVersioned(f iqkvs.FeatureSet) bool   { _, ok := f.VersionedReader(); return ok }
func hasCAS(f iqkvs.FeatureSet) bool         { _, ok := f.CompareAndSwapper(); return ok }
func hasValueCAS(f iqkvs.FeatureSet) bool    { _, ok := f.ValueCompareAndSwapper(); return ok }
func hasConditional(f iqkvs.FeatureSet) bool { _, ok := f.ConditionalWriter(); return ok }
func hasSizer(f iqkvs.FeatureSet) bool       { _, ok := f.Sizer(); return ok }
func hasClearer(f iqkvs.FeatureSet) bool     { _, ok := f.Clearer(); return ok }
func hasFlusher(f iqkvs.FeatureSet) bool     { _, ok := f.Flusher(); return ok }
func hasTransactor(f iqkvs.FeatureSet) bool  { _, ok := f.Transactor(); return ok }
func hasImager(f iqkvs.FeatureSet) bool      { _, ok := f.Imager(); return ok }

// TestItIsBuiltOverStoresWithDifferentCapabilities is the trap both wrappers in
// this checkpoint share.
//
// RebuildDescriptor and validateDescriptor panic at construction: on a
// downgrade of a capability the inner store does not have, on a downgrade to
// unsupported where a drop was meant, on a strengthening, and on an advertised
// capability with no support level. Those panics fire in a caller's main, so a
// rebuild written against one pair and constructed over another is a crash
// rather than a test failure. This wrapper is therefore built over pairs that
// differ from each other as well as from the fake's default.
func TestItIsBuiltOverStoresWithDifferentCapabilities(t *testing.T) {
	withholds := map[string]iqkvs.Capability{
		"everything the fake has": 0,
		"no expiry":               iqkvs.CapTTL,
		"no versions":             iqkvs.CapVersion | iqkvs.CapValueCAS,
		"no enumeration":          iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan,
		"no batches":              iqkvs.CapBatch | iqkvs.CapAtomicBatch,
		"no counters":             iqkvs.CapCounter,
		"almost nothing": iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapBatch |
			iqkvs.CapCounter | iqkvs.CapConditional | iqkvs.CapVersion,
	}

	for primaryName, primaryWithhold := range withholds {
		for secondaryName, secondaryWithhold := range withholds {
			t.Run(primaryName+" over "+secondaryName, func(t *testing.T) {
				primary := kvtest.NewFake(kvtest.FakeOptions{Withhold: primaryWithhold})
				secondary := kvtest.NewFake(kvtest.FakeOptions{Withhold: secondaryWithhold})
				store := failover.Wrap(primary, secondary)
				defer closePair(t, store)

				floor := iqkvs.IntersectDescriptors(primary.Descriptor(), secondary.Descriptor())
				if want := floor.Capabilities &^ failover.Dropped; store.Descriptor().Capabilities != want {
					t.Errorf("the capabilities are %v and the intersection less what is dropped is %v",
						store.Descriptor().Capabilities, want)
				}

				// Every capability the pair advertises has a level, which is
				// what validateDescriptor would have panicked about.
				for c := range store.Descriptor().Support {
					if !store.Descriptor().Capabilities.Has(c) {
						t.Errorf("the support map carries %v, which the pair does not advertise", c)
					}
				}
			})
		}
	}
}

// TestWrapRefusesAConfigurationItCannotHonour holds the panics to construction.
func TestWrapRefusesAConfigurationItCannotHonour(t *testing.T) {
	one := kvtest.NewFake(kvtest.FakeOptions{})
	for name, build := range map[string]func(){
		"no primary":   func() { failover.Wrap(nil, one) },
		"no secondary": func() { failover.Wrap(one, nil) },
		"one store twice": func() {
			failover.Wrap(one, one)
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("it was accepted")
				}
			}()
			build()
		})
	}
}

// closePair closes the pair and fails the test if either store refuses.
func closePair(t *testing.T, s *failover.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Errorf("closing: %v", err)
	}
}

// plainStore has the three methods every store has and no descriptor, which
// is a store Wrap accepts like any other.
type plainStore struct{ m map[string][]byte }

func (p *plainStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	v, ok := p.m[key]
	return v, ok, nil
}

func (p *plainStore) Set(_ context.Context, key string, value []byte) error {
	p.m[key] = value
	return nil
}

func (p *plainStore) Delete(_ context.Context, key string) error {
	delete(p.m, key)
	return nil
}

// Two stores that promise nothing about consistency are a pair a failover is
// built over like any other, and it promises nothing either. It used to raise
// unknown to eventual, which the rebuild refuses as a promise added, so Wrap
// panicked over any two stores with no descriptor.
func TestAPairThatPromisesNothingIsWrappedAndPromisesNothing(t *testing.T) {
	primary := &plainStore{m: map[string][]byte{}}
	secondary := &plainStore{m: map[string][]byte{}}
	s := failover.Wrap(primary, secondary)

	d := s.Descriptor()
	if d.Consistency != iqkvs.ConsistencyUnknown {
		t.Errorf("a failover over two stores that promise nothing publishes %v", d.Consistency)
	}
	if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.Get(testutil.CleanupContext(t), "k"); err != nil || !found || string(v) != "v" {
		t.Errorf("a read through it = %q, %v, %v", v, found, err)
	}
}
