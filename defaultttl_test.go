package iqkvs_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// ttlDefault is the default every test here wraps with. It is an hour because
// the conformance suite's own expiry cases set expiries of about a minute and
// expect a plain write to outlast them.
const ttlDefault = time.Hour

// ttlMemoryClock hands a kvtest clock to the memory store, which takes a
// narrower interface than the clock implements.
type ttlMemoryClock struct{ c *kvtest.Clock }

func (a ttlMemoryClock) Now() time.Time { return a.c.Now() }

// ttlInner is one store DefaultTTL is tested over.
type ttlInner struct {
	name  string
	build func(clock *kvtest.Clock) iqkvs.Store
}

// ttlInners are the stores underneath: the fake, which has every capability
// and so leaves no forwarding method untried, and two memory engines, which
// are what a cache built with this wrapper actually sits on and which have no
// transactions, so the refusing side of the wrapper is reached as well.
func ttlInners() []ttlInner {
	memoryConfig := func(clock *kvtest.Clock) memory.Config {
		// An exact clock, so that an expiry is reported to the nanosecond and
		// a test can compare it with the default rather than with a range.
		return memory.Config{
			Clock:      ttlMemoryClock{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		}
	}
	return []ttlInner{
		{"fake", func(clock *kvtest.Clock) iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
		}},
		{"memory-balanced", func(clock *kvtest.Clock) iqkvs.Store {
			return memory.NewBalanced(memoryConfig(clock))
		}},
		{"memory-read-mostly", func(clock *kvtest.Clock) iqkvs.Store {
			return memory.NewReadMostly(memoryConfig(clock))
		}},
	}
}

func mustDefaultTTL(tb testing.TB, inner iqkvs.Store) *iqkvs.TTLStore {
	tb.Helper()
	s, err := iqkvs.DefaultTTL(inner, ttlDefault)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// The wrapper forwarded the descriptor of the store underneath while having
// methods for only a handful of what it described. Over the fake it advertised
// sixteen capabilities with nothing behind them: batch, atomic batch, version,
// value compare-and-swap, swap, scan, watch, image, len, bytes, clear, flush,
// transactions, view, prefix delete and prefix len. A caller who checked the
// descriptor and then asked the feature set for a batch writer was told there
// was none, and one who asked the conformance suite was told nothing, because
// no test put this wrapper in front of it. The descriptor and the method set
// must agree over every store the wrapper is used over.
func TestDefaultTTLDescriptorAgreesWithItsMethods(t *testing.T) {
	for _, in := range ttlInners() {
		t.Run(in.name, func(t *testing.T) {
			s := mustDefaultTTL(t, in.build(kvtest.NewClock()))
			t.Cleanup(func() { _ = s.Close() })
			if err := iqkvs.CheckDescriptorConsistency(s); err != nil {
				t.Error(err)
			}
		})
	}
}

// ttlForwarded is every capability a method set can imply except image, which
// DefaultTTL drops on purpose. It is written out rather than derived so that a
// capability quietly lost from the wrapper is a failure here rather than a
// shorter list.
const ttlForwarded = iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
	iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter |
	iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapLen | iqkvs.CapBytes |
	iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapTxn | iqkvs.CapView |
	iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen

// Consistency alone would be satisfied by dropping everything the wrapper had
// no method for, and a default expiry takes none of those capabilities away.
// Over a store that has them all, every one of them must survive, so that
// adding a default expiry does not also silently take away batches, versions,
// scans and the rest.
func TestDefaultTTLKeepsEveryCapabilityButImages(t *testing.T) {
	s := mustDefaultTTL(t, kvtest.NewFake(kvtest.FakeOptions{}))

	d := s.Descriptor()
	if missing := ttlForwarded &^ d.Capabilities; missing != 0 {
		t.Errorf("the descriptor lost %v", missing)
	}
	if missing := ttlForwarded &^ iqkvs.FeaturesOf(s).Capabilities(); missing != 0 {
		t.Errorf("the feature set lost %v", missing)
	}
}

// Loading an image restores every entry with the expiry the image recorded, so
// an image holding permanent entries would put them back through a path the
// default never sees, which is the leak this wrapper exists to prevent. The
// capability is dropped, and it must be gone from all three places a caller can
// look for it: a method that stayed behind would be found by a type assertion
// and would load the image regardless of what the descriptor said.
func TestDefaultTTLDropsImages(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	if !iqkvs.Inspect(inner).Capabilities.Has(iqkvs.CapImage) {
		t.Fatal("the fake has no image support, so this test would prove nothing")
	}
	s := mustDefaultTTL(t, inner)

	if s.Descriptor().Capabilities.Has(iqkvs.CapImage) {
		t.Error("the descriptor still advertises images")
	}
	if _, ok := iqkvs.FeaturesOf(s).Imager(); ok {
		t.Error("the feature set still offers images")
	}
	if _, ok := iqkvs.Store(s).(iqkvs.Imager); ok {
		t.Error("the store still has image methods, which a type assertion finds whatever the descriptor says")
	}
}

// A capability the store underneath lacks is dropped from the descriptor and
// refused by the method, rather than advertised and then failing, and the
// descriptor still agrees with the method set.
func TestDefaultTTLRefusesWhatTheStoreUnderneathLacks(t *testing.T) {
	withheld := ttlForwarded &^ iqkvs.CapTTL
	s := mustDefaultTTL(t, kvtest.NewFake(kvtest.FakeOptions{Withhold: withheld}))
	ctx := testutil.CleanupContext(t)

	if err := iqkvs.CheckDescriptorConsistency(s); err != nil {
		t.Error(err)
	}
	if kept := s.Descriptor().Capabilities & withheld; kept != 0 {
		t.Errorf("the descriptor advertises %v, which the store underneath does not have", kept)
	}
	if kept := iqkvs.FeaturesOf(s).Capabilities() & withheld; kept != 0 {
		t.Errorf("the feature set offers %v, which the store underneath does not have", kept)
	}

	refusals := map[string]error{
		"GetMany":             ttlErrOf2(s.GetMany(ctx, []string{"k"}, nil)),
		"SetMany":             s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}),
		"DeleteMany":          s.DeleteMany(ctx, []string{"k"}),
		"AtomicSetMany":       s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}),
		"AtomicDeleteMany":    s.AtomicDeleteMany(ctx, []string{"k"}),
		"Exists":              ttlErrOf2(s.Exists(ctx, "k")),
		"Create":              ttlErrOf2(s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{})),
		"Replace":             ttlErrOf2(s.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{})),
		"Increment":           ttlErrOf2(s.Increment(ctx, "k", 1, 0)),
		"GetVersioned":        ttlErrOf3(s.GetVersioned(ctx, "k")),
		"Revision":            ttlErrOf3(s.Revision(ctx, "k")),
		"CompareAndSwap":      ttlErrOf3(s.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})),
		"CompareAndDelete":    ttlErrOf2(s.CompareAndDelete(ctx, "k", iqkvs.Version{})),
		"CompareAndSwapValue": ttlErrOf2(s.CompareAndSwapValue(ctx, "k", nil, []byte("v"), iqkvs.WriteOptions{})),
		"Swap":                ttlErrOf3(s.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{})),
		"NewIterator":         ttlErrOf2(s.NewIterator(ctx, iqkvs.ScanOptions{Limit: 1})),
		"Len":                 ttlErrOf2(s.Len(ctx)),
		"Bytes":               ttlErrOf2(s.Bytes(ctx)),
		"Clear":               s.Clear(ctx),
		"Flush":               s.Flush(ctx),
		"View":                ttlErrOf2(s.View(ctx, "k", func([]byte) error { return nil })),
		"DeletePrefix":        s.DeletePrefix(ctx, "k"),
		"LenPrefix":           ttlErrOf2(s.LenPrefix(ctx, "k")),
		"Txn":                 s.Txn(ctx, func(iqkvs.Tx) error { return nil }),
	}
	for name, err := range refusals {
		if !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("%s over a store without it returned %v, want ErrUnsupported", name, err)
		}
	}

	advance, finish := sequtil.Pull2(s.Scan(ctx, iqkvs.ScanOptions{Limit: 1}))
	defer finish()
	for {
		_, nextValue, available := advance()
		if !available {
			break
		}
		err := nextValue
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("Scan over a store without it yielded %v, want ErrUnsupported", err)
			}
		}
	}
	finish()

	advance2, finish2 := sequtil.Pull2(s.Keys(ctx, iqkvs.ScanOptions{Limit: 1}))
	defer finish2()
	for {
		_, nextValue2, available2 := advance2()
		if !available2 {
			break
		}
		err := nextValue2
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("Keys over a store without it yielded %v, want ErrUnsupported", err)
			}
		}
	}
	finish2()

	advance3, finish3 := sequtil.Pull2(s.Watch(ctx, iqkvs.WatchOptions{}))
	defer finish3()
	for {
		_, nextValue3, available3 := advance3()
		if !available3 {
			break
		}
		err := nextValue3
		{
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("Watch over a store without it yielded %v, want ErrUnsupported", err)
			}
		}
	}
	finish3(

	// A refusal must write nothing. A refused write that stored its value
	// anyway would have stored it without the default.
	)

	if _, found, err := s.Get(ctx, "k"); err != nil || found {
		t.Errorf("a refused write left a value behind: found=%v err=%v", found, err)
	}
}

// ttlErrOf2 and ttlErrOf3 keep only the error of a call, so that every refusal
// above can sit in one table.
func ttlErrOf2[A any](_ A, err error) error { return err }

func ttlErrOf3[A, B any](_ A, _ B, err error) error { return err }

// The whole contract, through the wrapper, over every store here, without
// AllowDeclaredUnsupported: that option suppresses exactly the disagreement
// this wrapper had, and a test that passed it would have passed the defect.
// WithDefaultExpiry is passed because the suite asks a plain write to report
// itself persistent, which this wrapper contradicts on purpose; with it, the
// suite asks instead that the plain write carries this default.
func TestDefaultTTLConformance(t *testing.T) {
	for _, in := range ttlInners() {
		t.Run(in.name, func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
				return mustDefaultTTL(tb, in.build(clock))
			}, kvtest.WithClock(clock), kvtest.WithDefaultExpiry(ttlDefault))
		})
	}

	// And over a store that has almost nothing, so that the suite sees what the
	// store underneath lacks leave the wrapper's descriptor and feature set
	// together, rather than only ever seeing the wrapper forward.
	t.Run("fake-withholding-all-but-expiry", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return mustDefaultTTL(tb, kvtest.NewFake(kvtest.FakeOptions{
				Clock: clock, Withhold: ttlForwarded &^ iqkvs.CapTTL,
			}))
		}, kvtest.WithClock(clock), kvtest.WithDefaultExpiry(ttlDefault))
	})
}

// ttlScanOnly is a store that can expire entries and enumerate them as a
// sequence and can do nothing else, so that DefaultTTL has no iterator
// underneath to forward to. It closes, because the conformance suite checks
// that a closed store says so.
type ttlScanOnly struct {
	iqkvs.ManagedStore
	iqkvs.TTLWriter
	iqkvs.Toucher
	iqkvs.Persister
	iqkvs.GetToucher
	iqkvs.ExpirationReader
	iqkvs.Scanner
	iqkvs.Inspector
}

func newTTLScanOnly(clock *kvtest.Clock) ttlScanOnly {
	f := kvtest.NewFake(kvtest.FakeOptions{
		Clock:    clock,
		Withhold: ttlForwarded &^ (iqkvs.CapTTL | iqkvs.CapScan),
	})
	return ttlScanOnly{f, f, f, f, f, f, f, f}
}

// ttlBalancedSequence is the balanced memory engine with its iterator hidden,
// so that DefaultTTL adapts the engine's sequence. At its default the engine
// offers no ordered walk, no consistent one and no resumable one, and refuses
// each of them, where the fake newTTLScanOnly is built on offers the first two.
type ttlBalancedSequence struct {
	*memory.Balanced
	// NewIterator hides the engine's method of that name, because a field at
	// this depth is found before a method promoted from further down.
	NewIterator struct{}
}

// Features is the engine's method set less its iterator, rather than the
// engine's own feature set, which would hand the iterator back.
func (s ttlBalancedSequence) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(s) }

// A store's scan capability is met by a sequence or by an iterator, and the
// wrapper's feature set offers an iterator whenever the capability is
// advertised. Over a store with only a sequence, an iterator that refused
// would be a method offered and then withheld, so the wrapper adapts the
// sequence instead, and the conformance suite's iterator case must pass over
// it.
func TestDefaultTTLIteratorOverAStoreWithOnlyASequence(t *testing.T) {
	probe := newTTLScanOnly(kvtest.NewClock())
	if _, ok := iqkvs.FeaturesOf(probe).IteratorScanner(); ok {
		t.Fatal("the store underneath has an iterator, so this test would prove nothing")
	}
	s := mustDefaultTTL(t, probe)
	if _, ok := iqkvs.FeaturesOf(s).IteratorScanner(); !ok {
		t.Fatal("the wrapper offers no iterator over a store that can scan")
	}

	t.Run("fake", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return mustDefaultTTL(tb, newTTLScanOnly(clock))
		}, kvtest.WithClock(clock), kvtest.WithDefaultExpiry(ttlDefault))
	})

	// And over a sequence that refuses a range, a reverse walk, a consistent
	// walk and a cursor, so that the suite asks the adapted iterator for each
	// of them and requires NewIterator itself to refuse it. Over the fake it
	// asks only for a cursor, because the fake offers the rest.
	t.Run("memory-balanced", func(t *testing.T) {
		clock := kvtest.NewClock()
		probe := ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{})}
		t.Cleanup(func() { _ = probe.Close() })
		if _, ok := iqkvs.FeaturesOf(probe).IteratorScanner(); ok {
			t.Fatal("the engine's iterator is not hidden, so this run would prove nothing")
		}
		if d := probe.Descriptor(); d.Capabilities.Has(iqkvs.CapOrderedScan) ||
			d.Capabilities.Has(iqkvs.CapConsistentScan) || d.Scan.Resumable {
			t.Fatal("the engine offers an ordered, consistent or resumable walk, so this run would not ask for it")
		}
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return mustDefaultTTL(tb, ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{
				Clock:      ttlMemoryClock{clock},
				Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})})
		}, kvtest.WithClock(clock), kvtest.WithDefaultExpiry(ttlDefault))
	})
}

// ttlWritePath is one way of writing a value through DefaultTTL.
type ttlWritePath struct {
	name string
	// existing is true for a path that writes over a key already there, such
	// as a compare-and-swap, and false for one that writes a key that is not.
	existing bool
	// options is true for a path that takes WriteOptions and so can be asked
	// to keep the existing expiry. A batch item has an expiry of its own and
	// no way to ask for that.
	options bool
	// write stores "new" under key, with o's expiry where the path takes one.
	write func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error
}

func ttlWritePaths() []ttlWritePath {
	mustSucceed := func(ok bool, err error) error {
		if err == nil && !ok {
			return errors.New("the write's condition did not hold")
		}
		return err
	}
	return []ttlWritePath{
		{name: "Set", write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			if o.TTL > 0 {
				return s.SetTTL(ctx, key, []byte("new"), o.TTL)
			}
			return s.Set(ctx, key, []byte("new"))
		}},
		{name: "SetMany", write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("new"), TTL: o.TTL}})
		}},
		{name: "AtomicSetMany", write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("new"), TTL: o.TTL}})
		}},
		{name: "Create", options: true, write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			return mustSucceed(s.Create(ctx, key, []byte("new"), o))
		}},
		{name: "Replace", existing: true, options: true, write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			return mustSucceed(s.Replace(ctx, key, []byte("new"), o))
		}},
		{name: "CompareAndSwap", existing: true, options: true, write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			current, found, err := s.GetVersioned(ctx, key)
			if err != nil || !found {
				return errors.Join(err, errors.New("the key to swap was not there"))
			}
			swapped, _, err := s.CompareAndSwap(ctx, key, current.Version, []byte("new"), o)
			return mustSucceed(swapped, err)
		}},
		{name: "CompareAndSwapValue", existing: true, options: true, write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			return mustSucceed(s.CompareAndSwapValue(ctx, key, []byte("old"), []byte("new"), o))
		}},
		{name: "Swap", existing: true, options: true, write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			_, _, err := s.Swap(ctx, key, []byte("new"), o)
			return err
		}},
		{name: "TxnSet", existing: true, options: true, write: func(ctx context.Context, s *iqkvs.TTLStore, key string, o iqkvs.WriteOptions) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(key, []byte("new"), o) })
		}},
	}
}

// ttlWriteCase is one write path over one store underneath, ready to write.
type ttlWriteCase struct {
	ctx   context.Context
	clock *kvtest.Clock
	inner iqkvs.Store
	s     *iqkvs.TTLStore
}

// expiry reads key's expiry from the store underneath rather than through the
// wrapper, so that what is checked is what was stored and not what the wrapper
// says about it.
func (c ttlWriteCase) expiry(t *testing.T, key string) iqkvs.ExpirationInfo {
	t.Helper()
	r, ok := iqkvs.FeaturesOf(c.inner).ExpirationReader()
	if !ok {
		t.Fatal("the store underneath cannot report expiries")
	}
	info, err := r.Expiration(c.ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// runTTLWritePaths runs check for every write path over every store
// underneath, with the key already holding "old" under an expiry of prior for
// the paths that need it there.
func runTTLWritePaths(t *testing.T, prior time.Duration, filter func(ttlWritePath) bool,
	check func(t *testing.T, c ttlWriteCase, p ttlWritePath),
) {
	t.Helper()
	for _, in := range ttlInners() {
		for _, p := range ttlWritePaths() {
			if filter != nil && !filter(p) {
				continue
			}
			t.Run(in.name+"/"+p.name, func(t *testing.T) {
				clock := kvtest.NewClock()
				inner := in.build(clock)
				t.Cleanup(func() { _ = iqkvs.Close(inner) })
				c := ttlWriteCase{ctx: testutil.CleanupContext(t), clock: clock, inner: inner, s: mustDefaultTTL(t, inner)}

				if p.name == "TxnSet" {
					if _, ok := iqkvs.FeaturesOf(inner).Transactor(); !ok {
						t.Skip("the store underneath has no transactions")
					}
				}
				if p.existing {
					w, _ := iqkvs.FeaturesOf(inner).TTLWriter()
					if err := w.SetTTL(c.ctx, "k", []byte("old"), prior); err != nil {
						t.Fatal(err)
					}
				}
				check(t, c, p)
			})
		}
	}
}

// The wrapper exists so that no write path can make a permanent entry by
// leaving out an expiry. Every path that writes a value, the ones this
// checkpoint added and the ones that were already there, must give a write that
// names no expiry the default, and the entry must then actually go when the
// default runs out rather than only report that it will. Over a key that
// already had a different expiry, the default replaces it rather than the old
// one being kept, because keeping it is what PreserveTTL asks for and these
// writes did not ask.
func TestDefaultTTLGivesEveryWritePathTheDefault(t *testing.T) {
	const prior = 3 * time.Minute
	runTTLWritePaths(t, prior, nil, func(t *testing.T, c ttlWriteCase, p ttlWritePath) {
		if err := p.write(c.ctx, c.s, "k", iqkvs.WriteOptions{}); err != nil {
			t.Fatal(err)
		}
		info := c.expiry(t, "k")
		if info.State != iqkvs.ExpirationScheduled {
			t.Fatalf("a write naming no expiry left the entry %v", info.State)
		}
		if info.Remaining != ttlDefault {
			t.Errorf("a write naming no expiry is due to expire in %v, want the default of %v", info.Remaining, ttlDefault)
		}

		c.clock.Advance(ttlDefault + time.Second)
		if _, found, err := c.s.Get(c.ctx, "k"); err != nil || found {
			t.Errorf("the entry outlived the default: found=%v err=%v", found, err)
		}
	})
}

// A caller who names an expiry has decided, and the default is for callers who
// have not. An expiry named on any path is the one stored.
func TestDefaultTTLKeepsAnExplicitExpiry(t *testing.T) {
	const prior, explicit = 3 * time.Minute, 10 * time.Minute
	runTTLWritePaths(t, prior, nil, func(t *testing.T, c ttlWriteCase, p ttlWritePath) {
		if err := p.write(c.ctx, c.s, "k", iqkvs.WriteOptions{TTL: explicit}); err != nil {
			t.Fatal(err)
		}
		if info := c.expiry(t, "k"); info.State != iqkvs.ExpirationScheduled || info.Remaining != explicit {
			t.Errorf("a write naming %v stored %v due in %v", explicit, info.State, info.Remaining)
		}
	})
}

// PreserveTTL asks for the expiry the key already has, and the wrapper applies
// its default the way withDefault always has: only where the caller gave no
// instruction at all. A preserving write through the wrapper keeps the old
// expiry rather than being given the default over it.
func TestDefaultTTLKeepsPreserveTTL(t *testing.T) {
	const prior = 3 * time.Minute
	takesPreserve := func(p ttlWritePath) bool { return p.options && p.existing }
	runTTLWritePaths(t, prior, takesPreserve, func(t *testing.T, c ttlWriteCase, p ttlWritePath) {
		if err := p.write(c.ctx, c.s, "k", iqkvs.WriteOptions{PreserveTTL: true}); err != nil {
			t.Fatal(err)
		}
		if info := c.expiry(t, "k"); info.State != iqkvs.ExpirationScheduled || info.Remaining != prior {
			t.Errorf("a preserving write over an expiry of %v stored %v due in %v", prior, info.State, info.Remaining)
		}
	})
}

// A transaction's writes are the path round the wrapper that looks least like
// one, because the code inside the function reads like an ordinary Set. Every
// Set in it is given the default, while its reads and deletes see the
// transaction's own writes as they would without the wrapper.
func TestDefaultTTLGivesATransactionsWritesTheDefault(t *testing.T) {
	clock := kvtest.NewClock()
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	s := mustDefaultTTL(t, inner)
	ctx := testutil.CleanupContext(t)

	err := s.Txn(ctx, func(tx iqkvs.Tx) error {
		for _, k := range []string{"a", "b", "gone"} {
			if err := tx.Set(k, []byte(k), iqkvs.WriteOptions{}); err != nil {
				return err
			}
		}
		if value, found, err := tx.Get("a"); err != nil || !found || string(value) != "a" {
			t.Errorf("the transaction could not read its own write: %q found=%v err=%v", value, found, err)
		}
		return tx.Delete("gone")
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, k := range []string{"a", "b"} {
		info, err := inner.Expiration(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationScheduled || info.Remaining != ttlDefault {
			t.Errorf("%q was committed %v due in %v, want the default of %v", k, info.State, info.Remaining, ttlDefault)
		}
	}
	if _, found, _ := inner.Get(ctx, "gone"); found {
		t.Error("a delete within the transaction was not committed")
	}
}

// A batch is often built once and written to several stores, so the wrapper
// fills in the default on a copy: a caller's items rewritten underneath them
// would carry this wrapper's default into every store the batch was written to
// next. Items that named an expiry keep it, in the same batch as items that
// did not.
func TestDefaultTTLBatchLeavesTheCallersItemsAlone(t *testing.T) {
	const explicit = 10 * time.Minute
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: kvtest.NewClock()})
	s := mustDefaultTTL(t, inner)
	ctx := testutil.CleanupContext(t)

	items := []iqkvs.SetItem{
		{Key: "named", Value: []byte("v"), TTL: explicit},
		{Key: "unnamed", Value: []byte("v")},
	}
	original := slices.Clone(items)
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	if !slices.EqualFunc(items, original, func(a, b iqkvs.SetItem) bool { return a.Key == b.Key && a.TTL == b.TTL }) {
		t.Errorf("SetMany rewrote the caller's items to %+v", items)
	}

	want := map[string]time.Duration{"named": explicit, "unnamed": ttlDefault}
	for k, d := range want {
		if info, err := inner.Expiration(ctx, k); err != nil || info.Remaining != d {
			t.Errorf("%q is due in %v, want %v (err %v)", k, info.Remaining, d, err)
		}
	}
}

// The constructor decided whether the store underneath could expire anything by
// looking for a SetTTL method, and a method is not the answer to that question.
// The in-memory store with expiry disabled has one, takes the expiry and stores
// the entry for ever, and its descriptor says so by advertising no CapTTL. The
// wrapper built over it reported no error, advertised no expiry of its own, and
// made every write permanent, which is the leak it exists to prevent, arriving
// through the one door nobody watches: the wrapper's own descriptor and feature
// set agree with each other, so every check in this repository passes.
func TestDefaultTTLRefusesAStoreWhoseDescriptorCannotExpire(t *testing.T) {
	refused := []struct {
		name  string
		build func() iqkvs.Store
	}{
		{"the fake with expiry withheld", func() iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapTTL})
		}},
		{"memory with expiry disabled", func() iqkvs.Store {
			return memory.NewBalanced(memory.Config{Expiration: memory.ExpirationConfig{Disabled: true}})
		}},
	}
	for _, r := range refused {
		t.Run(r.name, func(t *testing.T) {
			inner := r.build()
			if iqkvs.Inspect(inner).Capabilities.Has(iqkvs.CapTTL) {
				t.Fatal("this store advertises expiry, so the test would prove nothing")
			}
			s, err := iqkvs.DefaultTTL(inner, ttlDefault)
			if err == nil {
				t.Fatalf("the wrapper was built over a store that expires nothing: %v", s.Descriptor())
			}
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("the refusal should be unsupported: %v", err)
			}
		})
	}

	// The accepting side, so that the refusal is not satisfied by refusing
	// everything.
	if _, err := iqkvs.DefaultTTL(kvtest.NewFake(kvtest.FakeOptions{}), ttlDefault); err != nil {
		t.Errorf("a store that expires was refused: %v", err)
	}
}

// A write that asks to keep the expiry already there, on a key that is not
// there, keeps nothing: the portable contract stores such a value with no
// expiry at all. Every path that could do that therefore had a way to create a
// permanent entry through the wrapper whose whole purpose is that there is no
// such way, and it arrived through the option that reads as the careful one.
// Create and a compare-and-swap expecting the key to be absent know they are
// creating; a swap and a write inside a transaction find out by asking.
func TestDefaultTTLGivesTheDefaultToAPreservingWriteThatCreates(t *testing.T) {
	paths := []struct {
		name  string
		write func(ctx context.Context, s *iqkvs.TTLStore, key string) error
	}{
		{"Create", func(ctx context.Context, s *iqkvs.TTLStore, key string) error {
			created, err := s.Create(ctx, key, []byte("new"), iqkvs.WriteOptions{PreserveTTL: true})
			if err == nil && !created {
				return errors.New("the key was already there")
			}
			return err
		}},
		{"CompareAndSwap", func(ctx context.Context, s *iqkvs.TTLStore, key string) error {
			swapped, _, err := s.CompareAndSwap(ctx, key, iqkvs.Version{}, []byte("new"),
				iqkvs.WriteOptions{PreserveTTL: true})
			if err == nil && !swapped {
				return errors.New("the swap expecting an absent key did not take effect")
			}
			return err
		}},
		{"Swap", func(ctx context.Context, s *iqkvs.TTLStore, key string) error {
			prev, found, err := s.Swap(ctx, key, []byte("new"), iqkvs.WriteOptions{PreserveTTL: true})
			if err == nil && (found || prev != nil) {
				return errors.New("the swap reported a previous value for a key that was not there")
			}
			return err
		}},
		{"TxnSet", func(ctx context.Context, s *iqkvs.TTLStore, key string) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error {
				return tx.Set(key, []byte("new"), iqkvs.WriteOptions{PreserveTTL: true})
			})
		}},
	}

	for _, in := range ttlInners() {
		for _, p := range paths {
			t.Run(in.name+"/"+p.name, func(t *testing.T) {
				clock := kvtest.NewClock()
				inner := in.build(clock)
				t.Cleanup(func() { _ = iqkvs.Close(inner) })
				c := ttlWriteCase{ctx: testutil.CleanupContext(t), clock: clock, inner: inner, s: mustDefaultTTL(t, inner)}

				if p.name == "TxnSet" {
					if _, ok := iqkvs.FeaturesOf(inner).Transactor(); !ok {
						t.Skip("the store underneath has no transactions")
					}
				}
				if err := p.write(c.ctx, c.s, "absent"); err != nil {
					t.Fatal(err)
				}
				info := c.expiry(t, "absent")
				if info.State != iqkvs.ExpirationScheduled {
					t.Fatalf("a preserving write to a key that was not there stored it %v, so it is permanent",
						info.State)
				}
				if info.Remaining != ttlDefault {
					t.Errorf("the entry expires in %v rather than after the default of %v",
						info.Remaining, ttlDefault)
				}
			})
		}
	}
}

// A swap that asks to keep an expiry cannot be carried out safely without
// versions: the store cannot tell the wrapper whether it is about to create the
// key, so the honest answers are a refusal or a permanent entry, and a wrapper
// that exists to prevent permanent entries refuses.
func TestDefaultTTLRefusesAPreservingSwapWithoutVersions(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapVersion})
	s := mustDefaultTTL(t, inner)
	ctx := testutil.CleanupContext(t)

	_, _, err := s.Swap(ctx, "k", []byte("new"), iqkvs.WriteOptions{PreserveTTL: true})
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a preserving swap over a store without versions: %v", err)
	}
	// The same swap without the option is an ordinary write and still works,
	// so the refusal is about the combination rather than about the method.
	if _, _, err := s.Swap(ctx, "k", []byte("new"), iqkvs.WriteOptions{}); err != nil {
		t.Errorf("an ordinary swap was refused: %v", err)
	}
}
