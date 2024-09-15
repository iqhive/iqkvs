// Package kvtest is the conformance, model and fuzzing toolkit for iqkvs
// stores.
//
// Anyone implementing a store, in this repository or outside it, uses this
// package to prove that the implementation honours the portable contract. The
// conformance suite exercises exactly the capabilities a store advertises, the
// reference model provides an independent oracle for differential testing, and
// the fuzzing helpers drive both against the same operation stream.
//
// # Why this is not a separate module
//
// The design's layout places kvtest in its own module. It is a package
// of the root module instead, for a reason that only becomes visible when the
// tests are written: the root module's own packages must use it, and a nested
// module cannot be required by its parent without creating a cycle and breaking
// the rule that the root's module graph is a single line.
//
// Nothing is lost by the change. This package imports only the standard
// library, so a driver author who depends on it acquires no third-party code,
// which was the point of separating it. The checker that consumes recorded
// histories with a third-party linearizability checker lives in the
// development module, which is never released.
//
// See the module and registry layout and the fuzzing programme.
package kvtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// Factory creates a store for one test. The store is closed by the suite.
//
// Each call must return a store with no contents: a suite that shared state
// between its own cases would report failures in whichever ran second.
type Factory func(tb testing.TB) iqkvs.Store

// Options configure a conformance run.
type Options struct {
	// Clock controls time, so that expiry cases are immediate and exact. A
	// store whose clock cannot be injected leaves this nil and the suite waits
	// for real time instead, bounded by the contract.
	Clock ClockControl

	// Contract overrides what the suite expects. Leave it nil to derive the
	// contract from the store's descriptor, which is almost always right.
	Contract *Contract

	// AllowDeclaredUnsupported permits a store to implement a method, declare
	// the capability unsupported, and return an unsupported error from it.
	//
	// It exists for a fake configured to withhold a capability, which has the
	// methods of everything it can be asked to be and refuses what this run
	// withheld.
	//
	// It used to name a second case, a wrapper that must satisfy an interface
	// it forwards conditionally, and seven test tables passed it for that
	// reason. A wrapper has the honest answer available to it: a feature set
	// that withdraws what the store beneath cannot serve, which is what the
	// wrappers in this repository now build. So the second case is not a case,
	// and a wrapper that needs this option is a wrapper whose feature set is
	// wrong. Without the option, implementing a method and refusing to perform
	// it is a defect, because a caller who checked the type assertion has been
	// misled.
	AllowDeclaredUnsupported bool

	// AllowImmediateEviction permits a store to lose a value the moment it is
	// written, which only the null store legitimately does.
	AllowImmediateEviction bool

	// DefaultExpiry is the expiry the store gives a write that names none, for
	// a store whose purpose is that nothing it holds is permanent, such as one
	// built by [iqkvs.DefaultTTL]. Zero means a plain write is persistent,
	// which is what the portable contract says of every other store.
	//
	// It exists because one case asks a store to report a plain write as
	// persistent, and such a store contradicts that by design rather than by
	// defect. It does not excuse the store from the question: with it set, the
	// case asks instead that the plain write is scheduled to expire after this
	// long, which holds the store to its own promise. The other expiry cases
	// set short expiries of their own and expect a plain write to outlast
	// them, so the default a run declares should be an hour or so rather than
	// seconds.
	DefaultExpiry time.Duration

	// Bounded builds a store with a maximum entry count, which switches on the
	// cases that hold a driver to it. Leave it nil for a driver that has no
	// such configuration; see [WithBoundedStore] for why it cannot be derived
	// from the plain factory.
	Bounded BoundedFactory

	// ScanCursor hands the suite the resumption token
	// [iqkvs.ScanOptions.Cursor] takes, for a store that claims a resumable
	// enumeration.
	//
	// It is here because the portable interface has a gap rather than because
	// the suite wants a hook: the options take a cursor and no portable call
	// produces one, so a driver that claims the capability supplies its own way
	// of reading one out. A store that claims the capability and gives the
	// suite no way to obtain a cursor has the case reported as undecided rather
	// than passed.
	ScanCursor ScanCursorFunc

	// DiscardHistory makes the backend throw away the revisions a resuming
	// subscriber would ask for, for a store whose watches are subject to it.
	//
	// Only the backend can do it, and no portable call asks for it, so a driver
	// whose descriptor says its history can be discarded supplies the means or
	// the case says it could not run.
	DiscardHistory DiscardHistoryFunc

	// Seed makes randomised cases reproducible.
	Seed uint64
}

// ScanCursorFunc takes the first part of an enumeration and returns the keys it
// yielded and the cursor that resumes just past them.
//
// It is given the store the case is running against, so that the cursor belongs
// to the enumeration the case then resumes; a function that enumerated some
// other store would hand back a token for the wrong keyspace, and the case
// would report the driver's cursor as broken.
type ScanCursorFunc func(tb testing.TB, st iqkvs.Store, opts iqkvs.ScanOptions) (keys []string, cursor string, err error)

// DiscardHistoryFunc makes the backend discard its history, including the
// changes made before it was called, so that a resumption from a version taken
// before those changes cannot be answered.
//
// Including them is the whole of what the case needs, and it is the part an
// implementation gets wrong: a backend told to discard everything before the
// present keeps the present, so a subscription resumed from the change just
// before it is answered normally and the case decides nothing. A driver whose
// backend discards up to a revision therefore makes one more change of its own
// first.
//
// Returning an error is not a failure of the driver: a backend that will not
// discard on demand is a reason the case cannot run, and the case says so
// rather than failing.
type DiscardHistoryFunc func(tb testing.TB, st iqkvs.Store) error

// Option configures a conformance run.
type Option func(*Options)

// WithClock supplies a controllable clock.
func WithClock(c ClockControl) Option { return func(o *Options) { o.Clock = c } }

// WithContract overrides the derived contract.
func WithContract(c Contract) Option { return func(o *Options) { o.Contract = &c } }

// AllowDeclaredUnsupported permits methods that exist and refuse to work,
// provided the descriptor says so. It is for a fake withholding a capability;
// see [Options.AllowDeclaredUnsupported] for why a wrapper does not need it.
func AllowDeclaredUnsupported() Option {
	return func(o *Options) { o.AllowDeclaredUnsupported = true }
}

// AllowImmediateEviction permits a store to discard writes at once.
func AllowImmediateEviction() Option {
	return func(o *Options) { o.AllowImmediateEviction = true }
}

// WithDefaultExpiry declares that the store gives a write naming no expiry one
// of d, so that the case about plain writes checks for that expiry rather than
// for none.
func WithDefaultExpiry(d time.Duration) Option {
	return func(o *Options) { o.DefaultExpiry = d }
}

// WithSeed makes randomised cases reproducible.
func WithSeed(seed uint64) Option { return func(o *Options) { o.Seed = seed } }

// WithScanCursor supplies the resumption token a resumable enumeration is
// checked with.
func WithScanCursor(fn ScanCursorFunc) Option { return func(o *Options) { o.ScanCursor = fn } }

// WithDiscardHistory supplies the means of discarding the history a resuming
// subscription would read.
func WithDiscardHistory(fn DiscardHistoryFunc) Option {
	return func(o *Options) { o.DiscardHistory = fn }
}

// Conformance runs the portable contract against a store.
//
// It tests exactly what the store advertises. A capability the store does not
// claim is skipped, and a capability it claims must work: the suite fails a
// store that advertises an operation and then returns an unsupported error,
// because advertising something you cannot do is worse than not advertising it.
//
// Before any behaviour is checked, the suite verifies that the store's several
// descriptions of itself agree. A store whose descriptor and method set
// disagree cannot be meaningfully tested against either.
func Conformance(t *testing.T, factory Factory, opts ...Option) {
	t.Helper()

	o := Options{Seed: 1}
	for _, fn := range opts {
		fn(&o)
	}

	// The era the clock starts in is a dimension of the contract, and it used
	// to be pinned; see [erasFor].
	for _, e := range erasFor(o) {
		t.Run(e.name, func(t *testing.T) { e.begin(o.Clock); conform(t, factory, o) })
	}
}

// era is one instant the suite starts a run's clock at.
type era struct {
	name string
	// at is where the clock is put before the run, or the zero time for a run
	// whose clock cannot be moved and is left where it is.
	at time.Time
}

// begin puts the clock at this era, for a clock that can be put anywhere.
func (e era) begin(c ClockControl) {
	if e.at.IsZero() {
		return
	}
	// Type-asserted rather than added to ClockControl, because a driver's own
	// clock may only be able to go forwards and the interface is what such a
	// driver implements to make the expiry cases immediate. Being unable to
	// choose an era costs that driver the sweep and nothing else.
	if setter, ok := c.(interface{ Set(time.Time) }); ok {
		setter.Set(e.at)
	}
}

// erasFor returns the instants this run's clock is started at.
//
// An instant after the epoch is the easy case: its deadline is a
// positive number of nanoseconds since the Unix epoch, and so is every instant
// a case compares it against. A store whose clock is set before that epoch
// computes negative deadlines, and the two are not the same test. A driver that
// keeps a deadline in an unsigned field, that reads zero as "no expiry" and
// arrives at zero by arithmetic, or that decides an entry has expired by
// comparing against a zero time rather than against its own clock, answers
// every case here correctly in the later era and wrongly in the earlier one.
//
// A driver whose clock this suite can put where it likes is therefore asked
// everything twice. One whose clock can only be advanced, or cannot be
// controlled at all, is asked once from wherever its clock already is, and the
// single era is still named so that a reader of the output can tell which of
// the two they are looking at. A driver that cannot represent an instant before
// the Unix epoch at all, rather than merely getting it wrong, passes a clock
// that advances and does not set, and is asked from its own era only.
func erasFor(o Options) []era {
	if _, ok := o.Clock.(interface{ Set(time.Time) }); !ok {
		return []era{{name: "AsConfigured"}}
	}
	return []era{
		// Before the Unix epoch, where a deadline is a negative number.
		{name: "BeforeTheEpoch", at: time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC)},
		// A positive deadline complements the negative-deadline cases.
		{name: "AfterTheEpoch", at: time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)},
	}
}

// conform runs every case of one era.
func conform(t *testing.T, factory Factory, o Options) {
	t.Helper()

	// One store, used only to read the store's own description of itself.
	probe := factory(t)
	desc := iqkvs.Inspect(probe)
	contract := ContractOf(desc)
	if o.Contract != nil {
		contract = *o.Contract
	}
	features := iqkvs.FeaturesOf(probe)
	closeStore(t, probe)

	s := &suite{factory: factory, opts: o, contract: contract, desc: desc, features: features}

	t.Run("Descriptor", s.testDescriptor)
	t.Run("Core", s.testCore)
	t.Run("Context", s.testContext)

	s.run(t, "TTL", iqkvs.CapTTL, s.testTTL)
	s.run(t, "Exists", iqkvs.CapExists, s.testExists)
	s.run(t, "Conditional", iqkvs.CapConditional, s.testConditional)
	s.run(t, "Version", iqkvs.CapVersion, s.testVersion)
	s.run(t, "ValueCAS", iqkvs.CapValueCAS, s.testValueCAS)
	s.run(t, "Counter", iqkvs.CapCounter, s.testCounter)
	s.run(t, "Swap", iqkvs.CapSwap, s.testSwap)
	s.run(t, "Batch", iqkvs.CapBatch, s.testBatch)
	s.run(t, "BatchLimit", iqkvs.CapBatch, s.testBatchLimit)
	s.run(t, "AtomicBatch", iqkvs.CapAtomicBatch, s.testAtomicBatch)
	s.run(t, "Scan", iqkvs.CapScan, s.testScan)
	s.run(t, "Watch", iqkvs.CapWatch, s.testWatch)

	// The cases a revision buys, each gated on the contract field derived from
	// the claim it is about rather than on a capability bit: a store may
	// enumerate without its enumeration being a point in time, and may watch
	// without keeping a history to resume from, and until this phase none of
	// them could do either.
	if contract.ScanSnapshot || contract.ScanResumable {
		s.run(t, "ScanAtARevision", iqkvs.CapScan, s.testScanAtARevision)
	}
	if contract.WatchRevisioned {
		s.run(t, "WatchAtARevision", iqkvs.CapWatch, s.testWatchAtARevision)
	}
	s.run(t, "Size", iqkvs.CapLen, s.testSize)
	s.run(t, "Clear", iqkvs.CapClear, s.testClear)
	s.run(t, "View", iqkvs.CapView, s.testView)
	s.run(t, "Txn", iqkvs.CapTxn, s.testTxn)
	s.run(t, "Image", iqkvs.CapImage, s.testImage)
	s.run(t, "PrefixDelete", iqkvs.CapPrefixDelete, s.testPrefixDelete)
	s.run(t, "PrefixLen", iqkvs.CapPrefixLen, s.testPrefixLen)
	s.run(t, "Flush", iqkvs.CapFlush, s.testFlush)
	// Not gated on a capability: every write path that takes an expiry is
	// asked, and a store without expiry has none of them to ask.
	t.Run("NegativeExpiry", s.testNegativeExpiry)
	if s.opts.DefaultExpiry != 0 {
		t.Run("DeclaredDefaultExpiry", s.testDeclaredDefaultExpiry)
	}

	// Not gated on a capability, because a maximum entry count is a
	// configuration rather than something a store either implements or does
	// not: the same driver builds a bounded store and an unbounded one, and
	// only a caller who knows how to ask for the bounded one can supply it.
	if o.Bounded != nil {
		t.Run("MaxEntries", s.testMaxEntries)
	}

	t.Run("Ownership", s.testOwnership)
	t.Run("Close", s.testClose)
}

// suite carries what every case needs.
type suite struct {
	factory  Factory
	opts     Options
	contract Contract
	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet
}

// run executes a capability's cases when the store advertises it, and asserts
// that the store's three answers about that capability agree.
func (s *suite) run(t *testing.T, name string, cap iqkvs.Capability, fn func(*testing.T)) {
	t.Helper()

	declared := s.desc.Capabilities.Has(cap)
	implemented := s.features.Capabilities().Has(cap)

	switch {
	case declared && !implemented:
		t.Run(name, func(t *testing.T) {
			t.Fatalf("the descriptor advertises %v but the store implements no method for it", cap)
		})
		return
	case !declared && implemented && !s.opts.AllowDeclaredUnsupported:
		t.Run(name, func(t *testing.T) {
			t.Fatalf("the store implements %v but the descriptor does not advertise it; "+
				"a caller checking the capability would take a slower path forever", cap)
		})
		return
	case !declared:
		return
	}

	// A store that discards every write, such as the null store, can be checked
	// for shape but not for behaviour: every case beyond the portable core reads
	// back something it wrote. Skipping them here rather than guarding each one
	// keeps the cases about the contract rather than about the exception.
	if s.opts.AllowImmediateEviction {
		t.Run(name, func(t *testing.T) {
			t.Skip("this store discards writes immediately, so behaviour that depends on reading one back cannot be checked")
		})
		return
	}
	t.Run(name, fn)
}

// store creates a store for one case and arranges for it to be closed.
func (s *suite) store(t *testing.T) iqkvs.Store {
	t.Helper()
	st := s.factory(t)
	t.Cleanup(func() { closeStore(t, st) })
	return st
}

func closeStore(t testing.TB, st iqkvs.Store) {
	t.Helper()
	if err := iqkvs.Close(st); err != nil {
		t.Errorf("closing the store: %v", err)
	}
}

// advance moves time forward, using the injected clock when there is one and
// real time otherwise.
func (s *suite) advance(t *testing.T, d time.Duration) {
	t.Helper()
	if s.opts.Clock != nil {
		s.opts.Clock.Advance(d)
		return
	}
	if d > s.contract.MaxTTLWait {
		t.Skipf("this store has no controllable clock and the case needs %v of real time", d)
	}
	time.Sleep(d)
}

// unsupported reports whether an error is an unsupported one that the options
// permit.
func (s *suite) unsupported(err error) bool {
	return s.opts.AllowDeclaredUnsupported && errors.Is(err, iqkvs.ErrUnsupported)
}

func ctxOf(t *testing.T) context.Context { return testutil.CleanupContext(t) }
