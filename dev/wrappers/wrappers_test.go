package wrappers_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	stdslog "log/slog"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/observe"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/breaker"
	"github.com/iqhive/iqkvs/middleware/failover"
	"github.com/iqhive/iqkvs/middleware/loader"
	"github.com/iqhive/iqkvs/middleware/mirror"
	kvotel "github.com/iqhive/iqkvs/middleware/otel"
	kvprom "github.com/iqhive/iqkvs/middleware/prometheus"
	"github.com/iqhive/iqkvs/middleware/retry"
	"github.com/iqhive/iqkvs/middleware/sharded"
	kvslog "github.com/iqhive/iqkvs/middleware/slog"
	"github.com/iqhive/iqkvs/middleware/tiered"
	"github.com/iqhive/iqkvs/middleware/validate"
	"github.com/iqhive/iqkvs/namespace"
)

// countingRecorder receives events and does nothing with them, which is what
// this gate needs: the question is whether the wrapper forwards, not what a
// recorder does with what it is told.
type countingRecorder struct{}

// Observed discards the event.
func (countingRecorder) Observed(context.Context, observe.Event) {}

// opener returns a fresh inner store for a row to wrap. A row calls it once for
// a wrapper and once per store for a composite.
type opener = func() iqkvs.Store

// row is one way of building one wrapper constructor.
type row struct {
	// constructor is the runtime's name for the function the row calls, which
	// is the spelling the source scan reports, so the two are compared without
	// either being typed by hand.
	constructor string
	// variant tells apart two rows of one constructor whose descriptors
	// differ, and is empty for a constructor with one row.
	variant string
	// needs is a capability without which the constructor refuses to build, by
	// design and as its documentation says. Over an inner store that lacks it
	// the row asserts the refusal instead of running the suite.
	needs iqkvs.Capability
	// declares is what the row tells the suite the wrapper does by design and
	// the suite would otherwise read as a defect. It is never an option that
	// suppresses a failure: each one it holds makes the suite check a behaviour
	// the wrapper documents, and fails a store that does not have it.
	declares []kvtest.Option
	build    func(open opener) (iqkvs.Store, error)
}

// calling builds a row whose build function is handed the very constructor
// the row is named after, so that a row cannot name one function and exercise
// another: the name comes from the value, and the value is what gets called.
func calling[F any](constructor F, variant string, build func(F, opener) (iqkvs.Store, error)) row {
	return row{
		constructor: functionName(constructor),
		variant:     variant,
		build:       func(open opener) (iqkvs.Store, error) { return build(constructor, open) },
	}
}

// needing records the capability a row's constructor refuses to build without.
func (r row) needing(c iqkvs.Capability) row {
	r.needs = c
	return r
}

// declaring records what a row's wrapper does by design that the suite has an
// option to check for.
func (r row) declaring(opts ...kvtest.Option) row {
	r.declares = append(r.declares, opts...)
	return r
}

// label is the row's name in test output: the package's name rather than its
// whole import path, because a slash would split the subtest's name.
func (r row) label() string {
	name := r.constructor[strings.LastIndex(r.constructor, "/")+1:]
	if r.variant != "" {
		name += "(" + r.variant + ")"
	}
	return name
}

// functionName returns the runtime's name for a function, without the
// placeholder it gives an instantiation of a generic one.
func functionName(fn any) string {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func {
		panic("wrappers: a row's constructor must be a function")
	}
	name := runtime.FuncForPC(v.Pointer()).Name()
	name, _, _ = strings.Cut(name, "[")
	return name
}

// defaultExpiry is the expiry the DefaultTTL row gives every plain write.
//
// The wrapper exists to give a plain Set an expiry, and the suite asserts in
// two places that a plain Set leaves a key permanent. ExpirationReporting asks
// for the expiry state of a plainly written key, and the row declares the
// default with kvtest.WithDefaultExpiry so that the case checks the key is
// scheduled to expire after about this long rather than excusing it.
// PersistentWriteClearsAnExpiry writes with an expiry, overwrites with Set,
// advances the clock past the first expiry and requires the key to be there;
// a day is longer than any clock advance a case of the suite makes, the
// longest being about an hour, so that assertion holds for the reason it holds
// over a store without the wrapper, and every assertion about an expiry the
// case chose itself is untouched, because SetTTL passes its own expiry
// through. Nothing here reaches the consistency check, which sees the same
// descriptor and method set whatever the expiry is.
const defaultExpiry = 24 * time.Hour

// rows returns the table: every wrapper constructor in the repository, each
// built the way a caller would build it.
//
// A constructor gets more than one row when what it is built with changes the
// capabilities it offers. MapKeys drops enumeration for a mapper that cannot
// recover a caller's key and keeps it for one that can, so it is built with one
// of each. Typed's codec decides four of them, counters, value comparison,
// borrowed reads and images, and the transforming path is the only one where
// the typed store has to withdraw the methods behind them, so it is built both
// ways. namespace.Prefix's AllowFlush decides whether a namespace may clear by
// clearing the store underneath, which is a capability rather than a note. What
// is left is options that change limits, notes and key rules, which a method
// set can neither confirm nor deny, so one row each is what these checks can
// tell apart.
func rows() []row {
	return []row{
		calling(iqkvs.MapKeys, "reversible",
			func(mapKeys func(iqkvs.Store, iqkvs.KeyMapper) *iqkvs.MappedStore, open opener) (iqkvs.Store, error) {
				return mapKeys(open(), hexKeys{}), nil
			}),
		calling(iqkvs.MapKeys, "irreversible",
			func(mapKeys func(iqkvs.Store, iqkvs.KeyMapper) *iqkvs.MappedStore, open opener) (iqkvs.Store, error) {
				return mapKeys(open(), hashedKeys{}), nil
			}),
		calling(iqkvs.DefaultTTL, "",
			func(defaultTTL func(iqkvs.Store, time.Duration) (*iqkvs.TTLStore, error), open opener) (iqkvs.Store, error) {
				// Returned through a variable so that a refusal is a nil
				// interface rather than an interface holding a nil pointer.
				st, err := defaultTTL(open(), defaultExpiry)
				if err != nil {
					return nil, err
				}
				return st, nil
			}).needing(iqkvs.CapTTL).declaring(kvtest.WithDefaultExpiry(defaultExpiry)),
		calling(iqkvs.Typed[[]byte], "transforming",
			func(typed func(iqkvs.Store, iqkvs.Codec[[]byte]) *iqkvs.TypedStore[[]byte], open opener) (iqkvs.Store, error) {
				// A codec that changes the bytes and can be undone, which is
				// what an envelope is. This is the path where the typed store
				// drops counters, value comparison, borrowed reads and images,
				// and where its feature set has to withdraw the methods behind
				// them; the identity row below cannot reach any of that.
				return typed(open(), codec.Envelope(codec.Bytes(), 1, nil)), nil
			}),
		calling(iqkvs.Typed[[]byte], "",
			func(typed func(iqkvs.Store, iqkvs.Codec[[]byte]) *iqkvs.TypedStore[[]byte], open opener) (iqkvs.Store, error) {
				// Through the byte codec, because a typed store is an
				// iqkvs.Store only when its values are bytes, and the check
				// and the suite both take a store. This is the identity path,
				// where the wrapper drops nothing of its own accord.
				return typed(open(), codec.Bytes()), nil
			}),
		calling(iqkvs.WithTimeout, "",
			func(withTimeout func(iqkvs.Store, time.Duration) *iqkvs.TimeoutStore, open opener) (iqkvs.Store, error) {
				return withTimeout(open(), time.Minute), nil
			}),
		calling(namespace.Prefix, "",
			func(prefix func(iqkvs.Store, string, ...namespace.Options) *namespace.Store, open opener) (iqkvs.Store, error) {
				return prefix(open(), "gate"), nil
			}),
		calling(namespace.Prefix, "flushing",
			func(prefix func(iqkvs.Store, string, ...namespace.Options) *namespace.Store, open opener) (iqkvs.Store, error) {
				// The option a namespace is given when it is the only thing in
				// the store underneath, which lets Clear clear that store
				// rather than enumerate and delete. It decides CapClear, so it
				// is a second descriptor rather than a second note.
				return prefix(open(), "gate", namespace.Options{AllowFlush: true}), nil
			}),
		calling(emulate.Wrap, "",
			func(wrap func(iqkvs.Store, ...emulate.Options) *emulate.Store, open opener) (iqkvs.Store, error) {
				return wrap(open()), nil
			}),
		calling(validate.Wrap, "",
			func(wrap func(iqkvs.Store, ...validate.Option) *validate.Store, open opener) (iqkvs.Store, error) {
				return wrap(open()), nil
			}),
		calling(breaker.Wrap, "",
			func(wrap func(iqkvs.Store, ...breaker.Option) *breaker.Store, open opener) (iqkvs.Store, error) {
				// Nothing fails underneath it, which is the point: the question
				// this gate asks is whether the wrapper keeps the contract
				// while it is closed. What it does when it opens is the
				// module's own table over the fault shapes.
				return wrap(open()), nil
			}),
		calling(failover.Wrap, "",
			func(wrap func(iqkvs.Store, iqkvs.Store, ...failover.Option) *failover.Store,
				open opener,
			) (iqkvs.Store, error) {
				// Two stores from the same opener, which is the shape this gate
				// can build: what the wrapper publishes is the intersection of
				// the two less what cannot survive a switch, and that is a
				// descriptor the suite can be run against.
				//
				// The secondary goes through an injector with no faults
				// configured, because some of this gate's openers hand out one
				// store however often they are called, and a failover refuses a
				// primary and a secondary that are the same object. The
				// injector forwards the descriptor it wraps, so the pair is the
				// same pair with one of them reached through a wrapper.
				return wrap(open(), kvtest.NewFaulty(open(), kvtest.FaultConfig{Seed: 2})), nil
			}),
		calling(sharded.New, "",
			func(build func([]iqkvs.Store, ...sharded.Option) *sharded.Store, open opener) (iqkvs.Store, error) {
				// Three stores from the same opener. Some of this gate's
				// openers hand out one store however often they are called,
				// and a router refuses the same store twice because a ring
				// that placed a key on one member would then place it on two,
				// so two of the three go through an injector with no faults
				// configured. The injector forwards the descriptor it wraps,
				// so the set is the same set with two of them reached through
				// a wrapper.
				return build([]iqkvs.Store{
					open(),
					kvtest.NewFaulty(open(), kvtest.FaultConfig{Seed: 3}),
					kvtest.NewFaulty(open(), kvtest.FaultConfig{Seed: 4}),
				}), nil
			}),
		calling(mirror.New, "",
			func(build func(iqkvs.Store, iqkvs.Store, ...mirror.Option) *mirror.Store,
				open opener,
			) (iqkvs.Store, error) {
				// The secondary goes through an injector for the reason the
				// failover row's does: a mirror refuses a primary and a
				// secondary that are the same object, because every write
				// would then be applied to it twice.
				return build(open(), kvtest.NewFaulty(open(), kvtest.FaultConfig{Seed: 2})), nil
			}),
		calling(tiered.Wrap, "",
			func(wrap func(iqkvs.Store, iqkvs.Store, ...tiered.Option) *tiered.Store,
				open opener,
			) (iqkvs.Store, error) {
				// L1 goes through an injector with no faults configured, for
				// the reason the failover and mirror rows give: some of this
				// gate's openers hand out one store however often they are
				// called, and a tier refuses a cache in front of itself.
				return wrap(kvtest.NewFaulty(open(), kvtest.FaultConfig{Seed: 5}), open()), nil
			}),
		calling(observe.Wrap, "",
			func(wrap func(iqkvs.Store, observe.Recorder, string, observe.Options) *observe.Store,
				open opener,
			) (iqkvs.Store, error) {
				// The wrapper the three instrumentation modules share, held to
				// the gate directly as well as through each of them. It is the
				// one place a forwarded method could be missing, so it is the
				// one place worth checking over every inner store this table
				// has rather than only over the fake each module's own tests
				// use.
				return wrap(open(), countingRecorder{}, "observe", observe.Options{}), nil
			}),
		calling(kvslog.Wrap, "",
			func(wrap func(iqkvs.Store, *stdslog.Logger, ...kvslog.Option) iqkvs.Store,
				open opener,
			) (iqkvs.Store, error) {
				// A logger writing nowhere, because what this gate decides is
				// that instrumentation changes no behaviour, and a handler
				// that formatted every operation would make the suite slow for
				// nothing.
				return wrap(open(), stdslog.New(stdslog.DiscardHandler)), nil
			}),
		calling(kvprom.Wrap, "",
			func(wrap func(iqkvs.Store, prometheus.Registerer, ...kvprom.Option) (iqkvs.Store, error),
				open opener,
			) (iqkvs.Store, error) {
				// A registry of its own per row, because two rows registering
				// the same collectors on one registry is a duplicate
				// registration and says nothing about either wrapper.
				return wrap(open(), prometheus.NewRegistry())
			}),
		calling(kvotel.Wrap, "",
			func(wrap func(iqkvs.Store, ...kvotel.Option) (iqkvs.Store, error),
				open opener,
			) (iqkvs.Store, error) {
				return wrap(open(),
					kvotel.WithTracerProvider(tracenoop.NewTracerProvider()),
					kvotel.WithMeterProvider(metricnoop.NewMeterProvider()),
				)
			}),
		calling(loader.Wrap, "",
			func(wrap func(iqkvs.Store, loader.Load, ...loader.Option) *loader.Store, open opener) (iqkvs.Store, error) {
				// A load function that reports a miss, because the question
				// this gate asks is whether the wrapper keeps the contract
				// when it fills nothing. A function that invented values would
				// turn every miss in the suite into a hit and certify a store
				// nobody built.
				return wrap(open(), func(context.Context, string) ([]byte, bool, error) {
					return nil, false, nil
				}), nil
			}),
		calling(retry.Wrap, "",
			func(wrap func(iqkvs.Store, ...retry.Option) *retry.Store, open opener) (iqkvs.Store, error) {
				// No failures are injected underneath it, which is the point:
				// the question this gate asks is whether the wrapper keeps the
				// contract when it retries nothing. What it does when it does
				// retry is the module's own table over the fault shapes.
				return wrap(open()), nil
			}),
		calling(kvtest.NewFaulty, "",
			func(newFaulty func(iqkvs.Store, kvtest.FaultConfig) *kvtest.Faulty, open opener) (iqkvs.Store, error) {
				// No faults are configured. The question is whether the
				// wrapper keeps the contract when it injects nothing, not
				// whether the suite survives the failures it could inject.
				return newFaulty(open(), kvtest.FaultConfig{Seed: 1}), nil
			}),
		calling(kvtest.TypedTransforming, "",
			func(typed func(iqkvs.Store) iqkvs.Store, open opener) (iqkvs.Store, error) {
				// The toolkit's other typed nesting, over a codec that changes
				// every byte. It is here for the reason every constructor is:
				// the scan found it and the table has to build it. What it adds
				// beyond the root's own transforming row is that the drop set
				// is applied through the toolkit's wrapper rather than through
				// iqkvs.Typed directly.
				return typed(open()), nil
			}),
		calling(kvtest.TypedBytes, "",
			func(typedBytes func(iqkvs.Store) iqkvs.Store, open opener) (iqkvs.Store, error) {
				return typedBytes(open()), nil
			}),
	}
}

// innerStore is one kind of store a row is built over.
type innerStore struct {
	name string
	open func(tb testing.TB, clock *kvtest.Clock) iqkvs.Store
}

// withheld is what the second fake refuses. It takes away the capabilities a
// wrapper is most tempted to forward without checking, the two the emulating
// wrapper composes, and expiry, which DefaultTTL refuses to be built without,
// so that every row is also built over a store whose descriptor is much
// smaller than the full fake's, a wrapper that forwards by assertion rather
// than through the inner store's feature set is caught forwarding to a method
// that refuses, and a constructor that refuses is seen to refuse.
func withheld() iqkvs.Capability {
	return iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch | iqkvs.CapValueCAS |
		iqkvs.CapCounter | iqkvs.CapWatch | iqkvs.CapTxn | iqkvs.CapView | iqkvs.CapImage |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen
}

// innerStores returns the stores every row is built over.
//
// The number a consistency check reports is a function of the inner store as
// much as of the wrapper, so one inner store would decide one case of each
// wrapper. These differ where it matters: the full fake carries transactions
// and an ordered scan and nothing real does, the withholding fake carries
// little, the two in-memory engines differ in whether an enumeration is a
// snapshot, and the file store has no watch, no image and no atomic batch.
//
// The in-memory store with expiry disabled is not here, although its
// descriptor differs from the others' more than any: it withdraws expiry from
// its descriptor and keeps SetTTL, with no feature set to withdraw the method,
// so it fails the consistency check with no wrapper around it, and every row
// built over it would be refused for the store's defect rather than its own.
// [TestEveryInnerStoreIsHonest] is what would say so if it were added.
func innerStores() []innerStore {
	return []innerStore{
		{name: "Fake", open: func(_ testing.TB, clock *kvtest.Clock) iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
		}},
		{name: "FakeWithholding", open: func(_ testing.TB, clock *kvtest.Clock) iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: clock, Withhold: withheld()})
		}},
		{name: "Memory", open: func(_ testing.TB, clock *kvtest.Clock) iqkvs.Store {
			// An exact clock, so that an expiry set at a case's instant is
			// honoured at that instant rather than at the next tick.
			return memory.NewReadMostly(memory.Config{
				Clock:      clock,
				Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})
		}},
		{name: "MemoryBalanced", open: func(_ testing.TB, clock *kvtest.Clock) iqkvs.Store {
			return memory.NewBalanced(memory.Config{
				Clock:      clock,
				Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})
		}},
		{name: "File", open: func(tb testing.TB, clock *kvtest.Clock) iqkvs.Store {
			st, err := file.Open(tb.Context(), file.Config{Dir: tb.TempDir(), Sync: new(false), Clock: clock})
			if err != nil {
				tb.Fatalf("opening the file store: %v", err)
			}
			return st
		}},
	}
}

// openClosed opens an inner store and closes it when the test ends, because a
// wrapper need not forward Close and the stores here own goroutines and locks.
// Closing twice is safe: every store here is idempotent about it.
func openClosed(tb testing.TB, in innerStore, clock *kvtest.Clock) iqkvs.Store {
	tb.Helper()
	st := in.open(tb, clock)
	tb.Cleanup(func() { _ = iqkvs.Close(st) })
	return st
}

// A cell of the table decides something about a wrapper only if the store
// underneath keeps the contract on its own, since a wrapper that forwards an
// inner store's inconsistency faithfully is refused for the inner store's
// defect. So every inner store is held to the same check and the same suite
// bare, and a red cell over a green inner store is about the wrapper.
func TestEveryInnerStoreIsHonest(t *testing.T) {
	for _, in := range innerStores() {
		t.Run(in.name, func(t *testing.T) {
			t.Parallel()
			clock := kvtest.NewClock()
			if err := iqkvs.CheckDescriptorConsistency(openClosed(t, in, clock)); err != nil {
				t.Errorf("the inner store %s, with no wrapper around it: %v", in.name, err)
			}
			kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
				return openClosed(tb, in, clock)
			}, kvtest.WithClock(clock))
		})
	}
}

// The enumerating half and the running half have to describe one repository.
// A wrapper constructor the scan finds and no row builds is a wrapper whose
// descriptor nobody holds to its methods, which is the defect this gate exists
// for; a row naming a constructor the scan does not find is either stale or a
// sign the scan has lost a shape, and in both cases the table has stopped
// being evidence about the repository.
func TestEveryWrapperConstructorHasARow(t *testing.T) {
	found, err := kvtest.WrapperConstructors(".")
	if err != nil {
		t.Fatal(err)
	}

	named := map[string]bool{}
	for _, r := range rows() {
		named[r.constructor] = true
	}
	scanned := map[string]bool{}
	for _, c := range found {
		scanned[c.Name] = true
		if !named[c.Name] {
			t.Errorf("%s is a wrapper constructor, because %s, and no row of the table in "+
				"dev/wrappers builds it; add a row so that its descriptor is held to its methods "+
				"over more than one inner store", c, c.Why)
		}
	}
	for name := range named {
		if !scanned[name] {
			t.Errorf("a row builds %s, which the source scan does not report as a wrapper "+
				"constructor; the row is stale or the scan has lost a shape it should see", name)
		}
	}
}

// Every wrapper constructor, over every inner store, must advertise exactly
// the capabilities it has methods for and must then pass the whole suite. It
// runs without AllowDeclaredUnsupported, which suppresses precisely the error
// this is looking for.
//
// MapKeys, DefaultTTL and Typed were what this found when it was written. Each
// forwarded its inner store's descriptor and implemented a method for only
// part of it, so over the full fake MapKeys with a reversible mapper
// advertised thirteen capabilities with no method behind them, DefaultTTL
// sixteen and Typed fourteen, and a caller who checked the descriptor and then
// asserted the interface found nothing there. Over the withholding fake the
// defect ran the other way as well: Typed kept SetTTL and Exists methods for
// capabilities its descriptor had rightly withdrawn, and kvtest's TypedBytes,
// which corrects Typed's descriptor only by dropping bits, inherited both.
func TestEveryWrapperKeepsItsDescriptorHonest(t *testing.T) {
	var (
		mu     sync.Mutex
		failed []string
	)
	t.Run("Rows", func(t *testing.T) {
		for _, r := range rows() {
			t.Run(r.label(), func(t *testing.T) {
				t.Parallel()
				// Registered first so that it runs last, after every cell of
				// the row has finished and its failure is final.
				t.Cleanup(func() {
					if t.Failed() {
						mu.Lock()
						failed = append(failed, r.label())
						mu.Unlock()
					}
				})

				runs := 0
				for _, in := range innerStores() {
					if r.needs == 0 || iqkvs.Caps(openClosed(t, in, kvtest.NewClock())).Has(r.needs) {
						runs++
					}
				}
				if runs < 2 {
					t.Errorf("the row runs the suite over %d of the inner stores, fewer than two, and a "+
						"wrapper checked over one inner store has had one case of itself decided", runs)
				}

				for _, in := range innerStores() {
					t.Run(in.name, func(t *testing.T) {
						t.Parallel()
						cell(t, r, in)
					})
				}
			})
		}
	})

	if len(failed) > 0 {
		slices.Sort(failed)
		t.Errorf("the wrappers the gate refused: %s", strings.Join(failed, ", "))
	}
}

// cell builds one row over one inner store and holds it to the check and the
// suite.
func cell(t *testing.T, r row, in innerStore) {
	clock := kvtest.NewClock()
	inner := openClosed(t, in, clock)
	refused := r.needs != 0 && !iqkvs.Caps(inner).Has(r.needs)

	st, err := r.build(func() iqkvs.Store { return inner })
	switch {
	case refused && err == nil:
		t.Fatalf("%s built over a store without %v, which the row says it refuses; "+
			"the row or the constructor is wrong", r.label(), r.needs)
	case refused && !errors.Is(err, iqkvs.ErrUnsupported):
		t.Fatalf("%s refused a store without %v with %v, which is not an unsupported error", r.label(), r.needs, err)
	case refused:
		t.Logf("%s refuses a store without %v, as its documentation says: %v", r.label(), r.needs, err)
		return
	case err != nil:
		t.Fatalf("building %s: %v", r.label(), err)
	}

	if err := iqkvs.CheckDescriptorConsistency(st); err != nil {
		t.Errorf("%s over %s: %v", r.label(), in.name, err)
	}
	_ = iqkvs.Close(st)

	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		st, err := r.build(func() iqkvs.Store { return openClosed(tb, in, clock) })
		if err != nil {
			tb.Fatalf("building %s: %v", r.label(), err)
		}
		return st
	}, append([]kvtest.Option{kvtest.WithClock(clock)}, r.declares...)...)
}

// hexKeys is a reversible mapping, of the kind a backend that accepts only a
// restricted alphabet needs: every key is recovered exactly.
type hexKeys struct{}

func (hexKeys) To(key string) (string, error) { return hex.EncodeToString([]byte(key)), nil }

func (hexKeys) From(stored string) (string, bool) {
	key, err := hex.DecodeString(stored)
	if err != nil {
		return "", false
	}
	return string(key), true
}

func (hexKeys) Name() string { return "hex" }

// hashedKeys is an irreversible mapping, of the kind a backend with a short key
// limit needs, which costs the store its enumeration.
type hashedKeys struct{}

func (hashedKeys) To(key string) (string, error) {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:]), nil
}

func (hashedKeys) From(string) (string, bool) { return "", false }

func (hashedKeys) Name() string { return "sha256" }
