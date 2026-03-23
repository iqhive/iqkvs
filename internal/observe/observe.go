// Package observe is the one instrumented wrapper the three telemetry modules
// share.
//
// the telemetry contract gives the library one observability contract and section 13 gives
// it three modules to publish that contract through: middleware/otel,
// middleware/prometheus and middleware/slog. Each of them needs the same
// wrapper, and a wrapper here is not a struct with an embedded store; it
// re-implements every optional interface by hand, resolved through a
// [iqkvs.FeatureSet] cached at wrap time, because a wrapper that embeds
// silently advertises capabilities it does not forward. That is checkpoint
// 4.1a's defect, and nothing could see it in namespace until a driver arrived
// that had transactions.
//
// Written three times it would be three chances to make that mistake, and three
// places for the span names and the result classification to drift apart. So it
// is written once, here, where all three modules reach it and none of them
// exports it. What each module publishes is a [Recorder], which is the only
// thing about the three that actually differs.
//
// This package is standard-library only and the root module keeps its rule:
// nothing here imports otel, prometheus or any other client, and the three
// modules that do are modules.
//
// # The credential rule, made structural
//
// A telemetry wrapper is one of the two places the telemetry contract names as creating
// a threat rather than defending against one: keys, values, user identifiers
// and raw backend errors are forbidden as default labels. So [Event] carries no
// value and no error string, and its Key is empty unless the caller supplied a
// sanitizer. A recorder that wants to label by key has one field to read and
// nothing else, and that field is empty by default.
package observe

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// Event is one completed operation, as the wrapper saw it.
//
// Every field is a number, a small enumeration or an error the recorder is
// expected to classify rather than print. There is no value in it, and there is
// no key in it unless a sanitizer produced one, which is what keeps section
// 1's forbidden labels out of a recorder's reach rather than out of its
// documentation.
//
// It contains no pointer that the wrapper allocated, so handing it to a
// recorder through an interface costs nothing: the struct is copied onto the
// call's frame and the compiler needs no heap for it.
type Event struct {
	// Driver names the store this operation went to, which is the label every
	// metric carries. It is the rebuilt descriptor's, settled once at wrap
	// time: a string header copied per event costs nothing, and computing it
	// per event would cost a descriptor.
	Driver string
	// Operation is what was asked for.
	Operation iqkvs.Operation
	// Elapsed is how long it took, measured around the inner call alone.
	Elapsed time.Duration
	// Kind classifies the failure, and is [iqkvs.KindUnknown] for a success.
	// It is computed once here so that three recorders do not classify three
	// ways.
	Kind iqkvs.ErrorKind
	// Err is the failure itself, for a recorder that has somewhere safe to put
	// it. It is never a label and never a span name: a raw backend error is
	// one of the telemetry contract's forbidden labels, because its text is unbounded and
	// may carry an address or a credential.
	Err error
	// Failed reports that the operation returned an error, which is not the
	// same as Kind being non-zero: an unclassifiable failure is still a
	// failure.
	Failed bool

	// Keys is how many keys the operation named: one for a single-key call,
	// the batch size for a batch, and zero for one that names none.
	Keys int
	// PartialFailures is how many keys of a batch failed while others
	// succeeded, which the telemetry contract asks for as its own metric because it is the
	// number a caller cannot infer from a count of failed operations.
	PartialFailures int

	// BytesIn and BytesOut are the value bytes written and read. They exclude
	// keys, protocol framing and everything else a driver adds, because what
	// this wrapper can see is what passed through it.
	BytesIn  int
	BytesOut int

	// Found reports whether a read found the key, for the hit rate.
	Found bool
	// Read says this was a read, so that Found means something.
	Read bool

	// Key is the sanitized key, and is empty unless [Options.SanitizeKey] was
	// supplied. A recorder records this field or no key at all.
	Key string
}

// Recorder receives what the wrapper saw.
//
// One method, called once per completed operation, on the calling goroutine.
// A recorder that wants to do work off the request path buffers it itself; a
// recorder that blocks here has made every operation in the program wait for
// telemetry, which is the failure mode the telemetry contract's defaults exist to avoid.
type Recorder interface {
	Observed(ctx context.Context, ev Event)
}

// Tracer is the half of a recorder that produces spans.
//
// It is optional: a metrics-only recorder does not implement it and no span is
// started. Begin returns the context the inner call runs under and the function
// that ends the span, which is called exactly once with the call's error.
type Tracer interface {
	Begin(ctx context.Context, name string, op iqkvs.Operation) (context.Context, func(error))
}

// Gatherer is the half of a recorder that reports a store's own counters.
//
// the telemetry contract asks for logical entries and bytes, eviction and expiration counts,
// the expiration backlog and the retry count, and none of those is something a
// wrapper sees pass through it: they are read from the store when somebody
// asks. A recorder that scrapes implements this and is handed the ways in; one
// that does not, does not.
type Gatherer interface {
	Gather(Source)
}

// Source is what a [Gatherer] may read, and each field is nil where the store
// cannot answer it.
//
// Nil rather than a zero answer, because zero entries and an unknown number of
// entries are different facts and a metric that published the first for the
// second would be wrong in the direction an operator acts on.
type Source struct {
	// Driver names the store, for the label every gathered metric carries.
	Driver string
	// Stats reads the store's own counters. Nil where it keeps none.
	Stats func() iqkvs.Stats
	// Len counts the entries a caller can see, which is what
	// [iqkvs.Stats.Entries] minus this is the expiration backlog. It is nil
	// where the store cannot count, and calling it costs whatever the store
	// charges for a count, which on a remote backend is a round trip.
	Len func(context.Context) (int64, error)
	// Retries is how many attempts beyond the first something underneath has
	// made. Nil unless a retrying wrapper is in the stack below this one.
	Retries func() uint64
}

// RetryCounter is a store that counts the attempts it made beyond the first.
//
// It is here rather than in the root package because it is a seam between two
// middlewares and nothing in the root has an opinion about retries. A store
// that retries implements it, and a recorder finds it by unwrapping.
type RetryCounter interface {
	Retries() uint64
}

// sourceOf builds what a gatherer may read from the store underneath.
func sourceOf(inner iqkvs.Store, inf iqkvs.FeatureSet, driver string) Source {
	src := Source{Driver: driver}
	if st, ok := inf.Statser(); ok {
		src.Stats = st.Stats
	}
	if z, ok := inf.Sizer(); ok {
		src.Len = z.Len
	}
	// Found by unwrapping, because the retrying wrapper is somewhere below
	// this one rather than immediately below it: a stack with a namespace or a
	// codec in between is the ordinary case.
	for store := inner; store != nil; {
		if c, ok := store.(RetryCounter); ok {
			src.Retries = c.Retries
			break
		}
		u, ok := store.(iqkvs.Unwrapper)
		if !ok {
			break
		}
		store = u.Unwrap()
	}
	return src
}

// KeySanitizer turns a key into something safe to record, or into the empty
// string for a key that should not be recorded at all.
//
// the telemetry contract says key recording needs an explicit sanitizer, and this is that
// explicitness: with none supplied, [Event.Key] is empty on every event and no
// recorder can record what it never receives.
type KeySanitizer func(key string) string

// Options configure the wrapper.
type Options struct {
	// Spans says whether to start spans. The zero value follows the store:
	// spans over remote operations only, which is the telemetry contract's default.
	Spans SpanMode

	// SanitizeKey turns a key into a recordable label. Nil records no key.
	SanitizeKey KeySanitizer

	// Now supplies the time, for a test that needs the durations to be
	// decidable. Nil means the monotonic clock.
	Now func() time.Time
}

// SpanMode says which operations get spans.
type SpanMode uint8

// The span modes.
const (
	// SpanRemote starts spans only where the store is a remote one. It is the
	// zero value because it is the telemetry contract's default: a span per call against
	// an in-process map is an allocation and an export for something that took
	// a hundred nanoseconds.
	SpanRemote SpanMode = iota
	// SpanAlways starts spans whatever the store is.
	SpanAlways
	// SpanNever starts none.
	SpanNever
)

// Store is the instrumented wrapper.
type Store struct {
	inner    iqkvs.Store
	rec      Recorder
	tracer   Tracer
	opts     Options
	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet
	inf      iqkvs.FeatureSet

	// spans is decided once, at wrap time, so that the request path asks a
	// boolean rather than a descriptor.
	spans bool
	// sanitize is the caller's, held as a field so that the nil check is one
	// comparison rather than a map lookup.
	sanitize KeySanitizer
	// driver is the label every event carries, settled once.
	driver string
	now    func() time.Time
}

// Wrap returns a store that reports every operation to rec.
//
// The name is the wrapper's, for the rebuilt implementation string: each of the
// three modules passes its own, so a descriptor says which of them is in front
// of the store rather than saying "observe".
func Wrap(inner iqkvs.Store, rec Recorder, name string, opts Options) *Store {
	switch {
	case inner == nil:
		panic("iqkvs/" + name + ": Wrap requires a store")
	case rec == nil:
		panic("iqkvs/" + name + ": Wrap requires a recorder")
	}

	s := &Store{inner: inner, rec: rec, opts: opts, sanitize: opts.SanitizeKey, now: opts.Now}
	if s.now == nil {
		s.now = time.Now
	}
	s.inf = iqkvs.FeaturesOf(inner)
	s.tracer, _ = rec.(Tracer)

	// Instrumentation takes nothing away, so the rebuild changes no capability
	// and no guarantee. It runs anyway, because every wrapper in this
	// repository rebuilds its descriptor through the same function and one
	// that forwarded the inner descriptor untouched would be the one place
	// where an implementation string does not say what is in front of the
	// store.
	s.desc = iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{Wrapper: name})
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.inf, 0)

	s.driver = s.desc.Driver
	s.spans = s.tracer != nil && spanning(s.opts.Spans, s.desc)
	if g, ok := rec.(Gatherer); ok {
		g.Gather(sourceOf(inner, s.inf, s.desc.Driver))
	}
	return s
}

// spanning decides whether this store's operations get spans.
func spanning(mode SpanMode, d iqkvs.Descriptor) bool {
	switch mode {
	case SpanAlways:
		return true
	case SpanNever:
		return false
	default:
		// Remote only, which the descriptor already says: a store that is
		// distributed is one whose calls leave the process, and a span is
		// worth its cost exactly there.
		return d.Capabilities.Has(iqkvs.CapDistributed)
	}
}

// Descriptor describes the store underneath, with this wrapper named in it.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the store underneath.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// Close closes the store underneath.
func (s *Store) Close() error { return iqkvs.Close(s.inner) }

// begin starts a span, where this store has one to start.
//
// It returns the context the inner call runs under and the function that ends
// the span, which is nil when no span was started. A nil check at the call site
// is what keeps a store with spans off from allocating a closure it would
// immediately throw away, which is every call against an in-process store.
func (s *Store) begin(ctx context.Context, op iqkvs.Operation) (context.Context, func(error)) {
	if !s.spans {
		return ctx, nil
	}
	name, ok := SpanName(op)
	if !ok {
		return ctx, nil
	}
	return s.tracer.Begin(ctx, name, op)
}

// read records a completed read.
//
// Every recording helper takes scalars and builds its event on its own frame.
// An Event handed over by pointer would escape into the recorder's interface
// method and cost an allocation on every operation in the program, which is
// exactly the cost the telemetry contract's defaults exist to avoid and which this wrapper
// would then be charging whether the recorder did anything or not.
func (s *Store) read(ctx context.Context, op iqkvs.Operation, key string,
	start time.Time, err error, found bool, out int,
) {
	ev := Event{
		Driver:    s.driver,
		Operation: op,
		Elapsed:   s.now().Sub(start),
		Err:       err,
		Keys:      1,
		BytesOut:  out,
		Found:     found,
		Read:      true,
		Key:       s.keyLabel(key),
	}
	if err != nil {
		ev.Failed = true
		ev.Kind = errkind.Of(err)
		ev.BytesOut = 0
		ev.Found = false
	}
	s.rec.Observed(ctx, ev)
}

// wrote records a completed write.
func (s *Store) wrote(ctx context.Context, op iqkvs.Operation, key string,
	start time.Time, err error, in int,
) {
	ev := Event{
		Driver:    s.driver,
		Operation: op,
		Elapsed:   s.now().Sub(start),
		Err:       err,
		Keys:      1,
		BytesIn:   in,
		Key:       s.keyLabel(key),
	}
	if err != nil {
		ev.Failed = true
		ev.Kind = errkind.Of(err)
	}
	s.rec.Observed(ctx, ev)
}

// batch records a completed operation that names some number of keys and
// carries no key of its own: a batch, an enumeration, a ping, a transaction.
func (s *Store) batch(ctx context.Context, op iqkvs.Operation, start time.Time, err error,
	keys, in, out, partial int,
) {
	ev := Event{
		Driver:          s.driver,
		Operation:       op,
		Elapsed:         s.now().Sub(start),
		Err:             err,
		Keys:            keys,
		BytesIn:         in,
		BytesOut:        out,
		PartialFailures: partial,
	}
	if err != nil {
		ev.Failed = true
		ev.Kind = errkind.Of(err)
		if ev.PartialFailures == 0 {
			ev.PartialFailures = partialFailures(err)
		}
	}
	s.rec.Observed(ctx, ev)
}

// partialFailures is how many keys of a batch failed while others succeeded.
func partialFailures(err error) int {
	var batch *iqkvs.BatchError
	if !as(err, &batch) {
		return 0
	}
	return len(batch.Indexes)
}

// as is errors.As written out, for the reason internal/errkind writes it out:
// errors.As allocates, and this runs on every failure a caller sees.
func as(err error, out **iqkvs.BatchError) bool {
	for err != nil {
		//nolint:errorlint // deliberate: this walks the same chain errors.As does, without the allocation
		if e, ok := err.(*iqkvs.BatchError); ok {
			*out = e
			return true
		}
		switch x := err.(type) { //nolint:errorlint // as above
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		case interface{ Unwrap() []error }:
			for _, branch := range x.Unwrap() {
				if as(branch, out) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}

// keyLabel is the recordable form of a key, which is empty unless a sanitizer
// was supplied.
func (s *Store) keyLabel(key string) string {
	if s.sanitize == nil {
		return ""
	}
	return s.sanitize(key)
}

// unsupported reports an operation the store underneath does not offer.
func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindUnsupported,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrUnsupported,
	}
}

// nilContext refuses a call made with a nil context, as the invalid argument
// the memory engines and kvtest.Fake refuse one as.
//
// Every method that takes a context refuses a nil one itself, after refusing
// an operation the store does not offer and before it starts a span or asks
// the store. The one exception is Ping over a store that has none, which
// answers nil for any context, a nil one included, before it looks at it.
//
// Before this refusal, with spans on, the 32 methods that start a span handed
// the nil context to the tracer and then to the store, and what came back
// depended on both. The API's no-op tracer and the global tracer with no
// provider installed panicked there, because they put the span into the
// context they are given and none can be derived from nil, while the SDK's
// tracer started the span under context.Background() and handed the store
// that, so that the call went ahead. Bytes, Clear, Flush, Len, LenPrefix,
// LoadImage, Ping, SaveImage and Txn start no span and handed the nil context
// to the store, as every method did with spans off, and a store that panics
// on it, as kvtest.Faulty does when it adds latency, panicked.
func (s *Store) nilContext(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrInvalidArgument,
	}
}

// refuseRead, refuseWrite and refuseBatch refuse a call made with a nil
// context and record it as the failed read, write or batch it is, with what
// the call named, as they did when the store underneath refused it. Unlike an
// operation the store does not offer, which is refused and recorded nowhere,
// this is one it offers and the caller asked for, and a recorder counts it as
// rejected. The recorder is handed the caller's context, which is nil.
func (s *Store) refuseRead(ctx context.Context, op iqkvs.Operation, key string) error {
	err := s.nilContext(op)
	s.read(ctx, op, key, s.now(), err, false, 0)
	return err
}

func (s *Store) refuseWrite(ctx context.Context, op iqkvs.Operation, key string, in int) error {
	err := s.nilContext(op)
	s.wrote(ctx, op, key, s.now(), err, in)
	return err
}

func (s *Store) refuseBatch(ctx context.Context, op iqkvs.Operation, keys, in int) error {
	err := s.nilContext(op)
	s.batch(ctx, op, s.now(), err, keys, in, 0, 0)
	return err
}
