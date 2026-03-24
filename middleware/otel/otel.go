package otel

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/observe"
)

// ScopeName is the instrumentation scope every span and metric here is
// attributed to.
const ScopeName = "github.com/iqhive/iqkvs/middleware/otel"

// The attribute keys, which are this package's whole vocabulary.
const (
	AttrDriver    = attribute.Key("iqkvs.driver")
	AttrOperation = attribute.Key("iqkvs.operation")
	AttrResult    = attribute.Key("iqkvs.result")
	AttrKeys      = attribute.Key("iqkvs.keys")
	AttrBytesIn   = attribute.Key("iqkvs.bytes_in")
	AttrBytesOut  = attribute.Key("iqkvs.bytes_out")
	AttrKey       = attribute.Key("iqkvs.key")
)

// The metric names, which are the telemetry contract's list.
const (
	MetricOperations = "iqkvs.operations"
	MetricDuration   = "iqkvs.operation.duration"
	MetricBytesIn    = "iqkvs.request.bytes"
	MetricBytesOut   = "iqkvs.response.bytes"
	MetricBatchSize  = "iqkvs.batch.size"
	MetricPartial    = "iqkvs.partial_failures"
)

// Options configure the instrumentation.
type Options struct {
	// TracerProvider supplies the tracer. Nil reads the global one at the
	// moment [Wrap] is called, which is a no-op in a program that configured
	// none.
	TracerProvider trace.TracerProvider
	// MeterProvider supplies the meter, on the same terms.
	MeterProvider metric.MeterProvider

	// Spans says which operations get spans. The zero value is the telemetry contract's
	// default: remote operations only.
	Spans observe.SpanMode

	// SanitizeKey turns a key into a recordable attribute. Nil records no key.
	SanitizeKey func(string) string
}

// Option configures the instrumentation.
type Option func(*Options)

// WithTracerProvider supplies the tracer.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *Options) { o.TracerProvider = tp }
}

// WithMeterProvider supplies the meter.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *Options) { o.MeterProvider = mp }
}

// WithSpans says which operations get spans.
//
// The default is [observe.SpanRemote], which reads the store's own descriptor.
// [observe.SpanAlways] is for a caller who is tracing an in-process store
// deliberately and knows what a span per map lookup costs.
func WithSpans(mode observe.SpanMode) Option {
	return func(o *Options) { o.Spans = mode }
}

// The span modes, re-exported so that a caller of this package does not import
// an internal one to name them.
const (
	SpanRemote = observe.SpanRemote
	SpanAlways = observe.SpanAlways
	SpanNever  = observe.SpanNever
)

// WithKeySanitizer records a key as an attribute, put through fn first.
//
// the telemetry contract requires key recording to be explicit, and this is that
// explicitness. The result is a span attribute and a metric dimension, so a
// sanitizer that returns the key unchanged makes one time series per key. A
// sanitizer returning the empty string records no key.
func WithKeySanitizer(fn func(string) string) Option {
	return func(o *Options) { o.SanitizeKey = fn }
}

// operationCount is one past the last operation the root package declares, so
// that a table over operations is an array and an index rather than a map and a
// hash.
const operationCount = int(iqkvs.OpLoadImage) + 1

// resultClasses are the values [observe.ResultClass] returns, in the order this
// package indexes them by.
var resultClasses = [...]string{"ok", "miss", "rejected", "error"} //nolint:gochecknoglobals // a fixed table, never written

// classIndex is the position of a result class in that table.
func classIndex(class string) int {
	for i, c := range resultClasses {
		if c == class {
			return i
		}
	}
	return len(resultClasses) - 1
}

// options are the pre-built instrument options for one label set.
//
// Pre-built because an attribute set is sorted and deduplicated when it is
// made, and a variadic call site allocates its slice when the argument escapes
// into an interface method, which every instrument's Add and Record is. Built
// once per operation and result class at wrap time, the request path is an
// index and a call.
//
// The driver is part of the set and is fixed for a store, so this table belongs
// to the recorder rather than to the package.
type options struct {
	add    []metric.AddOption
	record []metric.RecordOption
}

// recorder is the tracer and the meter behind one store.
type recorder struct {
	tracer trace.Tracer
	keyed  bool

	operations metric.Int64Counter
	duration   metric.Float64Histogram
	bytesIn    metric.Int64Counter
	bytesOut   metric.Int64Counter
	batchSize  metric.Int64Histogram
	partial    metric.Int64Counter

	// sets is indexed by operation and result class. It is nil where a key
	// sanitizer is configured, because the key is part of the label set and is
	// not knowable in advance.
	sets [][len(resultClasses)]options
}

// prepare builds the label sets for every operation and result class.
func (r *recorder) prepare(driver string) {
	if r.keyed {
		return
	}
	r.sets = make([][len(resultClasses)]options, operationCount)
	for op := range operationCount {
		for class := range resultClasses {
			set := attribute.NewSet(
				AttrDriver.String(driver),
				AttrOperation.String(observe.OperationName(iqkvs.Operation(op))),
				AttrResult.String(resultClasses[class]),
			)
			r.sets[op][class] = options{
				add:    []metric.AddOption{metric.WithAttributeSet(set)},
				record: []metric.RecordOption{metric.WithAttributeSet(set)},
			}
		}
	}
}

// optionsFor returns the instrument options for one event.
func (r *recorder) optionsFor(ev observe.Event) options {
	class := classIndex(observe.ResultClass(ev))
	if r.sets != nil && int(ev.Operation) < len(r.sets) {
		return r.sets[ev.Operation][class]
	}
	attrs := []attribute.KeyValue{
		AttrDriver.String(ev.Driver),
		AttrOperation.String(observe.OperationName(ev.Operation)),
		AttrResult.String(resultClasses[class]),
	}
	if r.keyed && ev.Key != "" {
		attrs = append(attrs, AttrKey.String(ev.Key))
	}
	set := attribute.NewSet(attrs...)
	return options{
		add:    []metric.AddOption{metric.WithAttributeSet(set)},
		record: []metric.RecordOption{metric.WithAttributeSet(set)},
	}
}

// Observed records one completed operation.
//
// A call made with a nil context is recorded under the background context,
// which is what log/slog's Logger does with one, rather than handing nil to an
// instrument from a provider this package did not write.
func (r *recorder) Observed(ctx context.Context, ev observe.Event) {
	if ctx == nil {
		ctx = context.Background()
	}
	o := r.optionsFor(ev)

	r.operations.Add(ctx, 1, o.add...)
	r.duration.Record(ctx, ev.Elapsed.Seconds(), o.record...)
	if ev.BytesIn > 0 {
		r.bytesIn.Add(ctx, int64(ev.BytesIn), o.add...)
	}
	if ev.BytesOut > 0 {
		r.bytesOut.Add(ctx, int64(ev.BytesOut), o.add...)
	}
	if ev.Keys > 1 {
		r.batchSize.Record(ctx, int64(ev.Keys), o.record...)
	}
	if ev.PartialFailures > 0 {
		r.partial.Add(ctx, int64(ev.PartialFailures), o.add...)
	}
}

// Begin starts a span and returns the function that ends it.
//
// The span carries the operation and nothing about the request but its shape.
// A failure sets the status to [codes.Error] with the classification as its
// description, and not the error's own words: an error's text is unbounded and
// is one of the telemetry contract's forbidden labels.
//
// Begin is never handed a nil context: each method of the instrumented store
// that starts a span refuses a call made with one as an invalid argument
// before it starts the span. Starting one under the API's no-op tracer or the
// global tracer with no provider installed panicked, because both put the
// span into the context they are given and none can be derived from nil, and
// the SDK's tracer started it under context.Background() and handed the store
// that instead.
func (r *recorder) Begin(ctx context.Context, name string, op iqkvs.Operation) (context.Context, func(error)) {
	ctx, span := r.tracer.Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(AttrOperation.String(observe.OperationName(op))),
	)
	return ctx, func(err error) {
		if err != nil {
			span.SetStatus(codes.Error, observe.ResultClass(observe.Event{
				Failed: true,
				Kind:   kindOf(err),
			}))
		}
		span.End()
	}
}

// kindOf classifies a failure for the span status.
//
// It goes through the same reader the metrics do rather than through the
// error's text, which is the whole of why a span description here is a word
// from a small set rather than whatever the backend said.
func kindOf(err error) iqkvs.ErrorKind { return observe.KindOf(err) }

// Wrap returns a store whose operations are traced and measured.
//
// The result is an [iqkvs.Store] rather than a type of this package's own,
// because there is nothing about an instrumented store a caller reaches past
// the interface for. [iqkvs.Close] releases it, and [iqkvs.Inspect] and
// [iqkvs.FeaturesOf] see through it the way they see through every wrapper.
func Wrap(store iqkvs.Store, opts ...Option) (iqkvs.Store, error) {
	var o Options
	for _, fn := range opts {
		fn(&o)
	}
	if o.TracerProvider == nil {
		// Read here rather than at package initialisation, so that importing
		// this package changes nothing and a program that configures a
		// provider after importing it still gets that provider.
		o.TracerProvider = otel.GetTracerProvider()
	}
	if o.MeterProvider == nil {
		o.MeterProvider = otel.GetMeterProvider()
	}

	meter := o.MeterProvider.Meter(ScopeName)
	r := &recorder{
		tracer: o.TracerProvider.Tracer(ScopeName),
		keyed:  o.SanitizeKey != nil,
	}

	var err error
	if r.operations, err = meter.Int64Counter(MetricOperations,
		metric.WithDescription("Operations completed, by driver, operation and result class.")); err != nil {
		return nil, err
	}
	if r.duration, err = meter.Float64Histogram(MetricDuration,
		metric.WithUnit("s"),
		metric.WithDescription("How long an operation took.")); err != nil {
		return nil, err
	}
	if r.bytesIn, err = meter.Int64Counter(MetricBytesIn,
		metric.WithUnit("By"),
		metric.WithDescription("Value bytes written. Keys and protocol framing are not counted.")); err != nil {
		return nil, err
	}
	if r.bytesOut, err = meter.Int64Counter(MetricBytesOut,
		metric.WithUnit("By"),
		metric.WithDescription("Value bytes read. Keys and protocol framing are not counted.")); err != nil {
		return nil, err
	}
	if r.batchSize, err = meter.Int64Histogram(MetricBatchSize,
		metric.WithDescription("Keys per batch.")); err != nil {
		return nil, err
	}
	if r.partial, err = meter.Int64Counter(MetricPartial,
		metric.WithDescription("Keys of a batch that failed while others succeeded.")); err != nil {
		return nil, err
	}

	r.prepare(iqkvs.Inspect(store).Driver)
	return observe.Wrap(store, r, "otel", observe.Options{
		Spans:       o.Spans,
		SanitizeKey: o.SanitizeKey,
	}), nil
}
