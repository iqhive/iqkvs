package otel_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	kvotel "github.com/iqhive/iqkvs/middleware/otel"
)

// The recording providers below are built on the API's own no-op
// implementations rather than on the SDK, because the SDK is a dependency this
// module does not have and a test dependency is a dependency: it would be in
// deps.allow, in the module graph and in govulncheck's report for anybody who
// vendored the tree. Embedding the no-op types is also what satisfies the API's
// marker interfaces, which exist so that a new method on an interface does not
// break every implementation outside the project.

// recordingTracer keeps the spans a test started.
type recordingTracer struct {
	tracenoop.Tracer
	mu    sync.Mutex
	spans []*recordedSpan
}

// recordingTracerProvider hands out that one tracer.
type recordingTracerProvider struct {
	tracenoop.TracerProvider
	t *recordingTracer
}

func (p recordingTracerProvider) Tracer(string, ...trace.TracerOption) trace.Tracer { return p.t }

// recordedSpan is one span with what was set on it.
type recordedSpan struct {
	tracenoop.Span
	name        string
	attrs       []attribute.KeyValue
	status      codes.Code
	description string
	ended       bool
}

func (t *recordingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	cfg := trace.NewSpanStartConfig(opts...)
	rec := &recordedSpan{name: name, attrs: cfg.Attributes()}
	t.mu.Lock()
	t.spans = append(t.spans, rec)
	t.mu.Unlock()
	return ctx, rec
}

func (s *recordedSpan) SetStatus(code codes.Code, description string) {
	s.status, s.description = code, description
}

func (s *recordedSpan) SetAttributes(kv ...attribute.KeyValue) {
	s.attrs = append(s.attrs, kv...)
}

func (s *recordedSpan) End(...trace.SpanEndOption) { s.ended = true }

// text is every span's name, attributes and status description.
func (t *recordingTracer) text() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var b strings.Builder
	for _, s := range t.spans {
		b.WriteString(s.name)
		for _, a := range s.attrs {
			b.WriteString(" ")
			b.WriteString(string(a.Key))
			b.WriteString("=")
			b.WriteString(a.Value.String())
		}
		b.WriteString(" status=")
		b.WriteString(s.description)
		b.WriteString("\n")
	}
	return b.String()
}

func (t *recordingTracer) names() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.spans))
	for _, s := range t.spans {
		out = append(out, s.name)
	}
	return out
}

// unended reports the spans nobody closed, which is the leak a tracing wrapper
// makes and a no-op provider hides.
func (t *recordingTracer) unended() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, s := range t.spans {
		if !s.ended {
			n++
		}
	}
	return n
}

// recordingMeter keeps the attribute sets a test's instruments were given.
type recordingMeter struct {
	metricnoop.Meter
	mu    sync.Mutex
	seen  []attribute.KeyValue
	adds  int
	names []string
	// nilContexts counts the measurements an instrument was handed a nil
	// context for.
	nilContexts int
}

// recordingMeterProvider hands out that one meter.
type recordingMeterProvider struct {
	metricnoop.MeterProvider
	m *recordingMeter
}

func (p recordingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter { return p.m }

func (m *recordingMeter) Int64Counter(name string, _ ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	m.mu.Lock()
	m.names = append(m.names, name)
	m.mu.Unlock()
	return &countingInstrument{m: m}, nil
}

func (m *recordingMeter) Int64Histogram(name string, _ ...metric.Int64HistogramOption) (metric.Int64Histogram, error) {
	m.mu.Lock()
	m.names = append(m.names, name)
	m.mu.Unlock()
	return &histogramInstrument{m: m}, nil
}

func (m *recordingMeter) Float64Histogram(name string, _ ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	m.mu.Lock()
	m.names = append(m.names, name)
	m.mu.Unlock()
	return &floatHistogramInstrument{m: m}, nil
}

func (m *recordingMeter) recordAdd(ctx context.Context, opts []metric.AddOption) {
	set := metric.NewAddConfig(opts).Attributes()
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx == nil {
		m.nilContexts++
	}
	m.adds++
	m.seen = append(m.seen, set.ToSlice()...)
}

func (m *recordingMeter) recordValue(ctx context.Context, opts []metric.RecordOption) {
	set := metric.NewRecordConfig(opts).Attributes()
	m.mu.Lock()
	defer m.mu.Unlock()
	if ctx == nil {
		m.nilContexts++
	}
	m.adds++
	m.seen = append(m.seen, set.ToSlice()...)
}

func (m *recordingMeter) text() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var b strings.Builder
	for _, n := range m.names {
		b.WriteString(n)
		b.WriteString("\n")
	}
	for _, a := range m.seen {
		b.WriteString(string(a.Key))
		b.WriteString("=")
		b.WriteString(a.Value.String())
		b.WriteString("\n")
	}
	return b.String()
}

type countingInstrument struct {
	metricnoop.Int64Counter
	m *recordingMeter
}

func (i *countingInstrument) Add(ctx context.Context, _ int64, opts ...metric.AddOption) {
	i.m.recordAdd(ctx, opts)
}

type histogramInstrument struct {
	metricnoop.Int64Histogram
	m *recordingMeter
}

func (i *histogramInstrument) Record(ctx context.Context, _ int64, opts ...metric.RecordOption) {
	i.m.recordValue(ctx, opts)
}

type floatHistogramInstrument struct {
	metricnoop.Float64Histogram
	m *recordingMeter
}

func (i *floatHistogramInstrument) Record(ctx context.Context, _ float64, opts ...metric.RecordOption) {
	i.m.recordValue(ctx, opts)
}

// distributed is a store that says its calls leave the process, which no option
// on kvtest.Fake can say and which is what the default span mode reads.
type distributed struct{ *kvtest.Fake }

func (d distributed) Descriptor() iqkvs.Descriptor {
	desc := d.Fake.Descriptor().Clone()
	desc.Capabilities |= iqkvs.CapDistributed
	desc.Support[iqkvs.CapDistributed] = iqkvs.Native
	return desc
}

// wrapped builds an instrumented store over a recording tracer and meter.
func wrapped(t *testing.T, inner iqkvs.Store, opts ...kvotel.Option) (iqkvs.Store, *recordingTracer, *recordingMeter) {
	t.Helper()
	tracer := &recordingTracer{}
	meter := &recordingMeter{}
	all := append([]kvotel.Option{
		kvotel.WithTracerProvider(recordingTracerProvider{t: tracer}),
		kvotel.WithMeterProvider(recordingMeterProvider{m: meter}),
	}, opts...)
	store, err := kvotel.Wrap(inner, all...)
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}
	return store, tracer, meter
}

// TestTheSpanNamesAreTheDesignsSix.
func TestTheSpanNamesAreTheDesignsSix(t *testing.T) {
	ctx := t.Context()
	store, tracer, _ := wrapped(t, kvtest.NewFake(kvtest.FakeOptions{}), kvotel.WithSpans(kvotel.SpanAlways))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("reading: %v", err)
	}
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	br, ok := iqkvs.FeaturesOf(store).BatchReader()
	if !ok {
		t.Fatal("the wrapper did not forward the batch reader")
	}
	if _, err := br.GetMany(ctx, []string{"a", "b"}, nil); err != nil {
		t.Fatalf("reading a batch: %v", err)
	}

	want := []string{"iqkvs.set", "iqkvs.get", "iqkvs.delete", "iqkvs.batch_get"}
	got := tracer.names()
	if len(got) != len(want) {
		t.Fatalf("four operations started %d spans: %v", len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("span %d is %q, want %q", i, got[i], want[i])
		}
	}
}

// TestSpansAreForRemoteStoresByDefault, because a span per call against an
// in-process map is an allocation and an export for something that took a
// hundred nanoseconds.
func TestSpansAreForRemoteStoresByDefault(t *testing.T) {
	ctx := t.Context()

	local, localTracer, localMeter := wrapped(t, kvtest.NewFake(kvtest.FakeOptions{}))
	if err := local.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if n := len(localTracer.names()); n != 0 {
		t.Errorf("an in-process store started %d spans by default", n)
	}
	if localMeter.adds == 0 {
		t.Error("an in-process store recorded no metrics, and metrics are over everything")
	}

	remote, remoteTracer, _ := wrapped(t, distributed{kvtest.NewFake(kvtest.FakeOptions{})})
	if err := remote.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if n := len(remoteTracer.names()); n == 0 {
		t.Error("a distributed store started no spans by default")
	}
}

// TestNoKeyReachesAnAttributeWithoutASanitizer is the telemetry contract's rule made
// structural.
func TestNoKeyReachesAnAttributeWithoutASanitizer(t *testing.T) {
	ctx := t.Context()
	const key = "a-key-that-must-not-be-an-attribute"

	store, tracer, meter := wrapped(t, kvtest.NewFake(kvtest.FakeOptions{}), kvotel.WithSpans(kvotel.SpanAlways))
	if err := store.Set(ctx, key, []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if strings.Contains(tracer.text(), key) || strings.Contains(meter.text(), key) {
		t.Errorf("the key reached an attribute with no sanitizer:\nspans:\n%s\nmetrics:\n%s",
			tracer.text(), meter.text())
	}

	keyed, keyedTracer, keyedMeter := wrapped(t, kvtest.NewFake(kvtest.FakeOptions{}),
		kvotel.WithSpans(kvotel.SpanAlways),
		kvotel.WithKeySanitizer(func(string) string { return "bucket" }))
	if err := keyed.Set(ctx, key, []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if !strings.Contains(keyedMeter.text(), "bucket") {
		t.Errorf("the sanitized key did not reach a metric attribute:\n%s", keyedMeter.text())
	}
	if strings.Contains(keyedTracer.text(), key) || strings.Contains(keyedMeter.text(), key) {
		t.Errorf("the key itself reached an attribute")
	}
}

// TestAConnectionStringInAnErrorReachesNoAttributeAndNoSpanName is the telemetry contract's
// threat pointed at this wrapper.
func TestAConnectionStringInAnErrorReachesNoAttributeAndNoSpanName(t *testing.T) {
	ctx := t.Context()
	const password = "hunter2-and-then-some"
	const address = "redis://app:" + password + "@cache.internal:6379/0"
	const value = "a-value-that-must-not-be-an-attribute"

	leaky := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:             1,
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "leaky", Kind: iqkvs.KindNotAvailable,
				Retry: iqkvs.RetryBackoff,
				Err:   errors.New("dial " + address + ": connection refused"),
			}
		},
	})

	store, tracer, meter := wrapped(t, leaky, kvotel.WithSpans(kvotel.SpanAlways))
	_ = store.Set(ctx, "k", []byte(value))
	_, _, _ = store.Get(ctx, "k")

	spans, metrics := tracer.text(), meter.text()
	if !strings.Contains(metrics, "result=error") {
		t.Fatalf("no failure was recorded, so this case decides nothing:\n%s", metrics)
	}
	kvtest.AssertNoSecret(t, errors.New(spans), password, address, value)
	kvtest.AssertNoSecret(t, errors.New(metrics), password, address, value)
	// And the span did say it failed, which is what makes the redaction a
	// choice about what to say rather than a decision to say nothing.
	if !strings.Contains(spans, "status=error") {
		t.Errorf("no span was marked as failed:\n%s", spans)
	}
	// And every span was closed. A wrapper that started spans and did not end
	// them leaks one per operation, which a no-op provider hides completely.
	if n := tracer.unended(); n != 0 {
		t.Errorf("%d spans were started and never ended", n)
	}
}

// TestTheMetricsSectionThirteenNamesAreCreated.
func TestTheMetricsSectionThirteenNamesAreCreated(t *testing.T) {
	_, _, meter := wrapped(t, kvtest.NewFake(kvtest.FakeOptions{}))
	created := meter.text()
	for _, want := range []string{
		"iqkvs.operations", "iqkvs.operation.duration",
		"iqkvs.request.bytes", "iqkvs.response.bytes",
		"iqkvs.batch.size", "iqkvs.partial_failures",
	} {
		if !strings.Contains(created, want) {
			t.Errorf("the meter was not asked for %q:\n%s", want, created)
		}
	}
}

// TestConformance runs the suite over the wrapper.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		store, err := kvotel.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvotel.WithTracerProvider(tracenoop.NewTracerProvider()),
			kvotel.WithMeterProvider(metricnoop.NewMeterProvider()),
		)
		if err != nil {
			tb.Fatalf("wrapping: %v", err)
		}
		return store
	}, kvtest.WithClock(clock))
}

// TestNestings runs it under each of the four wrappers the driver report item 4 names.
func TestNestings(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Nestings(t, kvtest.Subject{
		Name: "otel",
		Factory: func(tb testing.TB) iqkvs.Store {
			store, err := kvotel.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
				kvotel.WithTracerProvider(tracenoop.NewTracerProvider()),
				kvotel.WithMeterProvider(metricnoop.NewMeterProvider()),
			)
			if err != nil {
				tb.Fatalf("wrapping: %v", err)
			}
			return store
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}

// TestTheDescriptorAgreesWithTheMethods.
func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	for name, inner := range map[string]iqkvs.Store{
		"full": kvtest.NewFake(kvtest.FakeOptions{}),
		"withholding": kvtest.NewFake(kvtest.FakeOptions{
			Withhold: iqkvs.CapTxn | iqkvs.CapCounter | iqkvs.CapWatch | iqkvs.CapScan,
		}),
	} {
		t.Run(name, func(t *testing.T) {
			store, _, _ := wrapped(t, inner)
			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Error(err)
			}
			if got, want := iqkvs.Inspect(store).Capabilities, iqkvs.Inspect(inner).Capabilities; got != want {
				t.Errorf("instrumentation changed the capabilities from %v to %v", want, got)
			}
		})
	}
}
