package otel_test

import (
	"context"
	"testing"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	kvotel "github.com/iqhive/iqkvs/middleware/otel"
)

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself: a value passed to a store held in a wrapper's field
// reaches an interface method the compiler cannot see into, so it escapes,
// where the same value passed to a concrete store in the same function does
// not. Measured against the store, any wrapper looks like it costs an
// allocation on every write.
type forwarding struct{ iqkvs.Store }

// TestAllocationOnAnInstrumentedCallIsNone is the figure worth having for this
// wrapper: what tracing and measuring an operation costs on a hot path.
//
// It is none, and it took work. The obvious spelling builds three attributes
// per event, turns them into a set, and passes that set to each instrument
// through a variadic parameter which escapes into an interface method: six
// allocations per operation, measured. What is here instead builds one option
// slice per operation and result class at wrap time, so the request path is an
// index and a call.
//
// The figure is logged as well as asserted, because half of it is the API
// module's and a version of it that started allocating would fail this test for
// a reason nobody here introduced. That is the gate working.
func TestAllocationOnAnInstrumentedCallIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"make gates runs this in a plain build")
	}

	ctx := t.Context()
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	plain := iqkvs.Store(forwarding{fake})
	store, err := kvotel.Wrap(fake,
		kvotel.WithTracerProvider(tracenoop.NewTracerProvider()),
		kvotel.WithMeterProvider(metricnoop.NewMeterProvider()),
	)
	if err != nil {
		t.Fatalf("wrapping: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	var nilCtx context.Context

	for name, pair := range map[string]struct{ measured, forwarding func() }{
		"get": {
			measured:   func() { _, _, _ = store.Get(ctx, "k") },
			forwarding: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			measured:   func() { _ = store.Set(ctx, "k", []byte("v")) },
			forwarding: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
		// Refused either way, by the instrumentation and by the store, and
		// each allocates its refusal. What is measured beyond that is the
		// background context the recorder uses in place of the nil one, which
		// the escape gate reports as reaching the heap and which, being empty,
		// allocates nothing.
		"get with a nil context": {
			measured:   func() { _, _, _ = store.Get(nilCtx, "k") },
			forwarding: func() { _, _, _ = plain.Get(nilCtx, "k") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			measured := testing.AllocsPerRun(200, pair.measured)
			forwarded := testing.AllocsPerRun(200, pair.forwarding)
			t.Logf("%.0f allocations through the instrumentation, %.0f forwarding", measured, forwarded)

			if measured > forwarded {
				t.Errorf("the call allocated %.0f times through the instrumentation and %.0f through a wrapper that only forwards",
					measured, forwarded)
			}
		})
	}
}

// TestNoSpanIsStartedForAnInProcessStore is the allocation decision that is a
// decision rather than a measurement: a span per call against a memory engine
// is an allocation and an export for something that took a hundred nanoseconds.
func TestNoSpanIsStartedForAnInProcessStore(t *testing.T) {
	ctx := t.Context()
	store, tracer, _ := wrapped(t, kvtest.NewFake(kvtest.FakeOptions{}))
	for range 10 {
		if _, _, err := store.Get(ctx, "k"); err != nil {
			t.Fatalf("reading: %v", err)
		}
	}
	if n := len(tracer.names()); n != 0 {
		t.Errorf("%d spans were started against an in-process store", n)
	}
}
