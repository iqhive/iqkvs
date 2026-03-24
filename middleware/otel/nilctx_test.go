package otel_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	kvotel "github.com/iqhive/iqkvs/middleware/otel"
)

// TestANilContextIsRefusedAndStartsNoSpan calls every method of the
// instrumented store that takes a context, with a nil one, with spans on.
//
// Each of them that the wrapper starts a span for, which is all but Bytes,
// Clear, Flush, Len, LenPrefix, LoadImage, Ping, SaveImage and Txn, panicked
// under the API's no-op tracer and under the global one, which is what a
// program that configured no provider gets: both put the span they start into
// the context they are given, and no context can be derived from nil. The SDK's
// tracer starts the span under context.Background() instead and hands the store
// that, so the call went ahead and was spanned; sdkLikeTracer does the same.
// The instrumented store now refuses the call itself as an invalid argument,
// before it starts a span or asks the store, so under each tracer here, and
// over each store, including one that panics on a nil context, every method the
// store offers answers with that invalid argument, and one it does not offer is
// ErrUnsupported, as it is for any context: Append, GetString and SetString
// over kvtest.Faulty, and Txn over memory.NewBalanced. The recording tracer,
// which returns the context it is given, and sdkLikeTracer show that no span
// was started, and the recording meter that the refusal was measured under a
// context that is not nil.
func TestANilContextIsRefusedAndStartsNoSpan(t *testing.T) {
	inners := []struct {
		name string
		open func() iqkvs.Store
	}{
		{"memory", func() iqkvs.Store { return memory.NewBalanced(memory.Config{}) }},
		{"kvtest.Fake", func() iqkvs.Store { return kvtest.NewFake(kvtest.FakeOptions{}) }},
		// Spanned by the default mode rather than by SpanAlways, which is
		// how a program tracing a remote store meets this.
		{"remote", func() iqkvs.Store { return distributed{kvtest.NewFake(kvtest.FakeOptions{})} }},
		// kvtest.Faulty adding latency waits on the context before it calls
		// the store underneath, in every method it offers but Watch, and
		// waiting on a nil context panics.
		{"panics on a nil context", func() iqkvs.Store {
			return kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Latency: time.Nanosecond})
		}},
	}
	sdkLike := &sdkLikeTracer{}
	tracers := []struct {
		name     string
		provider trace.TracerProvider
	}{
		{"global", nil},
		{"no-op", tracenoop.NewTracerProvider()},
		{"sdk-like", sdkLikeProvider{t: sdkLike}},
	}

	for _, inner := range inners {
		for _, tr := range tracers {
			t.Run(inner.name+"/"+tr.name, func(t *testing.T) {
				opts := []kvotel.Option{kvotel.WithMeterProvider(metricnoop.NewMeterProvider())}
				if inner.name != "remote" {
					opts = append(opts, kvotel.WithSpans(kvotel.SpanAlways))
				}
				if tr.provider != nil {
					opts = append(opts, kvotel.WithTracerProvider(tr.provider))
				}
				store, err := kvotel.Wrap(inner.open(), opts...)
				if err != nil {
					t.Fatalf("wrapping: %v", err)
				}
				defer func() { _ = iqkvs.Close(store) }()
				before := sdkLike.started.Load()
				callEveryMethodWithANilContext(t, store)
				if n := sdkLike.started.Load() - before; n != 0 {
					t.Errorf("calls made with a nil context started %d spans under the SDK's way of starting one", n)
				}
			})
		}
		t.Run(inner.name+"/recording", func(t *testing.T) {
			opts := []kvotel.Option{}
			if inner.name != "remote" {
				opts = append(opts, kvotel.WithSpans(kvotel.SpanAlways))
			}
			store, tracer, meter := wrapped(t, inner.open(), opts...)
			defer func() { _ = iqkvs.Close(store) }()
			callEveryMethodWithANilContext(t, store)
			if names := tracer.names(); len(names) != 0 {
				t.Errorf("calls made with a nil context started %d spans: %v", len(names), names)
			}
			meter.mu.Lock()
			adds, nils := meter.adds, meter.nilContexts
			meter.mu.Unlock()
			if adds == 0 {
				t.Error("no call made with a nil context was measured, so the recorder was not asked")
			}
			if nils != 0 {
				t.Errorf("an instrument was handed a nil context %d times of %d", nils, adds)
			}
		})
	}
}

// sdkLikeTracer starts a span the way the OpenTelemetry SDK's tracer does,
// under context.Background() when it is handed a nil context, and counts the
// spans it starts. The SDK is a dependency this module does not have.
type sdkLikeTracer struct {
	tracenoop.Tracer
	started atomic.Int64
}

func (t *sdkLikeTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	t.started.Add(1)
	span := tracenoop.Span{}
	return trace.ContextWithSpan(ctx, span), span
}

// sdkLikeProvider hands out that one tracer.
type sdkLikeProvider struct {
	tracenoop.TracerProvider
	t *sdkLikeTracer
}

func (p sdkLikeProvider) Tracer(string, ...trace.TracerOption) trace.Tracer { return p.t }

// callEveryMethodWithANilContext calls each method of store whose first
// parameter is a context with a nil one and arguments the store accepts, and
// requires each to return within ten seconds, and to report the invalid
// argument or an operation the store underneath does not have.
func callEveryMethodWithANilContext(t *testing.T, store iqkvs.Store) {
	t.Helper()
	v := reflect.ValueOf(store)
	var called []string
	for i := range v.NumMethod() {
		method := v.Method(i)
		name := v.Type().Method(i).Name
		ty := method.Type()
		if ty.NumIn() == 0 || ty.In(0) != reflect.TypeFor[context.Context]() {
			continue
		}
		called = append(called, name)
		args := make([]reflect.Value, ty.NumIn())
		for j := range args {
			args[j] = nilContextArgument(ty.In(j))
		}
		// On a goroutine of its own and waited for a while, because a call
		// made under a context the caller never gave, as the SDK's tracer
		// made one, can wait for good: a Watch under context.Background()
		// waits for an event that nothing writes.
		type outcome struct {
			panicked any
			err      error
		}
		done := make(chan outcome, 1)
		go func() {
			panicked, err := callReporting(method, args)
			done <- outcome{panicked, err}
		}()
		var o outcome
		select {
		case o = <-done:
		case <-time.After(10 * time.Second):
			t.Errorf("%s with a nil context had not returned after ten seconds", name)
			continue
		}
		switch {
		case o.panicked != nil:
			t.Errorf("%s with a nil context panicked: %v", name, o.panicked)
		case errors.Is(o.err, iqkvs.ErrUnsupported):
		case !errors.Is(o.err, iqkvs.ErrInvalidArgument):
			t.Errorf("%s with a nil context returned %v, want an invalid argument", name, o.err)
		}
	}
	if len(called) == 0 {
		t.Fatal("the store has no method taking a context, so nothing was asked")
	}
	t.Logf("called %d methods with a nil context: %v", len(called), called)
}

// nilContextArgument is a nil context for a context parameter and an ordinary
// value for any other.
func nilContextArgument(ty reflect.Type) reflect.Value {
	switch ty {
	case reflect.TypeFor[context.Context]():
		return reflect.Zero(ty)
	case reflect.TypeFor[string]():
		return reflect.ValueOf("key")
	case reflect.TypeFor[[]byte]():
		return reflect.ValueOf([]byte("value"))
	case reflect.TypeFor[[]string]():
		return reflect.ValueOf([]string{"key", "other"})
	case reflect.TypeFor[time.Duration]():
		return reflect.ValueOf(time.Minute)
	case reflect.TypeFor[int64]():
		return reflect.ValueOf(int64(1))
	case reflect.TypeFor[iqkvs.ScanOptions]():
		return reflect.ValueOf(iqkvs.ScanOptions{Unbounded: true})
	case reflect.TypeFor[[]iqkvs.SetItem]():
		return reflect.ValueOf([]iqkvs.SetItem{{Key: "key", Value: []byte("value")}})
	case reflect.TypeFor[io.Writer]():
		var w io.Writer = &bytes.Buffer{}
		return reflect.ValueOf(&w).Elem()
	case reflect.TypeFor[io.Reader]():
		var r io.Reader = bytes.NewReader(nil)
		return reflect.ValueOf(&r).Elem()
	}
	if ty.Kind() == reflect.Func {
		return reflect.MakeFunc(ty, func([]reflect.Value) []reflect.Value {
			out := make([]reflect.Value, ty.NumOut())
			for i := range out {
				out[i] = reflect.Zero(ty.Out(i))
			}
			return out
		})
	}
	return reflect.Zero(ty)
}

// callReporting calls method, runs any sequence it returns to its first
// element, closes any iterator, and returns what panicked and the first error.
func callReporting(method reflect.Value, args []reflect.Value) (panicked any, failure error) {
	defer func() { panicked = recover() }()
	for _, out := range method.Call(args) {
		switch {
		case out.Type() == reflect.TypeFor[error]():
			if !out.IsNil() && failure == nil {
				failure = out.Interface().(error)
			}
		case out.Type().Implements(reflect.TypeFor[iqkvs.Iterator]()):
			if !out.IsNil() {
				_ = out.Interface().(iqkvs.Iterator).Close()
			}
		case out.Kind() == reflect.Func && out.Type().NumIn() == 1:
			// An iter.Seq2 whose second element is an error.
			yield := reflect.MakeFunc(out.Type().In(0), func(in []reflect.Value) []reflect.Value {
				if !in[1].IsNil() && failure == nil {
					failure = in[1].Interface().(error)
				}
				return []reflect.Value{reflect.ValueOf(false)}
			})
			out.Call([]reflect.Value{yield})
		}
	}
	return nil, failure
}
