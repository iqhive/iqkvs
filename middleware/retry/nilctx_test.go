package retry_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/retry"
)

// TestANilContextIsAttemptedOnce calls every method of the wrapper that takes
// a context, with a nil one.
//
// Over the memory engine and kvtest.Fake, which refuse a nil context as an
// invalid argument, that refusal is the answer and nothing is retried. Over
// kvtest.Faulty injecting a failure into every call, the failure is one it
// calls retryable, and it decides to fail before it looks at the context; the
// wrapper then waited out a backoff under the nil context, which panicked, in
// every operation it retries. What the store answered is the answer there too.
func TestANilContextIsAttemptedOnce(t *testing.T) {
	refusing := []struct {
		name  string
		inner func() iqkvs.Store
	}{
		{"memory", func() iqkvs.Store { return memory.NewBalanced(memory.Config{}) }},
		{"kvtest.Fake", func() iqkvs.Store { return kvtest.NewFake(kvtest.FakeOptions{}) }},
	}
	for _, r := range refusing {
		t.Run(r.name, func(t *testing.T) {
			store := retry.Wrap(r.inner(), fast()...)
			defer func() { _ = store.Close() }()
			for name, res := range callEachWithANilContext(t, store) {
				switch {
				case res.panicked != nil:
					t.Errorf("%s with a nil context panicked: %v", name, res.panicked)
				case errors.Is(res.err, iqkvs.ErrUnsupported):
				case !errors.Is(res.err, iqkvs.ErrInvalidArgument):
					t.Errorf("%s with a nil context returned %v, want the store's invalid argument", name, res.err)
				}
			}
			if n := store.Retries(); n != 0 {
				t.Errorf("calls with a nil context were retried %d times", n)
			}
		})
	}

	t.Run("kvtest.Faulty", func(t *testing.T) {
		store, faulty := faultyUnder(t, kvtest.FaultConfig{Seed: 1, DefaultErrorRate: 1}, fast()...)
		defer func() { _ = store.Close() }()
		if _, _, err := store.Get(context.Background(), "k"); !iqkvs.IsRetryable(err) {
			t.Fatalf("the injected failure is %v, which is not retryable, so this asks nothing", err)
		}
		before, _ := faulty.Counts()
		retried := store.Retries()

		for name, res := range callEachWithANilContext(t, store) {
			switch {
			case res.panicked != nil:
				t.Errorf("%s with a nil context panicked: %v", name, res.panicked)
			case res.err == nil:
				t.Errorf("%s with a nil context succeeded over a store that fails every call", name)
			}
		}
		if n := store.Retries() - retried; n != 0 {
			t.Errorf("calls with a nil context were retried %d times", n)
		}
		after, _ := faulty.Counts()
		if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got < 1 {
			t.Errorf("no read reached the store underneath, so nothing was asked of the wrapper")
		}
	})
}

// nilContextResult is what one call with a nil context did.
type nilContextResult struct {
	panicked any
	err      error
}

// callEachWithANilContext calls each method of store whose first parameter is
// a context with a nil one and arguments the store accepts, running any
// sequence it returns to its first element and closing any iterator.
func callEachWithANilContext(t *testing.T, store iqkvs.Store) map[string]nilContextResult {
	t.Helper()
	v := reflect.ValueOf(store)
	out := map[string]nilContextResult{}
	for i := range v.NumMethod() {
		method := v.Method(i)
		ty := method.Type()
		if ty.NumIn() == 0 || ty.In(0) != reflect.TypeFor[context.Context]() {
			continue
		}
		args := make([]reflect.Value, ty.NumIn())
		for j := range args {
			args[j] = nilContextArgument(ty.In(j))
		}
		panicked, err := callReporting(method, args)
		out[v.Type().Method(i).Name] = nilContextResult{panicked: panicked, err: err}
	}
	if len(out) == 0 {
		t.Fatal("the store has no method taking a context, so nothing was asked")
	}
	return out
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
			// An iqkvs.PairVisitor whose second element is an error.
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
