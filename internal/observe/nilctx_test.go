package observe_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/internal/observe"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestANilContextIsRefusedBeforeASpanOrTheStore calls every method of the
// wrapper that takes a context with a nil one, with spans on, over a store that
// panics on a nil context.
//
// The store is kvtest.Faulty adding a nanosecond of latency to kvtest.Fake:
// every method it offers but Watch waits on the context before it calls the
// store underneath, and waiting on a nil context panics. The wrapper handed it
// the nil context, first to the tracer in each method that starts a span, and
// each method Faulty offers but Watch panicked; Watch reached kvtest.Fake,
// which refused it as an invalid argument. Each is now refused by the wrapper
// as an invalid argument and recorded as a rejected operation, and no span is
// begun and the store is not asked. The test's tracer is also the recorder, so
// it is asked to record each refusal. Faulty counts what it is asked, but not
// Watch, which begins a span before it asks the store, so the spans begun show
// whether it got that far.
//
// Faulty offers neither GetString, Append nor SetString, and the wrapper
// refuses an operation the store does not offer before it looks at the
// context, so those three answer ErrUnsupported here. The test holds them to
// that order, and TestANilContextIsRefusedBeforeTheStringMethodsReachTheStore
// holds them to the refusal over a store that offers them.
func TestANilContextIsRefusedBeforeASpanOrTheStore(t *testing.T) {
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Latency: time.Nanosecond})
	tr := &tracer{}
	s := observe.Wrap(faulty, tr, "test", observe.Options{Spans: observe.SpanAlways})

	refused, unsupported, answered := refuseEveryMethod(t, s, tr)
	t.Logf("refused %d methods: %v; the store does not offer %v", len(refused), refused, unsupported)
	if len(refused) == 0 {
		t.Fatal("no method was refused, so nothing was asked")
	}
	if len(answered) != 0 {
		t.Errorf("%v with a nil context returned no error, want an invalid argument", answered)
	}
	if want := []string{"Append", "GetString", "SetString"}; !slices.Equal(unsupported, want) {
		t.Errorf("refused as unsupported: %v, want %v", unsupported, want)
	}
	calls, _ := faulty.Counts()
	for op, n := range calls {
		if n != 0 {
			t.Errorf("the store underneath was asked for %v %d times with a nil context", op, n)
		}
	}
}

// stringStore offers the three methods every store has and the three that
// kvtest.Faulty lacks, GetString, Append and SetString, over kvtest.Fake. It
// counts what it is asked and, as Faulty does, reads the context before it
// asks Fake, and reading a nil one panics.
type stringStore struct {
	fake  *kvtest.Fake
	asked atomic.Int64
}

// ask counts a call and reads its context, which panics on a nil context.
func (s *stringStore) ask(ctx context.Context) error {
	s.asked.Add(1)
	return ctx.Err()
}

func (s *stringStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.ask(ctx); err != nil {
		return nil, false, err
	}
	return s.fake.Get(ctx, key)
}

func (s *stringStore) Set(ctx context.Context, key string, value []byte) error {
	if err := s.ask(ctx); err != nil {
		return err
	}
	return s.fake.Set(ctx, key, value)
}

func (s *stringStore) Delete(ctx context.Context, key string) error {
	if err := s.ask(ctx); err != nil {
		return err
	}
	return s.fake.Delete(ctx, key)
}

func (s *stringStore) GetString(ctx context.Context, key string) (string, bool, error) {
	if err := s.ask(ctx); err != nil {
		return "", false, err
	}
	return s.fake.GetString(ctx, key)
}

func (s *stringStore) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if err := s.ask(ctx); err != nil {
		return dst, false, err
	}
	return s.fake.Append(ctx, key, dst)
}

func (s *stringStore) SetString(ctx context.Context, key, value string) error {
	if err := s.ask(ctx); err != nil {
		return err
	}
	return s.fake.SetString(ctx, key, value)
}

// TestANilContextIsRefusedBeforeTheStringMethodsReachTheStore holds
// GetString, Append and SetString, which kvtest.Faulty does not offer, to the
// refusal over stringStore, which offers them and panics on a nil context:
// those three, and the three every store has, are refused as invalid
// arguments and recorded as rejected, and no span is begun and the store is
// not asked.
//
// stringStore has no Ping, and the wrapper's Ping answers nil for a store
// without one, whatever the context, before it looks at the context. Every
// other method is refused as unsupported.
func TestANilContextIsRefusedBeforeTheStringMethodsReachTheStore(t *testing.T) {
	inner := &stringStore{fake: kvtest.NewFake(kvtest.FakeOptions{})}
	tr := &tracer{}
	s := observe.Wrap(inner, tr, "test", observe.Options{Spans: observe.SpanAlways})

	refused, unsupported, answered := refuseEveryMethod(t, s, tr)
	t.Logf("refused %d methods: %v; answered %v; the store does not offer %d others", len(refused), refused, answered, len(unsupported))
	if want := []string{"Append", "Delete", "Get", "GetString", "Set", "SetString"}; !slices.Equal(refused, want) {
		t.Errorf("refused as invalid: %v, want %v", refused, want)
	}
	if want := []string{"Ping"}; !slices.Equal(answered, want) {
		t.Errorf("returned no error: %v, want %v", answered, want)
	}
	if n := inner.asked.Load(); n != 0 {
		t.Errorf("the store underneath was asked %d times with a nil context", n)
	}
}

// refuseEveryMethod calls every method of s that takes a context with a nil
// one, and returns, in the order of their names, the methods refused as
// invalid arguments, those refused as unsupported and those that returned no
// error. It fails the test for a panic or any other error, for a refusal that
// is not an invalid, never-retried operation error naming the driver, and for
// any span begun. It takes what was recorded after each call, and fails the
// test unless a call refused as invalid recorded exactly one event, a
// rejected, invalid operation naming the driver and the operation refused,
// and any other call recorded none.
func refuseEveryMethod(t *testing.T, s *observe.Store, tr *tracer) (refused, unsupported, answered []string) {
	t.Helper()
	driver := s.Descriptor().Driver
	v := reflect.ValueOf(s)

	count := v.NumMethod()
	for i := 0; i < count; i++ {

		method := v.Method(i)
		name := v.Type().Method(i).Name
		ty := method.Type()
		if ty.NumIn() == 0 || ty.In(0) != goutil.TypeFor[context.Context]() {
			continue
		}
		args := make([]reflect.Value, ty.NumIn())
		for j := range args {
			args[j] = argumentFor(ty.In(j))
		}
		panicked, err := callWithNil(method, args)
		// Taken for this call alone, so that one method recorded twice and
		// another never do not add up to one each.
		events := tr.take()
		recorded := 0
		var refusedOp iqkvs.Operation
		switch {
		case panicked != nil:
			t.Errorf("%s with a nil context panicked: %v", name, panicked)
		case errors.Is(err, iqkvs.ErrUnsupported):
			unsupported = append(unsupported, name)
		case errors.Is(err, iqkvs.ErrInvalidArgument):
			var op *iqkvs.OpError
			ok := errors.As(err, &op)
			if !ok || op.Kind != iqkvs.KindInvalid || op.Retry != iqkvs.RetryNever || op.Driver != driver {
				t.Errorf("%s: the refusal is not an invalid, never-retried operation error naming the driver: %#v", name, err)
			}
			if ok {
				refusedOp = op.Operation
			}
			refused = append(refused, name)
			recorded = 1
		case err == nil:
			answered = append(answered, name)
		default:
			t.Errorf("%s with a nil context returned %v, want an invalid argument", name, err)
		}
		if len(events) != recorded {
			t.Errorf("%s with a nil context recorded %d events, want %d", name, len(events), recorded)
		}
		for _, ev := range events {
			if !ev.Failed || ev.Kind != iqkvs.KindInvalid || observe.ResultClass(ev) != "rejected" ||
				ev.Driver != driver || ev.Operation != refusedOp {
				// The fields the check reads, and not the event's Key.
				t.Errorf("%s: the refusal was recorded as a %s, %v %v for %q (failed %t), want a rejected, invalid %v for %q",
					name, observe.ResultClass(ev), ev.Kind, ev.Operation, ev.Driver, ev.Failed, refusedOp, driver)
			}
		}

	}

	if len(tr.names) != 0 {
		t.Errorf("calls made with a nil context began %d spans: %v", len(tr.names), tr.names)
	}
	return refused, unsupported, answered
}

// argumentFor is a nil context for a context parameter and an ordinary value
// for any other.
func argumentFor(ty reflect.Type) reflect.Value {
	switch ty {
	case goutil.TypeFor[context.Context]():
		return reflect.Zero(ty)
	case goutil.TypeFor[string]():
		return reflect.ValueOf("key")
	case goutil.TypeFor[[]byte]():
		return reflect.ValueOf([]byte("value"))
	case goutil.TypeFor[[]string]():
		return reflect.ValueOf([]string{"key", "other"})
	case goutil.TypeFor[time.Duration]():
		return reflect.ValueOf(time.Minute)
	case goutil.TypeFor[int64]():
		return reflect.ValueOf(int64(1))
	case goutil.TypeFor[iqkvs.ScanOptions]():
		return reflect.ValueOf(iqkvs.ScanOptions{Unbounded: true})
	case goutil.TypeFor[[]iqkvs.SetItem]():
		return reflect.ValueOf([]iqkvs.SetItem{{Key: "key", Value: []byte("value")}})
	case goutil.TypeFor[io.Writer]():
		var w io.Writer = &bytes.Buffer{}
		return reflect.ValueOf(&w).Elem()
	case goutil.TypeFor[io.Reader]():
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

// callWithNil calls method, runs any sequence it returns to its first
// element, closes any iterator, and returns what panicked and the first error.
func callWithNil(method reflect.Value, args []reflect.Value) (panicked any, failure error) {
	defer func() { panicked = recover() }()
	for _, out := range method.Call(args) {
		switch {
		case out.Type() == goutil.TypeFor[error]():
			if !out.IsNil() && failure == nil {
				failure = out.Interface().(error)
			}
		case out.Type().Implements(goutil.TypeFor[iqkvs.Iterator]()):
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
