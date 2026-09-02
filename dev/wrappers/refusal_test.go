package wrappers_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// bareStore has the three methods every store has and nothing else.
//
// It is a pointer to a map of its own, so that the composite rows, which
// refuse two members that are the same object, get distinct stores from one
// opener, and so that what a wrapper forwards to it works.
type bareStore struct {
	mu sync.Mutex
	m  map[string][]byte
}

func newBareStore() *bareStore { return &bareStore{m: map[string][]byte{}} }

func (b *bareStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.m[key]
	return bytes.Clone(v), ok, nil
}

func (b *bareStore) Set(_ context.Context, key string, value []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.m[key] = bytes.Clone(value)
	return nil
}

func (b *bareStore) Delete(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.m, key)
	return nil
}

// Every wrapper re-implements every optional interface by hand and gates each
// method on what the store underneath offers, so that a store lacking one is
// refused rather than called through a nil interface. The suite cannot see a
// missing gate, because it calls only what a descriptor declares, and over a
// store with every interface the gate is never asked. So every row is built
// over a store with none, and every method of what it returns is called.
//
// A row whose constructor refuses a store with none, as DefaultTTL refuses one
// that cannot expire, is held to that refusal and is then built over the
// smallest store it accepts, which has the one interface the constructor needs
// and nothing else of its group, and every method of that is called. A
// refusal checked and left there would leave every method of the wrapper
// uncalled, and its gates are as easy to lose as anybody's.
//
// A call may succeed, since some wrappers compose what the store lacks, and
// it may refuse. What it may not do is panic, or fail with an error a caller
// cannot classify: a refusal is an unsupported error, and anything else a
// wrapper returns over a store that has done nothing wrong is an operation
// error that says what went wrong.
func TestEveryMethodOverTheSmallestStoreARowAcceptsWorksOrRefuses(t *testing.T) {
	for _, r := range rows() {
		t.Run(r.label(), func(t *testing.T) {
			t.Parallel()
			inner, over := opener(func() iqkvs.Store { return newBareStore() }), "a store with only Get, Set and Delete"
			st, err := r.build(inner)
			if r.needs != 0 {
				if !errors.Is(err, iqkvs.ErrUnsupported) {
					t.Fatalf("built over a store without %v, which the row says it refuses: %v", r.needs, err)
				}
				inner, over = smallestAccepted(t, r.needs)
				st, err = r.build(inner)
			}
			if err != nil {
				t.Fatalf("building over %s: %v", over, err)
			}
			_ = iqkvs.Close(st)
			sweep(t, over, r, inner)
		})
	}
}

// smallestAccepted returns the smallest store a constructor that needs a
// capability accepts, and what to call it in a failure.
//
// It has the one interface the capability is implied by and nothing else of
// its group, which is the store over which a wrapper is asked for every other
// member of the group and has to refuse each of them itself.
func smallestAccepted(t *testing.T, needs iqkvs.Capability) (opener, string) {
	t.Helper()
	if needs == iqkvs.CapTTL {
		return func() iqkvs.Store { return newExpiringWriteOnly(kvtest.NewFake(kvtest.FakeOptions{})) },
			"a store whose only expiry method is SetTTL"
	}
	t.Fatalf("no smallest store for a row needing %v, so none of its methods would be called; add one here", needs)
	return nil, ""
}

// sweep calls every exported method of what the row builds over inner, except
// Close, with arguments that are valid for any store, and holds what comes
// back to the rule above. Each method is called on a store of its own, built
// for it and closed after it.
func sweep(t *testing.T, over string, r row, inner opener) {
	t.Helper()
	sweepInto(t, over, func() iqkvs.Store {
		st, err := r.build(inner)
		if err != nil {
			t.Fatalf("building over %s: %v", over, err)
		}
		return st
	})
}

// argument returns a value of type ty that every store accepts.
func argument(ctx context.Context, ty reflect.Type) reflect.Value {
	switch ty {
	case reflect.TypeFor[context.Context]():
		return reflect.ValueOf(&ctx).Elem()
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
		// A callback, such as a view's or a transaction's, that does nothing
		// and returns zero values.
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

// call calls method, drains any enumeration it returns as far as its first
// element, closes any iterator, and returns the first error it met.
func call(method reflect.Value, args []reflect.Value) (panicked any, failure error) {
	defer func() { panicked = recover() }()
	errType := reflect.TypeFor[error]()
	invoke := method.Call
	if method.Type().IsVariadic() {
		// The last argument is already the slice a variadic parameter takes.
		invoke = method.CallSlice
	}
	for _, out := range invoke(args) {
		switch {
		case out.Type() == errType:
			if !out.IsNil() && failure == nil {
				failure = out.Interface().(error)
			}
		case isSeq2(out.Type()):
			if err := first(out); err != nil && failure == nil {
				failure = err
			}
		case out.Type().Implements(reflect.TypeFor[iqkvs.Iterator]()):
			if !out.IsNil() {
				_ = out.Interface().(iqkvs.Iterator).Close()
			}
		}
	}
	return nil, failure
}

// isSeq2 reports whether ty is an iter.Seq2 whose second element is an error.
func isSeq2(ty reflect.Type) bool {
	if ty.Kind() != reflect.Func || ty.NumIn() != 1 || ty.NumOut() != 0 {
		return false
	}
	yield := ty.In(0)
	return yield.Kind() == reflect.Func && yield.NumIn() == 2 && yield.In(1) == reflect.TypeFor[error]() &&
		yield.NumOut() == 1 && yield.Out(0).Kind() == reflect.Bool
}

// first runs an enumeration until its first element and returns its error.
func first(seq reflect.Value) error {
	var err error
	yield := reflect.MakeFunc(seq.Type().In(0), func(in []reflect.Value) []reflect.Value {
		if !in[1].IsNil() {
			err = in[1].Interface().(error)
		}
		return []reflect.Value{reflect.ValueOf(false)}
	})
	seq.Call([]reflect.Value{yield})
	return err
}

// The sweep has to be able to fail: a method that calls a nil interface is
// reported, and so is an error nobody can classify, and so is a method that
// calls a nil interface only until an earlier method has changed the store.
func TestTheSweepCatchesAPanicAnUnclassifiedErrorAndOneAnEarlierCallHid(t *testing.T) {
	for _, broken := range []struct {
		name string
		open func() iqkvs.Store
	}{
		{"Panicking", func() iqkvs.Store { return &panicking{bareStore: newBareStore()} }},
		{"Unclassified", func() iqkvs.Store { return &unclassified{bareStore: newBareStore()} }},
		{"Partitioning", func() iqkvs.Store { return &partitioning{bareStore: newBareStore()} }},
	} {
		rec := &recordingT{T: t}
		sweepInto(rec, "a broken store", broken.open)
		if len(rec.errors) != 1 {
			t.Errorf("the sweep reported %d failures over the %s store, want one: %q",
				len(rec.errors), broken.name, rec.errors)
		}
	}
}

// panicking calls an interface it never checked, which is the defect the
// sweep exists for.
type panicking struct {
	*bareStore
	exists iqkvs.Exister
}

func (p *panicking) Exists(ctx context.Context, key string) (bool, error) {
	return p.exists.Exists(ctx, key)
}

// unclassified fails with an error that says nothing a caller can act on.
type unclassified struct{ *bareStore }

func (*unclassified) Ping(context.Context) error { return errors.New("something went wrong") }

// partitioning has a method that changes what every later call on the store
// does, the way kvtest.Faulty's Partition does, and a Ping that calls an
// interface it never checked unless the store has been partitioned.
//
// Reflection lists a type's methods in name order, so Partition comes before
// Ping. A sweep that called every method on one store would find Ping failing
// with an operation error, which the rule accepts, and would never reach the
// call that panics.
type partitioning struct {
	*bareStore
	partitioned bool
	pinger      iqkvs.Pinger
}

func (p *partitioning) Partition() { p.partitioned = true }

func (p *partitioning) Ping(ctx context.Context) error {
	if p.partitioned {
		return &iqkvs.OpError{
			Operation: iqkvs.OpPing, Driver: "partitioning", Kind: iqkvs.KindNotAvailable,
			Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable,
		}
	}
	return p.pinger.Ping(ctx)
}

// recordingT collects what the sweep reports instead of failing the test.
type recordingT struct {
	*testing.T
	errors []string
}

func (r *recordingT) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

// sweepT is the part of testing.T the sweep uses.
type sweepT interface {
	Helper()
	Context() context.Context
	Errorf(format string, args ...any)
	Error(args ...any)
}

// sweepInto is the sweep, over the part of testing.T a test of the sweep can
// record.
//
// Every method is called on a store open has just built, and the store is
// closed after the one call. Called in turn on one store, a method that
// changes what the store does next would decide what every method after it in
// name order is seen to do. kvtest.Faulty's Partition is one: it comes before
// Ping and Set, and a partitioned injector answers both with an operation
// error before reaching the rest of either, Ping's gate among it.
func sweepInto(t sweepT, over string, open func() iqkvs.Store) {
	t.Helper()
	first := open()
	ty := reflect.TypeOf(first)
	names := make([]string, 0, ty.NumMethod())
	for m := range ty.Methods() {
		if m.Name != "Close" {
			names = append(names, m.Name)
		}
	}
	_ = iqkvs.Close(first)

	for _, name := range names {
		st := open()
		method := reflect.ValueOf(st).MethodByName(name)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		args := make([]reflect.Value, method.Type().NumIn())
		for j := range args {
			args[j] = argument(ctx, method.Type().In(j))
		}
		panicked, failure := call(method, args)
		cancel()
		_ = iqkvs.Close(st)
		switch {
		case panicked != nil:
			t.Errorf("%s panicked over %s: %v", name, over, panicked)
		case failure == nil, errors.Is(failure, iqkvs.ErrUnsupported):
		default:
			if !errors.As(failure, new(*iqkvs.OpError)) {
				t.Errorf("%s failed with an error that is not an operation error: %v", name, failure)
			}
		}
	}
	if len(names) == 0 {
		t.Error("the sweep called nothing, so it checked nothing")
	}
}
