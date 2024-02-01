package observe_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/observe"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory"
)

// recorder keeps every event it is handed.
type recorder struct {
	mu     sync.Mutex
	events []observe.Event
}

func (r *recorder) Observed(_ context.Context, ev observe.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
}

func (r *recorder) take() []observe.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.events
	r.events = nil
	return out
}

// tracer records the span names it was asked to begin, and the error each
// span was ended with.
type tracer struct {
	recorder
	names []string
	ended []error
}

func (t *tracer) Begin(ctx context.Context, name string, _ iqkvs.Operation) (context.Context, func(error)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.names = append(t.names, name)
	return ctx, func(err error) {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.ended = append(t.ended, err)
	}
}

// bare is a store with the three mandatory methods and nothing else, which is
// what every optional method of the wrapper has to refuse over rather than
// call a nil interface.
type bare struct{}

func (bare) Get(context.Context, string) ([]byte, bool, error) { return nil, false, nil }
func (bare) Set(context.Context, string, []byte) error         { return nil }
func (bare) Delete(context.Context, string) error              { return nil }

// Every optional operation over a store that lacks it is refused as
// unsupported, never retried, names the driver, and records nothing, because
// nothing was sent anywhere.
func TestEveryOptionalOperationIsRefusedOverAStoreThatLacksIt(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	rec := &recorder{}
	s := observe.Wrap(bare{}, rec, "test", observe.Options{})
	scan := iqkvs.ScanOptions{Unbounded: true}
	w := iqkvs.WriteOptions{}

	first := func(seq func(func(iqkvs.ScanEntry, error) bool)) (err error) {

		advance, finish := sequtil.Pull2(seq)
		defer finish()
		for {
			_, nextValue, available := advance()
			if !available {
				break
			}
			e := nextValue
			{
				return e
			}
		}
		finish()

		return nil
	}
	firstKey := func(seq func(func(string, error) bool)) (err error) {

		advance2, finish2 := sequtil.Pull2(seq)
		defer finish2()
		for {
			_, nextValue2, available2 := advance2()
			if !available2 {
				break
			}
			e := nextValue2
			{
				return e
			}
		}
		finish2()

		return nil
	}
	firstEvent := func(seq func(func(iqkvs.Event, error) bool)) (err error) {

		advance3, finish3 := sequtil.Pull2(seq)
		defer finish3()
		for {
			_, nextValue3, available3 := advance3()
			if !available3 {
				break
			}
			e := nextValue3
			{
				return e
			}
		}
		finish3()

		return nil
	}

	for name, call := range map[string]func() error{
		"GetString": func() error { _, _, err := s.GetString(ctx, "k"); return err },
		"Append":    func() error { _, _, err := s.Append(ctx, "k", nil); return err },
		"View": func() error {
			_, err := s.View(ctx, "k", func([]byte) error { return nil })
			return err
		},
		"SetString":           func() error { return s.SetString(ctx, "k", "v") },
		"Exists":              func() error { _, err := s.Exists(ctx, "k"); return err },
		"SetTTL":              func() error { return s.SetTTL(ctx, "k", []byte("v"), time.Minute) },
		"Touch":               func() error { _, err := s.Touch(ctx, "k", time.Minute); return err },
		"Persist":             func() error { _, err := s.Persist(ctx, "k"); return err },
		"GetAndTouch":         func() error { _, _, err := s.GetAndTouch(ctx, "k", time.Minute); return err },
		"Expiration":          func() error { _, err := s.Expiration(ctx, "k"); return err },
		"Increment":           func() error { _, err := s.Increment(ctx, "k", 1, 0); return err },
		"Swap":                func() error { _, _, err := s.Swap(ctx, "k", []byte("v"), w); return err },
		"Create":              func() error { _, err := s.Create(ctx, "k", []byte("v"), w); return err },
		"Replace":             func() error { _, err := s.Replace(ctx, "k", []byte("v"), w); return err },
		"GetVersioned":        func() error { _, _, err := s.GetVersioned(ctx, "k"); return err },
		"Revision":            func() error { _, _, err := s.Revision(ctx, "k"); return err },
		"CompareAndSwap":      func() error { _, _, err := s.CompareAndSwap(ctx, "k", iqkvs.Version{}, nil, w); return err },
		"CompareAndDelete":    func() error { _, err := s.CompareAndDelete(ctx, "k", iqkvs.Version{}); return err },
		"CompareAndSwapValue": func() error { _, err := s.CompareAndSwapValue(ctx, "k", nil, nil, w); return err },
		"GetMany":             func() error { _, err := s.GetMany(ctx, []string{"k"}, nil); return err },
		"SetMany":             func() error { return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k"}}) },
		"DeleteMany":          func() error { return s.DeleteMany(ctx, []string{"k"}) },
		"AtomicSetMany":       func() error { return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k"}}) },
		"AtomicDeleteMany":    func() error { return s.AtomicDeleteMany(ctx, []string{"k"}) },
		"Scan":                func() error { return first(s.Scan(ctx, scan)) },
		"Keys":                func() error { return firstKey(s.Keys(ctx, scan)) },
		"NewIterator":         func() error { _, err := s.NewIterator(ctx, scan); return err },
		"Watch":               func() error { return firstEvent(s.Watch(ctx, iqkvs.WatchOptions{})) },
		"DeletePrefix":        func() error { return s.DeletePrefix(ctx, "p") },
		"LenPrefix":           func() error { _, err := s.LenPrefix(ctx, "p"); return err },
		"Len":                 func() error { _, err := s.Len(ctx); return err },
		"Bytes":               func() error { _, err := s.Bytes(ctx); return err },
		"Clear":               func() error { return s.Clear(ctx) },
		"Flush":               func() error { return s.Flush(ctx) },
		"Txn":                 func() error { return s.Txn(ctx, func(iqkvs.Tx) error { return nil }) },
		"SaveImage":           func() error { return s.SaveImage(ctx, &bytes.Buffer{}) },
		"LoadImage":           func() error { return s.LoadImage(ctx, &bytes.Buffer{}) },
	} {
		err := call()
		if !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("%s over a store without it returned %v, want ErrUnsupported", name, err)
			continue
		}
		var op *iqkvs.OpError
		ok := errors.As(err, &op)
		if !ok || op.Kind != iqkvs.KindUnsupported || op.Retry != iqkvs.RetryNever {
			t.Errorf("%s: the refusal is not an unsupported, never-retried operation error: %#v", name, err)
		}
	}
	if got := rec.take(); len(got) != 0 {
		t.Errorf("refusals recorded %d events, when nothing was sent anywhere", len(got))
	}

	// A store with nothing to ask answers a ping and has no counters: neither
	// is a refusal, since both are questions every store can answer.
	if err := s.Ping(ctx); err != nil {
		t.Errorf("Ping over a store with no ping failed: %v", err)
	}
	if st := s.Stats(); st != (iqkvs.Stats{}) {
		t.Errorf("Stats over a store with none is %+v", st)
	}
	if s.Unwrap() != (bare{}) {
		t.Error("Unwrap does not return the store underneath")
	}
}

// The reads that return a string, append into a buffer or lend the value
// record a read of the value's bytes, found or not, and the string write
// records the bytes written.
func TestTheAllocationAwareReadsRecordWhatTheyRead(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	rec := &recorder{}
	inner := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })
	s := observe.Wrap(inner, rec, "test", observe.Options{SanitizeKey: func(k string) string { return "k:" + k }})

	if err := s.SetString(ctx, "present", "value"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.GetString(ctx, "present"); err != nil || !found || v != "value" {
		t.Fatalf("GetString = %q, %v, %v", v, found, err)
	}
	buf := []byte("prefix-")
	if out, found, err := s.Append(ctx, "present", buf); err != nil || !found || string(out) != "prefix-value" {
		t.Fatalf("Append = %q, %v, %v", out, found, err)
	}
	if found, err := s.View(ctx, "absent", func([]byte) error { return nil }); err != nil || found {
		t.Fatalf("View of an absent key = %v, %v", found, err)
	}

	got := rec.take()
	want := []struct {
		op       iqkvs.Operation
		read     bool
		found    bool
		in, out  int
		keyLabel string
	}{
		{iqkvs.OpSet, false, false, len("value"), 0, "k:present"},
		{iqkvs.OpGet, true, true, 0, len("value"), "k:present"},
		// The bytes appended, not the buffer's length, which was the
		// caller's before the call.
		{iqkvs.OpGet, true, true, 0, len("value"), "k:present"},
		{iqkvs.OpGet, true, false, 0, 0, "k:absent"},
	}
	if len(got) != len(want) {
		t.Fatalf("recorded %d events, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		ev := got[i]
		if ev.Operation != w.op || ev.Read != w.read || ev.Found != w.found ||
			ev.BytesIn != w.in || ev.BytesOut != w.out || ev.Key != w.keyLabel || ev.Failed || ev.Keys != 1 {
			t.Errorf("event %d is %+v, want op %v read %v found %v in %d out %d key %q",
				i, ev, w.op, w.read, w.found, w.in, w.out, w.keyLabel)
		}
	}

	// Ping and Stats reach the store underneath: a ping is counted, and the
	// counters are the store's own rather than this wrapper's.
	if err := s.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if evs := rec.take(); len(evs) != 1 || evs[0].Operation != iqkvs.OpPing {
		t.Errorf("a ping recorded %+v", evs)
	}
	if s.Stats() != inner.Stats() {
		t.Error("Stats is not the store's own")
	}
}

// Spans are started only where they are asked for and only for operations
// the design names one for, and a span ends with the call's error.
func TestSpansFollowTheModeAndTheNames(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = inner.Close() })

	// A memory store is not remote, so the default starts no span.
	quiet := &tracer{}
	s := observe.Wrap(inner, quiet, "test", observe.Options{})
	_ = s.Set(ctx, "k", []byte("v"))
	if len(quiet.names) != 0 {
		t.Errorf("the default mode began spans over an in-process store: %v", quiet.names)
	}

	loud := &tracer{}
	s = observe.Wrap(inner, loud, "test", observe.Options{Spans: observe.SpanAlways})
	_ = s.Set(ctx, "k", []byte("v"))
	_, _, _ = s.GetString(ctx, "k")
	_, _ = s.Len(ctx)
	if got := loud.names; len(got) != 2 || got[0] != observe.SpanSet || got[1] != observe.SpanGet {
		t.Errorf("SpanAlways began %v, want a set and a get and nothing for Len", got)
	}
	if len(loud.ended) != 2 || loud.ended[0] != nil || loud.ended[1] != nil {
		t.Errorf("the spans ended with %v", loud.ended)
	}

	never := &tracer{}
	s = observe.Wrap(inner, never, "test", observe.Options{Spans: observe.SpanNever})
	_ = s.Set(ctx, "k", []byte("v"))
	if len(never.names) != 0 {
		t.Errorf("SpanNever began %v", never.names)
	}
}

// The mapping is wider than the six names, and every operation it does not
// name gets none.
func TestSpanNameCoversTheSurface(t *testing.T) {
	for op, want := range map[iqkvs.Operation]string{
		iqkvs.OpGet: observe.SpanGet, iqkvs.OpExists: observe.SpanGet,
		iqkvs.OpGetAndTouch: observe.SpanGet, iqkvs.OpExpiration: observe.SpanGet,
		iqkvs.OpSet: observe.SpanSet, iqkvs.OpCreate: observe.SpanSet, iqkvs.OpReplace: observe.SpanSet,
		iqkvs.OpCompareAndSwap: observe.SpanSet, iqkvs.OpIncrement: observe.SpanSet,
		iqkvs.OpSwap: observe.SpanSet, iqkvs.OpTouch: observe.SpanSet, iqkvs.OpPersist: observe.SpanSet,
		iqkvs.OpDelete: observe.SpanDelete, iqkvs.OpCompareAndDelete: observe.SpanDelete,
		iqkvs.OpGetMany: observe.SpanBatchGet,
		iqkvs.OpSetMany: observe.SpanSet, iqkvs.OpDeleteMany: observe.SpanSet,
		iqkvs.OpScan: observe.SpanScan, iqkvs.OpWatch: observe.SpanWatch,
	} {
		if got, ok := observe.SpanName(op); !ok || got != want {
			t.Errorf("SpanName(%v) = %q, %v, want %q", op, got, ok, want)
		}
	}
	for _, op := range []iqkvs.Operation{iqkvs.OpTxn, iqkvs.OpClear, iqkvs.OpFlush, iqkvs.OpLen, iqkvs.OpPing} {
		if got, ok := observe.SpanName(op); ok {
			t.Errorf("SpanName(%v) = %q, and the design names no span for it", op, got)
		}
	}
}
