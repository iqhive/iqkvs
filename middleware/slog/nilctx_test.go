package slog_test

import (
	"context"
	"errors"
	stdslog "log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	kvslog "github.com/iqhive/iqkvs/middleware/slog"
)

// nilCounting is a capturing handler that counts the records it was handed a
// nil context for.
type nilCounting struct {
	capturing
	nils atomic.Int64
}

func (h *nilCounting) Enabled(ctx context.Context, l stdslog.Level) bool {
	if ctx == nil {
		h.nils.Add(1)
	}
	return h.capturing.Enabled(ctx, l)
}

func (h *nilCounting) Handle(ctx context.Context, r stdslog.Record) error {
	if ctx == nil {
		h.nils.Add(1)
	}
	return h.capturing.Handle(ctx, r)
}

// TestANilContextIsRefusedAndLogged: a call made with a nil context is refused
// by the instrumented store as an invalid argument, without asking the store
// underneath, and logged as a rejected operation, and the handler is never
// handed the nil context.
//
// The store is kvtest.Faulty adding a nanosecond of latency, which waits on the
// context before it calls the store underneath and so panicked when the
// wrapper handed it the nil one. internal/observe's own tests call every
// method of the wrapper that takes a context; this one holds the log to the
// refusal for three of them.
func TestANilContextIsRefusedAndLogged(t *testing.T) {
	var nilCtx context.Context
	for name, call := range map[string]func(iqkvs.Store) error{
		"get":    func(s iqkvs.Store) error { _, _, err := s.Get(nilCtx, "k"); return err },
		"set":    func(s iqkvs.Store) error { return s.Set(nilCtx, "k", []byte("v")) },
		"delete": func(s iqkvs.Store) error { return s.Delete(nilCtx, "k") },
	} {
		t.Run(name, func(t *testing.T) {
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Latency: time.Nanosecond})
			h := &nilCounting{capturing: capturing{level: stdslog.LevelDebug}}
			store := kvslog.Wrap(faulty, stdslog.New(h))
			defer func() { _ = iqkvs.Close(store) }()

			var err error
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				err = call(store)
			}()
			if panicked != nil {
				t.Fatalf("%s with a nil context panicked: %v", name, panicked)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("%s with a nil context returned %v, want an invalid argument", name, err)
			}
			calls, _ := faulty.Counts()
			for op, n := range calls {
				if n != 0 {
					t.Errorf("the store underneath was asked for %v %d times with a nil context", op, n)
				}
			}
			if n := h.count(); n != 1 {
				t.Fatalf("the refusal was logged %d times, want once", n)
			}
			if text := h.text(); !strings.Contains(text, "rejected") {
				t.Errorf("the refusal was not logged as rejected: %s", text)
			}
			if n := h.nils.Load(); n != 0 {
				t.Errorf("the handler was handed a nil context %d times", n)
			}
		})
	}
}
