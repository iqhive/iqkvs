package slog_test

import (
	"context"
	stdslog "log/slog"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	kvslog "github.com/iqhive/iqkvs/middleware/slog"
)

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself: a value passed to a store held in a wrapper's field
// reaches an interface method the compiler cannot see into, so it escapes,
// where the same value passed to a concrete store in the same function does
// not. Measured against the store, any wrapper looks like it costs an
// allocation on every write.
type forwarding struct{ iqkvs.Store }

// discarding is a handler that is enabled for nothing, which is what a program
// that has not turned debug logging on has.
type discarding struct{}

func (discarding) Enabled(context.Context, stdslog.Level) bool  { return false }
func (discarding) Handle(context.Context, stdslog.Record) error { return nil }
func (discarding) WithAttrs([]stdslog.Attr) stdslog.Handler     { return discarding{} }
func (discarding) WithGroup(string) stdslog.Handler             { return discarding{} }

// TestAllocationWithLoggingDisabledIsNone is the figure worth having for this
// wrapper: what it costs a program that has not turned its level on, which is
// every program in production most of the time.
//
// The level check is the first thing the recorder does, so a disabled logger
// costs a comparison and the wrapper's own timing. Nothing is built, and the
// attribute list a record would need is never allocated.
func TestAllocationWithLoggingDisabledIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	plain := iqkvs.Store(forwarding{fake})
	store := kvslog.Wrap(fake, stdslog.New(discarding{}))

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for name, pair := range map[string]struct{ logged, forwarding func() }{
		"get": {
			logged:     func() { _, _, _ = store.Get(ctx, "k") },
			forwarding: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			logged:     func() { _ = store.Set(ctx, "k", []byte("v")) },
			forwarding: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
		"delete": {
			logged:     func() { _ = store.Delete(ctx, "absent") },
			forwarding: func() { _ = plain.Delete(ctx, "absent") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			logged := testing.AllocsPerRun(200, pair.logged)
			forwarded := testing.AllocsPerRun(200, pair.forwarding)
			if logged > forwarded {
				t.Errorf("the call allocated %.0f times through the logging wrapper and %.0f through a wrapper that only forwards",
					logged, forwarded)
			}
			t.Logf("%.0f allocations through the logger, %.0f forwarding", logged, forwarded)
		})
	}
}

// TestAllocationWithLoggingEnabledIsReported is the other figure, and it is
// reported rather than asserted.
//
// A record is a message and a list of attributes, and building one allocates:
// that is what logging costs and it is not this wrapper's to avoid. What this
// test exists for is that the number is in the open rather than discovered by
// somebody who turned debug logging on in production.
func TestAllocationWithLoggingEnabledIsReported(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	store := kvslog.Wrap(fake, stdslog.New(&capturing{level: stdslog.LevelDebug}))
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	t.Logf("%.0f allocations per read with the level enabled",
		testing.AllocsPerRun(200, func() { _, _, _ = store.Get(ctx, "k") }))
}
