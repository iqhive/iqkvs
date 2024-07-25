package loader_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/loader"
	"github.com/iqhive/iqkvs/null"
)

// absent is a load that finds nothing, so that every miss is remembered by a
// wrapper with a negative cache.
func absent(string) ([]byte, bool, error) { return nil, false, nil }

// loadingReads are the reads that may load, each called with ctx.
func loadingReads(ctx context.Context, store *loader.Store, key string) map[string]func() error {
	return map[string]func() error{
		"Get": func() error { _, _, err := store.Get(ctx, key); return err },
		"GetString": func() error {
			_, _, err := store.GetString(ctx, key)
			return err
		},
		"Append": func() error { _, _, err := store.Append(ctx, key, nil); return err },
		"View": func() error {
			_, err := store.View(ctx, key, func([]byte) error { return nil })
			return err
		},
	}
}

// TestANilContextIsRefusedBeforeTheNegativeCache: a read that may load answers
// from the negative cache without asking the store underneath, and a
// remembered miss was reported as a miss to a caller who passed a nil context,
// where the memory engines and kvtest.Fake refuse one as an invalid argument.
func TestANilContextIsRefusedBeforeTheNegativeCache(t *testing.T) {
	for _, inner := range []struct {
		name string
		open func() iqkvs.Store
	}{
		{"memory", func() iqkvs.Store { return memory.NewBalanced(memory.Config{}) }},
		{"kvtest.Fake", func() iqkvs.Store { return kvtest.NewFake(kvtest.FakeOptions{}) }},
	} {
		t.Run(inner.name, func(t *testing.T) {
			load := newCounted(absent)
			store := loader.Wrap(inner.open(), load.load, loader.WithNegativeCache(time.Hour))
			defer closeStore(t, store)

			if _, found, err := store.Get(testutil.CleanupContext(t), "missing"); err != nil || found {
				t.Fatalf("the first read: found=%v err=%v", found, err)
			}
			var nilCtx context.Context
			for name, read := range loadingReads(nilCtx, store, "missing") {
				if err := read(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("%s with a nil context of a remembered miss returned %v, want an invalid argument", name, err)
				}
			}
			if n := load.count("missing"); n != 1 {
				t.Errorf("the load ran %d times, want once for the first read alone", n)
			}
		})
	}
}

// TestANilContextOverAStoreThatAnswersIt: the null store answers a nil context
// with a miss, and the read then waited for a load under the nil context,
// which panicked. It is refused, and nothing is loaded.
func TestANilContextOverAStoreThatAnswersIt(t *testing.T) {
	load := newCounted(value)
	store := loader.Wrap(null.New(), load.load)
	defer closeStore(t, store)

	var nilCtx context.Context
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Get with a nil context panicked: %v", r)
			}
		}()
		_, _, err = store.Get(nilCtx, "k")
	}()
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("Get with a nil context returned %v, want an invalid argument", err)
	}
	if n := load.count("k"); n != 0 {
		t.Errorf("a read with a nil context ran the load %d times", n)
	}
}

// TestANilContextOverAStoreWithoutTheReadIsUnsupported: GetString, Append
// and View refuse a read the store underneath does not offer before they look
// at the context, so over plainStore, which offers none of the three, a call
// with a nil context is refused as unsupported, and Get, which every store
// offers, as an invalid argument. Nothing is loaded.
func TestANilContextOverAStoreWithoutTheReadIsUnsupported(t *testing.T) {
	load := newCounted(value)
	store := loader.Wrap(newPlainStore(), load.load, loader.WithNegativeCache(time.Hour))
	defer closeStore(t, store)

	want := map[string]error{
		"Get":       iqkvs.ErrInvalidArgument,
		"GetString": iqkvs.ErrUnsupported,
		"Append":    iqkvs.ErrUnsupported,
		"View":      iqkvs.ErrUnsupported,
	}
	var nilCtx context.Context
	for name, read := range loadingReads(nilCtx, store, "k") {
		if err := read(); !errors.Is(err, want[name]) {
			t.Errorf("%s with a nil context returned %v, want %v", name, err, want[name])
		}
	}
	if n := load.count("k"); n != 0 {
		t.Errorf("reads with a nil context ran the load %d times", n)
	}
}

// TestAClosedLoaderReportsNoRememberedMiss: a remembered miss outlived Close,
// and a read after it reported a miss rather than the closed store.
func TestAClosedLoaderReportsNoRememberedMiss(t *testing.T) {
	for _, inner := range []struct {
		name string
		open func() iqkvs.Store
	}{
		{"memory", func() iqkvs.Store { return memory.NewBalanced(memory.Config{}) }},
		{"kvtest.Fake", func() iqkvs.Store { return kvtest.NewFake(kvtest.FakeOptions{}) }},
	} {
		t.Run(inner.name, func(t *testing.T) {
			load := newCounted(absent)
			store := loader.Wrap(inner.open(), load.load, loader.WithNegativeCache(time.Hour))
			if _, found, err := store.Get(testutil.CleanupContext(t), "missing"); err != nil || found {
				t.Fatalf("the first read: found=%v err=%v", found, err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("closing: %v", err)
			}
			for name, read := range loadingReads(testutil.CleanupContext(t), store, "missing") {
				if err := read(); !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("%s of a remembered miss after Close returned %v, want ErrClosed", name, err)
				}
			}
		})
	}
}
