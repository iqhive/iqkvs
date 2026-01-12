package goredis

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
)

// TestCloseReleasesTheConnectionsItOpened checks the half of the ownership rule
// that a goroutine count can only guess at.
//
// Counting goroutines says something came apart; counting the connections the
// driver itself dialled says what. The count is taken at the dial function this
// store gave the client library, which is the one seam a driver has into a pool
// that is otherwise the library's own business, and it is the count rather than
// the library's own pool statistics because a pool reports what it believes it
// holds and a leak is exactly a connection the pool has stopped believing in.
func TestCloseReleasesTheConnectionsItOpened(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if store.OpenConnections() <= 0 {
		t.Fatal("the store reports no connection after a write, so the count is not being taken")
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	if got := store.OpenConnections(); got != 0 {
		t.Errorf("Close returned with %d connection(s) still open", got)
	}
}

// TestCloseIsIdempotentAndConcurrencySafe drives the two ways a Close is called
// more than once.
//
// Both happen in ordinary programs: a deferred close beside an explicit one,
// and two goroutines shutting down together. Neither may return a second error
// and neither may release anything twice.
func TestCloseIsIdempotentAndConcurrencySafe(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store, err := Open(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { errs[i] = store.Close() })
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("close %d returned %v", i, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Errorf("a further close returned %v", err)
	}
}

// TestEveryOperationAfterCloseIsRefused decides the rule a store is held to
// after it has been released.
//
// It is one table rather than one call because the rule is about the store and
// a method that forgot the check would be the one a caller happened to use.
func TestEveryOperationAfterCloseIsRefused(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store, err := Open(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	ctx := t.Context()

	for _, row := range []struct {
		name string
		call func() error
	}{
		{"Get", func() error { _, _, err := store.Get(ctx, "k"); return err }},
		{"Set", func() error { return store.Set(ctx, "k", []byte("v")) }},
		{"SetTTL", func() error { return store.SetTTL(ctx, "k", []byte("v"), time.Minute) }},
		{"Delete", func() error { return store.Delete(ctx, "k") }},
		{"Exists", func() error { _, err := store.Exists(ctx, "k"); return err }},
		{"Touch", func() error { _, err := store.Touch(ctx, "k", time.Minute); return err }},
		{"Persist", func() error { _, err := store.Persist(ctx, "k"); return err }},
		{"GetAndTouch", func() error { _, _, err := store.GetAndTouch(ctx, "k", time.Minute); return err }},
		{"Expiration", func() error { _, err := store.Expiration(ctx, "k"); return err }},
		{"Create", func() error { _, err := store.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{}); return err }},
		{"Replace", func() error { _, err := store.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{}); return err }},
		{"Swap", func() error { _, _, err := store.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{}); return err }},
		{"Increment", func() error { _, err := store.Increment(ctx, "k", 1, 0); return err }},
		{"GetMany", func() error { _, err := store.GetMany(ctx, []string{"k"}, nil); return err }},
		{"SetMany", func() error { return store.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}) }},
		{"DeleteMany", func() error { return store.DeleteMany(ctx, []string{"k"}) }},
		{"AtomicSetMany", func() error { return store.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}) }},
		{"AtomicDeleteMany", func() error { return store.AtomicDeleteMany(ctx, []string{"k"}) }},
		{"Len", func() error { _, err := store.Len(ctx); return err }},
		{"Bytes", func() error { _, err := store.Bytes(ctx); return err }},
		{"DeletePrefix", func() error { return store.DeletePrefix(ctx, "p") }},
		{"FlushDB", func() error { return store.FlushDB(ctx) }},
		{"Ping", func() error { return store.Ping(ctx) }},
		{"Scan", func() error {
			for _, err := range store.Keys(ctx, iqkvs.ScanOptions{Limit: 1}) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			if err := row.call(); !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("a call on a closed store returned %v", err)
			}
		})
	}
}

// TestABorrowedClientOutlivesTheStoreThatBorrowedIt is the ownership rule from
// the other end.
//
// New borrows, so Close releases nothing: a caller whose client is shared with
// the rest of their program must find it exactly as they left it. The check is
// that the client still answers, because a closed one does not.
func TestABorrowedClientOutlivesTheStoreThatBorrowedIt(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	client := redis.NewClient(&redis.Options{
		Addr:                  h.server.Addr(),
		PoolSize:              1,
		MaxRetries:            noRetries,
		ContextTimeoutEnabled: true,
	})
	t.Cleanup(func() { _ = client.Close() })

	store, err := New(t.Context(), client, Config{Name: "borrowed"})
	if err != nil {
		t.Fatalf("opening a store over a borrowed client: %v", err)
	}
	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("writing through the borrowed client: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing the store: %v", err)
	}

	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Errorf("the store closed a client it had only borrowed: %v", err)
	}
	if got, err := client.Get(t.Context(), "k").Result(); err != nil || got != "v" {
		t.Errorf("the borrowed client cannot read what the store wrote: %q %v", got, err)
	}
	if got := store.OpenConnections(); got != -1 {
		t.Errorf("a store over a borrowed client reports %d connections; the caller dialled and their pool is theirs", got)
	}
}

// TestTheEscapeHatchIsTheOnePartNoCrossDriverCheckReaches decides item 14's
// escape hatch and records what it costs.
//
// Section 6 requires a native escape hatch and the toolkit finds one by
// asserting a declared interface rather than by looking for a method name,
// because Unwrap is the error chain's method on several types in the root
// module. What is particular here is what comes back: the go-redis client,
// which is a different type from the other Redis driver's hatch. That is
// unavoidable, since the hatch exists to hand back the native client and the
// native client is the one thing the two drivers do not share, and it is why
// the hatch is the one part of the surface the cross-driver comparison cannot
// cover.
func TestTheEscapeHatchIsTheOnePartNoCrossDriverCheckReaches(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	native, ok := iqkvs.Store(store).(interface{ NativeClient() any })
	if !ok {
		t.Fatal("the store does not declare the escape hatch the toolkit asserts")
	}
	client, isClient := native.NativeClient().(redis.UniversalClient)
	if !isClient {
		t.Fatalf("the escape hatch returns a %T rather than the client library's own client", native.NativeClient())
	}
	if client != store.Client() {
		t.Error("the two spellings of the hatch return different clients")
	}
	if store.Unwrap() != store.Client() {
		t.Error("Unwrap and Client return different clients, so a caller reaching for either gets a different store's connection")
	}
	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Errorf("the client the hatch returns does not work: %v", err)
	}
}
