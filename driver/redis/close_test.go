package redis

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

// TestCloseReleasesTheConnectionsItOpened checks the half of the ownership rule
// that a goroutine count can only guess at.
//
// Counting goroutines says something came apart; counting the connections the
// driver itself dialled says what. The count is taken at the dial function this
// store gave the client library, which is the one seam a driver has into a pool
// that is otherwise the library's own business.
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

// TestCloseWithOperationsInFlightReleasesEverything is the same rule under the
// race it exists for.
//
// The client library's own Close waits for the calls in flight and then
// releases what it holds, and it can return while a connection is still open
// with its background loops parked on it. A store whose Close has returned has
// released its resources, so this asserts the stronger thing: when Close
// returns, nothing this driver dialled is still open.
func TestCloseWithOperationsInFlightReleasesEverything(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Every outcome is acceptable except a panic or a hang: an
				// operation racing Close either happens or is refused.
				_ = store.Set(ctx, "in-flight", []byte("v"))
				_, _, _ = store.Get(ctx, "in-flight")
			}
		})
	}
	time.Sleep(5 * time.Millisecond)

	if err := store.Close(); err != nil {
		t.Errorf("closing with operations in flight returned %v", err)
	}
	if got := store.OpenConnections(); got != 0 {
		t.Errorf("Close returned with %d connection(s) still open", got)
	}
	close(stop)
	wg.Wait()

	// And the store is closed for everybody afterwards.
	if err := store.Set(context.Background(), "k", []byte("v")); !isClosed(err) {
		t.Errorf("a write after Close returned %v, want a closed error", err)
	}
}

// isClosed reports whether an error is the one a closed store returns.
func isClosed(err error) bool { return errors.Is(err, iqkvs.ErrClosed) }

// TestCloseIsIdempotentAndConcurrencySafe is the rest of the driver report's third
// item, stated against the concrete type.
func TestCloseIsIdempotentAndConcurrencySafe(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	var wg sync.WaitGroup
	errs := make([]error, 8)
	start := make(chan struct{})
	for i := range errs {
		wg.Go(func() {
			<-start
			errs[i] = store.Close()
		})
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent Close number %d returned %v", i, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Errorf("a further Close returned %v", err)
	}
}

// TestABorrowedClientIsLeftAlone is the mechanisable half of the ownership rule.
//
// New borrows, so Close must leave the caller holding exactly what they lent.
// The connection count is the caller's too, which is why a borrowed store
// reports minus one rather than a number about somebody else's pool.
func TestABorrowedClientIsLeftAlone(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{h.server.Addr()},
		ForceSingleClient: true,
		DisableCache:      true,
	})
	if err != nil {
		t.Fatalf("building a client to lend: %v", err)
	}
	t.Cleanup(client.Close)

	store, err := New(t.Context(), client, Config{Name: "borrowed"})
	if err != nil {
		t.Fatalf("opening over a borrowed client: %v", err)
	}
	if got := store.OpenConnections(); got != -1 {
		t.Errorf("a borrowed store counts %d connections; the pool is the caller's", got)
	}
	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("writing through a borrowed client: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing a store over a borrowed client: %v", err)
	}
	if err := client.Do(t.Context(), client.B().Ping().Build()).Error(); err != nil {
		t.Errorf("Close closed a client it had only borrowed: %v", err)
	}
	// And the store itself is closed, so the caller's client is not a way back
	// into a store that has been released.
	if err := store.Set(t.Context(), "k", []byte("v")); !isClosed(err) {
		t.Errorf("a write after Close returned %v, want a closed error", err)
	}
}
