package etcd

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverutilTLSEnabled is transport security switched on and nothing else, for
// the table of fields New must refuse.
func driverutilTLSEnabled() driverutil.TLS { return driverutil.TLS{Enabled: true} }

// TestCloseLeavesNothingBehind decides the driver report item 3's leak clause with a
// leak detector rather than with a reading of the code.
//
// The goroutines a driver like this leaks are the ones nobody remembers:
// a watch's stream, a keepalive loop, a connection's reader. The detector is
// given the goroutines that were running before the store was opened, so that
// the shared cluster's own are not counted as the store's.
func TestCloseLeavesNothingBehind(t *testing.T) {
	// Not parallel: the leak detector compares the whole process's goroutines
	// against a snapshot, and another test starting a store between the two
	// would be reported as this one's leak.
	//
	// The node is this test's own and is stopped before the check, because an
	// embedded server starts goroutines of its own for every connection it
	// accepts and they live until it shuts down. Ignoring them by name would
	// mean a list of the harness's internals that goes stale; stopping the
	// server means the only goroutines left to explain are the driver's.
	node, err := startServer(fmt.Sprintf("leak-%d", prefixCounter.Add(1)), freePorts(2))
	if err != nil {
		t.Skipf("a node of this test's own would not start: %v", err)
	}
	h := &harness{endpoints: []string{node.Endpoint()}}
	ctx := t.Context()

	snapshot := goleak.IgnoreCurrent()

	store, err := Open(ctx, h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := store.SetTTL(ctx, "leased", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	// A subscription and an enumeration, which are the two things here that
	// hold something open.
	watching := make(chan struct{})
	go func() {
		defer close(watching)
		for range store.Watch(ctx, iqkvs.WatchOptions{}) {
			return
		}
	}()
	time.Sleep(200 * time.Millisecond)
	if err := store.Set(ctx, "k", []byte("w")); err != nil {
		t.Fatal(err)
	}
	<-watching

	for range store.Scan(ctx, iqkvs.ScanOptions{Limit: 1}) {
		break
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	node.close()

	// The transport tears itself down after the client's Close returns, so the
	// check is retried rather than taken once. A goroutine this driver forgot
	// to stop never goes away, so a bound this generous fails only for a real
	// leak.
	var leaked error
	for range 100 {
		leaked = goleak.Find(snapshot)
		if leaked == nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("goroutines outlived Close:\n%v", leaked)
}

// TestCloseIsIdempotentAndConcurrencySafe decides the other half of the same
// item.
func TestCloseIsIdempotentAndConcurrencySafe(t *testing.T) {
	t.Parallel()
	store, err := Open(t.Context(), newHarness().config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}

	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { errs[i] = store.Close() })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Errorf("a concurrent Close returned %v", err)
		}
	}
	if err := store.Close(); err != nil {
		t.Errorf("a fourth Close returned %v", err)
	}
}

// TestABorrowedClientSurvivesClose decides the ownership rule: New borrows, so
// Close must leave the caller holding exactly what they lent.
func TestABorrowedClientSurvivesClose(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	client := rawClient(t, []string{shared.Endpoint()})
	store, err := New(ctx, client, Config{Prefix: uniquePrefix()})
	if err != nil {
		t.Fatalf("opening over a borrowed client: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}

	if _, err := client.Get(ctx, "anything"); err != nil {
		t.Errorf("the borrowed client stopped working after the store closed it: %v", err)
	}

	// And a store that built its own client closed it.
	owned, err := Open(ctx, newHarness().config())
	if err != nil {
		t.Fatal(err)
	}
	inner := owned.Client()
	if err := owned.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := inner.Get(ctx, "anything"); err == nil {
		t.Error("a store that owned its client left it open")
	}
}

// TestCloseRevokesNoLease decides the rule Close's own documentation states: a
// lease can carry keys this store no longer knows about, so closing must not
// take them with it.
func TestCloseRevokesNoLease(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	store, err := Open(ctx, h.config(WithLeases(LeaseBucketed)))
	if err != nil {
		t.Fatal(err)
	}
	prefix := store.Prefix()
	if err := store.SetTTL(ctx, "k", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	other := h.openAt(t, prefix)
	value, found, err := other.Get(ctx, "k")
	if err != nil || !found || string(value) != "v" {
		t.Errorf("a key on a lease the closed store granted is %q (found=%v err=%v)", value, found, err)
	}
}

// TestBorrowedConfigurationRefusesWhatItCannotRead decides the other half of
// the borrowing rule: a field that describes how to dial is refused rather than
// ignored.
func TestBorrowedConfigurationRefusesWhatItCannotRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := rawClient(t, []string{shared.Endpoint()})

	for name, cfg := range map[string]Config{
		"Endpoints":        {Endpoints: []string{"etcd.example:2379"}},
		"Username":         {Username: "someone"},
		"Password":         {Password: testPassword},
		"TLS":              {TLS: driverutilTLSEnabled()},
		"DialTimeout":      {DialTimeout: time.Second},
		"KeepAlive":        {KeepAlive: time.Second},
		"AutoSyncInterval": {AutoSyncInterval: time.Second},
		"RejectOldCluster": {RejectOldCluster: true},
	} {
		switch _, err := New(ctx, client, cfg); {
		case err != nil:
			if err.Error() == "" {
				t.Errorf("New refused %s with an empty message", name)
			}
		default:
			t.Errorf("New accepted %s, which it cannot apply to a client it borrowed", name)
		}
	}

	if _, err := New(ctx, nil, Config{}); err == nil {
		t.Error("New accepted a nil client")
	}
}

// TestOpenConnectionsIsCountedAtTheDriversOwnSeam decides the section 10
// number no Store surface can answer, and the fact that a borrowed client's
// pool is the caller's.
func TestOpenConnectionsIsCountedAtTheDriversOwnSeam(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	h := newHarness()

	store, err := Open(ctx, h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if n := store.OpenConnections(); n <= 0 {
		t.Errorf("a store that has just written holds %d connections", n)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// The transport tears itself down after Close returns, so the count is
	// given a moment to settle rather than read once.
	settled := false
	for range 100 {
		if store.OpenConnections() == 0 {
			settled = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !settled {
		t.Errorf("after Close the store still holds %d connections", store.OpenConnections())
	}

	borrowed, err := New(ctx, rawClient(t, []string{shared.Endpoint()}), Config{Prefix: uniquePrefix()})
	if err != nil {
		t.Fatalf("opening over a borrowed client: %v", err)
	}
	if n := borrowed.OpenConnections(); n != -1 {
		t.Errorf("a store over a borrowed client reports %d connections, want the documented unknown", n)
	}
}
