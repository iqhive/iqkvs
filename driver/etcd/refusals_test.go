package etcd

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/iqhive/iqkvs"
)

// countingClient builds a client that counts the requests it puts on the wire.
//
// Counting at the client is what decides the driver report item 2's last clause, that
// a call refused before it started sends nothing. Counting at the cluster would
// be better and is what the integration run does; what a unit test has is the
// interceptor the transport already offers, and it sees every request the
// client library makes including the ones it makes on its own account.
func countingClient(tb testing.TB, endpoints []string) (*clientv3.Client, *atomic.Int64) {
	tb.Helper()
	client, requests, _ := countingClientByMethod(tb, endpoints)
	return client, requests
}

// countingClientByMethod is the same client with a per-method count beside the
// total, for the tests that need to know that one portable write became exactly
// one request rather than one request and a retry.
//
// The tweaks are for the caller that has to say something about the client
// library as well as about the driver. This interceptor sits inside the
// library's own retry loop, so an attempt the library made on its own account
// is counted here and looks from the outside exactly like a driver that sent
// the same write twice; a case that must tell those apart takes the loop out
// rather than guessing which of the two it is looking at.
func countingClientByMethod(tb testing.TB, endpoints []string, tweaks ...func(*clientv3.Config)) (*clientv3.Client, *atomic.Int64, func(string) int64) {
	tb.Helper()

	var (
		requests atomic.Int64
		mu       sync.Mutex
		byMethod = map[string]int64{}
	)
	record := func(method string) {
		mu.Lock()
		byMethod[method]++
		mu.Unlock()
	}
	count := func(method string) int64 {
		mu.Lock()
		defer mu.Unlock()
		return byMethod[method]
	}
	_ = record
	cfg := clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
		DialOptions: []grpc.DialOption{
			grpc.WithChainUnaryInterceptor(func(
				ctx context.Context, method string, req, reply any,
				cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
			) error {
				requests.Add(1)
				record(method)
				return invoker(ctx, method, req, reply, cc, opts...)
			}),
			grpc.WithChainStreamInterceptor(func(
				ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
				method string, streamer grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				requests.Add(1)
				record(method)
				return streamer(ctx, desc, cc, method, opts...)
			}),
		},
	}
	for _, tweak := range tweaks {
		tweak(&cfg)
	}
	client, err := clientv3.New(cfg)
	if err != nil {
		tb.Fatalf("building a counting client: %v", err)
	}
	tb.Cleanup(func() { _ = client.Close() })
	return client, &requests, count
}

// TestNothingIsSentForACallTheDriverRefuses decides the driver report item 2 by
// counting what reached the transport rather than by reading an error.
//
// An error is what a driver returns; a request count is what it did. A driver
// that validated after sending would return the same error and would have spent
// a round trip and, on some backends, left half a request behind.
func TestNothingIsSentForACallTheDriverRefuses(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	client, requests := countingClient(t, []string{shared.Endpoint()})
	store, err := New(ctx, client, Config{Prefix: uniquePrefix(), ProbeServer: new(bool)})
	if err != nil {
		t.Fatalf("opening over a borrowed client: %v", err)
	}
	limits := iqkvs.Inspect(store).Limits

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	cases := map[string]func() error{
		"an empty key": func() error {
			return store.Set(ctx, "", []byte("v"))
		},
		"an oversized key": func() error {
			return store.Set(ctx, string(make([]byte, limits.MaxKeyBytes+1)), []byte("v"))
		},
		"an oversized value": func() error {
			return store.Set(ctx, "k", make([]byte, limits.MaxValueBytes+1))
		},
		"an over-limit indivisible batch": func() error {
			items := make([]iqkvs.SetItem, limits.MaxTxnOps+1)
			for i := range items {
				items[i] = iqkvs.SetItem{Key: string(rune('a'+i%26)) + string(rune('a'+i/26)), Value: []byte("v")}
			}
			return store.AtomicSetMany(ctx, items)
		},
		"a negative expiry": func() error {
			return store.SetWithOptions(ctx, "k", []byte("v"), iqkvs.WriteOptions{TTL: -time.Second})
		},
		"a zero expiry on SetTTL": func() error {
			return store.SetTTL(ctx, "k", []byte("v"), 0)
		},
		"a call cancelled before it started": func() error {
			return store.Set(cancelled, "k", []byte("v"))
		},
		"a scan with no limit": func() error {
			for _, err := range store.Scan(ctx, iqkvs.ScanOptions{}) {
				if err != nil {
					return err
				}
			}
			return nil
		},
		"a foreign version": func() error {
			_, err := store.CompareAndDelete(ctx, "k", iqkvs.Version{Driver: "elsewhere", Token: []byte("12345678")})
			return err
		},
	}

	for name, call := range cases {
		t.Run(name, func(t *testing.T) {
			before := requests.Load()
			if err := call(); err == nil {
				t.Fatal("the call was accepted")
			}
			if after := requests.Load(); after != before {
				t.Errorf("%d request(s) reached the transport for a call the driver refuses", after-before)
			}
		})
	}
}

// TestOperationsAfterCloseReportIt decides that a closed store refuses rather
// than failing somewhere else.
func TestOperationsAfterCloseReportIt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newHarness().open(t)
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}

	cases := map[string]func() error{
		"Get":          func() error { _, _, err := store.Get(ctx, "k"); return err },
		"Set":          func() error { return store.Set(ctx, "k", []byte("v")) },
		"Delete":       func() error { return store.Delete(ctx, "k") },
		"Exists":       func() error { _, err := store.Exists(ctx, "k"); return err },
		"Len":          func() error { _, err := store.Len(ctx); return err },
		"Clear":        func() error { return store.Clear(ctx) },
		"Increment":    func() error { _, err := store.Increment(ctx, "n", 1, 0); return err },
		"Ping":         func() error { return store.Ping(ctx) },
		"Txn":          func() error { return store.Txn(ctx, func(iqkvs.Tx) error { return nil }) },
		"GetMany":      func() error { _, err := store.GetMany(ctx, []string{"k"}, nil); return err },
		"AtomicSet":    func() error { return store.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "k"}}) },
		"DeletePrefix": func() error { return store.DeletePrefix(ctx, "p") },
	}
	for name, call := range cases {
		if err := call(); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close returned %v, want a closed store", name, err)
		}
	}

	var gotErr error
	for _, err := range store.Scan(ctx, iqkvs.ScanOptions{Limit: 1}) {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, iqkvs.ErrClosed) {
		t.Errorf("Scan after Close returned %v", gotErr)
	}
	for _, err := range store.Watch(ctx, iqkvs.WatchOptions{}) {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, iqkvs.ErrClosed) {
		t.Errorf("Watch after Close returned %v", gotErr)
	}
}

// TestAMissIsNeverAnOpError decides the error-classification contract's rule that a missing key is an
// ordinary outcome.
func TestAMissIsNeverAnOpError(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	value, found, err := store.Get(ctx, "nothing-here")
	if err != nil || found || value != nil {
		t.Errorf("a miss returned value=%q found=%v err=%v", value, found, err)
	}
	var opErr *iqkvs.OpError
	if errors.As(err, &opErr) {
		t.Errorf("a miss produced an *OpError: %v", opErr)
	}
	if err := store.Delete(ctx, "nothing-here"); err != nil {
		t.Errorf("deleting an absent key returned %v", err)
	}
	if found, err := store.Touch(ctx, "nothing-here", time.Minute); err != nil || found {
		t.Errorf("touching an absent key returned found=%v err=%v", found, err)
	}
	if found, err := store.Persist(ctx, "nothing-here"); err != nil || found {
		t.Errorf("persisting an absent key returned found=%v err=%v", found, err)
	}
	info, err := store.Expiration(ctx, "nothing-here")
	if err != nil || info.State != iqkvs.ExpirationMissing {
		t.Errorf("the expiry of an absent key is %v (err=%v)", info.State, err)
	}
}

// TestTheNativeErrorReachesErrorsAs decides that the cluster's own error is
// still in the chain, which is what lets a caller act on something this driver
// did not classify.
func TestTheNativeErrorReachesErrorsAs(t *testing.T) {
	t.Parallel()
	store := newOwnHarness(t).open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	head, err := store.Client().Get(ctx, store.native("k"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Client().Compact(ctx, head.Header.Revision); err != nil {
		t.Fatal(err)
	}

	var gotErr error
	for _, err := range store.Scan(ctx, iqkvs.ScanOptions{
		Unbounded: true,
		Cursor:    encodeCursor(head.Header.Revision-1, store.native("")),
	}) {
		if err != nil {
			gotErr = err
		}
	}
	if gotErr == nil {
		t.Fatal("an enumeration from a compacted revision succeeded")
	}
	if !errors.As(gotErr, new(*iqkvs.OpError)) {
		t.Fatalf("the failure is not an *OpError: %v", gotErr)
	}
	if !errors.Is(gotErr, ErrCompacted) {
		t.Errorf("the driver's own sentinel is not in the chain: %v", gotErr)
	}
	if !errors.Is(gotErr, rpctypes.ErrCompacted) {
		t.Errorf("the cluster's own error is not in the chain: %v", gotErr)
	}
}
