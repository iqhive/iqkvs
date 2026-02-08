package etcd

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/api/v3/version"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// TestProbeUnderAccessControl uses the actual linked etcd3.6.6 server.
// Status requires the root role on this version, so a limited user learns
// durability from MemberList while persistent remains explicitly unknown.
func TestProbeUnderAccessControl(t *testing.T) {
	h := newOwnHarness(t)
	prefix := uniquePrefix()
	limitedUser := authenticate(t, h, prefix)

	cfg := h.config()
	cfg.Prefix = prefix
	cfg.Username = limitedUser
	cfg.Password = testPassword

	store, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("a store under access control did not open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	report := store.ProbeReport()
	if !report.Ran {
		t.Fatal("the probe did not run at all")
	}

	// The member list needs no administrator on either version, and it is
	// what decides the durability.
	if !contains(report.Answered, "MemberList") {
		t.Errorf("the diagnostic that needs no administrator was not answered: answered=%v denied=%v",
			report.Answered, report.Denied)
	}
	descriptor := iqkvs.Inspect(store)
	if descriptor.Durability != iqkvs.Fsynced {
		t.Errorf("the durability the answered member list decided is %v, want fsynced for one member", descriptor.Durability)
	}

	// The old server refuses this maintenance call to a user without root.
	if !contains(report.Denied, "Status") || contains(report.Answered, "Status") {
		t.Errorf("etcd %s did not deny Status to a user without the root role", version.Version)
	}
	if got := descriptor.SupportFor(iqkvs.CapPersistent); got != iqkvs.Unknown {
		t.Errorf("a denied Status published persistent support %v instead of unknown", got)
	}
	if !strings.Contains(descriptor.Implementation, "etcd client") {
		t.Error("the implementation does not identify the client")
	}
	if strings.Contains(descriptor.Implementation, ", cluster ") {
		t.Error("the descriptor guessed a cluster version despite the denied diagnostic")
	}

	// The store is not crippled by access control: its own keyspace is its own.
	ctx := t.Context()
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("writing as the limited user: %v", err)
	}
	if value, found, err := store.Get(ctx, "k"); err != nil || !found || string(value) != "v" {
		t.Errorf("reading back as the limited user: %q found=%v err=%v", value, found, err)
	}

	// And nothing the probe reports carries the credential, which is the
	// surface an operator reads when they are working out what a store knows.
	// None of these prints the text it is about, for the reason
	// TestProbeReportCarriesNoCredential gives: each fires exactly when that
	// text carries the credential. The field's own name is printed in the last
	// of them because the value is what is searched there, and the name is
	// what a reader needs to find it.
	for i, name := range report.Denied {
		if strings.Contains(name, testPassword) {
			t.Errorf("the name of refused diagnostic %d carries the credential; the name is %d bytes and is not printed here", i, len(name))
		}
	}
	for i, reason := range report.Errors {
		if strings.Contains(reason.Error(), testPassword) {
			t.Errorf("probe failure %d carries the credential; the message is %d bytes and is not printed here", i, len(reason.Error()))
		}
	}
	for name, value := range report.Fields {
		if strings.Contains(value, testPassword) {
			t.Errorf("the probe field %q carries the credential in its value, which is %d bytes and is not printed here", name, len(value))
		}
	}
}

// authenticate turns authentication on for a member of this test's own and
// returns the name of a user who may use one keyspace and administer nothing.
//
// The order matters and is etcd's rather than this test's: the root user has to
// exist and hold the root role before authentication can be enabled, or the
// cluster would be locked against everybody.
func authenticate(tb testing.TB, h *harness, prefix string) string {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(tb.Context()), 30*time.Second)
	defer cancel()

	admin := rawClient(tb, h.endpoints)
	const (
		rootUser    = "root"
		limitedUser = "limited"
		limitedRole = "limited"
	)

	if _, err := admin.UserAdd(ctx, rootUser, testPassword); err != nil {
		tb.Skipf("the embedded member would not take a root user: %v", err)
	}
	if _, err := admin.UserGrantRole(ctx, rootUser, "root"); err != nil {
		tb.Skipf("the embedded member would not grant the root role: %v", err)
	}
	if _, err := admin.UserAdd(ctx, limitedUser, testPassword); err != nil {
		tb.Skipf("the embedded member would not take a second user: %v", err)
	}
	if _, err := admin.RoleAdd(ctx, limitedRole); err != nil {
		tb.Skipf("the embedded member would not take a role: %v", err)
	}
	// The keyspace the store is scoped to, and nothing else. A role that could
	// read the whole keyspace would still be refused the maintenance calls, but
	// this is the shape a deployment actually has.
	start, end := prefixRange(prefix)
	if _, err := admin.RoleGrantPermission(ctx, limitedRole, start, end, clientv3.PermissionType(clientv3.PermReadWrite)); err != nil {
		tb.Skipf("the embedded member would not grant a permission: %v", err)
	}
	if _, err := admin.UserGrantRole(ctx, limitedUser, limitedRole); err != nil {
		tb.Skipf("the embedded member would not grant the role: %v", err)
	}
	if _, err := admin.AuthEnable(ctx); err != nil {
		tb.Skipf("the embedded member would not enable authentication: %v", err)
	}
	return limitedUser
}

// TestAStoreThatCannotProbeIsStillHonest is the same rule reached the other
// way, over a client the caller lent.
//
// Probing is off by default over a borrowed client, which section 4 asks for
// because the credentials are the caller's, and a store that took that default
// has verified nothing. What it must not do is publish the durability it would
// have learned.
func TestAStoreThatCannotProbeIsStillHonest(t *testing.T) {
	t.Parallel()
	client := rawClient(t, []string{shared.Endpoint()})

	store, err := New(t.Context(), client, Config{Prefix: uniquePrefix()})
	if err != nil {
		t.Fatalf("borrowing a client: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	descriptor := iqkvs.Inspect(store)
	if descriptor.Probed {
		t.Error("a store over a borrowed client probed without being asked")
	}
	if descriptor.Durability != iqkvs.DurabilityUnknown {
		t.Errorf("a store that did not probe publishes durability %v", descriptor.Durability)
	}
	if got := descriptor.SupportFor(iqkvs.CapPersistent); got != iqkvs.Unknown {
		t.Errorf("a store that did not probe publishes %v for a capability the probe decides", got)
	}
	if report := store.ProbeReport(); report.Ran {
		t.Error("the report says a probe ran over a borrowed client")
	}
	if !descriptor.Limits.ConfigDependent {
		t.Error("a store that stated none of the three unreadable facts does not mark its limits")
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapPersistent, Strict: true}); err == nil {
		t.Error("a strict requirement was met by a store that verified nothing")
	}
	// WithProbe is how a caller who does want the diagnostics over their own
	// client asks for them, which is the other half of the default.
	probed, err := New(t.Context(), client, Config{Prefix: uniquePrefix()}, WithProbe(true))
	if err != nil {
		t.Fatalf("borrowing a client and asking for a probe: %v", err)
	}
	t.Cleanup(func() { _ = probed.Close() })
	if !iqkvs.Inspect(probed).Probed {
		t.Error("a borrowed client asked to probe did not")
	}
}

// contains reports whether a diagnostic's name is in a list the probe reported.
//
// The names carry the command beside the diagnostic on the refused path, so the
// match is on the substring rather than on equality.
func contains(names []string, want string) bool {
	for _, name := range names {
		if strings.Contains(name, want) {
			return true
		}
	}
	return false
}

// TestPermissionDeniedRecognisesTheServersRefusals holds the one link between
// a server's refusal and a denied diagnostic that no running server here can
// provoke any longer.
//
// probeStatus hands a refusal to driverutil.Denied only when permissionDenied
// says it is one, and driverutil's own tests hold what a denied diagnostic
// does to the descriptor. Until etcd 3.6.14 the access-control integration
// test provoked a refused Status for real; that server admits any
// authenticated user to Status, so the refusal now arrives only from an older
// server, and this is what says it would still be read as one.
//
// Each refusal is built the way the client builds what arrives on the wire,
// through rpctypes.Error over the gRPC status the server sends, because a
// test over the sentinel value alone would pass for a classifier that never
// saw the form a real call returns.
func TestPermissionDeniedRecognisesTheServersRefusals(t *testing.T) {
	fromWire := func(c codes.Code, msg string) error { return rpctypes.Error(status.Error(c, msg)) }

	refusals := map[string]error{
		"permission denied, which is what a maintenance call returns to a user it will not admit": fromWire(
			codes.PermissionDenied, "etcdserver: permission denied"),
		"an empty user, which is what a server with authentication returns to a request without one": fromWire(
			codes.InvalidArgument, "etcdserver: user name is empty"),
		"a failed authentication": fromWire(
			codes.InvalidArgument, "etcdserver: authentication failed, invalid user ID or password"),
		"an invalid token": fromWire(
			codes.Unauthenticated, "etcdserver: invalid auth token"),
	}
	for name, err := range refusals {
		if !permissionDenied(err) {
			t.Errorf("%s is not recognised as a refusal: %v", name, err)
		}
		if wrapped := fmt.Errorf("status on 127.0.0.1:2379: %w", err); !permissionDenied(wrapped) {
			t.Errorf("%s is not recognised once wrapped, which is how a call site passes it on", name)
		}
	}

	// A failure that is not a refusal must not become one, or a store that
	// could not reach its cluster would publish the capability as refused
	// rather than report that the probe failed.
	others := map[string]error{
		"an unavailable member": fromWire(codes.Unavailable, "etcdserver: leader changed"),
		"a deadline":            context.DeadlineExceeded,
		"an error of no kind":   errors.New("connection reset by peer"),
		"no error":              nil,
	}
	for name, err := range others {
		if permissionDenied(err) {
			t.Errorf("%s is read as a refusal: %v", name, err)
		}
	}
}
