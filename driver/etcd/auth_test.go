package etcd

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/version"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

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
