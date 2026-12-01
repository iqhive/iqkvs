package consul_test

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver against the
// Consul agent dev/integration/compose.yml pins, and skips without it.
//
// The report it writes is the evidence of that run, committed with the
// checkpoint: make verify has no container, so this test skips there and the
// file stays as the integration run left it.
func TestDriverReport(t *testing.T) {
	addr := agent(t)
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name: "consul",
		Tier: kvtest.Tier2,
		// A store that built its own client, because item 3 asks what Close
		// leaves behind, and the connections of a lent client are the
		// caller's by design; the borrowed case is the check below.
		Factory:   func(tb testing.TB) iqkvs.Store { return open(tb) },
		Borrowed:  borrowed(addr),
		Connected: true,
		Package:   ".",
		Doc:       "doc.go",
		Mapping:   "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
			Package: filepath.Join("..", "..", "dsn"),
			Target:  "FuzzParseNeverPanics",
			Covers:  "the shared connection-string parser this driver's generated grammar is read by",
		}},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				return consul.Open(context.Background(), consul.Config{Address: addr, Prefix: "iqkvs-driverreport"})
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoAddressOrClient",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := consul.Open(context.Background(), consul.Config{})
						return storeOrNil(s), err
					},
				},
				{
					Name: "AddressWithoutPort",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := consul.Open(context.Background(), consul.Config{Address: "agent.internal"})
						return storeOrNil(s), err
					},
				},
			},
			Render: func() string {
				return consul.Config{
					Address: "consul.example:8500", Token: notesToken, Prefix: "app", Datacenter: "eu1", HTTPS: true,
				}.String()
			},
			Secrets: []string{notesToken},
			Printed: func(tb testing.TB) []kvtest.Printable { return printedValues(tb, addr) },
			PrintsASecret: []kvtest.KnownLeak{{
				Name: "TheClientTheEscapeHatchReturns",
				Why: "Store.Client and Store.Unwrap return github.com/hashicorp/consul/api's own *api.Client, which keeps the api.Config " +
					"it was built from, token included, by value in an unexported field that package fmt prints as readily as an exported " +
					"one. No method in this repository can answer for a type it does not declare, and returning anything other than the " +
					"native client would defeat the escape hatch; doc.go's escape hatch section says so",
				Build: func(tb testing.TB) any { return tokenStore(tb, addr, nil).Client() },
			}},
			Logged: func(tb testing.TB, logger *slog.Logger) error {
				store, err := consul.Open(tb.Context(), consul.Config{
					Address: addr, Token: notesToken, Prefix: "iqkvs-driverreport-logged", Logger: logger,
				})
				if err != nil {
					return err
				}
				return store.Close()
			},
		},
		// Item 9 is decided by reading the runnable example, which is
		// compiled and not run: running it needs an agent behind HTTPS.
		Evidence:   exampleEvidence(),
		ReportPath: filepath.Join("testdata", "driver-report.txt"),
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// notesToken is the ACL token the printing checks look for. The dev agent
// the integration stack runs has no access control list, so it accepts any
// token and ignores it, which is what lets a store really carry one.
const notesToken = "3c9d1f2e-driver-report-acl-token"

// tokenStore opens a store carrying notesToken, with logger as its
// lifecycle logger.
func tokenStore(tb testing.TB, addr string, logger *slog.Logger) *consul.Store {
	tb.Helper()
	s, err := consul.Open(tb.Context(), consul.Config{
		Address: addr, Token: notesToken, Prefix: "iqkvs-driverreport-printed", Logger: logger,
	})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// printedValues are the values this driver builds that somebody may print,
// each from a configuration carrying the token.
func printedValues(tb testing.TB, addr string) []kvtest.Printable {
	tb.Helper()
	store := tokenStore(tb, addr, nil)
	// An error the store built itself, from a store holding the token.
	refusal := store.Set(tb.Context(), "", []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted the empty key, so there is no error here to print")
	}
	cfg := consul.Config{Address: addr, Token: notesToken, Prefix: "app", Datacenter: "eu1"}
	return []kvtest.Printable{
		{Name: "TheStore", Value: store},
		{Name: "TheStoreInsideAnotherType", Value: kvtest.Hidden(store)},
		{Name: "TheConfiguration", Value: cfg},
		{Name: "APointerToTheConfiguration", Value: &cfg},
		{Name: "TheDescriptor", Value: store.Descriptor()},
		{Name: "AnErrorTheStoreReturns", Value: refusal},
		{Name: "AnErrorTheStoreReturnsInsideAnotherType", Value: kvtest.Hidden(refusal)},
	}
}

// storeOrNil keeps a typed nil pointer out of the interface.
func storeOrNil(s *consul.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}

// borrowed opens a store over a client the caller lends, and reports whether
// that client still works after the store is closed.
func borrowed(addr string) func(testing.TB) (iqkvs.Store, func() bool) {
	return func(tb testing.TB) (iqkvs.Store, func() bool) {
		ac := api.DefaultConfig()
		ac.Address = addr
		c, err := api.NewClient(ac)
		if err != nil {
			tb.Fatalf("NewClient: %v", err)
		}
		// The client is the caller's, so its connections are the caller's to
		// close once the check is over.
		tb.Cleanup(ac.Transport.CloseIdleConnections)
		s, err := consul.Open(context.Background(), consul.Config{Client: c, Prefix: "iqkvs-driverreport-borrowed"})
		if err != nil {
			tb.Fatalf("Open: %v", err)
		}
		return s, func() bool {
			_, err := c.Status().Leader()
			return err == nil
		}
	}
}
