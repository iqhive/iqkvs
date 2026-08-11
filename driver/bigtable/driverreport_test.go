package bigtable_test

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"

	"google.golang.org/api/option"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver, against bttest
// in this process, so every check that needs a backend has one.
func TestDriverReport(t *testing.T) {
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name:      "bigtable",
		Tier:      kvtest.Tier2,
		Factory:   func(tb testing.TB) iqkvs.Store { return open(tb) },
		Connected: true,
		Package:   ".",
		Doc:       "doc.go",
		Mapping:   "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{
			{
				Package: filepath.Join("..", "..", "dsn"),
				Target:  "FuzzParseNeverPanics",
				Covers:  "the shared connection-string parser this driver's generated grammar is read by",
			},
		},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				e := server(tb)
				return bigtable.Open(context.Background(), e.config(e.newTable(tb)))
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoTable",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := bigtable.Open(context.Background(), bigtable.Config{Project: "p", Instance: "i"})
						return storeOrNil(s), err
					},
				},
				{
					Name: "FamilyWithASpace",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := bigtable.Open(context.Background(), bigtable.Config{
							Project: "p", Instance: "i", Table: "t", Family: "a family",
						})
						return storeOrNil(s), err
					},
				},
				{
					Name: "IncumbentCountersInAnotherColumn",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := bigtable.Open(context.Background(), bigtable.Config{
							Project: "p", Instance: "i", Table: "t", IncumbentCounters: true, CounterQualifier: "ctr",
						})
						return storeOrNil(s), err
					},
				},
			},
			Render: func() string {
				return bigtable.Config{
					Project: "my-project", Instance: "my-instance", Table: "my-table",
					ClientOptions: []option.ClientOption{
						option.WithAPIKey(notesAPIKey),
						option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(`{"type":"service_account","private_key":"`+notesAPIKey+`"}`)),
					},
				}.String()
			},
			Secrets: []string{notesAPIKey},
			Printed: printedValues,
			Logged: func(tb testing.TB, logger *slog.Logger) error {
				e := server(tb)
				cfg := e.config(e.newTable(tb))
				cfg.ClientOptions = []option.ClientOption{option.WithAPIKey(notesAPIKey)}
				cfg.Logger = logger
				s, err := bigtable.Open(tb.Context(), cfg)
				if err != nil {
					return err
				}
				return s.Close()
			},
		},
		// Item 9 is decided by reading the runnable example, which is
		// compiled and not run: running it needs an instance, and bttest
		// speaks neither TLS nor authentication.
		Evidence:   exampleEvidence(),
		ReportPath: filepath.Join("testdata", "driver-report.txt"),
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// notesAPIKey is the credential the printing checks look for. The emulator
// authenticates nothing, so a store carrying an API key opens against it, and
// the key is really in the store's configuration.
const notesAPIKey = "AIzaSy-driver-report-bigtable-key"

// printedValues are the values this driver builds that somebody may print,
// each from a configuration carrying the API key.
func printedValues(tb testing.TB) []kvtest.Printable {
	tb.Helper()
	store := open(tb, func(c *bigtable.Config) {
		c.ClientOptions = []option.ClientOption{option.WithAPIKey(notesAPIKey)}
	})
	// An error the store built itself, from a store holding the key.
	refusal := store.Set(tb.Context(), "", []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted the empty key, so there is no error here to print")
	}
	cfg := bigtable.Config{
		Project: "my-project", Instance: "my-instance", Table: "my-table",
		ClientOptions: []option.ClientOption{
			option.WithAPIKey(notesAPIKey),
			option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(`{"private_key":"`+notesAPIKey+`"}`)),
		},
	}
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
func storeOrNil(s *bigtable.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}
