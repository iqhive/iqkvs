package firestore_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	vkit "cloud.google.com/go/firestore/apiv1"
	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver against the
// Firestore emulator, and skips without it.
//
// The report it writes is the evidence of that run, committed with the
// checkpoint: make verify has no emulator, so this test skips there and the
// file stays as the integration run left it.
func TestDriverReport(t *testing.T) {
	emulator(t)
	clock := kvtest.NewClock()
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name: "firestore",
		Tier: kvtest.Tier2,
		// A store that built its own client and connection, because item 3
		// asks what Close leaves behind; the lent case is Borrowed.
		Factory: func(tb testing.TB) iqkvs.Store {
			return open(tb, func(c *firestore.Config) { c.Clock = clock.Now })
		},
		Borrowed:    borrowed,
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
		Connected:   true,
		Package:     ".",
		Doc:         "doc.go",
		Mapping:     "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
			Package: filepath.Join("..", "..", "dsn"),
			Target:  "FuzzParseNeverPanics",
			Covers:  "the shared connection-string parser this driver's generated grammar is read by",
		}},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				return firestore.Open(context.Background(), config(tb))
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoCollection",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := firestore.Open(context.Background(), firestore.Config{ProjectID: "p"})
						return storeOrNil(s), err
					},
				},
				{
					Name: "CollectionNamingADocument",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := firestore.Open(context.Background(), firestore.Config{ProjectID: "p", Collection: "a/b"})
						return storeOrNil(s), err
					},
				},
				{
					Name: "EmulatorOnAnotherMachine",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := firestore.Open(context.Background(), firestore.Config{
							ProjectID: "p", Collection: "c", Emulator: "10.0.0.7:8080",
						})
						return storeOrNil(s), err
					},
				},
				{
					Name: "NativeReverseOnADatabaseWithoutIt",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						cfg := config(tb)
						cfg.ReverseScan = firestore.ReverseScanNative
						s, err := firestore.Open(context.Background(), cfg)
						return storeOrNil(s), err
					},
				},
			},
			Render: func() string {
				return secretConfiguration(notesAPIKey).String()
			},
			Secrets:     []string{notesAPIKey},
			Unreachable: unreachableStore,
			Bound:       2 * unreachableBound,
			Printed:     printedValues,
			Logged: func(tb testing.TB, logger *slog.Logger) error {
				cfg := config(tb)
				cfg.ClientOptions = []option.ClientOption{option.WithAPIKey(notesAPIKey)}
				cfg.Logger = logger
				s, err := firestore.Open(tb.Context(), cfg)
				if err != nil {
					return err
				}
				return s.Close()
			},
		},
		// Item 9 is decided by reading the runnable example, which is
		// compiled and not run: running it needs a database. Item 15's
		// acceptance, the maintainer's record, the capability matrix and the
		// release notes are files, which TestTheDriverIsAccepted reads.
		Evidence:   append(exampleEvidence(), acceptanceEvidence()),
		ReportPath: filepath.Join("testdata", "driver-report.txt"),
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// notesAPIKey is the credential the printing checks look for. The emulator
// authenticates nothing, so a store carrying an API key opens against it, and
// the key is really in the store's configuration.
const notesAPIKey = "AIzaSy-driver-report-firestore-key"

// printedValues are the values this driver builds that somebody may print,
// each from a configuration carrying the API key.
func printedValues(tb testing.TB) []kvtest.Printable {
	tb.Helper()
	store := open(tb, func(c *firestore.Config) {
		c.ClientOptions = []option.ClientOption{option.WithAPIKey(notesAPIKey)}
	})
	// An error the store built itself, from a store holding the key. The
	// empty key is a key here, so the refusal is of one too long.
	refusal := store.Set(tb.Context(), strings.Repeat("k", store.Descriptor().Limits.MaxKeyBytes+1), []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted a key longer than it publishes, so there is no error here to print")
	}
	cfg := secretConfiguration(notesAPIKey)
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

// borrowed opens a store over a client the caller lends, and reports whether
// that client still works after the store is closed.
func borrowed(tb testing.TB) (iqkvs.Store, func() bool) {
	tb.Helper()
	c := rawClient(tb)
	cfg := config(tb)
	cfg.Emulator, cfg.Client = "", c
	s, err := firestore.Open(context.Background(), cfg)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	return s, func() bool { return clientWorks(c) }
}

// clientWorks reports whether a client can still read from the emulator.
func clientWorks(c *vkit.Client) bool {
	stream, err := c.BatchGetDocuments(context.Background(), &pb.BatchGetDocumentsRequest{
		Database:  "projects/" + project + "/databases/(default)",
		Documents: []string{"projects/" + project + "/databases/(default)/documents/probe/k"},
	})
	if err != nil {
		return false
	}
	for {
		if _, err := stream.Recv(); err != nil {
			return errors.Is(err, io.EOF)
		}
	}
}

// unreachableBound is the OpenTimeout the unreachable store is given.
const unreachableBound = 500 * time.Millisecond

// unreachableStore opens a store against a listener that accepts connections
// and never answers, so that the bound on Open's checks is measured.
func unreachableStore(tb testing.TB) (iqkvs.Store, error) {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening: %v", err)
	}
	tb.Cleanup(func() { _ = listener.Close() })
	s, err := firestore.Open(tb.Context(), firestore.Config{
		ProjectID: project, Collection: newCollection(), Emulator: listener.Addr().String(), OpenTimeout: unreachableBound,
	})
	return storeOrNil(s), err
}

// storeOrNil keeps a typed nil pointer out of the interface.
func storeOrNil(s *firestore.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}
