package nats_test

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver, against a
// server in this process. The store it reports on encodes its keys, which is
// the configuration the conformance suite's own keys fit.
func TestDriverReport(t *testing.T) {
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name:        "nats",
		Tier:        kvtest.Tier2,
		Factory:     (&bucketPool{}).open,
		Conformance: []kvtest.Option{kvtest.WithContract(oneMessageContract(open(t)))},
		Connected:   true,
		Package:     ".",
		Doc:         "doc.go",
		Mapping:     "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{
			{
				Package: filepath.Join("..", "..", "dsn"),
				Target:  "FuzzParseNeverPanics",
				Covers:  "the shared connection-string parser this driver's generated grammar is read by",
			},
		},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				e := server_(tb)
				return nats.Open(context.Background(), e.config(e.bucket(tb)))
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoServer",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := nats.Open(context.Background(), nats.Config{Bucket: "b"})
						return storeOrNil(s), err
					},
				},
				{
					Name: "BucketWithADot",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := nats.Open(context.Background(), nats.Config{Servers: []string{"127.0.0.1:1"}, Bucket: "a.b"})
						return storeOrNil(s), err
					},
				},
				{
					Name: "UnknownKeyEncoding",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := nats.Open(context.Background(), nats.Config{
							Servers: []string{"127.0.0.1:1"}, Bucket: "b", KeyEncoding: "hex",
						})
						return storeOrNil(s), err
					},
				},
			},
			Render: func() string {
				return nats.Config{
					Servers: []string{
						"nats-0.example:4222",
						"nats://svc:" + notesPassword + "@nats-1.example:4222",
						"tls://" + notesToken + "@nats-2.example:4222",
					},
					Bucket:   "config",
					Username: "svc",
					Password: notesPassword,
				}.String()
			},
			Secrets: []string{notesPassword, notesToken},
			Printed: printedValues,
			// Store.Conn is not declared as a value that prints a credential,
			// although it does: *nats.Conn keeps the options it was dialled
			// with, password and token included, in its exported Opts field,
			// which doc.go's escape hatch section says. Declaring it would make
			// the check print a live connection, and a live connection's
			// goroutines write the counters a printer reads, which the race
			// detector reports as the data race it is.
			Logged: func(tb testing.TB, logger *slog.Logger) error {
				store := passwordStore(tb, logger)
				return store.Close()
			},
		},
		ReportPath: filepath.Join("testdata", "driver-report.txt"),
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// The credentials the printing checks look for. The server in this process has
// no authentication configured, so it accepts any user and password and
// ignores them, which is what lets a store really carry one.
const (
	notesPassword = "driver-report-nats-password"
	notesToken    = "driver-report-nats-token"
)

// passwordStore opens a store carrying notesPassword, with logger as its
// lifecycle logger.
func passwordStore(tb testing.TB, logger *slog.Logger) *nats.Store {
	tb.Helper()
	e := server_(tb)
	cfg := e.config(e.bucket(tb))
	cfg.Username, cfg.Password, cfg.Logger = "svc", notesPassword, logger
	s, err := nats.Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// printedValues are the values this driver builds that somebody may print,
// each from a configuration carrying the credentials.
func printedValues(tb testing.TB) []kvtest.Printable {
	tb.Helper()
	store := passwordStore(tb, nil)
	// An error the store built itself, from a store holding the password.
	refusal := store.Set(tb.Context(), "", []byte("v"))
	if refusal == nil {
		tb.Fatal("a store accepted the empty key, so there is no error here to print")
	}
	cfg := nats.Config{
		Servers:  []string{"nats://svc:" + notesPassword + "@nats-1.example:4222", notesToken + "@nats-2.example:4222"},
		Bucket:   "config",
		Username: "svc",
		Password: notesPassword,
	}
	tokened := nats.Config{Servers: []string{"nats-0.example:4222"}, Bucket: "config", Token: notesToken}
	lent := cfg
	lent.Conn = store.Conn()
	return []kvtest.Printable{
		{Name: "TheStore", Value: store},
		{Name: "TheStoreInsideAnotherType", Value: kvtest.Hidden(store)},
		{Name: "TheConfiguration", Value: cfg},
		{Name: "APointerToTheConfiguration", Value: &cfg},
		{Name: "AConfigurationLendingAConnection", Value: lent},
		{Name: "AConfigurationAuthenticatingByToken", Value: tokened},
		{Name: "TheDescriptor", Value: store.Descriptor()},
		{Name: "AnErrorTheStoreReturns", Value: refusal},
		{Name: "AnErrorTheStoreReturnsInsideAnotherType", Value: kvtest.Hidden(refusal)},
	}
}

func storeOrNil(s *nats.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}

// bucketPool hands the report's checks buckets that already exist, and takes
// each back emptied when the check that used it ends.
//
// A bucket is a JetStream stream, and a stream on a server in this process
// runs goroutines of its own for as long as it exists. Item 3 counts the
// process's goroutines before a store is opened and after it is closed, so a
// factory that created a bucket per store charged the server's goroutines to
// the store and failed it for a leak that was the server's. Reusing buckets
// keeps stream creation out of the window item 3 counts, and what it counts is
// then what the store itself started and stopped.
type bucketPool struct {
	mu   sync.Mutex
	free []string
	made int
}

func (p *bucketPool) open(tb testing.TB) iqkvs.Store {
	tb.Helper()
	e := server_(tb)
	p.mu.Lock()
	var name string
	switch n := len(p.free); {
	case n > 0:
		name, p.free = p.free[n-1], p.free[:n-1]
	default:
		p.made++
		name = fmt.Sprintf("pool%d", p.made)
	}
	p.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := jetstream.KeyValueConfig{Bucket: name, History: 1, Storage: jetstream.MemoryStorage, LimitMarkerTTL: time.Minute}
	if _, err := e.js.CreateOrUpdateKeyValue(ctx, cfg); err != nil {
		tb.Fatalf("creating bucket: %v", err)
	}
	s, err := nats.Open(ctx, e.config(name))
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	tb.Cleanup(func() {
		_ = s.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if stream, err := e.js.Stream(ctx, "KV_"+name); err == nil {
			_ = stream.Purge(ctx)
		}
		p.mu.Lock()
		p.free = append(p.free, name)
		p.mu.Unlock()
	})
	return s
}
