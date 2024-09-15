package kvtest_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/namespace"
)

// clockAdapter lets a controllable test clock drive a store.
type clockAdapter struct{ c *kvtest.Clock }

func (a clockAdapter) Now() time.Time { return a.c.Now() }

// fileFactory builds a file store per case, each in its own directory, because
// the driver refuses a second store on one directory.
func fileFactory(clock *kvtest.Clock) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		s, err := file.Open(context.Background(), file.Config{Dir: tb.TempDir(), Clock: clockAdapter{clock}})
		if err != nil {
			tb.Fatalf("opening the file store: %v", err)
		}
		return s
	}
}

func memoryFactory(kind string, clock *kvtest.Clock) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		cfg := memory.Config{
			Clock:      clockAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		}
		if kind == "read-mostly" {
			return memory.NewReadMostly(cfg)
		}
		return memory.NewBalanced(cfg)
	}
}

// The driver report over the driver that has a backend of its own, which is
// the only store in this repository whose constructor takes a configuration
// that can be wrong.
func TestDriverReportOverDriverFile(t *testing.T) {
	clock := kvtest.NewClock()
	pkg := filepath.Join("..", "driver", "file")

	report := kvtest.DriverReport(t, kvtest.Subject{
		Name:        "file",
		Tier:        kvtest.Tier1,
		Factory:     fileFactory(clock),
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
		Package:     pkg,
		Doc:         "doc.go",
		Mapping:     "MAPPING.md",
		FuzzedElsewhere: []kvtest.FuzzedElsewhere{{
			// This driver's connection string is the generated grammar over
			// the shared parser, so the parsing item 12 asks about is fuzzed
			// where the parser lives rather than once per driver. A driver
			// that parses anything of its own owes a target of its own, and
			// the report says so beside the item.
			Package: filepath.Join("..", "..", "dsn"),
			Target:  "FuzzParseNeverPanics",
			Covers:  "the connection-string parsing this driver shares",
		}},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				return file.Open(context.Background(), file.Config{Dir: tb.TempDir()})
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoDirectory",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := file.Open(context.Background(), file.Config{})
						return storeOrNil(s), err
					},
				},
				{
					Name: "FanoutBeyondTheLimit",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := file.Open(context.Background(), file.Config{Dir: tb.TempDir(), Fanout: 9})
						return storeOrNil(s), err
					},
				},
			},
		},
	})

	if len(report.Items) != 15 {
		t.Fatalf("the report has %d items and the driver report has fifteen", len(report.Items))
	}
}

// storeOrNil keeps a typed nil pointer out of the interface, so that the check
// for the pair a constructor must never return is asking about the store rather
// than about Go's interface representation.
func storeOrNil(s *file.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}

// The same report over the two memory engines, which is the subset that needs
// no connection: every check here declares that it needs none, and the two
// items that need a backend are reported as not decided rather than as passed.
func TestDriverReportOverTheMemoryEngines(t *testing.T) {
	for _, kind := range []string{"read-mostly", "balanced"} {
		t.Run(kind, func(t *testing.T) {
			clock := kvtest.NewClock()
			report := kvtest.DriverReport(t, kvtest.Subject{
				Name:        "memory",
				Tier:        kvtest.Tier1,
				Factory:     memoryFactory(kind, clock),
				Conformance: []kvtest.Option{kvtest.WithClock(clock)},
				Package:     filepath.Join("..", "memory"),
			})
			if report.Failed() {
				t.Error("the report failed an item")
			}
		})
	}
}

// The report over the fake, which is the store a driver author reaches for
// first and the one with no package of its own to read.
//
// It ran for a while with transactions withheld, because the nested run of item
// 4 had found that namespace.Prefix neither implemented Txn nor dropped CapTxn
// from the descriptor it rebuilt, so a prefixed store over a transactional one
// advertised a capability it had no method for. The wrapper now forwards the
// transaction and scopes the keys inside it, so nothing is withheld and item 4
// runs the transaction nested, which is what it was always meant to do.
func TestDriverReportOverTheFake(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.DriverReport(t, kvtest.Subject{
		// The fake's descriptor names the package it lives in rather than a
		// backend, and the subject has to agree with the descriptor.
		Name: "kvtest",
		Tier: kvtest.TierUnstated,
		Factory: func(tb testing.TB) iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
	})
}

// The wrapper defect above, closed and kept closed: a prefixed store over a
// transactional one must either forward the transaction or stop advertising it,
// and it now forwards it, scoping the keys inside the transaction the way it
// scopes every other key.
func TestPrefixOverATransactionalStoreAgreesWithItself(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{Clock: kvtest.NewClock()})
	if !iqkvs.Inspect(inner).Capabilities.Has(iqkvs.CapTxn) {
		t.Skip("the fake no longer claims transactions, so there is nothing to prefix")
	}
	if err := iqkvs.CheckDescriptorConsistency(namespace.Prefix(inner, "ns")); err != nil {
		t.Errorf("a prefixed store over a transactional one disagrees with itself: %v", err)
	}
}

// The mapping document of the first driver to carry one, held to the store that
// is running rather than to the prose it contains.
func TestMappingDocumentMatchesDriverFile(t *testing.T) {
	store := fileFactory(kvtest.NewClock())(t)
	defer func() {
		if err := iqkvs.Close(store); err != nil {
			t.Errorf("closing: %v", err)
		}
	}()

	m := kvtest.CheckMapping(t, store, filepath.Join("..", "driver", "file", "MAPPING.md"))
	if m.Tier != kvtest.Tier1 {
		t.Errorf("the document claims %v and driver/file is a Tier 1 driver", m.Tier)
	}
}

// The shared differential target of the validation requirements, over the stores that exist
// today. A remote driver joins the list by adding one line.
func FuzzDrivers_Differential(f *testing.F) {
	kvtest.FuzzDifferential(f,
		kvtest.NamedFactory{Name: "fake", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
		}},
		kvtest.NamedFactory{Name: "read-mostly", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return memory.NewReadMostly(memory.Config{
				Clock:      clockControlAdapter{clock},
				Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})
		}},
		kvtest.NamedFactory{Name: "balanced", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return memory.NewBalanced(memory.Config{
				Clock:      clockControlAdapter{clock},
				Expiration: memory.ExpirationConfig{ClockResolution: -1},
			})
		}},
		kvtest.NamedFactory{Name: "file", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			s, err := file.Open(context.Background(), file.Config{
				Dir:   tb.TempDir(),
				Clock: clockControlAdapter{clock},
			})
			if err != nil {
				tb.Fatalf("opening the file store: %v", err)
			}
			return s
		}},
	)
}

// clockControlAdapter lets the differential run's clock drive a store.
type clockControlAdapter struct{ c kvtest.ClockControl }

func (a clockControlAdapter) Now() time.Time { return a.c.Now() }

// The shared error-mapping harness, instantiated over the classification every
// driver in this repository uses. A driver with a classifier of its own passes
// that instead, and the rules the harness enforces are the same.
func FuzzErrorMapping(f *testing.F) {
	kvtest.FuzzErrorMapping(f, kvtest.ErrorMapping{
		Driver: "reference",
		Map: func(op iqkvs.Operation, key string, value []byte, native error, sent bool) error {
			if native == nil {
				return nil
			}
			isWrite := op != iqkvs.OpGet
			return driverutil.Wrap(op, "reference", native, driverutil.Classify(native, isWrite, sent))
		},
	})
}

// The failures the error-mapping harness feeds a driver have to be told apart
// by their text, because a case that injected the same failure twice would look
// like two cases and be one. The first is a cancellation, which is the case
// the error-classification contract makes a rule about, so its position is held too.
func TestDefaultNativeErrorsAreDistinct(t *testing.T) {
	seen := map[string]bool{}
	for _, err := range kvtest.DefaultNativeErrors() {
		if err == nil {
			t.Fatal("the default native failures include nothing, which is not a failure")
		}
		if seen[err.Error()] {
			t.Errorf("two default native failures render the same: %v", err)
		}
		seen[err.Error()] = true
	}
	if !errors.Is(kvtest.DefaultNativeErrors()[0], context.Canceled) {
		t.Error("the default native failures no longer begin with a cancellation")
	}
}
