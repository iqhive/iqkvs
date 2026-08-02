package skeleton_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/examples/driver-skeleton/skeleton"
	"github.com/iqhive/iqkvs/kvtest"
)

// open is the factory every test here uses: a fresh store, closed when the
// test ends.
func open(tb testing.TB) iqkvs.Store {
	tb.Helper()
	s, err := skeleton.Open(context.Background(), skeleton.Config{})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// The conformance suite runs every case the descriptor's capabilities buy.
// When a driver advertises a new capability, the suite starts testing it
// without anybody editing this test.
func TestConformance(t *testing.T) {
	kvtest.Conformance(t, open)
}

// The mapping document is held to the running store.
func TestMapping(t *testing.T) {
	kvtest.CheckMapping(t, open(t), "MAPPING.md")
}

// The fifteen-item report of the driver report, which is the definition of done a
// driver is held to.
//
// Package is left empty on purpose, and a copy of this test sets it to ".".
// The skeleton lives inside this repository's examples module, and the checks
// that read a driver's module — its benchmarks, its place in the workspace and
// the compatibility manifest, its fuzz targets — would read that module's
// documents and judge the examples as a driver. Left empty, the report says
// those checks did not run and why, which is what it says for any driver it
// cannot read, and a driver in its own module gets them.
func TestDriverReport(t *testing.T) {
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name:      "skeleton",
		Tier:      kvtest.TierCommunity,
		Factory:   open,
		Connected: true,
		Doc:       "doc.go",
		Mapping:   "MAPPING.md",
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				return skeleton.Open(context.Background(), skeleton.Config{})
			},
			Invalid: []kvtest.InvalidConfig{{
				Name: "NegativeMaxValue",
				Open: func(tb testing.TB) (iqkvs.Store, error) {
					s, err := skeleton.Open(context.Background(), skeleton.Config{MaxValueBytes: -1})
					if s == nil {
						return nil, err
					}
					return s, err
				},
			}},
		},
		ReportPath: "testdata/driver-report.txt",
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// A miss is an ordinary outcome, not an error.
func TestAMissIsNotAnError(t *testing.T) {
	v, found, err := open(t).Get(t.Context(), "absent")
	if v != nil || found || err != nil {
		t.Fatalf("a miss returned (%q, %v, %v)", v, found, err)
	}
}

// After Close, every operation says so, and Close says nothing the second time.
func TestClosedIsClosed(t *testing.T) {
	s, err := skeleton.Open(t.Context(), skeleton.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close returned %v", err)
	}
	if err := s.Set(t.Context(), "k", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Set after Close returned %v", err)
	}
}
