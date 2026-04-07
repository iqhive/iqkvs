package pebble_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestDriverReport runs the fifteen-item report over this driver. Pebble is a
// library in this process, so every check that needs a backend has one and the
// report is decided here rather than in an integration run.
func TestDriverReport(t *testing.T) {
	clock := kvtest.NewClock()
	report := kvtest.DriverReport(t, kvtest.Subject{
		Name: "pebble",
		Tier: kvtest.Tier2,
		Factory: func(tb testing.TB) iqkvs.Store {
			return open(tb, func(c *pebble.Config) { c.Clock = clock })
		},
		Conformance: []kvtest.Option{kvtest.WithClock(clock)},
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
			{
				Package: filepath.Join("..", "..", "internal", "envelope"),
				Target:  "FuzzEnvelope",
				Covers:  "the record every value is stored in, which this driver decodes on every read",
			},
		},
		Construction: &kvtest.Construction{
			Valid: func(tb testing.TB) (iqkvs.Store, error) {
				return pebble.Open(context.Background(),
					pebble.Config{Dir: filepath.Join(tb.TempDir(), "db"), NoSync: true})
			},
			Invalid: []kvtest.InvalidConfig{
				{
					Name: "NoDir",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := pebble.Open(context.Background(), pebble.Config{})
						return storeOrNil(s), err
					},
				},
				{
					Name: "ReadOnlyAndNoSync",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := pebble.Open(context.Background(), pebble.Config{
							Dir: filepath.Join(tb.TempDir(), "db"), ReadOnly: true, NoSync: true,
						})
						return storeOrNil(s), err
					},
				},
				{
					Name: "NegativeMaxValue",
					Open: func(tb testing.TB) (iqkvs.Store, error) {
						s, err := pebble.Open(context.Background(), pebble.Config{
							Dir: filepath.Join(tb.TempDir(), "db"), MaxValueBytes: -1,
						})
						return storeOrNil(s), err
					},
				},
			},
		},
		// Item 9 is decided by reading the production example, which go
		// test also runs.
		Evidence:   exampleEvidence(),
		ReportPath: filepath.Join("testdata", "driver-report.txt"),
	})
	if report.Failed() {
		t.Error("the driver report failed an item")
	}
}

// storeOrNil keeps a typed nil pointer out of the interface.
func storeOrNil(s *pebble.Store) iqkvs.Store {
	if s == nil {
		return nil
	}
	return s
}
