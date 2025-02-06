package sqlkvtest

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// CheckInvariants rejects raw metadata that no legal store write could
// produce. The O1 diagnostics cover invalid life and write counters; a subject
// without Raw cannot exercise these checks.
func CheckInvariants(tb testing.TB, s Subject, st iqkvs.Store) {
	tb.Helper()
	if s.Raw == nil {
		tb.Log("sqlkvtest: the subject has no raw reach, so the oracle checks nothing")
		return
	}
	raw := s.Raw(tb, st)
	defer func() { _ = raw.Close() }()
	rows, err := raw.Rows(testutil.CleanupContext(tb))
	if err != nil {
		tb.Fatalf("sqlkvtest: reading the table: %v", err)
	}
	for i, r := range rows {
		if r.Life == 0 {
			tb.Errorf("O1: row %d has a life of zero", i)
		}
		if r.Ver < 1 {
			tb.Errorf("O1: row %d has a write counter of %d", i, r.Ver)
		}
	}
}
