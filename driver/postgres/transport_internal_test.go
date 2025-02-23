package postgres

import (
	"testing"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// TestTheTransportIsExportedAsTheCoreReachedIt: every mode the core's ladder
// reaches has its exported name, and the sslmode and reason come across.
func TestTheTransportIsExportedAsTheCoreReachedIt(t *testing.T) {
	for core, want := range map[sqlkv.TransportMode]TransportMode{
		sqlkv.TransportTLSVerified:   TransportTLSVerified,
		sqlkv.TransportTLSUnverified: TransportTLSUnverified,
		sqlkv.TransportPlaintext:     TransportPlaintext,
		sqlkv.TransportBorrowed:      TransportBorrowed,
		0:                            "",
	} {
		got := transportOf(sqlkv.Transport{Mode: core, SSLMode: sqlkv.SSLVerifyCA, Reason: "r"})
		if got.Mode != want || got.SSLMode != "verify-ca" || got.Reason != "r" {
			t.Errorf("%v exported as %+v", core, got)
		}
		if core != 0 && string(want) != core.String() {
			t.Errorf("%v is exported as %q", core, want)
		}
	}
}
