package mysql

import (
	"testing"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// TestFlavoursAndTransportsAreNamed holds the flavours' names and the
// transport's export to the core's.
func TestFlavoursAndTransportsAreNamed(t *testing.T) {
	if flavourMySQL.String() != FlavourMySQL || flavourMariaDB.String() != FlavourMariaDB || flavour(0).String() != "unknown" {
		t.Error("a flavour is misnamed")
	}
	for core, want := range map[sqlkv.TransportMode]TransportMode{
		sqlkv.TransportTLSVerified: TransportTLSVerified, sqlkv.TransportTLSUnverified: TransportTLSUnverified,
		sqlkv.TransportPlaintext: TransportPlaintext, sqlkv.TransportBorrowed: TransportBorrowed, 0: "",
	} {
		got := transportOf(sqlkv.Transport{Mode: core, SSLMode: sqlkv.SSLRequire, Reason: "r"})
		if got.Mode != want || got.SSLMode != "require" || got.Reason != "r" {
			t.Errorf("%v exported as %+v", core, got)
		}
	}
}

// TestTheStatementsRender holds every statement, in both flavours, to the
// renderer, which refuses an unknown parameter or slot.
func TestTheStatementsRender(t *testing.T) {
	for _, f := range []flavour{flavourMySQL, flavourMariaDB} {
		sp := spec(Config{Database: "db", Table: DefaultTable, MaxValueBytes: DefaultMaxValueBytes}, f)
		if _, err := sqlkv.Render(sp.Dialect(), sp.Names, sp.SQL); err != nil {
			t.Errorf("%v: %v", f, err)
		}
	}
}
