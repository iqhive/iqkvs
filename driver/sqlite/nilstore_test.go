package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/dsn"
)

// TestAFailedOpenReturnsNoStore holds OpenDSN and New, which return
// interfaces, to returning a nil one beside their error, for the reason
// driver/bbolt's test of the same name gives.
func TestAFailedOpenReturnsNoStore(t *testing.T) {
	u, err := dsn.Parse("sqlite://" + dsnPath(filepath.Join(t.TempDir(), "kv.db")) + "?locktimeout=-1s")
	if err != nil {
		t.Fatalf("the connection string does not parse: %v", err)
	}
	store, err := sqlite.OpenDSN(t.Context(), u)
	if err == nil {
		_ = iqkvs.Close(store)
		t.Fatal("OpenDSN accepted a configuration Open refuses, so this decides nothing")
	}
	if store != nil {
		t.Errorf("OpenDSN returned a %T beside its error, which is not a nil iqkvs.Store", store)
	}

	managed, err := sqlite.New(t.Context(), sqlite.Config{Path: filepath.Join(t.TempDir(), "kv.db"), LockTimeout: -1})
	if err == nil {
		_ = managed.Close()
		t.Fatal("New accepted a configuration Open refuses, so this decides nothing")
	}
	if managed != nil {
		t.Errorf("New returned a %T beside its error, which is not a nil iqkvs.ManagedStore", managed)
	}
}
