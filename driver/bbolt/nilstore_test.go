package bbolt_test

import (
	"path/filepath"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
	"github.com/iqhive/iqkvs/dsn"
)

// TestAFailedOpenReturnsNoStore holds OpenDSN and New, which return
// interfaces, to returning a nil one beside their error.
//
// Open returns a *Store, and both returned what Open returned: a refused Open's
// nil pointer inside an interface that was not itself nil, which a caller's
// `if store != nil` on a failure path reads as a store to close.
// Constructor failures must return a nil interface even without registration.
func TestAFailedOpenReturnsNoStore(t *testing.T) {
	u, err := dsn.Parse("bbolt://" + dsnPath(filepath.Join(t.TempDir(), "bolt.db")) + "?locktimeout=-1s")
	if err != nil {
		t.Fatalf("the connection string does not parse: %v", err)
	}
	store, err := bbolt.OpenDSN(t.Context(), u)
	if err == nil {
		_ = iqkvs.Close(store)
		t.Fatal("OpenDSN accepted a configuration Open refuses, so this decides nothing")
	}
	if store != nil {
		t.Errorf("OpenDSN returned a %T beside its error, which is not a nil iqkvs.Store", store)
	}

	managed, err := bbolt.New(t.Context(), bbolt.Config{Path: t.TempDir() + "/bolt.db", LockTimeout: -1})
	if err == nil {
		_ = managed.Close()
		t.Fatal("New accepted a configuration Open refuses, so this decides nothing")
	}
	if managed != nil {
		t.Errorf("New returned a %T beside its error, which is not a nil iqkvs.ManagedStore", managed)
	}
}
