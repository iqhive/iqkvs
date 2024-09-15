package file_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestAFailedOpenReturnsNoStore holds OpenDSN and New, which return
// interfaces, to returning a nil one beside their error.
//
// Open returns a *Store, and both returned what Open returned: a refused Open's
// nil pointer inside an interface that was not itself nil, which a caller's
// `if store != nil` on a failure path reads as a store to close.
// Constructor failures must return a nil interface even without registration.
func TestAFailedOpenReturnsNoStore(t *testing.T) {
	u, err := dsn.Parse("file://" + dsnPath(t.TempDir()) + "?maxkey=-1")
	if err != nil {
		t.Fatalf("the connection string does not parse: %v", err)
	}
	store, err := file.OpenDSN(testutil.CleanupContext(t), u)
	if err == nil {
		_ = iqkvs.Close(store)
		t.Fatal("OpenDSN accepted a configuration Open refuses, so this decides nothing")
	}
	if store != nil {
		t.Errorf("OpenDSN returned a %T beside its error, which is not a nil iqkvs.Store", store)
	}

	managed, err := file.New(testutil.CleanupContext(t), file.Config{Dir: t.TempDir(), MaxKeyBytes: -1})
	if err == nil {
		_ = managed.Close()
		t.Fatal("New accepted a configuration Open refuses, so this decides nothing")
	}
	if managed != nil {
		t.Errorf("New returned a %T beside its error, which is not a nil iqkvs.ManagedStore", managed)
	}
}
