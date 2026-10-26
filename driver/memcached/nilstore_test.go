package memcached_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/memcached"
	"github.com/iqhive/iqkvs/dsn"
)

// TestAFailedOpenReturnsNoStore holds OpenDSN to returning a nil iqkvs.Store
// beside its error.
//
// This driver's Open returns its own Store interface rather than a *Store, so
// it never had the defect the other drivers had, a nil pointer inside an
// interface that is not itself nil; this keeps it that way. dev/grammars holds
// every registered scheme to the same rule through its opener.
func TestAFailedOpenReturnsNoStore(t *testing.T) {
	u, err := dsn.Parse("memcached://127.0.0.1:1?dialtimeout=-1s")
	if err != nil {
		t.Fatalf("the connection string does not parse: %v", err)
	}
	store, err := memcached.OpenDSN(t.Context(), u)
	if err == nil {
		_ = iqkvs.Close(store)
		t.Fatal("OpenDSN accepted a configuration Open refuses, so this decides nothing")
	}
	if store != nil {
		t.Errorf("OpenDSN returned a %T beside its error, which is not a nil iqkvs.Store", store)
	}
}
