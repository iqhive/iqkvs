package firestore_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/firestore"
	"github.com/iqhive/iqkvs/dsn"
)

// TestAFailedOpenReturnsNoStore holds OpenDSN and New, which return
// interfaces, to returning a nil one beside their error.
//
// Open returns a *Store, and returning what it returned as it stands would put
// a refused Open's nil pointer inside an interface that is not itself nil,
// which a caller's `if store != nil` on a failure path reads as a store to
// close. dev/grammars holds every registered scheme to the same rule through
// its opener. Both refusals here are Validate's, so no backend is needed.
func TestAFailedOpenReturnsNoStore(t *testing.T) {
	u, err := dsn.Parse("firestore://project/(default)/collection?opentimeout=-1s")
	if err != nil {
		t.Fatalf("the connection string does not parse: %v", err)
	}
	store, err := firestore.OpenDSN(t.Context(), u)
	if err == nil {
		_ = iqkvs.Close(store)
		t.Fatal("OpenDSN accepted a configuration Open refuses, so this decides nothing")
	}
	if store != nil {
		t.Errorf("OpenDSN returned a %T beside its error, which is not a nil iqkvs.Store", store)
	}

	managed, err := firestore.New(t.Context(), firestore.Config{ProjectID: "project", Collection: "collection", OpenTimeout: -1})
	if err == nil {
		_ = managed.Close()
		t.Fatal("New accepted a configuration Open refuses, so this decides nothing")
	}
	if managed != nil {
		t.Errorf("New returned a %T beside its error, which is not a nil iqkvs.ManagedStore", managed)
	}
}
