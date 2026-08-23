package legacy_test

import (
	"testing"

	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
)

// testKVS is interface_test.go:17-123 of the incumbent, with its assertions
// unchanged.
//
// The incumbent ran it twice: TestMemory (interface_test.go:13-15) against
// NewKVSMemory, and TestBigTable (interface_test.go:9-11) against
// NewKVSBigTable("iqtest-naas-preprod/naasbt-preprod/testing").
//
// # The Bigtable arm is ported elsewhere, and this is why
//
// That location is a live shared pre-production Bigtable instance. Section
// 30's integration hygiene rule says a test in this repository does not touch
// a shared deployment: the arm writes and deletes the keys "val", "value" and
// "count" in a table other people's work also uses, it needs credentials CI
// does not have and should not have, and it fails for whoever runs it next if
// it is interrupted between its save and its delete.
//
// So it runs against bttest, the in-memory Bigtable the client library ships,
// and it runs in dev/legacyport rather than here. This module is standard
// library only, which is the reason it redeclares the incumbent's interface
// rather than importing it, and the Bigtable arm needs the Bigtable client.
// dev/legacyport holds a reimplementation of KVSBigTable derived line by line
// from storage_bigtable.go, runs this function's assertions against it
// unchanged, and runs it through Import and back.
func testKVS(t *testing.T, table legacy.GenericKVStore) {
	t.Helper()

	if err := table.StorageSave("val", []byte("hello")); err != nil {
		t.Fatal(err)
	}

	exists, err := table.StorageExists("count")
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Error("count should not exist yet")
	}

	count, err := table.StorageIncr("count")
	if err != nil {
		t.Fatal(err)
	}

	if count != 1 {
		t.Errorf("Incorrect Count, expected %d, %d received", 1, count)
	}

	count, err = table.StorageIncr("count")
	if err != nil {
		t.Fatal(err)
	}

	if count != 2 {
		t.Errorf("Incorrect Count, expected %d, %d received", 2, count)
	}

	count, err = table.StorageDecr("count")
	if err != nil {
		t.Fatal(err)
	}

	if count != 1 {
		t.Errorf("Incorrect Count, expected %d, %d received", 1, count)
	}

	if err := table.StorageDelete("count"); err != nil {
		t.Fatal(err)
	}

	exists, err = table.StorageExists("count")
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Error("count should not exist")
	}

	exists, err = table.StorageExists("val")
	if err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Error("val should still exist")
	}

	if err := table.StorageSave("value", []byte("forPrefixScan")); err != nil {
		t.Fatal(err)
	}
	keys, err := table.StoragePrefixScan("val")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || !((keys[0] == "val" && keys[1] == "value") || (keys[0] == "value" && keys[1] == "val")) { //nolint:staticcheck // the incumbent's own line, ported unchanged
		t.Errorf("keys mismatch, expecting 'val' and 'value': %v", keys)
	}
	if err := table.StorageDelete("value"); err != nil {
		t.Fatal(err)
	}

	val, err := table.StorageLoad("val")
	if err != nil {
		t.Fatal(err)
	}
	if string(val) != "hello" {
		t.Errorf("val isn't hello: %s", val)
	}

	if err := table.StorageSave("val", []byte("goodbye")); err != nil {
		t.Fatal(err)
	}

	val, err = table.StorageLoad("val")
	if err != nil {
		t.Fatal(err)
	}
	if string(val) != "goodbye" {
		t.Errorf("val isn't goodbye: %s", val)
	}

	if err := table.StorageDelete("val"); err != nil {
		t.Fatal(err)
	}

	exists, err = table.StorageExists("val")
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Error("val should not exist")
	}
}

// TestMemory is interface_test.go:13-15, over Adapt rather than NewKVSMemory.
func TestMemory(t *testing.T) {
	testKVS(t, legacy.Adapt(memory.NewBalanced(memory.Config{})))
}

// TestTheRoundTripLosesExactlyOneThing runs the incumbent's own semantics
// through Import and then back through Adapt, which is what a migration in
// progress looks like: some call sites moved, the store has not.
//
// It is not testKVS, and the reason is the point. Import does not publish
// enumeration, because the incumbent's three backends do not agree on what a
// prefix means, so Adapt over an imported store has no Scanner to reach and
// StoragePrefixScan returns an unsupported error. Everything else survives the
// round trip unchanged. A caller that needs the incumbent's prefix scan during
// a migration calls the incumbent's interface directly, where its behaviour is
// the incumbent's problem; it does not get it back by going round twice.
func TestTheRoundTripLosesExactlyOneThing(t *testing.T) {
	g := legacy.Adapt(legacy.Import(newIncumbentMemory(nil), legacy.WithIncumbentBackend(legacy.BackendMemory)))

	if err := g.StorageSave("val", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	value, err := g.StorageLoad("val")
	if err != nil || string(value) != "hello" {
		t.Errorf("load returned %q, %v", value, err)
	}
	found, err := g.StorageExists("val")
	if err != nil || !found {
		t.Errorf("exists returned %v, %v", found, err)
	}
	n, err := g.StorageIncr("count")
	if err != nil || n != 1 {
		t.Errorf("incr returned %d, %v", n, err)
	}
	if err := g.StorageExpire("val", 3600); err != nil {
		t.Errorf("expire returned %v", err)
	}
	if err := g.StorageDelete("val"); err != nil {
		t.Errorf("delete returned %v", err)
	}

	if _, err := g.StoragePrefixScan("v"); err == nil {
		t.Error("the round trip produced a prefix scan, which Import does not publish " +
			"and Adapt therefore cannot reach; if that changed, this comment is now wrong")
	}
}
