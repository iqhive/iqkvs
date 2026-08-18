package legacyport_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	driverbigtable "github.com/iqhive/iqkvs/driver/bigtable"
	"github.com/iqhive/iqkvs/legacy"
)

// This file reimplements the incumbent's Bigtable backend, KVSBigTable, the way
// incumbent_test.go reimplements its memory backend and for the same reason:
// the real one needs apierror and iqlog, which are private, so it cannot be
// built here, and a reimplementation written by reading this repository would
// agree with it about everything. Every behaviour below is read from the
// incumbent's storage_bigtable.go and carries the line it was read from.
//
// It talks to bttest, the in-memory Bigtable the client library ships, rather
// than to the live shared instance the incumbent's own test used, which is the
// whole of the difference ported_interface_test.go recorded as a gap.

// btProject and btInstance are what the ported arm names; bttest serves any.
const (
	btProject  = "legacy-port"
	btInstance = "testing"
)

// incumbentBigtable is KVSBigTable (storage_bigtable.go:15-21).
type incumbentBigtable struct {
	conn             *grpc.ClientConn
	client           *bigtable.Client
	tableName        string
	columnFamilyName string
	columnName       string
}

// newIncumbentBigtable is NewKVSBigTableCustom (:29-73) against a bttest
// server, with the incumbent's defaults cfn and cn from NewKVSBigTable (:25).
// It provisions the table and the family as initDataModel does (:75-127),
// because the incumbent did, and bttest is the only place that is harmless.
func newIncumbentBigtable(t *testing.T, table string) *incumbentBigtable {
	t.Helper()
	srv, err := bttest.NewServer("localhost:0")
	if err != nil {
		t.Fatalf("starting bttest: %v", err)
	}
	t.Cleanup(srv.Close)
	conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := context.Background()

	admin, err := bigtable.NewAdminClient(ctx, btProject, btInstance, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	// initDataModel (:81-:124): create the table if it is not listed, then
	// the family if the table's info does not list it.
	tables, err := admin.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, name := range tables {
		found = found || name == table
	}
	if !found {
		if err := admin.CreateTable(ctx, table); err != nil {
			t.Fatal(err)
		}
	}
	if err := admin.CreateColumnFamily(ctx, table, "cfn"); err != nil {
		t.Fatal(err)
	}

	client, err := bigtable.NewClientWithConfig(ctx, btProject, btInstance,
		bigtable.ClientConfig{MetricsProvider: bigtable.NoopMetricsProvider{}}, option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return &incumbentBigtable{conn: conn, client: client, tableName: table, columnFamilyName: "cfn", columnName: "cn"}
}

// Ready is :130-:132.
func (r *incumbentBigtable) Ready() bool { return r != nil && r.client != nil }

// StorageLoad is :145-:175: the latest cell of the column, a 404 when the
// family has no cells in the row and another 404 when the column is not among
// them. The two 404s carry different subsystem strings (:164, :174), which is
// the third miss representation the legacy adapter scope's register records.
func (r *incumbentBigtable) StorageLoad(key string) ([]byte, error) {
	if !r.Ready() {
		return nil, newAPIError(500, "StorageLoad", "BigTable library not initialised")
	}
	tbl := r.client.Open(r.tableName)
	btrow, err := tbl.ReadRow(context.Background(), key, bigtable.RowFilter(bigtable.ChainFilters(
		bigtable.ColumnFilter(r.columnName), bigtable.LatestNFilter(1))))
	if err != nil {
		return nil, newAPIError(500, "KVSBigTable.StorageLoad", "ReadRow error")
	}
	btCF := btrow[r.columnFamilyName]
	if len(btCF) == 0 {
		return nil, newAPIError(404, "KVSBigTable.ColumnFamilyName", "No columns in family")
	}
	col := r.columnFamilyName + ":" + r.columnName
	for _, v := range btCF {
		if v.Column == col {
			return v.Value, nil
		}
	}
	return nil, newAPIError(404, "KVSBigTable.ColumnName", "Column not found")
}

// StorageExists is :178-:186: a load, with a 404 meaning absent.
func (r *incumbentBigtable) StorageExists(key string) (bool, error) {
	if _, err := r.StorageLoad(key); err != nil {
		if ae, ok := err.(*apiError); ok && ae.StatusHTTP() == 404 { //nolint:errorlint // apierror.Is404Error reads the code of the error it is given, unwrapped
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// StorageSave is :189-:207: one cell at the client's timestamp, with nothing
// deleted, so a key saved twice holds two cells.
func (r *incumbentBigtable) StorageSave(key string, value []byte) error {
	if !r.Ready() {
		return newAPIError(500, "StorageSave", "BigTable library not initialised")
	}
	mut := bigtable.NewMutation()
	mut.Set(r.columnFamilyName, r.columnName, bigtable.Now(), value)
	if err := r.client.Open(r.tableName).Apply(context.Background(), key, mut); err != nil {
		return newAPIError(500, "tbl.Apply", "")
	}
	return nil
}

// StorageExpire is :210-:216: never implemented.
func (r *incumbentBigtable) StorageExpire(string, int) error {
	if !r.Ready() {
		return newAPIError(500, "StorageExpire", "BigTable library not initialised")
	}
	return newAPIError(500, "", "Not implemented (Not practical with bigtable)")
}

// StorageDelete is :219-:233: the column's cells, not the row.
func (r *incumbentBigtable) StorageDelete(key string) error {
	if !r.Ready() {
		return newAPIError(500, "StorageDelete", "BigTable library not initialised")
	}
	mut := bigtable.NewMutation()
	mut.DeleteCellsInColumn(r.columnFamilyName, r.columnName)
	if err := r.client.Open(r.tableName).Apply(context.Background(), key, mut); err != nil {
		return newAPIError(500, "tbl.Apply", "")
	}
	return nil
}

// StorageIncr and StorageDecr are :236-:243.
func (r *incumbentBigtable) StorageIncr(key string) (int, error) { return r.StorageIncrX(key, 1) }
func (r *incumbentBigtable) StorageDecr(key string) (int, error) { return r.StorageIncrX(key, -1) }

// StorageIncrX is :246-:279: Bigtable's increment of the value column
// itself, decoded as a big-endian int64.
func (r *incumbentBigtable) StorageIncrX(key string, incr int) (int, error) {
	if !r.Ready() {
		return 0, newAPIError(500, "StorageIncrX", "BigTable library not initialised")
	}
	rmw := bigtable.NewReadModifyWrite()
	rmw.Increment(r.columnFamilyName, r.columnName, int64(incr))
	btrow, err := r.client.Open(r.tableName).ApplyReadModifyWrite(context.Background(), key, rmw)
	if err != nil {
		return 0, newAPIError(500, "tbl.Apply", "")
	}
	btCF := btrow[r.columnFamilyName]
	if len(btCF) == 0 {
		return 0, newAPIError(500, "KVSBigTable.StorageIncrX", "No columns in family")
	}
	col := r.columnFamilyName + ":" + r.columnName
	for _, v := range btCF {
		if v.Column == col {
			var z int64
			if err := binary.Read(bytes.NewReader(v.Value), binary.BigEndian, &z); err != nil {
				return 0, newAPIError(500, "KVSBigTable.StorageIncrX", "Unable to decode incremented value")
			}
			return int(z), nil
		}
	}
	return 0, newAPIError(500, "KVSBigTable.StorageIncrX", "Column not found")
}

// StoragePrefixScan is :283-:308: the rows under the prefix that hold the
// column, by a row range rather than a pattern.
func (r *incumbentBigtable) StoragePrefixScan(keyprefix string) ([]string, error) {
	if !r.Ready() {
		return nil, newAPIError(500, "StoragePrefixScan", "BigTable library not initialised")
	}
	col := r.columnFamilyName + ":" + r.columnName
	keys := []string{}
	err := r.client.Open(r.tableName).ReadRows(context.Background(), bigtable.PrefixRange(keyprefix),
		func(btrow bigtable.Row) bool {
			for _, v := range btrow[r.columnFamilyName] {
				if v.Column == col {
					keys = append(keys, v.Row)
					return true
				}
			}
			return true
		}, bigtable.RowFilter(bigtable.ChainFilters(bigtable.ColumnFilter(r.columnName), bigtable.LatestNFilter(1))))
	if err != nil {
		return nil, newAPIError(500, "BigTable", "")
	}
	return keys, nil
}

// apiError stands in for *apierror.APIError, as legacy/incumbent_test.go's
// does: legacy.IsIncumbentMiss reads StatusHTTP and nothing else
// (apierror/v3 apierror.go:583).
type apiError struct {
	code    int
	field   string
	message string
}

func (e *apiError) Error() string { return fmt.Sprintf("%s: %s (%d)", e.field, e.message, e.code) }

// StatusHTTP returns the code, with apierror's zero-means-500 rule.
func (e *apiError) StatusHTTP() int {
	if e == nil || e.code == 0 {
		return 500
	}
	return e.code
}

func newAPIError(code int, field, message string) error {
	return &apiError{code: code, field: field, message: message}
}

// testKVS is interface_test.go:17-123 of the incumbent with its assertions
// unchanged, the same port legacy/ported_interface_test.go holds. It is
// copied rather than shared because a test package cannot be imported; both
// copies cite the same lines, and a reviewer compares each with the source.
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

// TestBigTable is interface_test.go:9-11, over bttest rather than
// iqtest-naas-preprod/naasbt-preprod/testing. It is the arm
// ported_interface_test.go recorded as not ported, and it runs the
// incumbent's own assertions unchanged against the reimplementation above.
func TestBigTable(t *testing.T) {
	testKVS(t, newIncumbentBigtable(t, "testing"))
}

// TestBigTableMigrated runs the same assertions against a call site migrated
// in one line: legacy.Adapt over driver/bigtable, on a table laid out as the
// incumbent's was. WithNativeCounters is the one option a call site migrating
// off KVSBigTable passes, because its counters were native.
func TestBigTableMigrated(t *testing.T) {
	r := newIncumbentBigtable(t, "migrated")
	store, err := driverbigtable.Open(context.Background(), driverbigtable.Config{
		Project: btProject, Instance: btInstance, Table: "migrated",
		ClientOptions: []option.ClientOption{option.WithGRPCConn(r.conn)},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	testKVS(t, legacy.Adapt(store, legacy.WithNativeCounters()))
}

// The reimplementation is only evidence if it is the incumbent, so what the
// incumbent's own test does not reach is pinned here: a save leaves the older
// cell behind (:198-:202), a miss is a 404 (:164), and expiry always fails
// (:215).
func TestIncumbentBigtableQuirks(t *testing.T) {
	r := newIncumbentBigtable(t, "quirks")
	for _, v := range []string{"one", "two"} {
		if err := r.StorageSave("k", []byte(v)); err != nil {
			t.Fatal(err)
		}
		// bigtable.Now is in milliseconds, so two saves in one millisecond
		// write one cell twice and the second replaces the first, which the
		// incumbent did as well. The saves here are a millisecond apart so
		// that what is left is the older cell the incumbent never deleted.
		time.Sleep(2 * time.Millisecond)
	}
	row, err := r.client.Open("quirks").ReadRow(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(row["cfn"]); n != 2 {
		t.Errorf("two saves left %d cells; the incumbent deleted nothing", n)
	}
	if v, err := r.StorageLoad("k"); err != nil || string(v) != "two" {
		t.Errorf("the latest cell is %q, %v", v, err)
	}

	_, err = r.StorageLoad("absent")
	if ae, ok := err.(*apiError); !ok || ae.code != 404 || ae.field != "KVSBigTable.ColumnFamilyName" { //nolint:errorlint // the concrete type is what is being pinned
		t.Errorf("a missing row returned %v", err)
	}
	// A row with cells in the family and none in cn is filtered to nothing by
	// the read's ColumnFilter, so it reaches the first 404 (:164) as well:
	// the second (:174) needs a cfn cell that passes a filter for cn and is
	// not cfn:cn, which no row can hold.
	mut := bigtable.NewMutation()
	mut.Set("cfn", "not-cn", bigtable.Now(), []byte("x"))
	if err := r.client.Open("quirks").Apply(context.Background(), "wrongcol", mut); err != nil {
		t.Fatal(err)
	}
	_, err = r.StorageLoad("wrongcol")
	if ae, ok := err.(*apiError); !ok || ae.code != 404 || ae.field != "KVSBigTable.ColumnFamilyName" { //nolint:errorlint // the concrete type is what is being pinned
		t.Errorf("a row without the column returned %v", err)
	}
	if err := r.StorageExpire("k", 60); err == nil {
		t.Error("the incumbent's Bigtable expiry succeeded; it never did")
	}
}

// TestTheBigtableRoundTrip is TestTheRoundTripLosesExactlyOneThing over the
// Bigtable backend: the incumbent's store imported and adapted back, which is
// a migration in progress over a Bigtable table.
func TestTheBigtableRoundTrip(t *testing.T) {
	g := legacy.Adapt(legacy.Import(newIncumbentBigtable(t, "roundtrip"),
		legacy.WithIncumbentBackend(legacy.BackendBigtable)))

	if err := g.StorageSave("val", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if value, err := g.StorageLoad("val"); err != nil || string(value) != "hello" {
		t.Errorf("load returned %q, %v", value, err)
	}
	if found, err := g.StorageExists("val"); err != nil || !found {
		t.Errorf("exists returned %v, %v", found, err)
	}
	if found, err := g.StorageExists("absent"); err != nil || found {
		t.Errorf("a key nobody wrote exists: %v, %v", found, err)
	}
	for want := 1; want <= 2; want++ {
		if n, err := g.StorageIncr("count"); err != nil || n != want {
			t.Errorf("incr returned %d, %v; want %d", n, err, want)
		}
	}
	// Bigtable never had an expiry, and an imported Bigtable store has no
	// CapTTL (import.go), so the adapted call fails as the incumbent's did.
	if err := g.StorageExpire("val", 3600); err == nil {
		t.Error("expire succeeded over an imported Bigtable store")
	}
	if err := g.StorageDelete("val"); err != nil {
		t.Errorf("delete returned %v", err)
	}
	if found, err := g.StorageExists("val"); err != nil || found {
		t.Errorf("a deleted key exists: %v, %v", found, err)
	}
}
