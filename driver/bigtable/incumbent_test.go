package bigtable_test

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"time"

	bt "cloud.google.com/go/bigtable"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bigtable"
)

// the acceptance criteria item 20's second half: data the incumbent wrote is readable by
// this driver. The rows here are written by the client library the way the
// incumbent's storage_bigtable.go wrote them, call for call, and read
// back through a store opened with nothing but a location, which is what a
// migrated caller will do.
//
// The citations are to the incumbent's storage_bigtable.go.
func TestIncumbentRowsAreReadable(t *testing.T) {
	e := server(t)
	table := e.newTable(t) // cfn, the family NewKVSBigTable creates (:25, :118)
	raw := e.rawClient(t).Open(table)
	ctx := t.Context()

	// StorageSave (:198-:202): one cell at the client's timestamp, without
	// deleting the cells before it. A key saved three times holds three cells.
	for i, v := range []string{"first", "second", "latest"} {
		m := bt.NewMutation()
		m.Set("cfn", "cn", bt.Timestamp(int64(1_700_000_000_000_000+i*1000)), []byte(v))
		if err := raw.Apply(ctx, "session/1", m); err != nil {
			t.Fatal(err)
		}
	}
	// Bytes the incumbent never interpreted, including ones that are not UTF-8.
	opaque := []byte{0x00, 0xff, 0xfe, 'x', 0x80}
	m := bt.NewMutation()
	m.Set("cfn", "cn", bt.Now(), opaque)
	if err := raw.Apply(ctx, "blob", m); err != nil {
		t.Fatal(err)
	}
	// StorageIncrX (:253-:256): an increment of the value column itself.
	rmw := bt.NewReadModifyWrite()
	rmw.Increment("cfn", "cn", 41)
	if _, err := raw.ApplyReadModifyWrite(ctx, "hits", rmw); err != nil {
		t.Fatal(err)
	}
	// StorageDelete (:225-:226) deletes the column's cells, not the row, so a
	// deleted key's row may still hold other columns.
	m = bt.NewMutation()
	m.Set("cfn", "other", bt.Now(), []byte("not this store's"))
	m.Set("cfn", "cn", bt.Now(), []byte("gone"))
	if err := raw.Apply(ctx, "deleted", m); err != nil {
		t.Fatal(err)
	}
	m = bt.NewMutation()
	m.DeleteCellsInColumn("cfn", "cn")
	if err := raw.Apply(ctx, "deleted", m); err != nil {
		t.Fatal(err)
	}

	cfg := e.config(table)
	s, err := bigtable.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// StorageLoad (:153-:154) reads the latest cell of cn; so does Get.
	if v, found, err := s.Get(ctx, "session/1"); err != nil || !found || string(v) != "latest" {
		t.Errorf("the incumbent's latest cell read as %q, %v, %v", v, found, err)
	}
	if v, _, err := s.Get(ctx, "blob"); err != nil || string(v) != string(opaque) {
		t.Errorf("opaque bytes read as %x, %v", v, err)
	}
	// The incumbent's counter is eight big-endian bytes in the value column,
	// so an ordinary read of it returns them.
	if v, found, err := s.Get(ctx, "hits"); err != nil || !found || len(v) != 8 || binary.BigEndian.Uint64(v) != 41 {
		t.Errorf("the incumbent's counter read as %x, %v, %v", v, found, err)
	}
	if _, found, err := s.Get(ctx, "deleted"); err != nil || found {
		t.Errorf("a key the incumbent deleted read as found=%v, %v", found, err)
	}
	if found, err := s.Exists(ctx, "deleted"); err != nil || found {
		t.Errorf("a key the incumbent deleted exists: %v, %v", found, err)
	}

	// StoragePrefixScan (:294) lists the rows under a prefix that hold cn.
	var keys []string
	for k, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	if want := []string{"blob", "hits", "session/1"}; !slices.Equal(keys, want) {
		t.Errorf("the incumbent's keys scanned as %q, want %q", keys, want)
	}

	// With the default layout the counter column is not cn, so the
	// incumbent's counter is a value to this store and is refused as one.
	if _, err := s.Increment(ctx, "hits", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("incrementing the incumbent's counter in the default layout returned %v", err)
	}

	// A caller who needs to continue the incumbent's counters opens the
	// incumbent's layout, and the increment carries on from 41.
	cfg.IncumbentCounters = true
	inc, err := bigtable.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer inc.Close()
	if n, err := inc.Increment(ctx, "hits", 1, 0); err != nil || n != 42 {
		t.Errorf("continuing the incumbent's counter gave %d, %v", n, err)
	}
	// And the incumbent, reading the row as it always did, sees 42.
	row, err := raw.ReadRow(ctx, "hits", bt.RowFilter(bt.ChainFilters(bt.ColumnFilter("cn"), bt.LatestNFilter(1))))
	if err != nil {
		t.Fatal(err)
	}
	if v := row["cfn"][0].Value; binary.BigEndian.Uint64(v) != 42 {
		t.Errorf("the incumbent reads the counter as %x", v)
	}
}

// A value this driver writes is one the incumbent reads, so the two can run
// against one table during a migration.
func TestTheIncumbentReadsWhatThisDriverWrites(t *testing.T) {
	e := server(t)
	s := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := s.Set(ctx, "k", []byte("from the driver")); err != nil {
		t.Fatal(err)
	}
	raw := e.rawClient(t).Open(s.Location().Table)
	// StorageLoad's exact read (:153-:154, :161-:170).
	row, err := raw.ReadRow(ctx, "k", bt.RowFilter(bt.ChainFilters(bt.ColumnFilter("cn"), bt.LatestNFilter(1))))
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	for _, item := range row["cfn"] {
		if item.Column == "cfn:cn" {
			got = item.Value
		}
	}
	if string(got) != "from the driver" {
		t.Errorf("the incumbent reads %q", got)
	}
}
