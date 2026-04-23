package pebblebench

import (
	"context"
	"path/filepath"
	"testing"

	pdb "github.com/cockroachdb/pebble/v2"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// The registration and the cells have to agree about how many benchmarks a
// campaign runs, and the registration cannot build the cells: they are in this
// test package, which the registry cannot import. This test is the other
// direction of that check.
func TestTheRegistrationCountsTheCellsThisPackageRuns(t *testing.T) {
	suite, ok := suites.Lookup("pebble")
	if !ok {
		t.Fatal("no suite named pebble is registered")
	}
	if suite.Cells != RegisteredCellCount() {
		t.Errorf("the registration says %d cells and this package runs %d", suite.Cells, RegisteredCellCount())
	}
}

// Both arms must be two working stores in one directory, or every figure the
// cell reports is a comparison of two different things.
func TestTheTwoArmsAreTwoStoresInOneDirectory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	f := fixture(dir)

	raw, err := f.Raw(ctx)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := f.Adapter(ctx)
	if err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}

	rawConn, adapterConn := raw.Conn(), adapter.Conn()
	value := []byte("a value of sixty-four bytes is what the shape's first cell uses")
	if err := rawConn.Set(ctx, "k", value); err != nil {
		t.Fatal(err)
	}
	if err := adapterConn.Set(ctx, "k", value); err != nil {
		t.Fatal(err)
	}
	for name, conn := range map[string]harness.RemoteConn{"raw": rawConn, "adapter": adapterConn} {
		n, found, err := conn.Get(ctx, "k")
		if err != nil || !found || n != len(value) {
			t.Errorf("%s read back %d bytes, found=%v, err=%v", name, n, found, err)
		}
		if _, found, err := conn.Get(ctx, "absent"); err != nil || found {
			t.Errorf("%s found a key nobody wrote: %v %v", name, found, err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Error(err)
	}
	if err := adapter.Close(); err != nil {
		t.Error(err)
	}
	// The raw arm's directory holds the key as it was written; the adapter's
	// holds it behind the driver's prefix, which is the difference the row
	// is partly about.
	db, err := pdb.Open(filepath.Join(dir, "raw"), &pdb.Options{ReadOnly: true, Logger: silent{}})
	if err != nil {
		t.Fatalf("reopening the raw arm: %v", err)
	}
	defer db.Close()
	switch _, closer, err := db.Get([]byte("k")); {
	case err != nil:
		t.Errorf("the raw arm's key is not in its directory: %v", err)
	default:
		_ = closer.Close()
	}
}

// A handle per goroutine, which the shape requires and refuses an arm without.
func TestEveryHandleIsItsOwn(t *testing.T) {
	ctx := context.Background()
	f := fixture(t.TempDir())
	for name, open := range map[string]func(context.Context) (harness.RemoteClient, error){
		"raw": f.Raw, "adapter": f.Adapter,
	} {
		client, err := open(ctx)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		first, second := client.Conn(), client.Conn()
		if first == second {
			t.Errorf("%s answered twice with one handle", name)
		}
		if err := client.Close(); err != nil {
			t.Errorf("%s: closing: %v", name, err)
		}
	}
}

// The seam says there is no wire, which is what makes the four figures of
// section 10 absent rather than zero.
func TestTheSeamSaysThereIsNoWire(t *testing.T) {
	seam := fixture(t.TempDir()).Seam
	if !seam.NoWire {
		t.Fatal("the fixture claims a wire this backend does not have")
	}
	if seam.ComparesConnections() || seam.ComparesRoundTrips() || seam.ComparesWireBytes() {
		t.Error("a cell with no wire compares a seam figure")
	}
}
