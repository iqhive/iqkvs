package bigtablebench

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// The registration and the cells have to agree about how many benchmarks a
// campaign runs; this is the direction of that check the registry cannot make.
func TestTheRegistrationCountsTheCellsThisPackageRuns(t *testing.T) {
	suite, ok := suites.Lookup("bigtable")
	if !ok {
		t.Fatal("no suite named bigtable is registered")
	}
	if suite.Cells != RegisteredCellCount() {
		t.Errorf("the registration says %d cells and this package runs %d", suite.Cells, RegisteredCellCount())
	}
}

// Both arms read back what they wrote, find nothing they did not, and count
// one request and one connection for it at the transport.
func TestTheArmsCountAtTheTransport(t *testing.T) {
	ctx := context.Background()
	f := fixture(t)
	for name, open := range map[string]func(context.Context) (harness.RemoteClient, error){
		"raw": f.Raw, "adapter": f.Adapter,
	} {
		client, err := open(ctx)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		conn := client.Conn()
		value := []byte("a value of sixty-four bytes is what the shape's first cell uses")
		if err := conn.Set(ctx, "k", value); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if n, found, err := conn.Get(ctx, "k"); err != nil || !found || n != len(value) {
			t.Errorf("%s read back %d bytes, found=%v, err=%v", name, n, found, err)
		}
		if _, found, err := conn.Get(ctx, "absent"); err != nil || found {
			t.Errorf("%s found a key nobody wrote: %v %v", name, found, err)
		}
		if found, bytes, err := conn.GetMany(ctx, []string{"k", "absent"}); err != nil || found != 1 || bytes != len(value) {
			t.Errorf("%s batch found %d keys and %d bytes, %v", name, found, bytes, err)
		}
		counts := conn.Counts()
		if counts.RoundTrips != 4 || counts.Requests != 4 {
			t.Errorf("%s counted %d round trips and %d requests for four operations", name, counts.RoundTrips, counts.Requests)
		}
		if got := client.Transport().Connections; got != 1 {
			t.Errorf("%s dialled %d connections", name, got)
		}
		if err := client.Close(); err != nil {
			t.Errorf("%s: closing: %v", name, err)
		}
	}
}

// The seam compares round trips and connections and not bytes, for the reason
// the package documentation gives.
func TestTheSeam(t *testing.T) {
	seam := fixture(t).Seam
	if !seam.ComparesRoundTrips() || !seam.ComparesConnections() || seam.ComparesWireBytes() {
		t.Errorf("the seam compares round trips %v, connections %v, bytes %v",
			seam.ComparesRoundTrips(), seam.ComparesConnections(), seam.ComparesWireBytes())
	}
}
