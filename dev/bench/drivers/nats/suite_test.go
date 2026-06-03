package natsbench

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// The registration and the cells have to agree about how many benchmarks a
// campaign runs; this is the direction of that check the registry cannot make.
func TestTheRegistrationCountsTheCellsThisPackageRuns(t *testing.T) {
	suite, ok := suites.Lookup("nats")
	if !ok {
		t.Fatal("no suite named nats is registered")
	}
	if suite.Cells != RegisteredCellCount() {
		t.Errorf("the registration says %d cells and this package runs %d", suite.Cells, RegisteredCellCount())
	}
}

// Both arms read back what they wrote and find nothing they did not.
func TestTheArmsAgree(t *testing.T) {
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
		if err := conn.Set(ctx, "k1xxxxxx", []byte("value")); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if n, found, err := conn.Get(ctx, "k1xxxxxx"); err != nil || !found || n != 5 {
			t.Errorf("%s read back %d bytes, found=%v, err=%v", name, n, found, err)
		}
		if _, found, err := conn.Get(ctx, "absent"); err != nil || found {
			t.Errorf("%s found a key nobody wrote: %v %v", name, found, err)
		}
		if err := client.Close(); err != nil {
			t.Errorf("%s: closing: %v", name, err)
		}
	}
}
