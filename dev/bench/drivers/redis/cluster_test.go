package redisbench

import (
	"context"
	"slices"
	"testing"

	goredisclient "github.com/redis/go-redis/v9"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// Cluster cells must name services in the integration registry and use a
// cluster-aware client: a single-node client can pass reads of its own keys.

// TestTheStackDefinesTheNodesTheClusterCellsOpen decides the first half.
//
// It reads the integration package rather than this suite's own list, because
// that package is what the compose file is held to, and a cell that skipped
// saying the stack has no cluster while the stack defines three nodes is the
// defect this test exists to prevent from coming back.
func TestTheStackDefinesTheNodesTheClusterCellsOpen(t *testing.T) {
	nodes := clusterNodes()
	if len(nodes) < 3 {
		t.Fatalf("the cluster cells open %d nodes and section 34's sweep names three", len(nodes))
	}
	defined := integration.Services()
	for _, node := range nodes {
		if !slices.Contains(defined, node) {
			t.Errorf("the cluster cells open %q and the integration service registry defines no such service", node)
		}
	}
	if len(slices.Compact(slices.Clone(nodes))) != len(nodes) {
		t.Errorf("the cluster cells open %v, which is not three distinct nodes", nodes)
	}
}

// TestTheClusterArmsKnowTheyAreOnACluster decides the second half, against the
// stack.
//
// Both arms of a cell are read, because the topology reaches them by different
// routes: the raw arm is built with the library's own cluster constructor and
// the adapter arm is a store over a client it borrows, which reads the
// deployment off that client. A standalone cell is read as well, so that the
// check fails in both directions rather than passing on any client at all.
func TestTheClusterArmsKnowTheyAreOnACluster(t *testing.T) {
	ctx := t.Context()
	for _, lib := range libraries() {
		t.Run(string(lib), func(t *testing.T) {
			for _, topology := range benchTopologies() {
				t.Run(topology, func(t *testing.T) {
					servers := benchServers(t, topology)
					want := topology == harness.RemoteCluster
					f := benchFixture(benchArms(t), lib, servers)
					for name, open := range map[string]func(context.Context) (harness.RemoteClient, error){
						harness.RemoteRawArm: f.Raw, harness.RemoteAdapterArm: f.Adapter,
					} {
						arm, err := open(ctx)
						if err != nil {
							t.Fatalf("opening the %s arm of the %s cell: %v", name, topology, err)
						}
						if got := armSpeaksToACluster(arm); got != want {
							t.Errorf("the %s arm of the %s cell speaks to a cluster: %t, and the cell is named for a topology where that is %t",
								name, topology, got, want)
						}
					}
				})
			}
		})
	}
}

// armSpeaksToACluster reports whether an arm's client has been told it is on a
// cluster, read from the client rather than from anything this suite recorded.
//
// A field of this package's own would be decided by whoever set it, which is
// the mistake the test above exists to catch, so the answer comes from the
// library: the multiplexing client reports the mode it is running in, and the
// pooling library's cluster client is a type of its own. The adapter arms are
// read through the client each store borrowed, since a store that was handed a
// cluster client groups its batches by slot and one that was not does not.
func armSpeaksToACluster(c harness.RemoteClient) bool {
	switch arm := armBehind(c).(type) {
	case *rueidisRawArm:
		return arm.client.Mode() == rueidis.ClientModeCluster
	case *goredisRawArm:
		_, cluster := arm.client.(*goredisclient.ClusterClient)
		return cluster
	case *adapterArm:
		switch store := arm.store.(type) {
		case *redis.Store:
			return store.Client().Mode() == rueidis.ClientModeCluster
		case *goredis.Store:
			_, cluster := store.Client().(*goredisclient.ClusterClient)
			return cluster
		}
	}
	return false
}

// TestAClusterBatchIsOneRequestPerNode decides what the cluster half adds to
// the table, against the stack.
//
// MGET is one command and a command reaches the node that owns its keys, so the
// batch of a cluster cell is one request per slot where the batch of a
// standalone cell is one request. That is the difference the cluster half of
// the sweep exists to price, it is what the request column of a cluster row
// carries, and a raw arm that sent the batch as one command would be refused by
// the server rather than measuring anything. The count is held to the grouping
// both drivers use, so an arm that split a batch its adapter did not is caught
// here rather than by the equivalence gate of a cell in a campaign.
func TestAClusterBatchIsOneRequestPerNode(t *testing.T) {
	ctx := t.Context()
	servers := benchServers(t, harness.RemoteCluster)
	keys := make([]string, harness.RemoteBatchSizes()[1])
	for i := range keys {
		keys[i] = harness.MakeKey(i, harness.RemoteKeyLen)
	}
	groups := len(rediswire.GroupBySlot(keys, true, redis.DefaultMaxKeysPerRequest))
	if groups < 2 {
		t.Fatalf("a batch of %d keys with no hash tag falls in %d slot group, so this check decides nothing about a cluster",
			len(keys), groups)
	}

	for _, lib := range libraries() {
		t.Run(string(lib), func(t *testing.T) {
			arm, err := benchFixture(benchArms(t), lib, servers).Raw(ctx)
			if err != nil {
				t.Fatalf("opening the raw arm: %v", err)
			}
			conn := arm.Conn()
			for _, key := range keys {
				if err := conn.Set(ctx, key, []byte("v")); err != nil {
					t.Fatalf("writing %s: %v", key, err)
				}
			}
			before := conn.Counts()
			found, _, err := conn.GetMany(ctx, keys)
			if err != nil {
				t.Fatalf("reading a batch spread over the cluster: %v", err)
			}
			if found != len(keys) {
				t.Errorf("the batch read %d of its %d keys", found, len(keys))
			}
			after := conn.Counts()
			if got := after.Requests - before.Requests; got != uint64(groups) {
				t.Errorf("the arm sent the batch as %d requests and its keys fall in %d slot groups, which is what the driver it is "+
					"compared against sends", got, groups)
			}
			if got := after.RoundTrips - before.RoundTrips; got != 1 {
				t.Errorf("the arm waited %d times for a batch it sent together, and a batch sent together is one wait", got)
			}
		})
	}
}
