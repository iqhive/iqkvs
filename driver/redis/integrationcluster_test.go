package redis

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// The tables that need more than one node.
//
// Everything this driver does about a cluster was written before there was a
// cluster to write it against, and the in-process runs decide the half of it
// that is arithmetic: which slot a key falls in, which keys may travel in one
// command, how many commands a batch becomes and how a walk over the node set
// is assembled. What none of them decide is routing, because routing needs
// somewhere for a command to go wrong: an emulator answering CLUSTER SLOTS as
// one node owning every slot accepts every command whatever this driver thought
// about it, so a driver that grouped a batch by the wrong key, or sent a
// command to the wrong node, or followed no redirection at all would pass every
// one of them.
//
// The cluster in dev/integration/compose.yml is what makes the difference
// visible, and the visible difference is a MOVED reply. Each of these tables
// asks its question in a way that a single node cannot answer by accident: the
// keys are chosen so that they land on different nodes, and the node holding
// each one is established by asking each node directly rather than by reading a
// topology this driver also reads.
//
// One thing these tables deliberately do not do is change the cluster. Moving a
// slot would decide the last two claims the scan descriptor makes, MayMiss and
// MayDuplicate, and it would also reconfigure a deployment that this process
// shares with whatever else is pointed at it. What a slot migration decides is
// recorded as owed in MAPPING.md rather than taken here.

// integrationClusterSeeds returns the seeds of the three-node cluster, or
// skips.
//
// The skip is the same shape as the one on the server matrix and is here for
// the same reason: no test may reach a backend without passing through it, and
// an ordinary run of this package waits on nothing.
func integrationClusterSeeds(tb testing.TB) []string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a container", integrationEnabled)
	}
	raw := os.Getenv(integrationClusterVar)
	if raw == "" {
		tb.Skipf("%s is unset, so the cluster tables have no cluster to run against", integrationClusterVar)
	}
	var seeds []string
	for entry := range strings.SplitSeq(raw, ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			seeds = append(seeds, entry)
		}
	}
	if len(seeds) < 2 {
		tb.Fatalf("%s names %d address, and a table that cannot tell one node from another decides nothing about routing; the stack publishes three",
			integrationClusterVar, len(seeds))
	}
	return seeds
}

// integrationClusterConfig is what a cluster store in these tables is opened
// with.
func integrationClusterConfig(seeds []string) Config {
	return Config{
		Addrs:               seeds,
		Cluster:             true,
		Name:                "integration-cluster",
		HealthTimeout:       10 * time.Second,
		DialTimeout:         2 * time.Second,
		WriteTimeout:        10 * time.Second,
		PipelineConnections: 1,
	}
}

// openIntegrationCluster opens a store over the whole cluster and closes it
// when the test ends.
func openIntegrationCluster(tb testing.TB, seeds []string) *Store {
	tb.Helper()
	store, err := Open(tb.Context(), integrationClusterConfig(seeds))
	if err != nil {
		tb.Fatalf("opening a store against the cluster: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the cluster store: %v", err)
		}
	})
	return store
}

// openIntegrationNode opens a store against one node of the cluster with
// cluster mode off, which is how these tables see a redirection.
//
// A store in cluster mode never shows a caller a MOVED, because following one
// is what a cluster client is for. A store that is not in cluster mode is a
// plain connection to whichever node it was given, so it reports the
// redirection instead of acting on it, and that is the only way a test in this
// process can tell which node holds a key without reading the same topology the
// driver reads.
func openIntegrationNode(tb testing.TB, addr string) *Store {
	tb.Helper()
	store, err := Open(tb.Context(), Config{
		Addrs:               []string{addr},
		Name:                "integration-cluster-node",
		HealthTimeout:       5 * time.Second,
		DialTimeout:         2 * time.Second,
		WriteTimeout:        10 * time.Second,
		PipelineConnections: 1,
	})
	if err != nil {
		tb.Fatalf("opening a store against the cluster node at %s: %v", addr, err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the store against the cluster node: %v", err)
		}
	})
	return store
}

// integrationClusterSweep removes a table's own prefix from the cluster.
//
// It is the rule a shared backend needs, and on a cluster it is also a check:
// a prefix removal walks every primary, so a sweep that left keys behind on a
// node the walk missed would show up as the next run finding them.
func integrationClusterSweep(tb testing.TB, store *Store, prefix string) {
	tb.Helper()
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(tb.Context()), integrationSweepTimeout)
		defer cancel()
		if err := store.DeletePrefix(ctx, prefix); err != nil {
			tb.Errorf("removing this run's prefix from the cluster: %v", err)
		}
	})
}

// movedReply reports whether an error is a node saying the key belongs
// somewhere else.
//
// The text rather than a type, because what a redirection is at this level is
// the server's own reply and this driver deliberately does not model one: it
// classifies it and passes it on. The prefix is the protocol's.
func movedReply(err error) bool {
	return err != nil && strings.Contains(err.Error(), "MOVED ")
}

// integrationClusterKeys returns keys that land on different nodes, grouped by
// the node that holds each of them.
//
// The grouping is established by asking, rather than by computing. This
// driver's own slot arithmetic is what the grouping would otherwise come from,
// and a table that used it to decide where a key should be and then checked
// that the key was there would be comparing this driver with itself. So every
// key is written through the cluster store and then read from each node in turn
// with cluster mode off: exactly one node answers it and the rest answer MOVED,
// and the one that answered is the node that holds it.
//
// The keys of one node share one hash tag, which is what makes a batch over the
// result worth running. A cluster is grouped by slot rather than by node, so a
// batch of keys with one tag each is a batch of one-key groups and putting the
// answers back in the caller's order is the identity: a driver that returned
// them in the order the groups came back would pass. Several keys per tag makes
// each group several keys wide and, once the nodes are interleaved, puts each
// group at positions that are not adjacent, which is the arrangement a lost
// ordering shows up in.
//
// It returns at least perNode keys on every node or fails. A table that ran
// with every key on one node would pass on a driver that ignored the topology
// entirely, which is the failure these tables exist to catch.
func integrationClusterKeys(t *testing.T, store *Store, nodes map[string]*Store, prefix string, perNode int) map[string][]string {
	t.Helper()
	ctx := t.Context()
	held := make(map[string][]string, len(nodes))

	// The counter runs until every node has enough or until the bound below,
	// which is generous: the slots of a few dozen tags cover three roughly
	// equal shards many times over.
	for attempt := range 256 {
		if enough(held, nodes, perNode) {
			break
		}
		group := make([]string, 0, perNode)
		for i := range perNode {
			key := fmt.Sprintf("%s{tag%d}/key%d", prefix, attempt, i)
			if err := store.Set(ctx, key, []byte(key)); err != nil {
				t.Fatalf("writing a key through the cluster store: %v", err)
			}
			group = append(group, key)
		}

		// Every key of the group is located, not just the first. Keys sharing
		// a tag are meant to be on one node, and that is a claim about the
		// deployment rather than a convenience: the same-slot rule this driver
		// enforces is worth nothing if the server does not honour the tag.
		owner := ""
		for _, key := range group {
			at := integrationNodeHolding(t, nodes, key)
			if owner == "" {
				owner = at
				continue
			}
			if at != owner {
				t.Fatalf("two keys with one hash tag are on different nodes, %s and %s, so a hash tag does not mean on this cluster what the same-slot rule assumes", owner, at)
			}
		}
		held[owner] = append(held[owner], group...)
	}

	if !enough(held, nodes, perNode) {
		t.Fatalf("the tags reached %d of the %d nodes with %d keys each; a table whose keys are all on one node would pass on a driver that ignores the topology",
			len(held), len(nodes), perNode)
	}
	return held
}

// integrationNodeHolding returns the address of the one node that answers a
// key, failing when none does or more than one does.
func integrationNodeHolding(t *testing.T, nodes map[string]*Store, key string) string {
	t.Helper()
	owner := ""
	for addr, node := range nodes {
		value, found, err := node.Get(t.Context(), key)
		switch {
		case movedReply(err):
			continue
		case err != nil:
			t.Fatalf("reading a key from the node at %s with cluster mode off: %v", addr, err)
		case !found:
			t.Fatalf("the node at %s answered a key it does not hold with a miss rather than a redirection, so this table cannot tell the two apart", addr)
		case string(value) != key:
			t.Fatalf("the node at %s holds %d bytes under a key the cluster store wrote %d bytes under", addr, len(value), len(key))
		}
		if owner != "" {
			t.Fatalf("two nodes, %s and %s, both answered one key, so the cluster's slots overlap and nothing below decides anything", owner, addr)
		}
		owner = addr
	}
	if owner == "" {
		t.Fatalf("every node redirected a key the cluster store had just written, so the write did not go where the reads were sent")
	}
	return owner
}

// enough reports whether every node has at least the wanted number of keys.
func enough(held map[string][]string, nodes map[string]*Store, perNode int) bool {
	if len(held) < len(nodes) {
		return false
	}
	for _, keys := range held {
		if len(keys) < perNode {
			return false
		}
	}
	return true
}

// integrationClusterNodes opens one plain store per seed.
func integrationClusterNodes(tb testing.TB, seeds []string) map[string]*Store {
	tb.Helper()
	nodes := make(map[string]*Store, len(seeds))
	for _, addr := range seeds {
		nodes[addr] = openIntegrationNode(tb, addr)
	}
	return nodes
}

// TestIntegrationTheClusterMappingHolds runs the portable contract against the
// three-node cluster.
//
// It is the clause 3.3c owed and could not discharge, because the cluster it
// was written for was not in dev/integration/compose.yml. The suite is the same
// one every other backend runs, and what makes it worth running again here is
// that a cluster refuses things a single node accepts: a multi-key command
// whose keys are not in one slot, and any command sent to the node that does
// not own its key.
//
// Two things about it are not what they were when it was written, and both were
// found by running it.
//
// The factory opens a store per case rather than sharing one. The suite closes
// the store it is given, so the shared store this table used to build was
// closed by the first case to finish and every case after it reported a closed
// store instead of whatever it was checking. That is what the table did on its
// first run against a real cluster: one pass, one skip and forty-odd failures,
// all of them "store is closed". A table written for a backend that does not
// exist is a table nothing has run.
//
// The keyspace it is given is one hash slot, which the braces around the row's
// prefix are what asks for. The suite's indivisible-batch case writes two keys
// of its own choosing, "a" and "b", which fall in different slots; a cluster
// commits a command within one slot and this driver refuses a batch that spans
// two, so the case fails against any keyspace wider than a slot. kvtest.Contract
// carries the store's Atomicity and the case does not read it, so a store whose
// atomicity is MultiKeyScoped cannot be handed a wider keyspace than its scope
// and still pass. Putting the whole run inside one slot is what a caller who
// wanted indivisible batches on a cluster would do, and it is the reading the
// mapping document already states.
//
// What that costs is that this run reaches one node, so the routing, the
// grouping across nodes, the per-node enumeration and the refusal are decided
// by the tables below rather than by this one.
func TestIntegrationTheClusterMappingHolds(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	// The braces are a hash tag, which is the deployment's own way of saying
	// that these keys belong together: every key under this prefix has the same
	// tag, so every key is in one slot and on one node.
	scope := "{" + kvtest.UniquePrefix(t) + "}"
	cfg := integrationClusterConfig(seeds)

	factory := func(tb testing.TB) iqkvs.Store {
		store, err := Open(tb.Context(), cfg)
		if err != nil {
			tb.Fatalf("opening a store against the cluster: %v", err)
		}
		// The inner prefix goes after the closing brace, so it varies the key
		// and not the tag: a store per case, all of them in one slot.
		return namespace.Prefix(store, scope+kvtest.UniquePrefix(tb))
	}
	kvtest.Conformance(t, factory)

	// A store of its own for the sweep, because the stores the suite was given
	// are closed by the time this runs.
	integrationClusterSweep(t, openIntegrationCluster(t, seeds), scope)
}

// TestIntegrationTheServersOwnSlotArithmeticAgreesWithThisRepositorys is the
// check that the arithmetic is the protocol's rather than this repository's
// reading of it.
//
// The slot decides which keys may travel in one command, so it decides how many
// requests a batch becomes and which node each of them reaches. Both Redis
// drivers compute it from one copy in internal/rediswire, and until now that
// copy was held to the design's published check value and to itself. A
// cluster will compute the same number on request, so the two can be compared
// directly, and a disagreement here would be a driver splitting batches the
// server would not have split.
//
// The keys are the awkward ones rather than the ordinary ones: an empty tag, a
// tag containing a brace, a tag that is never closed, a key that is all tag,
// and bytes above the ASCII range. Those are the cases the hash tag rule reads
// oddly for and the cases a reimplementation gets wrong.
func TestIntegrationTheServersOwnSlotArithmeticAgreesWithThisRepositorys(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	client := store.Client()

	for _, key := range []string{
		"plain",
		"{tag}suffix",
		"prefix{tag}suffix",
		"{}braces",
		"{",
		"}{",
		"{{nested}}",
		"{unclosed",
		"{tag}",
		"a{b}c{d}e",
		"tag{}",
		"\xc3\xa9\xc3\xa8",
		"iqkvs/integration/{shard-7}/key",
		strings.Repeat("k", 200) + "{t}",
	} {
		t.Run(fmt.Sprintf("%q", key), func(t *testing.T) {
			answered, err := client.Do(t.Context(),
				client.B().ClusterKeyslot().Key(key).Build()).AsInt64()
			if err != nil {
				t.Fatalf("asking the cluster which slot it puts this key in: %v", err)
			}
			if got := int64(slotOf(key)); got != answered {
				t.Errorf("this repository puts the key in slot %d and the cluster puts it in slot %d, so a batch this driver groups is not a batch the server would accept",
					got, answered)
			}
		})
	}
}

// TestIntegrationEveryKeyReachesTheNodeThatOwnsIt is the routing claim, which
// nothing before today could decide.
//
// A command reaches the node that owns its keys. In process that is unfalsifiable,
// because the emulator owns every slot; here each key is written through the
// cluster store and then looked for on every node with cluster mode off, and
// the claim is that exactly one node has it and that node is the one the slot
// arithmetic names. A driver that sent every command to its first seed would
// still pass the in-process runs and fails this on the second key.
//
// The last part is the one worth stating separately: the node the key is on is
// compared with the node the slot arithmetic predicts, using the topology the
// cluster itself publishes. The first half says the routing works; the second
// says it works for the reason this driver thinks it does.
func TestIntegrationEveryKeyReachesTheNodeThatOwnsIt(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	nodes := integrationClusterNodes(t, seeds)
	prefix := kvtest.UniquePrefix(t)
	integrationClusterSweep(t, store, prefix)

	held := integrationClusterKeys(t, store, nodes, prefix, 2)
	for addr, keys := range held {
		t.Logf("the node at %s holds %d of this run's keys", addr, len(keys))
	}

	// The slots each node answers for, read from the cluster rather than
	// assumed, so that a key predicted onto one node and found on another says
	// which of the two is wrong.
	owners := integrationSlotOwners(t, store)
	for addr, keys := range held {
		for _, key := range keys {
			slot := slotOf(key)
			predicted, known := owners[slot]
			if !known {
				t.Errorf("the cluster claims no owner for slot %d, which it answered a write for", slot)
				continue
			}
			if predicted != addr {
				t.Errorf("a key in slot %d is held by the node at %s and the cluster's own shard map puts that slot on %s",
					slot, addr, predicted)
			}
		}
	}
}

// integrationSlotOwners reads which node answers for which slot.
//
// It is read from CLUSTER SHARDS rather than from the client library's view of
// the topology, because the client library's view is the thing under test: a
// driver and a client that agreed with each other and not with the server would
// pass a comparison against themselves.
//
// The addresses are rebuilt as host and port because that is what the seeds are
// written as, and a cluster that announced something else would make every
// comparison below fail with a message naming both, which is the right failure
// for a cluster whose announced addresses are not the ones a client can reach.
func integrationSlotOwners(t *testing.T, store *Store) map[uint16]string {
	t.Helper()
	client := store.Client()
	shards, err := client.Do(t.Context(), client.B().ClusterShards().Build()).ToArray()
	if err != nil {
		t.Fatalf("asking the cluster for its shards: %v", err)
	}

	owners := map[uint16]string{}
	for _, shard := range shards {
		fields, err := shard.AsMap()
		if err != nil {
			t.Fatalf("reading a shard: %v", err)
		}
		// Each field is copied into a local before it is read, because the
		// client library's reply readers are methods on a pointer and a value
		// taken out of a map is not addressable.
		slotField := fields["slots"]
		bounds, err := slotField.AsIntSlice()
		if err != nil {
			t.Fatalf("reading a shard's slots: %v", err)
		}
		nodeField := fields["nodes"]
		members, err := nodeField.ToArray()
		if err != nil {
			t.Fatalf("reading a shard's nodes: %v", err)
		}
		primary := ""
		for _, member := range members {
			node, err := member.AsMap()
			if err != nil {
				t.Fatalf("reading a shard's node: %v", err)
			}
			roleField := node["role"]
			role, _ := roleField.ToString()
			if role != "master" {
				continue
			}
			endpointField := node["endpoint"]
			host, err := endpointField.ToString()
			if err != nil {
				t.Fatalf("reading a node's endpoint: %v", err)
			}
			portField := node["port"]
			port, err := portField.AsInt64()
			if err != nil {
				t.Fatalf("reading a node's port: %v", err)
			}
			primary = fmt.Sprintf("%s:%d", host, port)
		}
		if primary == "" {
			t.Fatalf("a shard of this cluster has no primary, so nothing below can say which node owns a slot")
		}
		for i := 0; i+1 < len(bounds); i += 2 {
			for slot := bounds[i]; slot <= bounds[i+1]; slot++ {
				owners[uint16(slot)] = primary
			}
		}
	}
	if len(owners) != hashSlots {
		t.Fatalf("the cluster claims owners for %d of the %d slots, so it is not a cluster every key can be written to", len(owners), hashSlots)
	}
	return owners
}

// TestIntegrationAPlainClientIsToldToGoElsewhereAndAClusterClientGoes decides
// whether a redirection is followed at all, and what one looks like when it is
// not.
//
// Two halves of one fact. The cluster store never shows a caller a MOVED,
// because following one is the whole of what a cluster client does; a plain
// store pointed at one node of the same cluster shows one for every key that
// node does not own. Until today the second half was decided by a synthetic
// error handed to the classifier, which is the classifier held to itself.
//
// The classification is what a caller acts on, so it is what is asserted. A
// redirection says the topology has moved and the same command will succeed
// where it is sent next, which is why it is not available rather than invalid
// and why it is retryable immediately rather than never: a caller that gave up
// on it would be giving up on a cluster that had just finished resharding.
func TestIntegrationAPlainClientIsToldToGoElsewhereAndAClusterClientGoes(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	nodes := integrationClusterNodes(t, seeds)
	prefix := kvtest.UniquePrefix(t)
	integrationClusterSweep(t, store, prefix)

	held := integrationClusterKeys(t, store, nodes, prefix, 1)

	redirections := 0
	for addr, node := range nodes {
		for other, keys := range held {
			if other == addr {
				continue
			}
			for _, key := range keys {
				_, _, err := node.Get(t.Context(), key)
				if !movedReply(err) {
					t.Errorf("the node at %s answered a key held by %s without redirecting: %v", addr, other, err)
					continue
				}
				redirections++

				// The portable reading of it, which is what a caller of this
				// library sees.
				var opErr *iqkvs.OpError
				if !errors.As(err, &opErr) {
					t.Errorf("a redirection did not arrive as an *iqkvs.OpError, so a caller cannot read its kind: %v", err)
					continue
				}
				if opErr.Kind != iqkvs.KindNotAvailable {
					t.Errorf("a redirection arrived as %v; a node saying the slot moved is a node that is not the one to ask rather than a caller mistake", opErr.Kind)
				}
				if opErr.Retry != iqkvs.RetryImmediate {
					t.Errorf("a redirection arrived with Retry=%v; the command succeeds as soon as it is sent to the node the reply names", opErr.Retry)
				}
			}
		}
	}
	if redirections == 0 {
		t.Fatal("no node redirected anything, so this table decided nothing about what a redirection looks like")
	}

	// The other half: every one of those keys is readable through the cluster
	// store, from whichever node happens to answer first, because the client
	// follows what the plain store reported.
	for _, keys := range held {
		for _, key := range keys {
			value, found, err := store.Get(t.Context(), key)
			if err != nil {
				t.Errorf("the cluster store did not follow a redirection it must follow: %v", err)
				continue
			}
			if !found || string(value) != key {
				t.Errorf("the cluster store read %d bytes under a key written with %d, so it followed a redirection to the wrong place", len(value), len(key))
			}
		}
	}
}

// TestIntegrationAGroupedBatchReachesEveryNode is the mapping clause that says
// a batch is grouped by slot before it is built.
//
// MGET is one command and a cluster commits a command within one slot, so a
// batch whose keys are on three nodes is three commands and the results have to
// be put back in the caller's order. In process the grouping happens and the
// regrouping is unobservable, because one node answers everything. Here the
// three groups really go to three nodes, so a driver that returned the results
// in the order the groups came back rather than in the order the caller asked
// would fail on the first batch that crossed a node boundary.
//
// The write half is the same claim for SetMany and DeleteMany, which inherit
// the grouping. The interleaving is deliberate: the keys are ordered so that
// consecutive positions are usually on different nodes, which is the ordering
// that catches a regrouping that works only when each node's keys are adjacent.
func TestIntegrationAGroupedBatchReachesEveryNode(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	nodes := integrationClusterNodes(t, seeds)
	prefix := kvtest.UniquePrefix(t)
	integrationClusterSweep(t, store, prefix)

	held := integrationClusterKeys(t, store, nodes, prefix, 3)
	interleaved := interleave(held)
	if len(interleaved) < 3*len(nodes) {
		t.Fatalf("this run has %d keys across %d nodes, which is not enough to interleave", len(interleaved), len(nodes))
	}

	items := make([]iqkvs.SetItem, 0, len(interleaved))
	for i, key := range interleaved {
		items = append(items, iqkvs.SetItem{Key: key, Value: []byte(fmt.Sprintf("value-%d", i))})
	}
	if err := store.SetMany(t.Context(), items); err != nil {
		t.Fatalf("writing a batch whose keys are on every node: %v", err)
	}

	got, err := store.GetMany(t.Context(), interleaved, nil)
	if err != nil {
		t.Fatalf("reading a batch whose keys are on every node: %v", err)
	}
	if len(got) != len(interleaved) {
		t.Fatalf("the batch returned %d results for %d keys", len(got), len(interleaved))
	}
	for i, result := range got {
		want := fmt.Sprintf("value-%d", i)
		if !result.Found {
			t.Errorf("position %d of the batch is a miss, and it was written two lines ago", i)
			continue
		}
		if string(result.Value) != want {
			// The value is this test's own and carries nothing of anybody's,
			// so it is quoted: what a reader needs here is which position
			// carries which value, because that is the shape of a regrouping
			// that lost the caller's order.
			t.Errorf("position %d of the batch carries %q and was written with %q, so the results were not put back in the order they were asked for",
				i, result.Value, want)
		}
	}

	// And the removal, which is the same grouping over the other verb.
	if err := store.DeleteMany(t.Context(), interleaved); err != nil {
		t.Fatalf("removing a batch whose keys are on every node: %v", err)
	}
	after, err := store.GetMany(t.Context(), interleaved, nil)
	if err != nil {
		t.Fatalf("reading a removed batch: %v", err)
	}
	for i, result := range after {
		if result.Found {
			t.Errorf("position %d survived a removal that covered every node, so one group was not sent", i)
		}
	}
}

// interleave lays the per-node keys out so that consecutive positions are on
// different nodes wherever there are keys left to take.
//
// The nodes are taken in address order rather than in map order, because a test
// whose input order changes from run to run reports a different position on
// each failure and a reader comparing two runs cannot tell whether the
// difference is theirs.
func interleave(held map[string][]string) []string {
	addrs := slices.Sorted(maps.Keys(held))
	var out []string
	for round := 0; ; round++ {
		taken := false
		for _, addr := range addrs {
			if round < len(held[addr]) {
				out = append(out, held[addr][round])
				taken = true
			}
		}
		if !taken {
			return out
		}
	}
}

// TestIntegrationAnIndivisibleBatchHoldsInOneSlotAndIsRefusedAcrossTwo is the
// atomicity claim, which is the one a cluster narrows.
//
// A cluster commits a command within one hash slot and nothing wider, so this
// driver refuses a cross-slot indivisible batch by name rather than splitting
// it into two batches that are each atomic and together are not. That refusal
// is decided in process, and what is not is whether the same-slot half really
// commits on a cluster: a transaction pinned to a slot has to reach the node
// that owns it, and a driver that sent MULTI to one node and the writes to
// another would fail here and nowhere else.
//
// The refusal is asserted to have written nothing, which is the part that
// matters to a caller: a refused indivisible batch that had applied half of
// itself would be the failure the refusal exists to prevent.
func TestIntegrationAnIndivisibleBatchHoldsInOneSlotAndIsRefusedAcrossTwo(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	nodes := integrationClusterNodes(t, seeds)
	prefix := kvtest.UniquePrefix(t)
	integrationClusterSweep(t, store, prefix)

	// One slot, which a common hash tag is how a caller asks for.
	together := []iqkvs.SetItem{
		{Key: prefix + "{one-slot}/a", Value: []byte("a")},
		{Key: prefix + "{one-slot}/b", Value: []byte("b")},
		{Key: prefix + "{one-slot}/c", Value: []byte("c")},
	}
	if err := store.AtomicSetMany(t.Context(), together); err != nil {
		t.Fatalf("an indivisible batch inside one slot was refused by a cluster that can commit it: %v", err)
	}
	for _, item := range together {
		value, found, err := store.Get(t.Context(), item.Key)
		if err != nil || !found || string(value) != string(item.Value) {
			t.Errorf("a key of a committed indivisible batch reads back found=%v err=%v", found, err)
		}
	}

	// Two slots, which is the refusal. The keys are taken from two different
	// nodes so that the batch really does span the deployment rather than
	// merely two slots of one node.
	held := integrationClusterKeys(t, store, nodes, prefix, 1)
	spread := interleave(held)
	if len(spread) < 2 {
		t.Fatalf("this run reached %d nodes, so there is no cross-node batch to refuse", len(spread))
	}
	items := make([]iqkvs.SetItem, 0, len(spread))
	for _, key := range spread {
		items = append(items, iqkvs.SetItem{Key: key + "/atomic", Value: []byte("written")})
	}
	err := store.AtomicSetMany(t.Context(), items)
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("an indivisible batch spanning nodes was not refused as a caller mistake: %v", err)
	}
	var crossSlot *crossSlotError
	if !errors.As(err, &crossSlot) {
		t.Errorf("the refusal is not the one a hash tag fixes, so a caller cannot tell it from any other invalid argument: %v", err)
	}
	for _, item := range items {
		if _, found, err := store.Get(t.Context(), item.Key); err != nil || found {
			t.Errorf("a refused indivisible batch wrote one of its keys anyway: found=%v err=%v", found, err)
		}
	}

	// The removal half of the same rule.
	if err := store.AtomicDeleteMany(t.Context(), []string{spread[0] + "/atomic", spread[1] + "/atomic"}); !errors.As(err, &crossSlot) {
		t.Errorf("an indivisible removal spanning nodes was not refused by name: %v", err)
	}
}

// TestIntegrationAnEnumerationCoversEveryNode is the per-node SCAN.
//
// SCAN is a command to one server, so an enumeration of a cluster is one cursor
// per primary and the results are joined. In process there is one primary, so
// the walk is exercised and the joining is not: a driver that enumerated its
// first node and stopped would return every key, because every key is there.
// Here the keys are spread over all three, so that driver returns the ones on
// the node it asked and none of the rest.
//
// DeletePrefix is the same walk over the other verb and is asserted the same
// way, because a prefix removal that missed a node is the failure that leaves a
// shared backend full of somebody else's dead keys.
func TestIntegrationAnEnumerationCoversEveryNode(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	nodes := integrationClusterNodes(t, seeds)
	prefix := kvtest.UniquePrefix(t)
	integrationClusterSweep(t, store, prefix)

	held := integrationClusterKeys(t, store, nodes, prefix, 4)
	want := make(map[string]bool, len(held)*4)
	for _, keys := range held {
		for _, key := range keys {
			want[key] = true
		}
	}

	seen := map[string]int{}
	for key, err := range store.Keys(t.Context(), iqkvs.ScanOptions{Prefix: prefix, Unbounded: true, Dedup: true}) {
		if err != nil {
			t.Fatalf("enumerating the cluster: %v", err)
		}
		seen[key]++
	}
	for key := range want {
		if seen[key] == 0 {
			t.Errorf("a key on the node this enumeration did not reach is missing from it; %d of %d keys came back", len(seen), len(want))
			break
		}
	}
	for key, count := range seen {
		if count > 1 {
			t.Errorf("an enumeration asked to deduplicate yielded a key %d times, and Dedup is what this driver claims for the cluster's own rehash", count)
			break
		}
		if !want[key] {
			t.Errorf("the enumeration yielded a key this run's prefix does not own, so the pattern reached wider than the prefix; %d keys came back for %d written", len(seen), len(want))
			break
		}
	}

	// The removal, and then the enumeration again, which is what says the walk
	// reached every node on the way out as well as on the way in.
	if err := store.DeletePrefix(t.Context(), prefix); err != nil {
		t.Fatalf("removing this run's prefix from every node: %v", err)
	}
	left := 0
	for range store.Keys(t.Context(), iqkvs.ScanOptions{Prefix: prefix, Unbounded: true, Dedup: true}) {
		left++
	}
	if left != 0 {
		t.Errorf("%d keys survived a prefix removal over a cluster, so one node was not walked", left)
	}
}

// TestIntegrationLenSumsEveryPrimary is DBSIZE over a cluster.
//
// Len is DBSIZE, and a cluster has one per node, so the store's answer is the
// sum. A driver that asked one node would leave out the keys on the other two
// and nothing in process would notice, because in process there is one node and
// the sum of one number is that number.
//
// The assertion is a comparison rather than an equality, and the reason is that
// the cluster is shared: anything else pointed at it is writing while this runs
// and an exact count would be a flaky test rather than a strict one. What holds
// whatever else is happening is that a sum over three non-empty nodes is
// strictly larger than the largest of them, so a driver that asked one node
// cannot pass. The three counts are read before the store's, so a writer
// arriving in between can only make the store's answer larger.
func TestIntegrationLenSumsEveryPrimary(t *testing.T) {
	seeds := integrationClusterSeeds(t)
	store := openIntegrationCluster(t, seeds)
	nodes := integrationClusterNodes(t, seeds)
	prefix := kvtest.UniquePrefix(t)
	integrationClusterSweep(t, store, prefix)

	// Keys on every node, so that every node's own count is non-zero and the
	// sum is strictly larger than any one of them.
	integrationClusterKeys(t, store, nodes, prefix, 2)

	largest := int64(0)
	for addr, node := range nodes {
		count, err := node.Len(t.Context())
		if err != nil {
			t.Fatalf("asking the node at %s for its own count: %v", addr, err)
		}
		if count == 0 {
			t.Fatalf("the node at %s holds nothing although this run put keys on every node", addr)
		}
		largest = max(largest, count)
	}

	total, err := store.Len(t.Context())
	if err != nil {
		t.Fatalf("asking the cluster store for its count: %v", err)
	}
	if total <= largest {
		t.Errorf("the cluster store counts %d and the largest single node counts %d; a sum over three non-empty nodes is larger than any one of them, so this is one node's answer",
			total, largest)
	}
}
