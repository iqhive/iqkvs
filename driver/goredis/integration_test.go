package goredis

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// The run against the pinned containers.
//
// Everything else in this package is decided against an in-process Redis, which
// is a real server over a real socket and is not the server an operator runs:
// it is an emulator of one version with a scripted responder for the two
// administrative commands it does not have, no proxy in front of it, no replica
// and no cluster. What this file holds is the table the integration job runs
// when the container stack is up, and the stack it was written for is now up:
// the tables below have run against redis 7.4, redis 8.2, valkey 8.1 and valkey
// 9.1, and what they decided is in the mapping document beside this package.
// The tables that need more than one node are in integrationcluster_test.go and
// the one that needs a server refusing CONFIG is in integrationacl_test.go,
// because each of those needs a deployment of its own rather than another entry
// in the matrix.
//
// The addresses are read here rather than through dev/integration's resolver,
// which is the gap the memcached and etcd drivers both record: the resolver is
// in the development module, a driver module must not require it, and what a
// driver can hold is the skip and the namespace. What is missing is the refusal
// of an address that came from neither the compose file nor an explicit
// variable.
const (
	integrationEnabled = "IQKVS_IT"
	// integrationServersVar names the servers the table runs against, as
	// name=host:port pairs separated by commas, so that a failure says which
	// server produced it rather than which position in a list.
	integrationServersVar = "IQKVS_REDIS_SERVERS"
	// integrationClusterVar names the seeds of a three-node cluster. It is
	// separate because a cluster is a different deployment rather than another
	// server: a store opened against it refuses an indivisible batch the
	// servers in the matrix accept, and every table in the matrix would fail
	// against it for that reason alone.
	integrationClusterVar = "IQKVS_REDIS_CLUSTER"
)

// integrationSweepTimeout bounds the removal of a run's own keyspace.
//
// It is generous rather than tight: a sweep runs after the row it belongs to
// has finished, so it competes with nothing, and a sweep that gave up early
// would leave keys on a server somebody else is using.
const integrationSweepTimeout = 30 * time.Second

// integrationServer is one server of the matrix.
type integrationServer struct {
	// name is what a failure is reported under, which is the version rather
	// than the address: an operator reading "valkey9 failed" knows what to look
	// at and "127.0.0.1:16384 failed" tells them where the port is published.
	name string
	addr string
}

// integrationServers returns the servers the table runs against, or skips.
//
// The skip is here rather than in each test, so that no test can reach a
// backend without passing through it and an ordinary run of this package waits
// on nothing. A job that set the flag and forgot the addresses fails rather
// than skips, because an integration run that passed by doing nothing is worse
// than one that failed.
func integrationServers(tb testing.TB) []integrationServer {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a container", integrationEnabled)
	}
	raw := os.Getenv(integrationServersVar)
	if raw == "" {
		tb.Fatalf("%s is set and %s is not, so there is no server to run against; the stack publishes the four servers section 30 names, which are redis 7.4, redis 8.2, valkey 8.1 and valkey 9",
			integrationEnabled, integrationServersVar)
	}

	var out []integrationServer
	for entry := range strings.SplitSeq(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		name, addr, named := strings.Cut(entry, "=")
		if !named {
			tb.Fatalf("%s carries an entry that does not name its server; write name=host:port so that a failure says which version produced it", integrationServersVar)
		}
		if strings.TrimSpace(addr) == "" {
			tb.Fatalf("%s names a server with no address", integrationServersVar)
		}
		out = append(out, integrationServer{name: strings.TrimSpace(name), addr: strings.TrimSpace(addr)})
	}
	if len(out) == 0 {
		tb.Fatalf("%s is set and names no server", integrationServersVar)
	}
	return out
}

// integrationConfig is what a store in this table is opened with.
//
// The prefix is a namespace of this run's own, which is what lets the table run
// against a server somebody else is also using and lets the harness assert that
// nothing is left behind.
func integrationConfig(addr string) Config {
	return Config{
		Addrs:         []string{addr},
		Name:          "integration",
		HealthTimeout: 5 * time.Second,
		DialTimeout:   2 * time.Second,
		ReadTimeout:   10 * time.Second,
		WriteTimeout:  10 * time.Second,
	}
}

// TestIntegrationConformance runs the portable contract against every server in
// the matrix, through the nestings.
//
// It is the clause this checkpoint owed and could not discharge when it was
// written, because no container was running then.
//
// The expiry cases do not run in it, and the reason is worth stating plainly
// rather than reading off a skip count. The suite moves an injected clock when
// it is given one and sleeps when it is not; the clock here belongs to a server
// in a container and nothing in this process can move it, so the suite is given
// no clock at all, and it skips a case that would need more real time than the
// contract allows a store with no clock to be waited on for. Every case that
// waits for an expiry to arrive needs more than that, so seven of the TTL
// cases, PreserveTTL and the counter's expiry skip in every nesting below,
// against every server.
//
// TestIntegrationConformanceWithRealExpiries is where they run, with that bound
// raised and the expiries waited out, and it is opt-in because of what the
// waiting costs.
func TestIntegrationConformance(t *testing.T) {
	for _, server := range integrationServers(t) {
		t.Run(server.name, func(t *testing.T) {
			// One keyspace for the row and one inside it per store. The suite
			// builds many stores and each needs an empty one, and a prefix
			// nobody has written to is empty.
			row := kvtest.UniquePrefix(t)
			factory := func(tb testing.TB) iqkvs.Store {
				store, err := Open(tb.Context(), integrationConfig(server.addr))
				if err != nil {
					tb.Fatalf("opening a store against %s: %v", server.name, err)
				}
				// Nothing is registered to run against this store afterwards.
				// The suite closes the store it is given, which closes this one
				// through the wrapper, so a cleanup that swept the keyspace
				// here would be sweeping through a closed store. The sweep is
				// below, through a store of its own.
				return namespace.Prefix(store, row+kvtest.UniquePrefix(tb))
			}

			t.Run("Plain", func(t *testing.T) { kvtest.Conformance(t, factory) })

			// The four nestings the driver report's fourth item names, asked for as
			// the one call the toolkit provides rather than written out here.
			// Written out is how the typed one came to be missing: three were
			// listed by hand, the fourth was not, and nothing in a list of
			// three says which one is absent. The item is one item, so a table
			// that passes three of them has not done it.
			//
			// The typed nesting used to need kvtest.AllowDeclaredUnsupported,
			// because the toolkit's typed wrapper carried Clear and
			// CompareAndSwap whatever the store beneath carried, so its method
			// set advertised capabilities its descriptor did not. A typed store
			// now withdraws from its feature set every interface the store
			// beneath cannot serve, so the option is gone and all four nestings
			// are held to their descriptors against this server.
			kvtest.Nestings(t, kvtest.Subject{
				Factory: factory,
			})

			integrationSweepAfterTheSuite(t, server, row)
		})
	}
}

// integrationSweep removes a row's own scope from a server once the row has
// finished with it, reads the scope back, and reports what it found before
// removing anything.
//
// It is the rule a shared backend needs: a run leaves nothing behind. The
// keyspace belongs to whatever else the operator put on the server, so a row
// removes its own prefix and nothing else, which is a prefix delete rather than
// a flush for the reason this driver has no Clear. It opens a store of its own
// because the stores the suite was given have been closed by the time a row
// ends, and a sweep through a closed store removes nothing while reporting why.
//
// The removal on its own does not discharge the rule, which is what the two
// readings around it are for. A prefix delete reports whether it failed and
// never reports what it removed or what it left behind, so a sweep that missed
// keys and a sweep that had none to miss print the same nothing. The clause
// this table answers asks for a prefix asserted empty at the end rather than
// swept at the end, and the reading after the removal is that assertion.
//
// The reading before it is what keeps the one after it worth making, and it is
// returned rather than judged here. A prefix nobody ever wrote to reads empty
// as readily as one a sweep has just emptied, so a sweeper aimed at the wrong
// scope would pass the assertion by never having been near the keys. Whether a
// row was supposed to leave something is the row's own business: the tables
// that run the conformance suite know it leaves keys, because the suite does
// not remove what it writes, and the table that removes what it wrote knows it
// does not.
//
// What the enumeration decides is narrower than it looks and the narrowness is
// the honest part. This driver's scan is SCAN, which may return a key twice and
// may miss one that was present throughout, so a key it reports is really on
// the server and a prefix it calls empty might still hold one. It therefore
// fails on what it saw and never certifies what it could not see.
func integrationSweep(t *testing.T, server integrationServer, prefix string) int {
	t.Helper()
	sweeper, err := Open(t.Context(), integrationConfig(server.addr))
	if err != nil {
		t.Fatalf("opening a store to sweep %s: %v", server.name, err)
	}
	t.Cleanup(func() {
		if err := sweeper.Close(); err != nil {
			t.Errorf("closing the sweeping store: %v", err)
		}
	})

	before, err := integrationCountPrefix(t.Context(), sweeper, prefix)
	if err != nil {
		t.Fatalf("reading this row's prefix on %s before sweeping it: %v", server.name, err)
	}

	if err := sweeper.DeletePrefix(t.Context(), prefix); err != nil {
		t.Errorf("removing this row's prefix from %s: %v", server.name, err)
	}

	left, err := integrationCountPrefix(t.Context(), sweeper, prefix)
	if err != nil {
		t.Errorf("reading this row's prefix back from %s to see that the sweep emptied it: %v", server.name, err)
		return before
	}
	if left > 0 {
		t.Errorf("%d of the %d keys under %q are still on %s after the row swept it, so this run left a shared server dirty",
			left, before, prefix, server.name)
	}
	return before
}

// integrationSweepAfterTheSuite sweeps a conformance row's scope and holds the
// sweep to having had something to sweep.
//
// The conformance suite does not remove what it writes and is not asked to, so
// a row that has just run it is holding keys, and a count of nought means the
// sweeper is not looking where the row wrote or cannot see what it wrote.
// Either way the empty reading the sweep ends with would have been true of a
// prefix nobody had ever touched, and a check that would pass without the thing
// it checks is not a check.
func integrationSweepAfterTheSuite(t *testing.T, server integrationServer, prefix string) {
	t.Helper()
	if found := integrationSweep(t, server, prefix); found == 0 {
		t.Errorf("the conformance suite has just run under %q on %s and the sweep found no key there, so this row's scope is not the scope the suite wrote to and its empty reading afterwards decided nothing",
			prefix, server.name)
	}
}

// integrationCountPrefix counts the keys a prefix still holds.
//
// It enumerates rather than calling Len because Len is DBSIZE and DBSIZE counts
// the database, which this run shares with whatever else the operator put on
// the server. A count of the database would be somebody else's number, and a
// row would fail for a key it never wrote.
func integrationCountPrefix(ctx context.Context, store *Store, prefix string) (int, error) {
	var found int
	for _, err := range store.Keys(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}) {
		if err != nil {
			return found, err
		}
		found++
	}
	return found, nil
}

// realExpiriesVar turns on the conformance run that waits for real expiries.
//
// It is the same variable driver/redis reads, for the reason the server list is
// one variable rather than two: the two drivers are one store reached two ways,
// and an operator who has decided to spend the minutes has decided it about the
// store rather than about a client library.
const realExpiriesVar = "IQKVS_REDIS_REAL_EXPIRIES"

// realExpiryWait is how long that run will wait for one expiry.
//
// The suite asks its expiry questions with a minute-long expiry and waits one
// of them plus two of the store's resolutions, so seventy seconds is the
// smallest bound that lets the cases run at all. It is deliberately not larger:
// the one case it still excludes asks for an hour-long expiry and waits half of
// it, and a bound that admitted that would turn a row of minutes into a row of
// half an hour.
const realExpiryWait = 70 * time.Second

// TestIntegrationConformanceWithRealExpiries runs the suite against each server
// with the contract's bound on waiting raised, so that the expiry cases run
// rather than skip.
//
// It is the answer to what TestIntegrationConformance cannot decide, and it is
// opt-in because of what it costs: every case that reaches an expiry waits a
// real minute-long expiry out and three of them wait two, so a server's row
// takes minutes and a run of it needs a test timeout past the one go test
// applies by default. Each row logs its own wall time, so the next person to
// add an expiry case knows what they are adding to. It is behind an environment
// variable rather than behind a skip somebody might not notice.
//
// One nesting rather than the three above. What a wrapper does to an expiry is
// decided in process by TestNestedConformance, which is given a clock it can
// move and therefore runs every expiry case in every nesting; what no
// in-process server can decide is whether the server in the container expires a
// key the way the contract says it must, and that is this driver's own store
// talking to it.
//
// One case still skips, and it is the one whose name a reader would most want:
// ExpiryNeverArrivesEarly asks for an hour-long expiry and waits half of it, so
// admitting it would cost half an hour on every server. The property it checks
// is the one TestConformance checks in process at an expiry a clock can be
// moved past.
func TestIntegrationConformanceWithRealExpiries(t *testing.T) {
	servers := integrationServers(t)
	if os.Getenv(realExpiriesVar) == "" {
		t.Skipf("set %s=1 to run the conformance suite's expiry cases, which wait real minute-long expiries out on every server in %s",
			realExpiriesVar, integrationServersVar)
	}

	for _, server := range servers {
		t.Run(server.name, func(t *testing.T) {
			row := kvtest.UniquePrefix(t)
			factory := func(tb testing.TB) iqkvs.Store {
				store, err := Open(tb.Context(), integrationConfig(server.addr))
				if err != nil {
					tb.Fatalf("opening a store against %s: %v", server.name, err)
				}
				return namespace.Prefix(store, row+kvtest.UniquePrefix(tb))
			}

			// The contract is the one the suite would have derived from the
			// store it is about to run against, with the single field changed
			// that decides whether a case waits or skips. Deriving it rather
			// than writing one out is what keeps this run held to the same
			// descriptor as every other, so a driver cannot relax a rule by
			// being run here.
			subject := factory(t)
			contract := kvtest.ContractOf(iqkvs.Inspect(subject))
			if err := iqkvs.Close(subject); err != nil {
				t.Fatalf("closing the store the contract was read from: %v", err)
			}
			contract.MaxTTLWait = realExpiryWait

			// The bound has to admit the suite's own expiry, or every case
			// this run exists for would skip again and the run would report
			// success having decided nothing. What the suite waits is an
			// expiry plus the store's resolution twice, and the store's
			// descriptor decides both, so this is asked of the contract rather
			// than assumed from the constant.
			if needed := contract.TTLFor(time.Minute) + contract.ExpiryWait(); needed > realExpiryWait {
				t.Fatalf("the suite's minute-long expiry case would wait %v against %s, which is longer than this run's bound of %v, so every expiry case would skip",
					needed, server.name, realExpiryWait)
			}

			started := time.Now()
			kvtest.Conformance(t, factory, kvtest.WithContract(contract))
			t.Logf("the suite with real expiries against %s took %v", server.name, time.Since(started).Round(time.Second))

			integrationSweepAfterTheSuite(t, server, row)
		})
	}
}

// TestIntegrationTheProbeReadsTheServersOwnConfiguration is what an emulator
// cannot decide.
//
// Every server-dependent field of the descriptor is settled by the probe, and
// the probe is scripted in every other test in this package: a responder this
// repository wrote answers CONFIG GET with what this repository expected. A
// real server answers with what it is configured as, and the stack members are
// configured differently on purpose, so the durability this reads is the one
// clause that can only come from a container.
//
// What it does not reach is a server that refuses the command, which is the
// other half of section 4 and needs a server with an access control list
// rather than a differently configured one. That is in integrationacl_test.go.
func TestIntegrationTheProbeReadsTheServersOwnConfiguration(t *testing.T) {
	for _, server := range integrationServers(t) {
		t.Run(server.name, func(t *testing.T) {
			store, err := Open(t.Context(), integrationConfig(server.addr))
			if err != nil {
				t.Fatalf("opening a store against %s: %v", server.name, err)
			}
			t.Cleanup(func() { _ = store.Close() })

			desc := store.Descriptor()
			if !desc.Probed {
				t.Fatalf("the probe did not run against %s, so every server-dependent field is a default: %+v",
					server.name, store.ProbeReport())
			}
			if desc.Durability == iqkvs.DurabilityUnknown {
				t.Errorf("the probe ran against %s and read no durability", server.name)
			}
			if desc.Limits.ConfigDependent {
				t.Errorf("the probe ran against %s and the published limits are still unverified", server.name)
			}
		})
	}
}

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
		Addrs:         seeds,
		Cluster:       true,
		Name:          "integration-cluster",
		HealthTimeout: 10 * time.Second,
		DialTimeout:   2 * time.Second,
		ReadTimeout:   10 * time.Second,
		WriteTimeout:  10 * time.Second,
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
		Addrs:         []string{addr},
		Name:          "integration-cluster-node",
		HealthTimeout: 5 * time.Second,
		DialTimeout:   2 * time.Second,
		ReadTimeout:   10 * time.Second,
		WriteTimeout:  10 * time.Second,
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
			answered, err := client.ClusterKeySlot(t.Context(), key).Result()
			if err != nil {
				t.Fatalf("asking the cluster which slot it puts this key in: %v", err)
			}
			if got := int64(rediswire.SlotOf(key)); got != answered {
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
			slot := rediswire.SlotOf(key)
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
// pass a comparison against themselves. The client library's own decoder for
// the reply is used, which is the one place the two drivers differ here and is
// the difference the pair exists to hold to one answer.
//
// The addresses are rebuilt as host and port because that is what the seeds are
// written as, and a cluster that announced something else would make every
// comparison below fail with a message naming both, which is the right failure
// for a cluster whose announced addresses are not the ones a client can reach.
func integrationSlotOwners(t *testing.T, store *Store) map[uint16]string {
	t.Helper()
	shards, err := store.Client().ClusterShards(t.Context()).Result()
	if err != nil {
		t.Fatalf("asking the cluster for its shards: %v", err)
	}

	owners := map[uint16]string{}
	for _, shard := range shards {
		primary := ""
		for _, node := range shard.Nodes {
			if node.Role != "master" {
				continue
			}
			primary = fmt.Sprintf("%s:%d", node.Endpoint, node.Port)
		}
		if primary == "" {
			t.Fatalf("a shard of this cluster has no primary, so nothing below can say which node owns a slot")
		}
		for _, span := range shard.Slots {
			for slot := span.Start; slot <= span.End; slot++ {
				owners[uint16(slot)] = primary
			}
		}
	}
	if len(owners) != rediswire.HashSlots {
		t.Fatalf("the cluster claims owners for %d of the %d slots, so it is not a cluster every key can be written to", len(owners), rediswire.HashSlots)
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
