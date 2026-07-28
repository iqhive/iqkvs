package redisdrivers

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// clusterHashTag is what every key a run writes to the cluster begins with.
//
// A cluster commits a command within one slot, and both drivers refuse a
// multi-key write that spans two. The braces are the deployment's own way of
// saying that a set of keys belongs together: the slot is computed from what is
// between the first brace pair rather than from the whole key, so every key
// under this tag is in one slot and on one node, and a batch of them is a batch
// the cluster accepts. It is what a caller who wanted indivisible batches on a
// cluster would write, and it is the reading both drivers' mapping documents
// already state.
//
// What it costs is that a run under it reaches one node. The routing, the
// grouping across nodes and the per-node enumeration are decided by each
// driver's own cluster tables against the same deployment; what is decided here
// is that the portable contract holds through both drivers over a real cluster.
const clusterHashTag = "{iqkvs-cross-driver}"

// pinnedDeployments returns the deployments of the compose file that both
// drivers are compared against.
//
// It is a function rather than a variable because a package-level slice is
// package-level state. It is one list rather than one per table so that the
// descriptor comparison and the conformance table cannot come to disagree about
// what the stack has: a deployment added for one of them is a deployment the
// other runs against too, which is the whole argument for these checks living
// in one package.
//
// Five deployments and not six. The sixth server the compose file publishes is
// the one whose default user is denied CONFIG, and it is deliberately absent:
// every row of the matrix that records a note moving is a row whose note comes
// from the probe, and against a server that refuses the probe those notes are
// published by neither driver under every configuration alike. The matrix would
// then fail on rows that record a move rather than on anything either driver
// does, which is a table reporting its own shape. What that server decides is
// the refusal itself, and each driver decides it in its own module against it.
func pinnedDeployments(tb testing.TB) []backend {
	tb.Helper()

	servers := []integration.Service{
		integration.Redis7, integration.Redis8, integration.Valkey8, integration.Valkey9,
	}
	out := make([]backend, 0, len(servers)+1)
	for _, service := range servers {
		out = append(out, backend{
			name:  string(service),
			addrs: []string{integration.Address(tb, service)},
			// A pinned server has sixteen databases and evicts nothing. The
			// eviction policy is the one thing a row may need that no run here
			// may give it: the containers are shared, so setting maxmemory
			// policy on one is changing a database somebody else is reading.
			offers: []string{needsSeveralDatabases},
			// Nothing is emptied and nothing is scripted: the point of these
			// runs is a server that answers for itself.
			empty:          func() {},
			scriptTracking: func(testing.TB) {},
		})
	}

	out = append(out, backend{
		name: "rediscluster",
		addrs: []string{
			integration.Address(tb, integration.RedisCluster1),
			integration.Address(tb, integration.RedisCluster2),
			integration.Address(tb, integration.RedisCluster3),
		},
		cluster: true,
		// A cluster has one database, so the row that asks for another is not
		// one this deployment can express, and both drivers refuse that
		// configuration rather than sending a SELECT the cluster would reject.
		offers:         []string{needsACluster},
		empty:          func() {},
		scriptTracking: func(testing.TB) {},
	})
	return out
}

// The run of the descriptor comparison against the pinned deployments.
//
// Everything decided against the in-process Redis is decided against a server
// that is not the server an operator runs: it is an emulator of one version,
// with a scripted responder for the administrative commands it has not got.
// Three of the things the comparison now turns on are exactly the things a
// scripted responder decides rather than reports. The eviction policy each
// driver publishes a note about is a string this package wrote; the client-side
// cache whose note is the one real asymmetry between the two client libraries
// cannot be configured against the emulator at all without scripting the CLIENT
// subcommands it lacks; and the version of the server that answers is whichever
// one the emulator emulates. A comparison that only ever ran there would be a
// comparison of two adapters over one fiction.
//
// So the same table runs here against redis 7.4, redis 8.2, valkey 8.1, valkey 9
// and the three-node cluster, with the scripted answers taken away: CONFIG GET
// reaches a real configuration, CLIENT TRACKING reaches a real tracking table,
// and the note each driver publishes about the server is a note about a server.
//
// What this run must not do is change anything. The containers are shared with
// whoever else is using this machine, so no row empties a keyspace and no row
// sets a server's configuration. Opening a store writes no key at all, only
// CONFIG GET, FUNCTION LIST and a PING, which is why the whole table is safe to
// run against a server in use.
//
// A row that needs something of the server asks the deployment for it rather
// than being skipped for needing anything at all. That is the correction this
// table needed: it used to skip every such row with a message saying the pinned
// stack offered none of it, and by the time a reader read that message the
// stack had a cluster running on the next three ports. The eviction row still
// skips everywhere, and now says so because no deployment offers it rather than
// because the row asked for something.
func TestTheTwoDescriptorsAgreeAgainstEveryPinnedServer(t *testing.T) {
	for _, on := range pinnedDeployments(t) {
		t.Run(on.name, func(t *testing.T) {
			// The plain row first, because every other row is measured
			// against it: a row that reached its configuration nowhere would
			// publish these same notes, compare them successfully, and report a
			// pass for a run that executed nothing.
			plainFirst, plainSecond := plainRow(t).open(t, on)
			plain := map[string][]string{rueidisDriver: plainFirst.Notes, goredisDriver: plainSecond.Notes}

			for _, cfg := range noteConfigurations() {
				t.Run(cfg.Name, func(t *testing.T) {
					if !on.provides(cfg.Needs) {
						t.Skipf("this row needs %s and %s has not got it", cfg.Needs, on.name)
					}
					first, second := cfg.open(t, on)
					compareNotes(t, cfg.Name+" against "+on.name, first, second)
					checkMoves(t, cfg, plain, first, second)
				})
			}
		})
	}
}

// TestOneConformanceTableDrivesBothDriversAgainstEveryPinnedServer is the first
// of the four agreements, run where a caller would meet it.
//
// [TestOneConformanceTableDrivesBothDrivers] decides the same thing against the
// in-process server, and the two are not the same evidence. The claim the pair
// of drivers exists to support is that a caller can move between them, and a
// caller moves between them against a server in a container: an emulator
// implements what its author implemented, one version, one node, no cluster,
// and a difference between two client libraries that only appears against a
// real server would pass every check in this package.
//
// So the same table runs here against every deployment the stack publishes,
// through the same four nestings, from the call the toolkit provides. The call
// matters as much as the table. Every container run in this repository used to
// hand-roll three nestings and omit the typed one, because each nesting was a
// subtest somebody added by hand and forgetting one is invisible; one call
// cannot forget.
//
// The expiry cases do not run in it, and the reason is worth stating rather
// than reading off a skip count. The suite moves an injected clock when it is
// given one and waits when it is not; the clock here belongs to a server in a
// container and nothing in this process can move it, so the suite is given no
// clock, and every case that waits for an expiry to arrive skips. Those are
// decided in process against a clock that fast-forwards the emulator, and
// against the containers by each driver's own opt-in run that waits real
// expiries out.
//
// Each run writes under a prefix of its own and the namespace asserts that it
// is empty afterwards, which is a stronger claim than removing it: a removal
// that reported success and left something behind is exactly the failure a
// shared server punishes the next run for.
func TestOneConformanceTableDrivesBothDriversAgainstEveryPinnedServer(t *testing.T) {
	for _, on := range pinnedDeployments(t) {
		t.Run(on.name, func(t *testing.T) {
			for _, driver := range driverNames() {
				t.Run(driver, func(t *testing.T) {
					factory := conformanceScope(t, on, driver)

					// The unwrapped store first, then the four wrappers
					// the driver report names, from one call.
					t.Run("Plain", func(t *testing.T) { kvtest.Conformance(t, factory) })
					kvtest.Nestings(t, kvtest.Subject{Factory: factory, Conformance: nestingOptions()})
				})
			}
		})
	}
}

// conformanceScope gives a run its own region of a shared server and returns
// the factory that writes inside it.
//
// The sweeping store is opened first and the namespace registered after it, so
// that the cleanups run in the order this needs: cleanups run last first, so
// the namespace empties itself and reads the prefix back while the store it was
// given is still open, and the store closes after that.
//
// The namespace is dev/integration's rather than a removal written here, and
// the difference is the assertion. Every driver's own container run removes its
// prefix and reports a failure to remove; none of them reads the prefix back,
// so a removal that succeeded and left a key behind is a pass followed by a
// conformance failure in whatever runs next. This one empties the namespace and
// then asserts that it is empty.
func conformanceScope(t *testing.T, on backend, driver string) kvtest.Factory {
	t.Helper()

	sweeper := on.open(t, driver, "cross-driver-conformance")

	// On a cluster every key of the run goes under one hash tag, and the
	// sweeper is given the same tag so that the prefix it empties and reads
	// back is the prefix the run wrote to.
	scoped := sweeper
	tag := ""
	if on.cluster {
		tag = clusterHashTag
		scoped = namespace.Prefix(sweeper, tag)
	}

	region := integration.NewNamespace(t, scoped)
	prefix := tag + region.Prefix()

	// A store per case, each under a prefix of its own inside the region. The
	// suite requires a store with no contents and builds many of them, and a
	// prefix nobody has written to is empty.
	return func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		return namespace.Prefix(on.open(tb, driver, "cross-driver-conformance"), prefix+kvtest.UniquePrefix(tb))
	}
}
