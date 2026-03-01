package goredis

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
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
