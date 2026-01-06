package redis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// The run against the pinned containers.
//
// Everything else in this package is decided against an in-process Redis, which
// is a real server over a real socket and is not the server an operator runs:
// it is an emulator of one version with a scripted responder for the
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
// It exists because the target that runs it was rewritten for this module and
// this module had no integration test at all, so a run with IQKVS_IT set and no
// stack reported success while executing nothing of this driver. A run that
// passes by doing nothing is worse than one that fails, which is why the
// address variable being absent is a failure here rather than a skip.
//
// The variables are read here rather than through dev/integration's resolver,
// which is the gap the other three drivers all record: the resolver is in the
// development module, a driver module must not require it, and what a driver
// can hold is the skip and the namespace. What is missing is the refusal of an
// address that came from neither the compose file nor an explicit variable.
const (
	integrationEnabled = "IQKVS_IT"
	// integrationServersVar names the servers the table runs against, as
	// name=host:port pairs separated by commas, so that a failure says which
	// server produced it rather than which position in a list. It is the same
	// variable driver/goredis reads, because the two drivers are one store
	// reached two ways and the stack they run against is one stack.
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
// than one that failed, and that failure is this file's whole reason for being
// written.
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
		Addrs:               []string{addr},
		Name:                "integration",
		HealthTimeout:       5 * time.Second,
		DialTimeout:         2 * time.Second,
		WriteTimeout:        10 * time.Second,
		PipelineConnections: 1,
	}
}

// TestIntegrationConformance runs the portable contract against every server in
// the matrix, through the nestings.
//
// It is the clause this driver owed and could not discharge when it was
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
// It is the same variable driver/goredis reads, for the reason the server list
// is one variable rather than two: the two drivers are one store reached two
// ways, and an operator who has decided to spend the minutes has decided it
// about the store rather than about a client library.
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

// casReadinessRecord is which servers one of criterion 34's candidates actually ran
// against, and which refused it and why.
//
// It exists because criterion 34 is that a strategy passes conformance
// everywhere, and everywhere is a list rather than a word: the four servers
// section 30 names, two of which refuse a strategy the other two run. A
// record that said "passes" would be true of a candidate that ran on one server
// and skipped on three, so what is kept is the two lists rather than a verdict.
type casReadinessRecord struct {
	// ran names the servers the candidate opened on and passed the suite
	// against, which is the list the decision quotes.
	ran []string
	// refused names each server that would not open it, with the refusal it
	// gave, because a refusal an operator can act on is different from one they
	// cannot and the sentence is what tells them apart.
	refused []string
}

// TestIntegrationEveryCompareAndSwapStrategyHoldsOnARealServer is this driver's
// own half of the matrix, which the other Redis driver has no equivalent of.
//
// The five strategies of criterion 34 are where this driver leaves the
// shared mapping, and three of them depend on server behaviour an in-process
// Redis emulates rather than has: the script cache that EVALSHA misses, the
// function library the operator loads, and whether SET carries a native
// comparison at all. The readiness of each is the probe's answer on the server
// in front of it, so a strategy this server cannot support skips here rather
// than failing.
//
// Only that refusal skips. An unsupported error is the probe reporting what the
// server has, and anything else is this driver or this stack failing; a skip on
// either would be a row that cannot fail, which is how a candidate comes to be
// recorded as ready without having run.
//
// The run ends by logging which servers each candidate ran against and which
// refused it, because that list is what criterion 34's "passes conformance everywhere"
// means once everywhere is a known stack, and a decision that quotes it
// is quoting a run rather than an expectation. The log prints under -v, and the
// durable copy is the mapping document beside this package, which a reader who
// changes this list has to change as well.
func TestIntegrationEveryCompareAndSwapStrategyHoldsOnARealServer(t *testing.T) {
	servers := integrationServers(t)
	// A map local to the run rather than a table beside it: what a candidate
	// did is a result of this run and of no other, and the subtests below fill
	// it in order because none of them is parallel.
	readiness := make(map[string]*casReadinessRecord, len(casSubjects()))
	for _, subject := range casSubjects() {
		readiness[subject.name()] = &casReadinessRecord{}
	}

	for _, server := range servers {
		t.Run(server.name, func(t *testing.T) {
			for _, subject := range casSubjects() {
				t.Run(subject.name(), func(t *testing.T) {
					record := readiness[subject.name()]
					if subject.mode == CASFunction {
						// The one candidate that needs something deployed
						// before it will open. An operator performs this step,
						// and this test is the operator.
						if err := integrationLoadFunctionLibrary(t, server); err != nil {
							record.refused = append(record.refused,
								fmt.Sprintf("%s: %v", server.name, err))
							t.Skipf("%s cannot hold the function library, so the function strategy is not decided here: %v", server.name, err)
						}
					}

					cfg := integrationConfig(server.addr)
					store, err := OpenCAS(t.Context(), cfg, subject.options()...)
					if err != nil {
						// A strategy the server is not ready for refuses to
						// open, which is the designed behaviour rather than a
						// failure: opening it anyway would give a caller a
						// store that fails on its first write. A refusal for
						// any other reason is a failure, and a skip that
						// swallowed it would report this candidate as
						// unsupported here when what happened was a defect.
						if !errors.Is(err, iqkvs.ErrUnsupported) {
							t.Fatalf("opening the %s strategy against %s failed for a reason that is not the server lacking what it needs: %v",
								subject.name(), server.name, err)
						}
						record.refused = append(record.refused, fmt.Sprintf("%s: %v", server.name, err))
						t.Skipf("the %s strategy would not open against %s: %v", subject.name(), server.name, err)
					}
					t.Cleanup(func() { _ = store.Close() })

					prefix := kvtest.UniquePrefix(t)
					t.Cleanup(func() {
						// A compare-and-swap store is reached through an
						// interface that does not name the prefix removal, so
						// the cleanup asks for it rather than assuming it. A
						// store that does not offer one leaves its keys behind
						// and says so, which is better than a cleanup that
						// silently did nothing.
						remover, ok := store.(iqkvs.PrefixDeleter)
						if !ok {
							t.Errorf("the %s store removes no prefix, so this run left its keys on %s", subject.name(), server.name)
							return
						}
						// A context of its own, because the test's is cancelled
						// before a cleanup runs and a sweep under a cancelled
						// context removes nothing while reporting why.
						ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), integrationSweepTimeout)
						defer cancel()
						if err := remover.DeletePrefix(ctx, prefix); err != nil {
							t.Errorf("removing this run's prefix from %s: %v", server.name, err)
						}
					})
					kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
						// A store per case rather than one for the subject.
						// The suite closes what it is given, so a shared store
						// would be closed by the first case and every case
						// after it would report a closed store instead of
						// whatever it was checking. The store opened above
						// stays out of the suite's hands so that the sweep
						// still has one.
						cased, err := OpenCAS(tb.Context(), cfg, subject.options()...)
						if err != nil {
							tb.Fatalf("opening a %s store against %s: %v", subject.name(), server.name, err)
						}
						return namespace.Prefix(cased, prefix+kvtest.UniquePrefix(tb))
					})
					// Recorded after the suite rather than after the open,
					// because what the decision quotes is a candidate
					// that passed conformance here and not one that merely
					// opened. A failure above never reaches this line.
					if !t.Failed() {
						record.ran = append(record.ran, server.name)
					}
				})
			}
		})
	}

	logCASReadiness(t, readiness)
}

// logCASReadiness prints what each candidate did against each server, in the
// order criterion 34 lists the candidates.
//
// It is a log rather than a golden file, because it is a property of the stack
// a run was pointed at rather than of this repository: a reader who runs this
// table against four servers should get four names in a row rather than a
// failure against a file that was written when there were three.
func logCASReadiness(t *testing.T, readiness map[string]*casReadinessRecord) {
	t.Helper()
	t.Log("criterion 34 candidate readiness, which is what this run makes of \"passes conformance everywhere\":")
	for _, subject := range casSubjects() {
		record := readiness[subject.name()]
		ran := "no server in this run"
		if len(record.ran) > 0 {
			ran = strings.Join(record.ran, ", ")
		}
		t.Logf("  %-22s ran against: %s", subject.name(), ran)
		for _, refusal := range record.refused {
			t.Logf("  %-22s refused by %s", "", refusal)
		}
	}
	t.Logf("  this list covers the servers %s named and no others; the mapping document beside this package carries the list for the whole pinned stack",
		integrationServersVar)
}

// integrationLoadFunctionLibrary puts this driver's function library on a
// server, so that the one candidate needing a deployment step has had one.
//
// Loading it here is not the provisioning the constructor refuses to do, and
// the difference is who is speaking rather than which command goes out. A
// caller of Open asked for a connection to a server they already run, and a
// library that changed that server in the course of answering would be making a
// deployment decision on their behalf, which is what the read-only diagnostics rule forbids and
// what errFunctionLibraryMissing refuses on. A test is not in that position: it
// is the operator, the server it is pointed at is a container this suite owns
// for the length of the run, and FUNCTION LOAD is exactly the step the refusal
// tells an operator to perform. Performing it here is also what makes the
// candidate reproducible, which an instruction in a README is not: a reader who
// runs this file gets the strategy opened the way an operator who followed the
// instruction would get it, rather than a row that skipped because nobody had
// read the instruction.
//
// What it finds is what it leaves, once it has checked that what it found is
// what this build would have loaded. A server that already has the library
// keeps the one it has and nothing is loaded over it, because the text is this
// project's text under this project's name and replacing an operator's own
// deployment is not a test's business; a server that does not have it is given
// it for the row and has it taken away afterwards, because a run that left a
// library behind would have changed a server it does not own.
//
// The check is what makes the row measure this build. Asking only whether
// something is loaded under that name decides nothing about what is loaded: a
// reader broke the library so that its value swap never applied, loaded the
// correct text by hand and the broken build passed, because the row ran against
// the server's copy and never against its own. A library left behind by a run
// that died before its cleanup, or loaded by a run of another version at the
// same moment, substitutes itself for the thing being measured in exactly the
// same way. So the code is asked for and compared, and a library under this
// name whose text is not this build's fails the row rather than being run.
//
// The error it returns is a server with no function runtime to hold a library
// at all, which is a fact about the server rather than a failure of this
// driver, and the caller records it beside the refusals the probe makes. A
// server that has the runtime and rejects this library is the other case and
// fails rather than returning.
func integrationLoadFunctionLibrary(t *testing.T, server integrationServer) error {
	t.Helper()
	store, err := Open(t.Context(), integrationConfig(server.addr))
	if err != nil {
		t.Fatalf("opening a store to load the function library onto %s: %v", server.name, err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing the store that loaded the function library onto %s: %v", server.name, err)
		}
	})
	client := store.Client()

	listed := client.Do(t.Context(), client.B().FunctionList().Libraryname(functionLibraryName).Withcode().Build())
	if err := listed.Error(); err != nil {
		return fmt.Errorf("this server answers no FUNCTION LIST, so it has no function runtime to load a library into: %w", err)
	}
	libraries, err := listed.ToArray()
	if err != nil {
		t.Fatalf("reading %s's answer to FUNCTION LIST: %v", server.name, err)
	}
	if len(libraries) > 0 {
		integrationRequireTheLoadedLibraryIsThisBuilds(t, server, libraries)
		t.Logf("%s already carries the %s library and its code is this build's, so this run loaded nothing and removes nothing", server.name, functionLibraryName)
		return nil
	}

	// REPLACE rather than a plain load, although the list above found nothing:
	// between the two commands another run of this table against the same
	// server may have loaded it, and failing then would be failing because
	// something else did the same correct thing first.
	//
	// A refusal here is a failure rather than a skip, and the FUNCTION LIST
	// above is what makes the difference decidable: a server that answered it
	// has a function runtime, so a library it will not load is this
	// repository's library being wrong on a server that could have run it. A
	// skip would report that as the server's limitation and leave the
	// candidate looking untested rather than broken.
	if err := client.Do(t.Context(),
		client.B().FunctionLoad().Replace().FunctionCode(FunctionLibrary()).Build()).Error(); err != nil {
		t.Fatalf("%s has a function runtime and refused this library: %v", server.name, err)
	}
	t.Cleanup(func() {
		// A context of its own, because the test's is cancelled before a
		// cleanup runs and a delete under a cancelled context would leave the
		// library on a server this run put it on.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), integrationSweepTimeout)
		defer cancel()
		if err := client.Do(ctx, client.B().FunctionDelete().LibraryName(functionLibraryName).Build()).Error(); err != nil {
			t.Errorf("removing the function library this run loaded onto %s: %v", server.name, err)
		}
	})
	return nil
}

// integrationRequireTheLoadedLibraryIsThisBuilds fails unless the library
// already on the server is character for character the one this build would
// have loaded.
//
// Character for character rather than by a version field, because the library
// carries no version and inventing one would put the honesty in the field
// rather than in the code: a library edited without its version being touched
// would pass. What FUNCTION LIST WITHCODE returns is the text the server was
// given, so comparing it with [FunctionLibrary] compares the thing that will
// run with the thing this repository ships.
//
// It fails rather than replacing what it found, for the reason the caller's own
// comment gives: a test that overwrote an operator's deployment would be making
// a deployment decision, and the failure tells whoever owns the leftover which
// server it is on and how to remove it. The code itself is not printed, because
// it is a screen of Lua; what the failure gives instead is where the two first
// part company, which is what says whether this is another version or an edit.
func integrationRequireTheLoadedLibraryIsThisBuilds(t *testing.T, server integrationServer, libraries []rueidis.RedisMessage) {
	t.Helper()
	want := FunctionLibrary()
	for _, library := range libraries {
		fields, err := library.AsMap()
		if err != nil {
			t.Fatalf("reading %s's description of the %s library: %v", server.name, functionLibraryName, err)
		}
		code, listed := fields["library_code"]
		if !listed {
			t.Fatalf("%s described the %s library without its code although WITHCODE was asked for, so this run cannot tell the library it would measure from any other",
				server.name, functionLibraryName)
		}
		loaded, err := code.ToString()
		if err != nil {
			t.Fatalf("reading the code of the %s library on %s: %v", functionLibraryName, server.name, err)
		}
		if loaded != want {
			// Where they first differ rather than how long each is: a library
			// left by another version is usually a different length and a
			// library edited in place is usually not, and the offset says
			// which of the two this is and where to look. It is an offset into
			// a Lua program that this repository publishes, so there is
			// nothing in it a log should not carry.
			t.Fatalf("%s already carries a library called %s whose code is not this build's: they first differ at character %d, and the two are %d and %d characters long, so a row run against it would measure somebody else's code; remove it with FUNCTION DELETE %s and run this again, or find the run that left it there",
				server.name, functionLibraryName, firstDifference(loaded, want), len(loaded), len(want), functionLibraryName)
		}
	}
}

// firstDifference returns the index of the first character at which two texts
// differ, or their common length when one is a prefix of the other.
func firstDifference(a, b string) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
