package redisdrivers

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	goredisclient "github.com/redis/go-redis/v9"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/kvtest"
)

// The settings the scripted server reports, which are a Redis whose persistence
// and eviction are at their out-of-the-box values.
//
// They are here rather than in either driver's harness because both drivers are
// opened against this one server: a comparison in which the two saw different
// answers to the same diagnostic would be comparing two deployments.
const (
	settingAppendOnly   = "appendonly"
	settingAppendFsync  = "appendfsync"
	settingSave         = "save"
	settingMaxmemory    = "maxmemory-policy"
	settingNotifyEvents = "notify-keyspace-events"
	settingBulkLimit    = "proto-max-bulk-len"
)

// The two eviction policies a scripted server reports, which are the two
// branches each driver's probe takes.
//
// They are named because the branch decides a note, and a note is what the
// comparison in descriptor_test.go holds the two drivers to. A server that only
// ever answered one of them would leave the other branch's note published by
// nobody and compared by nothing, which is the shape of defect that comparison
// exists to catch.
const (
	policyNoEviction = "noeviction"
	policyEvicting   = "allkeys-lru"
)

// harness is one in-process Redis that both drivers are opened against.
//
// One server rather than one per driver, because the point of every check in
// this package is that two adapters over one server behave as one store. Two
// servers would let a difference in the server hide a difference in the drivers
// and the other way round.
type harness struct{ server *miniredis.Miniredis }

// newHarness starts a server whose eviction policy is the out-of-the-box one.
//
// The answers are the same answers both drivers' own harnesses script, so a
// descriptor taken here is the descriptor each driver's own tests take.
func newHarness(tb testing.TB) *harness {
	tb.Helper()
	return newHarnessEvicting(tb, policyNoEviction)
}

// newHarnessEvicting starts the server with a chosen eviction policy and
// attaches the two administrative commands the emulator does not have.
//
// The policy is a parameter because both drivers read it at Open and publish
// what they read, so it is a configuration of the deployment in exactly the way
// a Config field is a configuration of the driver: a note published only when
// the server evicts is a note nothing compares if the server never does.
func newHarnessEvicting(tb testing.TB, eviction string) *harness {
	tb.Helper()
	mr := miniredis.RunT(tb)

	err := mr.Server().Register("CONFIG", func(c *server.Peer, _ string, args []string) {
		if len(args) < 2 || !strings.EqualFold(args[0], "GET") {
			c.WriteError("ERR wrong number of arguments for 'config|get' command")
			return
		}
		known := map[string]string{
			settingAppendOnly:   "no",
			settingAppendFsync:  "everysec",
			settingSave:         "3600 1 300 100 60 10000",
			settingMaxmemory:    eviction,
			settingNotifyEvents: "",
			settingBulkLimit:    "536870912",
		}
		var pairs []string
		for _, name := range args[1:] {
			if value, ok := known[strings.ToLower(name)]; ok {
				pairs = append(pairs, name, value)
			}
		}
		c.WriteLen(len(pairs))
		for _, pair := range pairs {
			c.WriteBulk(pair)
		}
	})
	if err != nil {
		tb.Fatalf("registering the scripted CONFIG: %v", err)
	}

	err = mr.Server().Register("FUNCTION", func(c *server.Peer, _ string, _ []string) {
		c.WriteLen(0)
	})
	if err != nil {
		tb.Fatalf("registering the scripted FUNCTION: %v", err)
	}
	return &harness{server: mr}
}

// The names the two drivers appear under in a failure. A comparison that said
// only that two stores differ would leave a reader looking for which.
const (
	rueidisDriver = "redis"
	goredisDriver = "goredis"
)

// driverNames returns the two drivers in the order every table here runs them.
func driverNames() []string { return []string{rueidisDriver, goredisDriver} }

// The bounds every store in this package is opened with.
//
// They are generous rather than tight, and deliberately so. A bound is a claim
// about the constructor and each driver's own driver report run decides that claim
// against a listener that never answers; what happens here instead is that a
// fuzzer opens hundreds of stores a second against one in-process server from
// as many workers as the machine has processors, and a bound tuned to assert
// something would turn that contention into a failure that reads like a defect
// in whichever driver was unlucky. It is the shape of mistake the differential
// found on its first campaign.
const (
	crossHealthTimeout = 20 * time.Second
	crossDialTimeout   = 10 * time.Second
	crossIOTimeout     = 20 * time.Second
)

// rueidisConfigFor is the plainest configuration of the first driver that works.
//
// It is a function rather than a literal in each caller because the descriptor
// comparison opens this driver under several configurations and each of them is
// this one with a field moved. A configuration written out again per caller
// would let two of them drift, and a comparison of two drivers configured
// differently is a comparison of two configurations.
//
// The fields set here are the ones every configuration sets, which is why
// [baselineOptions] names exactly these: a field this configuration leaves at
// its zero value is a field the comparison has to reach some other way or say
// it does not reach.
//
// It takes addresses rather than an address because a deployment is not always
// one server. A cluster is reached by its seeds, and a helper that took one
// would make every check here a check of a single node whatever the deployment
// was.
func rueidisConfigFor(addrs []string, name string) redis.Config {
	return redis.Config{
		Addrs:               addrs,
		Name:                name,
		HealthTimeout:       crossHealthTimeout,
		DialTimeout:         crossDialTimeout,
		PipelineConnections: 1,
		KeepAlive:           time.Minute,
		WriteTimeout:        crossIOTimeout,
	}
}

// goredisConfigFor is the same configuration expressed for the second driver.
func goredisConfigFor(addrs []string, name string) goredis.Config {
	return goredis.Config{
		Addrs:         addrs,
		Name:          name,
		HealthTimeout: crossHealthTimeout,
		DialTimeout:   crossDialTimeout,
		PoolSize:      1,
		ReadTimeout:   crossIOTimeout,
		WriteTimeout:  crossIOTimeout,
	}
}

// openRueidisWith builds a store over the first client library from a
// configuration the caller has already moved a field of.
func openRueidisWith(tb testing.TB, cfg redis.Config) iqkvs.Store {
	tb.Helper()
	store, err := redis.Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening the rueidis store: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the rueidis store: %v", err)
		}
	})
	return store
}

// openGoredisWith builds a store over the second client library from a
// configuration the caller has already moved a field of.
func openGoredisWith(tb testing.TB, cfg goredis.Config) iqkvs.Store {
	tb.Helper()
	store, err := goredis.Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening the go-redis store: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the go-redis store: %v", err)
		}
	})
	return store
}

// openRueidis builds a store over the first client library.
//
// The configuration is deliberately the plainest one that works, and it is the
// same one the other constructor is given: a comparison of two drivers
// configured differently would be a comparison of two configurations.
func (h *harness) openRueidis(tb testing.TB, name string) iqkvs.Store {
	tb.Helper()
	return openRueidisWith(tb, rueidisConfigFor([]string{h.server.Addr()}, name))
}

// openGoredis builds a store over the second client library.
func (h *harness) openGoredis(tb testing.TB, name string) iqkvs.Store {
	tb.Helper()
	return openGoredisWith(tb, goredisConfigFor([]string{h.server.Addr()}, name))
}

// open builds whichever driver the name selects.
func (h *harness) open(tb testing.TB, driver, name string) iqkvs.Store {
	tb.Helper()
	switch driver {
	case rueidisDriver:
		return h.openRueidis(tb, name)
	case goredisDriver:
		return h.openGoredis(tb, name)
	default:
		tb.Fatalf("no such driver: %s", driver)
		return nil
	}
}

// lend builds one client for a whole campaign and returns a factory that
// borrows it.
//
// It exists for the differential run and for nothing else. That run opens a
// store per arm per iteration and a fuzzer performs hundreds of iterations a
// second, so a store that dialled for itself would open and close thousands of
// short-lived connections a second against one in-process server: the first
// campaign of this target failed on dial timeouts long before it found anything
// about either driver, which is a suite measuring itself rather than the
// drivers. One client, borrowed, turns each iteration into what it actually
// needs, which is an empty keyspace.
//
// What it costs is the probe, which is off by default over a borrowed client
// and is not what this run is about, and the descriptor's consistency, which is
// undeclared over a borrowed client in both drivers alike. Both arms pay it
// equally, which is what matters to a comparison.
func (h *harness) lend(tb testing.TB, driver string) func(testing.TB) iqkvs.Store {
	tb.Helper()
	switch driver {
	case rueidisDriver:
		client, err := rueidis.NewClient(rueidis.ClientOption{
			InitAddress:       []string{h.server.Addr()},
			ForceSingleClient: true,
			DisableCache:      true,
			DisableRetry:      true,
		})
		if err != nil {
			tb.Fatalf("building the rueidis client this campaign borrows: %v", err)
		}
		tb.Cleanup(client.Close)
		return func(tb testing.TB) iqkvs.Store {
			h.server.FlushAll()
			store, err := redis.New(tb.Context(), client, redis.Config{Name: "differential"})
			if err != nil {
				tb.Fatalf("building a store over the borrowed rueidis client: %v", err)
			}
			tb.Cleanup(func() { _ = store.Close() })
			return store
		}
	case goredisDriver:
		client := goredisclient.NewClient(&goredisclient.Options{
			Addr:                  h.server.Addr(),
			PoolSize:              1,
			MaxRetries:            -1,
			ContextTimeoutEnabled: true,
		})
		tb.Cleanup(func() { _ = client.Close() })
		return func(tb testing.TB) iqkvs.Store {
			h.server.FlushAll()
			store, err := goredis.New(tb.Context(), client, goredis.Config{Name: "differential"})
			if err != nil {
				tb.Fatalf("building a store over the borrowed go-redis client: %v", err)
			}
			tb.Cleanup(func() { _ = store.Close() })
			return store
		}
	default:
		tb.Fatalf("no such driver: %s", driver)
		return nil
	}
}

// factory is the conformance suite's store factory for one of the drivers.
//
// Each call empties the server first, because the suite requires a store with
// no contents and a suite that shared state between its own cases would report
// a failure in whichever ran second.
func (h *harness) factory(driver string) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		h.server.FlushAll()
		return h.open(tb, driver, "cross-driver")
	}
}

// clock advances the server's own expiry clock.
//
// Both drivers send an expiry as a number of milliseconds and the server keeps
// the countdown, so one clock drives both and the suite's expiry cases are
// immediate rather than skipped.
type clock struct{ server *miniredis.Miniredis }

// Now returns the time either driver would read, which is the real one.
func (c clock) Now() time.Time { return time.Now() }

// Advance moves the server's expiry clock forward.
func (c clock) Advance(d time.Duration) {
	if d > 0 {
		c.server.FastForward(d)
	}
}

// openCluster builds a store that addresses the one in-process server as a
// cluster.
//
// It exists because a single server hides half of the slot arithmetic. Outside
// a cluster a batch is grouped by nothing but its size and a multi-key write is
// refused by nothing, so a driver could compute any slot it liked and no
// command on the wire would differ; inside one the slot decides how many
// commands a batch becomes and which multi-key writes are refused, and both are
// visible from here. The emulator answers CLUSTER SLOTS, SHARDS and NODES as a
// single node owning every slot, so both client libraries build genuine cluster
// clients against it and both drivers take their cluster paths.
//
// What it is not is several nodes, so a command reaching the node that owns its
// keys and a slot moving under an enumeration are still owed to a real cluster.
func (h *harness) openCluster(tb testing.TB, driver, name string) iqkvs.Store {
	tb.Helper()
	switch driver {
	case rueidisDriver:
		store, err := redis.Open(tb.Context(), redis.Config{
			Addrs:               []string{h.server.Addr()},
			Name:                name,
			Cluster:             true,
			HealthTimeout:       crossHealthTimeout,
			DialTimeout:         crossDialTimeout,
			PipelineConnections: 1,
			KeepAlive:           time.Minute,
			WriteTimeout:        crossIOTimeout,
		})
		if err != nil {
			tb.Fatalf("opening the rueidis store in cluster mode: %v", err)
		}
		tb.Cleanup(func() {
			if err := store.Close(); err != nil {
				tb.Errorf("closing the rueidis store: %v", err)
			}
		})
		return store
	case goredisDriver:
		store, err := goredis.Open(tb.Context(), goredis.Config{
			Addrs:         []string{h.server.Addr()},
			Name:          name,
			Cluster:       true,
			HealthTimeout: crossHealthTimeout,
			DialTimeout:   crossDialTimeout,
			PoolSize:      1,
			ReadTimeout:   crossIOTimeout,
			WriteTimeout:  crossIOTimeout,
		})
		if err != nil {
			tb.Fatalf("opening the go-redis store in cluster mode: %v", err)
		}
		tb.Cleanup(func() {
			if err := store.Close(); err != nil {
				tb.Errorf("closing the go-redis store: %v", err)
			}
		})
		return store
	default:
		tb.Fatalf("no such driver: %s", driver)
		return nil
	}
}

// openVersioned builds the one store in this package that writes the value
// envelope.
//
// Only driver/redis implements the compare-and-swap strategies of criterion 34, so the
// envelope and the Lua programs reach the wire through it alone. The mode is
// named rather than defaulted because the envelope is the strategy that changes
// what is stored, and it is the format the two modules had to stop writing
// twice.
func (h *harness) openVersioned(tb testing.TB, name string) redis.CASStore {
	tb.Helper()
	store, err := redis.OpenCAS(tb.Context(), redis.Config{
		Addrs:               []string{h.server.Addr()},
		Name:                name,
		HealthTimeout:       crossHealthTimeout,
		DialTimeout:         crossDialTimeout,
		PipelineConnections: 1,
		KeepAlive:           time.Minute,
		WriteTimeout:        crossIOTimeout,
	}, redis.WithCAS(redis.CASEnvelope), redis.WithVersioning())
	if err != nil {
		tb.Fatalf("opening the versioned rueidis store: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the versioned store: %v", err)
		}
	})
	return store
}

// recorder is the commands the one server received, in the order they arrived.
//
// It answers the question a value read back cannot. Two drivers that each
// encoded and decoded consistently in their own way would agree about every
// value this package reads; what separates them is what went over the wire, so
// the formats that are shared are decided from the server's own record of the
// commands rather than from either driver's account of itself.
type recorder struct {
	mu   sync.Mutex
	cmds [][]string
}

// record attaches a recorder to the harness's server and detaches it when the
// test ends, so that one test's traffic is never another's evidence.
//
// It is attached after a store is opened, because a client library's handshake
// is the library's business rather than this repository's and a test that
// counted it would fail when a library added a line to it.
func (h *harness) record(tb testing.TB) *recorder {
	tb.Helper()
	return h.recordAnswering(tb, nil)
}

// recordAnswering is [harness.record] with a chance to answer a command the
// emulator does not have.
//
// The answer runs after the command is recorded and reports whether it answered
// it; anything it declines is dispatched as it would have been. It is one hook
// rather than two because the server takes one, and a second helper that
// installed its own would silently replace this one, which is why every use of
// the hook in this package goes through here.
func (h *harness) recordAnswering(tb testing.TB, answer func(*server.Peer, string, []string) bool) *recorder {
	tb.Helper()
	r := &recorder{}
	h.server.Server().SetPreHook(func(peer *server.Peer, cmd string, args ...string) bool {
		cmd = strings.ToUpper(cmd)
		r.mu.Lock()
		r.cmds = append(r.cmds, append([]string{cmd}, args...))
		r.mu.Unlock()
		return answer != nil && answer(peer, cmd, args)
	})
	tb.Cleanup(func() { h.server.Server().SetPreHook(nil) })
	return r
}

// answerTracking replies to the two CLIENT subcommands the client library's
// cache is built on.
//
// It is a scripted answer rather than an implementation. The emulator has
// neither subcommand, so without this the client-side cache cannot be
// configured at all and the note that goes with it is published by nothing;
// with it the library turns its cache on and the note reaches the comparison.
// What the scripted server does not do is send an invalidation when a key
// changes, so nothing here decides how long a stale answer can last, and
// nothing here needs to: the subject is the descriptor rather than the cache.
func answerTracking(c *server.Peer, cmd string, args []string) bool {
	if cmd != "CLIENT" || len(args) == 0 {
		return false
	}
	switch strings.ToUpper(args[0]) {
	case "TRACKING", "CACHING":
		c.WriteOK()
		return true
	}
	return false
}

// take returns everything recorded so far and empties the record.
func (r *recorder) take() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.cmds
	r.cmds = nil
	return out
}

// withName returns the recorded commands of one name, without it.
//
// The name is matched case-insensitively because a client library chooses the
// case it sends and neither driver decides it, so a comparison that cared would
// be comparing the libraries rather than the drivers.
func (r *recorder) withName(name string) [][]string {
	var out [][]string
	for _, cmd := range r.take() {
		if len(cmd) > 0 && strings.EqualFold(cmd[0], name) {
			out = append(out, cmd[1:])
		}
	}
	return out
}
