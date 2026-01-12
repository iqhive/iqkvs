package goredis

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// configMode says how the scripted server answers CONFIG GET and FUNCTION.
//
// No container is running and this module must not start one, so the
// server-dependent half of this driver is driven against an in-process Redis
// with a scripted responder for the two administrative commands it does not
// have. That is the same shape internal/driverutil tests its probe with, and it
// decides the driver's own handling of each answer rather than what a real
// server would say, which a run against a pinned container decides instead.
type configMode uint8

const (
	// configAnswers is a server that answers the diagnostics, which is what a
	// server with default settings and no access control list does.
	configAnswers configMode = iota
	// configDenied is a server whose access control list refuses CONFIG, which
	// is what a correctly locked-down deployment looks like.
	configDenied
	// configAbsent is a server that does not have the command at all, which is
	// what several managed services and every emulator look like.
	configAbsent
)

// settings are what the scripted CONFIG GET reports.
type settings struct {
	appendOnly  string
	appendFsync string
	save        string
	maxmemory   string
	notify      string
	bulkLimit   string
	functions   bool
}

// defaultSettings are a Redis whose persistence and eviction are at their
// out-of-the-box values.
func defaultSettings() settings {
	return settings{
		appendOnly:  "no",
		appendFsync: "everysec",
		save:        "3600 1 300 100 60 10000",
		maxmemory:   "noeviction",
		notify:      "",
		bulkLimit:   "536870912",
		functions:   true,
	}
}

// harness is one in-process Redis and the stores opened against it.
//
// One server is shared by a whole run rather than one per store, so that the
// clock the conformance suite advances is the clock the store in front of it
// reads. Each store starts from an empty keyspace, which the factory arranges
// by flushing the server rather than by starting another one.
type harness struct {
	server   *miniredis.Miniredis
	mode     configMode
	settings settings
}

// newHarness starts an in-process Redis with the scripted responder attached.
func newHarness(tb testing.TB, mode configMode, s settings) *harness {
	tb.Helper()
	mr := miniredis.RunT(tb)
	h := &harness{server: mr, mode: mode, settings: s}
	h.script(tb)
	return h
}

// script attaches the two administrative commands miniredis does not have.
func (h *harness) script(tb testing.TB) {
	tb.Helper()
	if h.mode == configAbsent {
		// Nothing is registered, so the server answers that the command is
		// unknown, which is what this driver treats as a refusal.
		return
	}

	err := h.server.Server().Register("CONFIG", func(c *server.Peer, _ string, args []string) {
		if h.mode == configDenied {
			c.WriteError("NOPERM this user has no permissions to run the 'config|get' command")
			return
		}
		if len(args) < 2 || !strings.EqualFold(args[0], "GET") {
			c.WriteError("ERR wrong number of arguments for 'config|get' command")
			return
		}
		known := map[string]string{
			settingAppendOnly:   h.settings.appendOnly,
			settingAppendFsync:  h.settings.appendFsync,
			settingSave:         h.settings.save,
			settingMaxmemory:    h.settings.maxmemory,
			settingNotifyEvents: h.settings.notify,
			settingBulkLimit:    h.settings.bulkLimit,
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

	err = h.server.Server().Register("FUNCTION", func(c *server.Peer, _ string, _ []string) {
		if h.mode == configDenied {
			// An access control list that refuses CONFIG refuses FUNCTION too,
			// which is what a locked-down deployment looks like and is why the
			// mode covers both.
			c.WriteError("NOPERM this user has no permissions to run the 'function|list' command")
			return
		}
		if !h.settings.functions {
			c.WriteError("ERR unknown command 'FUNCTION'")
			return
		}
		c.WriteLen(0)
	})
	if err != nil {
		tb.Fatalf("registering the scripted FUNCTION: %v", err)
	}
}

// open returns a store against the harness's server, closed when the test ends.
func (h *harness) open(tb testing.TB, opts ...Option) *Store {
	tb.Helper()
	store, err := Open(tb.Context(), h.config(), opts...)
	if err != nil {
		tb.Fatalf("opening a store: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the store: %v", err)
		}
	})
	return store
}

// config is the configuration every store in a test run is opened with.
func (h *harness) config() Config {
	return Config{
		Addrs:         []string{h.server.Addr()},
		Name:          "kvtest",
		HealthTimeout: 2 * time.Second,
		DialTimeout:   time.Second,
		// One connection per store rather than the library's several. A test
		// binary opens hundreds of stores and closes them again within a few
		// milliseconds each, and every connection is a goroutine on either
		// side of it; a pool sized for a machine's processors is what a leak
		// check sees when the machine is busy.
		PoolSize:     1,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}
}

// factory is the conformance suite's store factory.
//
// Each call empties the server first, because the suite requires a store with
// no contents and a suite that shared state between its own cases would report
// a failure in whichever ran second.
func (h *harness) factory(opts ...Option) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		h.server.FlushAll()
		return h.open(tb, opts...)
	}
}

// recorder is the commands one server received, in the order they arrived.
//
// It answers what a count cannot. Two commands that leave the keyspace in the
// same state are the same to a reader of the store and different to the server,
// so the mapping this driver claims is decided by what arrived rather than by
// what can be read back afterwards. It also sees the client library's own
// handshake, which is why a test reads the tail rather than the whole.
type recorder struct {
	mu   sync.Mutex
	cmds [][]string
}

// record attaches a recorder to the harness's server and detaches it when the
// test ends, so that one test's traffic is never another's evidence.
func (h *harness) record(tb testing.TB) *recorder {
	return h.recordAnswering(tb, nil)
}

// recordAnswering is [harness.record] with a chance to answer a command the
// emulator does not have.
//
// The answer runs after the command is recorded and reports whether it answered
// it; anything it declines is dispatched as it would have been. It is one hook
// rather than two because the server takes one, and a second test helper that
// installed its own would silently replace this one.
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

// take returns everything recorded so far and empties the record.
func (r *recorder) take() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.cmds
	r.cmds = nil
	return out
}

// count returns how many of the recorded commands have the given name.
func (r *recorder) count(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, cmd := range r.cmds {
		if len(cmd) > 0 && cmd[0] == name {
			n++
		}
	}
	return n
}

// clock advances the server's own expiry clock.
//
// It is what makes the expiry cases immediate rather than skipped: without it
// the suite waits for real time and abandons every case that needs more than a
// few seconds, which is most of them.
type clock struct{ server *miniredis.Miniredis }

// Now returns the time this driver would read, which is the real one: expiries
// are sent as a number of milliseconds from now and the server keeps the
// countdown.
func (c clock) Now() time.Time { return time.Now() }

// Advance moves the server's expiry clock forward.
func (c clock) Advance(d time.Duration) {
	if d > 0 {
		c.server.FastForward(d)
	}
}

// warm issues reads until the client library has finished opening connections.
//
// A command count is worth something only when the commands in it are this
// driver's. go-redis opens a connection on demand and hands each one a
// handshake, so the first operation on a fresh client costs several commands
// and the next costs one. Waiting for the count to settle is what separates the
// library's connection set-up from the driver's own traffic.
func (h *harness) warm(tb testing.TB, store *Store) {
	tb.Helper()
	settled := 0
	for range 512 {
		before := h.server.Server().TotalCommands()
		if _, _, err := store.Get(tb.Context(), "iqkvs-warm-up"); err != nil {
			tb.Fatalf("warming the connections: %v", err)
		}
		if h.server.Server().TotalCommands()-before != 1 {
			settled = 0
			continue
		}
		settled++
		if settled == 16 {
			return
		}
	}
	tb.Fatal("the client kept opening connections, so a command count taken now would be the library's rather than this driver's")
}
