package etcd

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// An embedded etcd is a real server. It speaks the same protocol over the same
// transport, keeps the same raft log and enforces the same limits as the
// process an operator runs; what it is not is the pinned container the phase's
// integration job uses, and the difference is recorded in this checkpoint's
// report rather than hidden behind the word "backend".
//
// One node is shared by the whole package, because starting one costs about
// half a second and the suites here open hundreds of stores. Each store gets a
// prefix of its own, which is what makes "a store with no contents" true
// without restarting anything. The tests that need several members, or a
// member they can stop, start their own.

// shared is the single node every test that needs only one talks to.
var shared *server

// prefixCounter hands each store its own keyspace.
var prefixCounter atomic.Int64

// TestMain starts the shared node once and stops it at the end.
func TestMain(m *testing.M) {
	node, err := startServer("shared", freePorts(2))
	if err != nil {
		fmt.Fprintln(os.Stderr, "starting the embedded etcd:", err)
		os.Exit(1)
	}
	shared = node
	code := m.Run()
	node.close()
	os.Exit(code)
}

// server is one embedded etcd member.
type server struct {
	etcd     *embed.Etcd
	name     string
	client   string
	peer     string
	dir      string
	ports    []int
	starting embed.Config
}

// Endpoint returns the client address this member listens on.
func (s *server) Endpoint() string { return s.client }

// close stops the member and removes its data directory.
func (s *server) close() {
	if s.etcd != nil {
		s.etcd.Close()
		s.etcd = nil
	}
	_ = os.RemoveAll(s.dir)
}

// stop halts the member without removing its data, so that it can be started
// again and rejoin.
func (s *server) stop() {
	if s.etcd != nil {
		s.etcd.Close()
		s.etcd = nil
	}
}

// restart brings a stopped member back with the same identity and the same
// data directory.
func (s *server) restart() error {
	etcd, err := embed.StartEtcd(&s.starting)
	if err != nil {
		return err
	}
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(readyWait):
		etcd.Close()
		return fmt.Errorf("the member %q did not become ready", s.name)
	}
	s.etcd = etcd
	return nil
}

// readyWait is how long a member is given to become ready before the test gives
// up on it, which is generous because a busy machine running the race detector
// is slower than an idle one and a flaky start is worse than a slow one.
const readyWait = 45 * time.Second

// startServer starts one member that is its own cluster.
func startServer(name string, ports []int) (*server, error) {
	return startMember(name, ports, "")
}

// startMember starts one member, optionally as part of a cluster whose full
// membership is given.
func startMember(name string, ports []int, initialCluster string) (*server, error) {
	return startMemberWith(name, ports, initialCluster, nil)
}

// startMemberWith is [startMember] with a chance to change the member's
// configuration before it starts, for the test that needs a server configured
// as an operator might and the shared one is not.
func startMemberWith(name string, ports []int, initialCluster string, configure func(*embed.Config)) (*server, error) {
	dir, err := os.MkdirTemp("", "iqkvs-etcd-")
	if err != nil {
		return nil, err
	}

	client := fmt.Sprintf("http://127.0.0.1:%d", ports[0])
	peer := fmt.Sprintf("http://127.0.0.1:%d", ports[1])
	if initialCluster == "" {
		initialCluster = name + "=" + peer
	}

	cfg := embed.NewConfig()
	cfg.Name = name
	cfg.Dir = dir
	cfg.ListenClientUrls = mustURLs(client)
	cfg.AdvertiseClientUrls = mustURLs(client)
	cfg.ListenPeerUrls = mustURLs(peer)
	cfg.AdvertisePeerUrls = mustURLs(peer)
	cfg.InitialCluster = initialCluster
	cfg.InitialClusterToken = "iqkvs-test"
	cfg.LogLevel = "error"
	// The member's own log goes nowhere. A test that needs it changes this
	// line; leaving it on prints a page of shutdown noise for every server the
	// package starts, which buries the failures a reader came for.
	cfg.LogOutputs = []string{os.DevNull}
	// The member writes its log and its database without waiting for either to
	// reach the disk. Every write a test makes is a raft entry, and a member
	// syncs each entry before it answers: on Windows that is FlushFileBuffers,
	// which a hosted runner's virtual disk answers slowly enough that the shared
	// node fell behind its own request timeout, and tests failed with the
	// server's "request timed out" rather than with anything about this
	// driver. Nothing here needs the sync. It protects against the machine
	// losing power, which no test can arrange; a member stopped and started
	// again in this process, which is the most any test here does, reads back
	// what the operating system already holds whether or not it has reached
	// the disk. A test that needs a slow server says so with its own delay
	// rather than relying on the runner's disk to be one.
	cfg.UnsafeNoFsync = true
	if configure != nil {
		configure(cfg)
	}

	s := &server{name: name, client: client, peer: peer, dir: dir, ports: ports, starting: *cfg}
	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(readyWait):
		etcd.Close()
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("the member %q did not become ready", name)
	}
	s.etcd = etcd
	return s, nil
}

// startCluster starts a cluster of the given size and waits for it to elect a
// leader.
//
// It is what the tests a single node cannot produce need: a leader change, a
// member that lags, and a serialisable read that can be told from a
// linearizable one.
func startCluster(tb testing.TB, size int) []*server {
	tb.Helper()

	ports := make([][]int, size)
	names := make([]string, size)
	initial := make([]string, 0, size)
	for i := range size {
		ports[i] = freePorts(2)
		names[i] = fmt.Sprintf("member-%d", i)
		initial = append(initial, fmt.Sprintf("%s=http://127.0.0.1:%d", names[i], ports[i][1]))
	}
	cluster := strings.Join(initial, ",")

	members := make([]*server, size)
	errs := make([]error, size)
	var wg sync.WaitGroup
	for i := range size {
		wg.Go(func() { members[i], errs[i] = startMember(names[i], ports[i], cluster) })
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		for _, m := range members {
			if m != nil {
				m.close()
			}
		}
		tb.Skipf("a cluster of %d embedded members would not start: %v", size, err)
	}
	tb.Cleanup(func() {
		for _, m := range members {
			m.close()
		}
	})
	return members
}

// endpointsOf returns every member's client address.
func endpointsOf(members []*server) []string {
	out := make([]string, 0, len(members))
	for _, m := range members {
		if m.etcd != nil {
			out = append(out, m.client)
		}
	}
	return out
}

// leaderOf returns the member the cluster currently considers its leader.
func leaderOf(members []*server) *server {
	for _, m := range members {
		if m.etcd == nil {
			continue
		}
		if m.etcd.Server.Leader() == m.etcd.Server.MemberID() {
			return m
		}
	}
	return nil
}

// freePorts returns addresses nothing is listening on.
//
// It binds, reads the port and unbinds, which is a race against anything else
// on the machine that binds in the same instant. The alternative is a fixed
// range, which is a race against the last test run that has not finished
// closing its sockets, and that one loses more often.
func freePorts(n int) []int {
	ports := make([]int, 0, n)
	listeners := make([]net.Listener, 0, n)
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic("iqkvs/etcd: no free port for the embedded server: " + err.Error())
		}
		listeners = append(listeners, l)
		ports = append(ports, l.Addr().(*net.TCPAddr).Port)
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	return ports
}

// mustURLs parses addresses that this package wrote itself.
func mustURLs(raw ...string) []url.URL {
	out := make([]url.URL, 0, len(raw))
	for _, r := range raw {
		u, err := url.Parse(r)
		if err != nil {
			panic("iqkvs/etcd: the test wrote an address it cannot parse: " + err.Error())
		}
		out = append(out, *u)
	}
	return out
}

// uniquePrefix hands out a keyspace nothing else uses.
//
// The counter alone made it unique inside one process, and the shared node is
// not always this process's own: a benchmark cell pointed at the integration
// stack's server counts the leases the keys under its own prefix carry, and a
// second process that had also started counting from one would be counting the
// first process's keys and failing on them. The process identifier and the
// clock are what make the keyspace this run's rather than this process's.
func uniquePrefix() string {
	return fmt.Sprintf("/iqkvs-test/%d-%d-%d/", os.Getpid(), time.Now().UnixNano(), prefixCounter.Add(1))
}

// harness builds stores against a set of endpoints.
type harness struct {
	endpoints []string
	base      Config
}

// newHarness builds a harness over the shared node.
func newHarness() *harness {
	return &harness{endpoints: []string{shared.Endpoint()}}
}

// newOwnHarness starts a node for one test and builds a harness over it.
//
// A test that compacts needs one. Compaction is a property of the whole
// cluster's history rather than of a keyspace, so a test that compacted the
// shared node would discard the revisions every other test in the package was
// enumerating from, and the failures would land on whichever test happened to
// be running.
func newOwnHarness(tb testing.TB) *harness {
	tb.Helper()
	node, err := startServer(fmt.Sprintf("own-%d", prefixCounter.Add(1)), freePorts(2))
	if err != nil {
		tb.Skipf("a node of this test's own would not start: %v", err)
	}
	tb.Cleanup(node.close)
	return &harness{endpoints: []string{node.Endpoint()}}
}

// newClusterHarness builds a harness over a cluster the caller started.
func newClusterHarness(members []*server) *harness {
	return &harness{endpoints: endpointsOf(members)}
}

// config returns a configuration with a keyspace of its own.
func (h *harness) config(opts ...Option) Config {
	cfg := h.base
	cfg.Endpoints = h.endpoints
	cfg.Prefix = uniquePrefix()
	cfg.HealthTimeout = 10 * time.Second
	cfg.DialTimeout = 10 * time.Second
	return cfg.apply(opts)
}

// openAt builds a store over a keyspace the caller names, so that two stores
// can look at the same keys.
func (h *harness) openAt(tb testing.TB, prefix string, opts ...Option) *Store {
	tb.Helper()
	cfg := h.config(opts...)
	cfg.Prefix = prefix
	store, err := Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening a store: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// open builds a store and closes it when the test ends.
func (h *harness) open(tb testing.TB, opts ...Option) *Store {
	tb.Helper()
	store, err := Open(tb.Context(), h.config(opts...))
	if err != nil {
		tb.Fatalf("opening a store: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// factory is the conformance suite's shape: a fresh, empty store per call.
//
// Fresh is a prefix nothing else has used rather than a restarted server. A
// keyspace nobody has written to is empty, which is what the suite needs, and a
// restart per case would cost minutes.
func (h *harness) factory(opts ...Option) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		store, err := Open(tb.Context(), h.config(opts...))
		if err != nil {
			tb.Fatalf("opening a store: %v", err)
		}
		return store
	}
}

// nopLogger is the logger this driver gives the client library, so that it
// writes nothing to standard error on a caller's behalf.
func nopLogger() *zap.Logger { return zap.NewNop() }

// rawClient builds a client this package owns, for the tests about borrowing.
func rawClient(tb testing.TB, endpoints []string) *clientv3.Client {
	tb.Helper()
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
	})
	if err != nil {
		tb.Fatalf("building a client to lend: %v", err)
	}
	tb.Cleanup(func() { _ = client.Close() })
	return client
}
