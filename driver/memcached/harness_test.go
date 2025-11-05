package memcached

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/namespace"
)

// harness is one in-process server and the configuration that reaches it.
type harness struct {
	server   *fakeServer
	protocol Protocol
}

// newHarness starts a server and returns the harness for one protocol.
func newHarness(tb testing.TB, protocol Protocol) *harness {
	tb.Helper()
	return &harness{server: newFakeServer(tb), protocol: protocol}
}

// testTimeout is the socket bound these tests run with.
//
// It is generous rather than the driver's default, because these tests run
// under the race detector on machines that are doing other things, and a
// deadline that expired under load would be a flake rather than a finding.
const testTimeout = 5 * time.Second

// config is the configuration a test opens with.
//
// The timeout is generous rather than the default, because these tests run
// under the race detector on machines that are doing other things, and a socket
// deadline that expires under load would be a flake rather than a finding.
func (h *harness) config() Config {
	return Config{
		Addrs:    []string{h.server.Addr()},
		Protocol: h.protocol,
		Timeout:  testTimeout,
		Name:     "test",
	}
}

// factory builds stores for the conformance suite.
func (h *harness) factory(opts ...Option) func(testing.TB) iqkvs.Store {
	return func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		h.server.Reset()
		store, err := Open(tb.Context(), h.config(), opts...)
		if err != nil {
			tb.Fatalf("opening a %s store: %v", h.protocol, err)
		}
		tb.Cleanup(func() { _ = store.Close() })
		return store
	}
}

// open returns one store, for the tests that want the driver's own type.
func (h *harness) open(tb testing.TB, opts ...Option) Store {
	tb.Helper()
	h.server.Reset()
	store, err := Open(tb.Context(), h.config(), opts...)
	if err != nil {
		tb.Fatalf("opening a %s store: %v", h.protocol, err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

// clock moves the server's expiry clock, which is what makes the expiry cases
// immediate rather than slow.
//
// Now reports the real time rather than the server's, because that is what the
// driver reads when it converts an expiry past the thirty-day boundary, and a
// test whose two clocks disagreed about the present would be testing the
// disagreement.
type clock struct{ server *fakeServer }

// Now returns the time the driver reads.
func (clock) Now() time.Time { return time.Now() }

// Advance moves the server's expiry clock forward.
func (c clock) Advance(d time.Duration) { c.server.Advance(d) }

// testProtocols is every value of Config.Protocol, which is what the suites
// that must pass for all four range over.
//
// It is the driver's own enumeration rather than a list written again here, and
// that is the whole of its content. A list of its own would be a list somebody
// has to remember to change: a protocol added to Config.Protocol would be
// validated, documented, given a column in MAPPING.md and driven by nothing,
// and every suite in this package would go on passing over the four it knew
// about. Reading [Protocols] instead is what makes the plan's condition, that
// conformance passes for every value of Config.Protocol, a condition about the
// values rather than about this function.
//
// ProtocolDefault is deliberately not in it and needs none: it resolves to one
// of the four, which [TestTheDefaultProtocolIsOneOfTheFour] decides on its own,
// and [TestEveryProtocolThisDriverDeclaresIsOneTheSuitesRun] is what holds this
// list to the constants rather than to itself.
func testProtocols() []Protocol {
	return Protocols()
}

// writeOptionsPreservingTTL is the options value a replace that keeps its
// expiry is made with, named so that the tests read as the intention rather
// than as a struct literal.
func writeOptionsPreservingTTL() iqkvs.WriteOptions {
	return iqkvs.WriteOptions{PreserveTTL: true}
}

// iqkvsWriteOptions is the empty options value, named for the same reason.
func iqkvsWriteOptions() iqkvs.WriteOptions { return iqkvs.WriteOptions{} }

// namespacePrefixed wraps a store so that an integration run's keys cannot
// collide with another run's on a server it shares.
//
// It is a function so that the import stays in one place and so that the
// integration test reads as what it does rather than as a wrapper call.
func namespacePrefixed(store iqkvs.Store, prefix string) iqkvs.Store {
	return namespace.Prefix(store, prefix)
}

// heldConnections tracks the connections a client dialled, so that a test can
// ask whether anybody closed them.
//
// It exists because a ping cannot decide the ownership rule on this client. The
// maintained client dials again whenever its pool is empty, so a client whose
// connections somebody closed answers a ping exactly as readily as one nobody
// touched, and a check that asked only for a ping would pass whether or not
// Close released a client it had borrowed. What is observable is the
// connections themselves, and they are observable only from the side that
// dialled them, which is why the client under this is built with a dial of the
// test's own.
type heldConnections struct {
	mu     sync.Mutex
	closed int
	open   int
}

// dial is the dial function a client is built with.
func (h *heldConnections) dial(ctx context.Context, network, address string) (net.Conn, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.open++
	h.mu.Unlock()
	return &heldConn{Conn: nc, held: h}, nil
}

// counts reports how many connections were dialled and how many were closed.
func (h *heldConnections) counts() (open, closed int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.open, h.closed
}

// heldConn is one of those connections.
type heldConn struct {
	net.Conn
	held *heldConnections
	once sync.Once
}

// Close records that somebody closed this connection, once, because a library
// is entitled to close a connection twice and a count that double-counted
// would report a leak that is not there.
func (c *heldConn) Close() error {
	c.once.Do(func() {
		c.held.mu.Lock()
		c.held.closed++
		c.held.mu.Unlock()
	})
	return c.Conn.Close()
}
