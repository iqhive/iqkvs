package goredis

import (
	"context"
	"net"
	"sync"
)

// connections is the set of connections this store's client holds open.
//
// It exists for two reasons and each of them would have been enough. Section
// 10 requires a remote driver to report its connection count and no Store
// surface does, and the driver report's third item asks a leak check to count
// connections, which nothing portable can see because a client library's pool
// is its own business. Supplying the dial function is the one place a driver
// can see the seam from.
//
// The client library's own PoolStats would answer the first question and not
// the second: it counts what the pool believes it holds, so a connection the
// pool has handed out and forgotten does not appear in it, and a leak check
// wants exactly the ones nobody is going to close. Counting at the dialler
// counts what was opened.
//
// The second reason is [connections.closeRemaining]. The client library's own
// Close returns the pooled connections and closes them, and it can return while
// a connection it had handed out is still open. A store whose Close returns has
// released its resources, so what is left is closed here rather than left to
// come apart in its own time.
type connections struct {
	mu   sync.Mutex
	open map[net.Conn]struct{}
}

// newConnections returns an empty set.
func newConnections() *connections { return &connections{open: map[net.Conn]struct{}{}} }

// dial wraps a dial function so that what it returns is counted, and what it
// fails with is marked as a failure from before any request was written.
//
// It is a wrapper rather than a dialler of its own because the client library
// decides how to dial: the address, the timeouts, the keep-alive and the
// transport security are all its own, and a driver that dialled for itself
// would be reimplementing them slightly differently.
func (c *connections) dial(
	inner func(context.Context, string, string) (net.Conn, error),
) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := inner(ctx, network, address)
		if err != nil {
			return nil, &dialError{err: err}
		}
		return c.track(conn), nil
	}
}

// track records a connection and returns it wrapped so that closing it is
// noticed.
func (c *connections) track(conn net.Conn) net.Conn {
	wrapped := &countedConn{Conn: conn, set: c}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open[wrapped] = struct{}{}
	return wrapped
}

// forget removes a connection that has been closed.
func (c *connections) forget(conn net.Conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.open, conn)
}

// count returns how many connections are open.
func (c *connections) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.open)
}

// closeRemaining closes whatever the client library left open.
//
// It runs after that library's own Close has returned, so anything still here
// is a connection nothing is going to use again, and the background loops
// parked on it end when it does.
func (c *connections) closeRemaining() {
	c.mu.Lock()
	remaining := make([]net.Conn, 0, len(c.open))
	for conn := range c.open {
		remaining = append(remaining, conn)
	}
	c.mu.Unlock()

	for _, conn := range remaining {
		// The error is the one a connection that is already going away
		// reports, and there is nothing left to do about it.
		_ = conn.Close()
	}
}

// countedConn is one connection, removed from the set when it is closed.
type countedConn struct {
	net.Conn
	set  *connections
	once sync.Once
}

// Close releases the connection and stops counting it. Closing twice is
// ordinary here, because the store closes whatever the client library left.
func (c *countedConn) Close() error {
	c.once.Do(func() { c.set.forget(c) })
	return c.Conn.Close()
}
