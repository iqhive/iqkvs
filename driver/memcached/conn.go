package memcached

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
)

// dialer opens one connection to one server, with the configuration's
// transport security and its bound.
//
// It is a value rather than a function so that a test can replace the network
// underneath the three protocol implementations without replacing the pooling,
// the deadlines or the framing, which is where their defects would be.
type dialer struct {
	// dial opens the raw connection. A test replaces it; nothing else does.
	dial func(ctx context.Context, address string) (net.Conn, error)
	// timeout bounds establishing one connection when the caller's context
	// carries no earlier deadline.
	timeout time.Duration
}

// newDialer builds the dialler a configuration describes.
//
// Everything that can fail about transport security fails here, before a
// connection is attempted, which is what keeps a certificate that cannot be
// read from arriving as a handshake failure on somebody's first write.
func newDialer(cfg Config) (dialer, error) {
	tlsConfig, err := cfg.TLS.ClientConfig(driverName)
	if err != nil {
		return dialer{}, err
	}
	netDialer := &net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: cfg.KeepAlive}
	return dialer{
		timeout: cfg.DialTimeout,
		dial: func(ctx context.Context, address string) (net.Conn, error) {
			if tlsConfig == nil {
				return netDialer.DialContext(ctx, "tcp", address)
			}
			return (&tls.Dialer{NetDialer: netDialer, Config: tlsConfig}).DialContext(ctx, "tcp", address)
		},
	}, nil
}

// conn is one connection to one server, with the buffered reader and writer the
// protocols frame their commands through.
type conn struct {
	nc   net.Conn
	rw   *bufio.ReadWriter
	pool *pool
	// sent records whether this exchange has reached the socket, which is the
	// whole of the ambiguity model: a write that was never put on the wire
	// certainly did not happen and may be retried freely, and one that was may
	// have been applied by a server that then stopped answering.
	sent bool
	// broken marks a connection whose framing this driver has lost track of,
	// so that it is closed rather than returned to the free list. A connection
	// with an unread reply on it hands that reply to whoever takes it next,
	// which is how one caller comes to read another caller's value.
	broken bool
}

// bufferSize is how much of a reply one connection buffers.
//
// It is a page, which holds a whole reply line and the beginning of a body for
// every command this driver issues, so an ordinary get costs one read from the
// socket rather than two.
const bufferSize = 4096

// pool holds the connections to one server.
//
// One pool per server, because memcached servers do not know about each other:
// a connection to one is of no use to a request the selector routed to another,
// and a single shared pool would hand a command to whichever server answered
// last.
type pool struct {
	address string
	dialer  dialer
	maxIdle int

	mu     sync.Mutex
	free   []*conn
	closed bool

	// open counts the connections this pool has dialled and not yet closed,
	// which is what section 10 asks a remote driver to report and what
	// the driver report item 3's leak check counts on either side of a Close.
	open atomic.Int64
	// dialled counts every connection this pool has opened, whether or not it
	// still holds it.
	//
	// It is a total where open is a level, and the two answer different
	// questions. A pool that closed a connection and opened another holds as
	// many as it did and has dialled one more, so a caller watching for a pool
	// that opens a socket for the work rather than for its callers reads this
	// and cannot read that. It is never decremented, because an event that
	// happened does not stop having happened when its connection closes.
	dialled atomic.Int64
}

// newPool builds the pool for one server.
func newPool(address string, d dialer, maxIdle int) *pool {
	if maxIdle < 1 {
		maxIdle = 1
	}
	return &pool{address: address, dialer: d, maxIdle: maxIdle}
}

// get returns a connection, taking an idle one where there is one and dialling
// otherwise.
func (p *pool) get(ctx context.Context) (*conn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, iqkvs.ErrClosed
	}
	if n := len(p.free); n > 0 {
		c := p.free[n-1]
		p.free = p.free[:n-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()

	ctx, cancel := p.dialContext(ctx)
	defer cancel()
	nc, err := p.dialer.dial(ctx, p.address)
	if err != nil {
		return nil, err
	}
	p.open.Add(1)
	p.dialled.Add(1)
	c := &conn{
		nc:   nc,
		rw:   bufio.NewReadWriter(bufio.NewReaderSize(nc, bufferSize), bufio.NewWriterSize(nc, bufferSize)),
		pool: p,
	}
	// A pool closed while this dial was in flight must not keep the
	// connection, or a Close that returned would leave a socket open behind
	// it.
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		c.discard()
		return nil, iqkvs.ErrClosed
	}
	p.mu.Unlock()
	return c, nil
}

// dialContext bounds one dial.
func (p *pool) dialContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.dialer.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, p.dialer.timeout)
}

// put returns a connection to the free list, or closes it when the pool is full
// or the connection is no longer trustworthy.
func (p *pool) put(c *conn) {
	if c == nil {
		return
	}
	if c.broken {
		c.discard()
		return
	}
	p.mu.Lock()
	if p.closed || len(p.free) >= p.maxIdle {
		p.mu.Unlock()
		c.discard()
		return
	}
	p.free = append(p.free, c)
	p.mu.Unlock()
}

// close releases every idle connection and refuses further use.
//
// A connection in flight is not closed here: the caller that holds it will
// return it, find the pool closed and discard it, so a Close concurrent with an
// operation does not pull the socket out from under a read in progress.
func (p *pool) close() error {
	p.mu.Lock()
	p.closed = true
	free := p.free
	p.free = nil
	p.mu.Unlock()

	var err error
	for _, c := range free {
		err = errors.Join(err, c.closeConn())
	}
	return err
}

// openConnections reports how many connections this pool holds.
func (p *pool) openConnections() int { return int(p.open.Load()) }

// dials reports how many connections this pool has opened altogether.
func (p *pool) dials() int { return int(p.dialled.Load()) }

// discard closes a connection without reporting the failure, for the paths
// where the connection is already being thrown away.
func (c *conn) discard() { _ = c.closeConn() }

// closeConn closes the socket and decrements the pool's count once.
func (c *conn) closeConn() error {
	if c.pool != nil {
		c.pool.open.Add(-1)
		c.pool = nil
		return c.nc.Close()
	}
	return nil
}

// deadline puts the caller's bound on the socket and returns the function that
// takes it off again.
//
// Two things bound a request and they are not the same. The context is the
// caller's, and a context cancelled while a reply is being waited for has to
// interrupt the read rather than be noticed after it, which is what the
// [context.AfterFunc] does: setting the deadline to now makes the read in
// progress fail at once. The configured timeout is this driver's, and applies
// when the caller set no deadline of their own, so that a server that accepts a
// connection and never answers does not hold a goroutine for ever.
func (c *conn) deadline(ctx context.Context, timeout time.Duration) func() {
	when, ok := ctx.Deadline()
	if !ok || (timeout > 0 && time.Now().Add(timeout).Before(when)) {
		if timeout > 0 {
			when, ok = time.Now().Add(timeout), true
		}
	}
	if ok {
		_ = c.nc.SetDeadline(when)
	}
	stop := context.AfterFunc(ctx, func() { _ = c.nc.SetDeadline(time.Now()) })
	return func() {
		if !stop() {
			// The context finished and the watcher has run, or is running, and
			// what it does is move this connection's deadline. A connection
			// whose deadline somebody else is still changing is not one to
			// hand to the next caller, whose read would then fail for a reason
			// belonging to an operation that has already returned.
			c.broken = true
			return
		}
		// The bound belonged to one exchange. Clearing it means a connection
		// that sat in the pool past its deadline is not one whose next read
		// fails before it starts.
		_ = c.nc.SetDeadline(time.Time{})
	}
}

// flush puts what has been written on to the socket and records that the whole
// command is there.
//
// Every command goes out through this rather than through the writer directly,
// because the moment the last of the bytes leaves is the moment a failure stops
// being certainly harmless and starts being ambiguous, and a driver that
// guessed would either retry a write that happened or refuse to retry one that
// did not.
//
// A flush that failed leaves this false, and that is a claim about the command
// rather than about the bytes: every command this driver sends ends with the
// flush that carries its last byte, so a flush that did not complete left the
// server holding a command it cannot act on, waiting for the rest of it. A
// flush that succeeded is the other case, and it is still only a claim about
// this end of the connection: the bytes are in the kernel's hands, the server
// may never see them, and that is exactly the uncertainty the ambiguous
// classification exists to report.
func (c *conn) flush() error {
	if err := c.rw.Flush(); err != nil {
		return err
	}
	c.sent = true
	return nil
}

// begin marks the start of one exchange, before anything is written.
func (c *conn) begin() { c.sent = false }

// fail records that the connection can no longer be reused and returns the
// error the caller should report.
//
// A cancelled or expired context is reported as the context's own error rather
// than as the timeout the socket produced, because a caller that gave up is not
// the same event as a server that did not answer, and only one of them says
// anything about the backend.
//
// The answer carries whether the request reached the socket, so that the store
// above classifies the failure from what happened rather than from the safe
// assumption it would otherwise have to make.
func (c *conn) fail(ctx context.Context, err error) error {
	c.broken = true
	if ctxErr := ctx.Err(); ctxErr != nil {
		return &wireError{sent: c.sent, err: ctxErr}
	}
	return &wireError{sent: c.sent, err: err}
}
