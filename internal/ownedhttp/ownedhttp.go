// Package ownedhttp is the HTTP transport of a client a driver built for
// itself. It is a package of its own so that the drivers that speak no HTTP,
// which import internal/driverutil, do not link net/http.
package ownedhttp

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"

	"github.com/iqhive/iqkvs/internal/maputil"
	"github.com/iqhive/iqkvs/internal/sliceutil"
)

// Transport is the HTTP transport of a client a store built for itself,
// and so the store's to close.
//
// Closing idle connections at Close is not enough on its own, because a pool
// emptied then does not stay empty. A request can start after Close: one that
// passed the store's closed check just before it, a retry, a call through the
// escape hatch. Asking the pool for a connection turns off net/http's closing
// of connections that become idle after CloseIdleConnections, so that
// request's connection, and that of any request in flight at Close that
// finishes after it, goes back into the pool. Over HTTP/2 net/http does no such
// closing at all: a connection with a stream open at CloseIdleConnections is
// passed over and stays in the pool, idle once the stream ends. A connection
// in the pool stays open until an idle timeout, if the transport has one, so it
// and the goroutines serving it would outlive the store. So the transport
// counts every request until its response body is closed, and once it has been
// closed it releases its connections whenever the count returns to zero.
//
// A transport a caller lent is the caller's, and a store never wraps one of
// those in this.
type Transport struct {
	base *http.Transport
	dial func(ctx context.Context, network, addr string) (net.Conn, error)

	mu       sync.Mutex
	inFlight int
	closed   bool

	// connMu guards conns. Whoever holds both takes mu first, and a
	// connection's Close takes connMu alone, so a release can close
	// connections while it holds mu.
	connMu sync.Mutex
	conns  map[*conn]struct{}
}

// New wraps base, which the store built and nothing else holds, and takes
// over its dialling so that it can close every connection base opens. It
// panics if base dials its own TLS connections: net/http must see such a
// connection as the *tls.Conn it is, so it could not be wrapped and kept.
func New(base *http.Transport) *Transport {
	if base.DialTLSContext != nil || base.DialTLS != nil { //nolint:staticcheck // DialTLS is deprecated, and net/http still dials with it
		panic("ownedhttp: the base transport dials its own TLS connections")
	}
	t := &Transport{base: base, conns: make(map[*conn]struct{})}
	switch {
	case base.DialContext != nil:
		t.dial = base.DialContext
	case base.Dial != nil: //nolint:staticcheck // Dial is deprecated, and net/http still dials with it
		dial := base.Dial //nolint:staticcheck // as above
		t.dial = func(_ context.Context, network, addr string) (net.Conn, error) { return dial(network, addr) }
	default:
		var d net.Dialer
		t.dial = d.DialContext
		// net/http takes a dialler of the caller's as a reason not to
		// attempt HTTP/2 unless told to, and a base with neither a dialler
		// nor a TLS configuration would have attempted it.
		if base.TLSClientConfig == nil {
			base.ForceAttemptHTTP2 = true
		}
	}
	base.DialContext = t.dialContext
	return t
}

// RoundTrip sends a request through the base transport and counts it until
// its response body is closed.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.mu.Lock()
	t.inFlight++
	t.mu.Unlock()
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		t.finished()
		return nil, err
	}
	resp.Body = &countedBody{ReadCloser: resp.Body, finished: t.finished}
	return resp, nil
}

// Close closes the idle connections now, whatever is in flight, and every
// connection the transport dialled once no request is in flight, now or when
// the last of them finishes. It interrupts no request. It is idempotent.
func (t *Transport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	if t.inFlight == 0 {
		t.releaseLocked()
		return
	}
	t.base.CloseIdleConnections()
}

// CloseIdleConnections closes the base transport's idle connections, so that
// the method of that name on an [http.Client] over this transport reaches them.
func (t *Transport) CloseIdleConnections() { t.base.CloseIdleConnections() }

func (t *Transport) finished() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inFlight--
	if t.closed && t.inFlight == 0 {
		t.releaseLocked()
	}
}

// releaseLocked closes the pool and then every connection the transport
// dialled that is still open. It is called with mu held and the count at zero,
// so no request is using any of them, and a request that starts meanwhile
// waits for mu until they are closed.
func (t *Transport) releaseLocked() {
	t.base.CloseIdleConnections()
	t.connMu.Lock()
	open := sliceutil.Collect(maputil.Keys(t.conns))
	t.connMu.Unlock()
	for _, c := range open {
		_ = c.Close()
	}
}

// dialContext dials through the base transport's own dialler and keeps the
// connection until it is closed.
func (t *Transport) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	nc, err := t.dial(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	c := &conn{Conn: nc, t: t}
	t.connMu.Lock()
	t.conns[c] = struct{}{}
	t.connMu.Unlock()
	return c, nil
}

// conn is a connection the transport dialled, which it forgets once it is
// closed.
type conn struct {
	net.Conn
	t    *Transport
	once sync.Once
}

// Close closes the connection and forgets it.
func (c *conn) Close() error {
	c.once.Do(func() {
		c.t.connMu.Lock()
		delete(c.t.conns, c)
		c.t.connMu.Unlock()
	})
	return c.Conn.Close()
}

// countedBody tells its transport when the response it belongs to is finished
// with, once however many times it is closed.
type countedBody struct {
	io.ReadCloser
	once     sync.Once
	finished func()
}

// Close closes the body and tells the transport the request is finished.
func (b *countedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.finished)
	return err
}
