package sqlkvtest

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs/internal/testutil"
)

// SwitchProxy is a TCP proxy on loopback whose backend a test replaces
// under a live pool, as a server restarted with other TLS settings at the
// same address would be: Switch points new connections at another server
// and closes every connection already open, so the pool must dial again.
type SwitchProxy struct {
	ln net.Listener

	mu      sync.Mutex
	backend string
	conns   map[net.Conn]struct{}
	wg      sync.WaitGroup
}

// NewSwitchProxy listens on 127.0.0.1 and forwards to backend until the
// test ends.
func NewSwitchProxy(tb testing.TB, backend string) *SwitchProxy {
	tb.Helper()
	ln, err := new(net.ListenConfig).Listen(testutil.CleanupContext(tb), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	p := &SwitchProxy{ln: ln, backend: backend, conns: map[net.Conn]struct{}{}}
	p.wg.Add(1)
	go p.accept()
	tb.Cleanup(p.close)
	return p
}

// Addr is the proxy's address, host:port.
func (p *SwitchProxy) Addr() string { return p.ln.Addr().String() }

// Switch points new connections at backend and closes every open one.
func (p *SwitchProxy) Switch(backend string) {
	p.mu.Lock()
	p.backend = backend
	open := p.conns
	p.conns = map[net.Conn]struct{}{}
	p.mu.Unlock()
	for c := range open {
		_ = c.Close()
	}
}

func (p *SwitchProxy) accept() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		backend := p.backend
		p.mu.Unlock()
		server, err := new(net.Dialer).DialContext(context.Background(), "tcp", backend)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		if p.backend != backend { // switched while dialling: the old server is gone
			p.mu.Unlock()
			_, _ = client.Close(), server.Close()
			continue
		}
		p.conns[client], p.conns[server] = struct{}{}, struct{}{}
		p.mu.Unlock()
		p.wg.Add(2)
		go p.pipe(client, server)
		go p.pipe(server, client)
	}
}

// pipe copies one direction and closes both ends when it stops.
func (p *SwitchProxy) pipe(dst, src net.Conn) {
	defer p.wg.Done()
	_, err := io.Copy(dst, src)
	_ = err // a closed end is how every connection ends here
	_ = dst.Close()
	_ = src.Close()
	p.mu.Lock()
	delete(p.conns, dst)
	delete(p.conns, src)
	p.mu.Unlock()
}

func (p *SwitchProxy) close() {
	_ = p.ln.Close()
	p.Switch("")
	p.wg.Wait()
}
