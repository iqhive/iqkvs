package sqlkvtest

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs/internal/testutil"
)

// HookProxy is a TCP proxy on loopback that hands every chunk it forwards
// to a hook first, in the goroutine that forwards that direction of that
// connection: a hook that sleeps delays the chunk, as a slow network would,
// and one that blocks holds that connection's direction until it returns,
// while every other connection carries on. A test reaches a networked
// engine through it to put time between two statements of one operation.
type HookProxy struct {
	ln      net.Listener
	backend string
	// toServer and toClient see each chunk before it is forwarded.
	toServer, toClient func(chunk []byte)

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

// NewHookProxy listens on 127.0.0.1 and forwards to backend until the test
// ends, handing each chunk the client sends to toServer and each the server
// sends to toClient before forwarding it. Either hook may be nil.
func NewHookProxy(tb testing.TB, backend string, toServer, toClient func(chunk []byte)) *HookProxy {
	tb.Helper()
	ln, err := new(net.ListenConfig).Listen(testutil.CleanupContext(tb), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	p := &HookProxy{ln: ln, backend: backend, toServer: toServer, toClient: toClient, conns: map[net.Conn]struct{}{}}
	p.wg.Add(1)
	go p.accept()
	tb.Cleanup(p.close)
	return p
}

// Addr is the proxy's address, host:port.
func (p *HookProxy) Addr() string { return p.ln.Addr().String() }

func (p *HookProxy) accept() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		server, err := new(net.Dialer).DialContext(context.Background(), "tcp", p.backend)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.conns[client], p.conns[server] = struct{}{}, struct{}{}
		p.mu.Unlock()
		p.wg.Add(2)
		go p.pipe(server, client, p.toServer)
		go p.pipe(client, server, p.toClient)
	}
}

// pipe copies one direction, chunk by chunk through hook, and closes both
// ends when it stops.
func (p *HookProxy) pipe(dst, src net.Conn, hook func([]byte)) {
	defer p.wg.Done()
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if hook != nil {
				hook(buf[:n])
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				break
			}
		}
		if err != nil {
			break
		}
	}
	_, _ = dst.Close(), src.Close()
	p.mu.Lock()
	delete(p.conns, dst)
	delete(p.conns, src)
	p.mu.Unlock()
}

func (p *HookProxy) close() {
	_ = p.ln.Close()
	p.mu.Lock()
	open := p.conns
	p.conns = map[net.Conn]struct{}{}
	p.mu.Unlock()
	for c := range open {
		_ = c.Close()
	}
	p.wg.Wait()
}
