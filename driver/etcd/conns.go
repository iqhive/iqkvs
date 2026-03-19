package etcd

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc/stats"
)

// connections counts the transport connections a client this driver built
// currently holds.
//
// Section 10 asks a remote driver to report its connection count and no
// portable Store surface can answer it: a connection is the client library's
// business, and the only seam a driver owns is the one it gives the library
// when it builds the client.
//
// The seam chosen here is the transport's statistics handler rather than a
// dialler. A dialler would have to reimplement the client library's own
// interpretation of an address, which knows about schemes and about unix
// sockets, and a driver that got that subtly wrong would break connections in a
// deployment shape its tests do not have. A statistics handler is additive: the
// library keeps its dialler and this counts what it opened.
type connections struct {
	open atomic.Int64
}

// TagConn is part of the transport's statistics interface and tags nothing.
func (c *connections) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

// HandleConn counts a connection opening and closing.
func (c *connections) HandleConn(_ context.Context, s stats.ConnStats) {
	switch s.(type) {
	case *stats.ConnBegin:
		c.open.Add(1)
	case *stats.ConnEnd:
		c.open.Add(-1)
	}
}

// TagRPC is part of the same interface and tags nothing.
func (c *connections) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

// HandleRPC is part of the same interface and counts nothing: the request count
// section 10 also asks for is taken at the benchmark's own interceptor, where
// it can be attributed to the operation that made it.
func (c *connections) HandleRPC(context.Context, stats.RPCStats) {}

// count returns how many connections are open now.
//
// It can be transiently negative in principle, if the transport reported a
// connection ending that this handler never saw begin, so it is floored: a
// negative count would be read as a number rather than as a defect.
func (c *connections) count() int {
	if n := c.open.Load(); n > 0 {
		return int(n)
	}
	return 0
}
