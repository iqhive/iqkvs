package sqlite

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
)

// interrupt is a connection's interrupt context, installed once with
// SetInterrupt and reused for every statement.
//
// ncruces stops a running statement only through the context installed on
// its connection, which its progress and busy handlers poll through Err, and
// installing a new context from another goroutine is a data race on a
// connection somebody else is using. So each connection keeps one of these
// for its whole life and the operation that holds the connection points it
// at the caller's context: no allocation per operation, and Close stops every
// running statement by setting the executor's closed flag, which Err reads.
//
// Commit and Rollback run with ignoreClosed set and the background context,
// so that a transaction a statement has already done its work in is ended
// rather than abandoned by a Close that arrives during it.
//
// Only Err is read by ncruces. Done and Deadline follow the caller's context
// and do not see the closed flag; nothing here waits on Done.
type interrupt struct {
	closed       *atomic.Bool
	ignoreClosed bool
	ctx          context.Context
}

// Deadline is the caller's.
func (i *interrupt) Deadline() (time.Time, bool) { return i.ctx.Deadline() }

// Done is the caller's.
func (i *interrupt) Done() <-chan struct{} { return i.ctx.Done() }

// Err reports a closed store first, then the caller's context.
func (i *interrupt) Err() error {
	if !i.ignoreClosed && i.closed.Load() {
		return iqkvs.ErrClosed
	}
	return i.ctx.Err()
}

// Value is the caller's.
func (i *interrupt) Value(key any) any { return i.ctx.Value(key) }
