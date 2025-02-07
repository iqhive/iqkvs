package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// DefaultConsistentScanTimeout bounds how long a consistent walk holds its
// snapshot when the configuration names no bound.
const DefaultConsistentScanTimeout = 30 * time.Second

// ConsistentScanReady reports whether a consistent walk runs here: the
// engine module allows it (Tuning.ConsistentScan, which it sets only when a
// walk holding one connection leaves the caller another), and a networked
// engine supplies the clock statement every page is judged by.
func (s *Store) ConsistentScanReady() bool {
	return s.tuning.ConsistentScan && (s.spec.Clock == ClockBoundNow || s.Has(StmtClock))
}

// consistentWalk visits live entries as of one point in time: every page is
// read on one reader inside one read-only snapshot transaction (SQLite's
// deferred BEGIN on a WAL reader, REPEATABLE READ READ ONLY on PostgreSQL
// and MySQL), and liveness is judged by one clock reading taken inside it.
// Each page is still read completely before any of it is visited, but the
// connection and its snapshot are held across the caller's loop, for at most
// Tuning.ConsistentScanTimeout: a page asked for after that fails with
// ErrTimeout. While it is held the engine keeps every row version the
// snapshot can see, holding back SQLite's checkpoint, PostgreSQL's vacuum and
// InnoDB's purge.
func (s *Store) consistentWalk(ctx context.Context, o iqkvs.ScanOptions, values bool,
	visit func(iqkvs.ScanEntry) bool, fail func(error),
) {
	const op = iqkvs.OpScan
	if err := s.enter(op); err != nil {
		fail(err)
		return
	}
	defer s.leave()
	timeout := s.tuning.ConsistentScanTimeout
	if timeout <= 0 {
		timeout = DefaultConsistentScanTimeout
	}
	wctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// wrap is the store's, but a walk that outlived its own bound, and not
	// the caller's context, says so as ErrTimeout naming the bound.
	wrap := func(err error) error {
		if ctx.Err() == nil && errors.Is(wctx.Err(), context.DeadlineExceeded) {
			return driverutil.Wrap(op, s.spec.Driver,
				fmt.Errorf("%w: %s: a consistent scan held its snapshot for longer than its bound of %v",
					iqkvs.ErrTimeout, s.spec.Driver, timeout),
				driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryBackoff})
		}
		return s.wrap(wctx, op, false, err)
	}
	c, err := s.exec.Acquire(wctx, RoleRead)
	if err != nil {
		fail(wrap(err))
		return
	}
	c.SetContext(wctx)
	var held error
	defer func() {
		// The caller's loop may stop the walk, or panic in it; either way
		// the snapshot ends and the connection goes back here.
		if c.InTxn() {
			held = errors.Join(held, c.Rollback())
		}
		c.Release(held)
	}()
	if held = c.Begin(TxReadSnapshot); held != nil {
		fail(wrap(held))
		return
	}
	at := s.instant()
	if at.Server {
		now, err := s.engineNow(c, at)
		if err != nil {
			held = err
			fail(wrap(err))
			return
		}
		at = Instant{NowMS: now}
	}
	s.pages(o, values, func(fn func(c Conn, at Instant) error) error {
		if err := wctx.Err(); err != nil {
			held = &ExecError{Phase: PhaseStatement, NotSent: true, Err: err}
			return wrap(held)
		}
		if err := fn(c, at); err != nil {
			held = err
			return wrap(err)
		}
		return nil
	}, visit, fail)
}
