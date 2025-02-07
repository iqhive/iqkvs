package sqlkv

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// DefaultSweepBatch is the rows one sweep statement removes when the tuning
// names no batch.
const DefaultSweepBatch = 1000

// ttlState is the expiry operations' per-store state, embedded in Store: the
// background sweeper, when Tuning.SweepInterval started one.
type ttlState struct {
	sweepMu     sync.Mutex
	sweepCancel context.CancelFunc
	sweepDone   chan struct{}
}

// startSweeper starts the background sweeper. New calls it once, before the
// store is returned, when Tuning.SweepInterval is positive.
func (s *Store) startSweeper() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.sweepMu.Lock()
	s.sweepCancel, s.sweepDone = cancel, done
	s.sweepMu.Unlock()
	go s.sweepLoop(ctx, s.tuning.SweepInterval, done)
}

// sweepLoop sweeps every interval until ctx ends. Each tick removes every
// row lapsed past the grace, a batch at a time, and a failure is logged and
// waits for the next tick: the sweeper never stops on an error, and a store
// whose sweeps fail serves exactly what it would without one.
func (s *Store) sweepLoop(ctx context.Context, interval time.Duration, done chan struct{}) {
	defer close(done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := s.Sweep(ctx, 0)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil && s.logger != nil:
			s.logger.Warn("a background sweep failed", "driver", s.spec.Driver, "removed", n, "error", err)
		case n > 0 && s.logger != nil:
			s.logger.Debug("a background sweep removed lapsed rows", "driver", s.spec.Driver, "removed", n)
		}
	}
}

// sweepNote says what removes lapsed rows, for the descriptor.
func (s *Store) sweepNote() string {
	switch {
	case !s.Has(StmtSweep):
		return "no sweep: lapsed rows stay until a write reclaims them or a delete removes them, and Len, Bytes and scans read past them"
	case s.tuning.SweepInterval > 0:
		return "a background sweeper removes rows lapsed past the grace every " + s.tuning.SweepInterval.String() +
			"; Len, Bytes and scans read past lapsed rows it has not yet removed"
	default:
		return "no background sweeper runs (SweepInterval is zero), so lapsed rows accumulate until a write reclaims " +
			"them or Sweep removes them, and Len, Bytes and scans read past them"
	}
}

// stopTTL stops the background sweeper, if one runs, and waits for it to
// return. Its context is cancelled first, which interrupts a statement it
// has in flight, so the wait is for an interrupted statement and never for
// a busy connection to be released by anyone else.
func (s *Store) stopTTL() {
	s.sweepMu.Lock()
	cancel, done := s.sweepCancel, s.sweepDone
	s.sweepCancel, s.sweepDone = nil, nil
	s.sweepMu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
}

// Sweep removes rows whose deadline passed more than Tuning.SweepGrace ago:
// at most limit of them, or with limit zero every one, earliest deadline
// first, and reports how many it removed. Lapsed rows are invisible to every
// read whether or not they are swept; without a sweep they stay in the
// table, and its indexes, until a write reclaims the key.
//
// It runs one statement per batch of Tuning.SweepBatch rows, each its own
// short write, so no batch holds locks for long. Each statement re-checks
// the deadline on the row it deletes, after any lock it waited for: a key
// written again since the statement chose it keeps its new value.
func (s *Store) Sweep(ctx context.Context, limit int) (int, error) {
	op := iqkvs.OpDelete
	r, err := s.stmt(op, StmtSweep)
	if err != nil {
		return 0, err
	}
	if err := s.guardCtx(ctx, op); err != nil {
		return 0, err
	}
	if limit < 0 {
		return 0, driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: %s: the sweep limit is %d", iqkvs.ErrInvalidArgument, s.spec.Driver, limit))
	}
	batch := s.tuning.SweepBatch
	if batch <= 0 {
		batch = DefaultSweepBatch
	}
	grace := s.tuning.SweepGrace.Milliseconds()
	removed := 0
	for limit == 0 || removed < limit {
		n := batch
		if limit > 0 {
			n = min(n, limit-removed)
		}
		var got int64
		run := s.write
		if s.spec.TTL.Sweep == SweepOrderLimit {
			run = s.writeTx
		}
		err := run(ctx, op, func(c Conn, at Instant) error {
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			st.BindInt64(ParamGrace, grace)
			st.BindInt64(ParamLimit, int64(n))
			s.bindClock(st, at)
			got, err = st.Exec()
			if cerr := st.Close(); err == nil {
				err = cerr
			}
			return err
		})
		if err != nil {
			return removed, err
		}
		removed += int(got)
		if got < int64(n) {
			break
		}
	}
	return removed, nil
}
