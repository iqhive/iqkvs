package sqlkv

import (
	"context"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TTLResolution is the granularity of every deadline: a millisecond, rounded
// up, so a key never lapses earlier than the caller asked.
const TTLResolution = time.Millisecond

// Has reports whether the engine supplies a statement, which is what decides
// whether the operation that needs it is offered.
func (s *Store) Has(ids ...StmtID) bool {
	for _, id := range ids {
		if s.table.Lookup(id) == nil {
			return false
		}
	}
	return true
}

// stmt returns a statement the engine supplies, or the refusal of an
// operation that needs one it does not.
func (s *Store) stmt(op iqkvs.Operation, id StmtID) (*Rendered, error) {
	if r := s.table.Lookup(id); r != nil {
		return r, nil
	}
	return nil, driverutil.Unsupported(op, s.spec.Driver)
}

// ttlMillis checks an expiry an operation requires to be positive and returns
// it in milliseconds, rounded up.
func (s *Store) ttlMillis(op iqkvs.Operation, ttl time.Duration) (int64, error) {
	if ttl <= 0 {
		return 0, driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: %s: the expiry must be positive, got %v", iqkvs.ErrInvalidTTL, s.spec.Driver, ttl))
	}
	return driverutil.TTLMilliseconds(ttl), nil
}

// writeMode turns write options into the @expmode and @ttl a statement
// binds: an expiry wins over PreserveTTL, as every driver here has it.
func (s *Store) writeMode(op iqkvs.Operation, o iqkvs.WriteOptions) (ExpMode, int64, error) {
	switch {
	case o.TTL < 0:
		return 0, 0, driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: %s: the expiry is %v", iqkvs.ErrInvalidTTL, s.spec.Driver, o.TTL))
	case o.TTL > 0:
		return ExpTTL, driverutil.TTLMilliseconds(o.TTL), nil
	case o.PreserveTTL:
		return ExpPreserve, 0, nil
	default:
		return ExpPersistent, 0, nil
	}
}

// SetTTL writes a value that lapses after ttl, which must be positive.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	r, err := s.stmt(iqkvs.OpSet, StmtSetTTL)
	if err != nil {
		return err
	}
	if err := s.guard(ctx, iqkvs.OpSet, key); err != nil {
		return err
	}
	if err := s.guardValue(iqkvs.OpSet, value); err != nil {
		return err
	}
	ms, err := s.ttlMillis(iqkvs.OpSet, ttl)
	if err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpSet, func(c Conn, at Instant) error {
		return s.execPut(c, r, at, key, value, ms)
	})
}

// execPut runs Set or SetTTL's statement for one key.
func (s *Store) execPut(c Conn, r *Rendered, at Instant, key string, value []byte, ttlMS int64) error {
	st, err := c.Stmt(r)
	if err != nil {
		return err
	}
	st.BindBlob(ParamKey, keyBytes(key))
	st.BindBlob(ParamValue, value)
	st.BindInt64(ParamLife, s.newLife())
	st.BindInt64(ParamTTL, ttlMS)
	s.bindClock(st, at)
	return execOnce(st)
}

// Exists reports whether a live row holds key, without reading its value.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	r, err := s.stmt(iqkvs.OpExists, StmtExists)
	if err != nil {
		return false, err
	}
	if err := s.guard(ctx, iqkvs.OpExists, key); err != nil {
		return false, err
	}
	var found bool
	err = s.read(ctx, iqkvs.OpExists, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(Stmt) {})
		return err
	})
	return found, err
}

// Expiration reports a key's deadline, judged on the clock that judges
// liveness: the remaining time is the row's deadline less the statement's
// own now.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	r, err := s.stmt(iqkvs.OpExpiration, StmtExpiration)
	if err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	if err := s.guard(ctx, iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	var (
		found, scheduled bool
		exp, now         int64
	)
	err = s.read(ctx, iqkvs.OpExpiration, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) {
			scheduled = !st.ColumnNull(0)
			exp, now = st.ColumnInt64(0), st.ColumnInt64(1)
		})
		return err
	})
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !found:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case !scheduled:
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: time.Duration(exp-now) * time.Millisecond,
		ExpiresAt: time.UnixMilli(exp),
		Precision: TTLResolution,
	}, nil
}

// Touch gives a live key a new deadline, ttl from now, and reports whether
// there was one. It moves the key's version.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	r, err := s.stmt(iqkvs.OpTouch, StmtTouch)
	if err != nil {
		return false, err
	}
	if err := s.guard(ctx, iqkvs.OpTouch, key); err != nil {
		return false, err
	}
	ms, err := s.ttlMillis(iqkvs.OpTouch, ttl)
	if err != nil {
		return false, err
	}
	return s.updateLive(ctx, iqkvs.OpTouch, r, key, func(st Stmt) { st.BindInt64(ParamTTL, ms) })
}

// GetAndTouch reads a live key's value and gives it a new deadline, ttl from
// now, moving its version: it is a write, and runs on the write path. An
// engine with UPDATE ... RETURNING (PostgreSQL) supplies StmtGetAndTouch and
// it is that one statement; elsewhere StmtTouch, and a read of the row the
// UPDATE now holds (StmtGetTouched, which does not judge its liveness again,
// or StmtGet on an engine that binds one clock for both), run in one write
// transaction: BEGIN IMMEDIATE on SQLite and READ COMMITTED on MySQL, retried
// after a deadlock as the composed writes are.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	op := iqkvs.OpGetAndTouch
	single := s.table.Lookup(StmtGetAndTouch)
	if single == nil && !s.Has(StmtTouch) {
		return nil, false, driverutil.Unsupported(op, s.spec.Driver)
	}
	if err := s.guard(ctx, op, key); err != nil {
		return nil, false, err
	}
	ms, err := s.ttlMillis(op, ttl)
	if err != nil {
		return nil, false, err
	}
	var (
		value []byte
		found bool
	)
	read := func(st Stmt) { value = st.ColumnBlob(0, nil) }
	switch {
	case single != nil:
		err = s.write(ctx, op, func(c Conn, at Instant) error {
			st, err := c.Stmt(single)
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			st.BindInt64(ParamTTL, ms)
			s.bindClock(st, at)
			found, err = one(st, read)
			return err
		})
	default:
		err = s.retryRMW(ctx, op, func(c Conn, at Instant) error {
			value, found = nil, false
			st, err := c.Stmt(s.table.Lookup(StmtTouch))
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			st.BindInt64(ParamTTL, ms)
			s.bindClock(st, at)
			n, err := st.Exec()
			if cerr := st.Close(); err == nil {
				err = cerr
			}
			if err != nil || n == 0 {
				return err
			}
			// The Touch judged the row live and holds it. A read that
			// judged it again by a clock of its own, as a networked
			// engine's next statement does, could find a short deadline
			// already passed and report a miss for a key it just touched.
			get := s.table.Lookup(StmtGetTouched)
			if get == nil {
				get = s.get
			}
			if st, err = c.Stmt(get); err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			s.bindClock(st, at)
			found, err = one(st, read)
			return err
		})
	}
	if err != nil || !found {
		return nil, false, err
	}
	if value == nil {
		value = []byte{}
	}
	return value, true, nil
}

// Persist clears a live key's deadline and reports whether there was a key.
// It moves the key's version.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	r, err := s.stmt(iqkvs.OpPersist, StmtPersist)
	if err != nil {
		return false, err
	}
	if err := s.guard(ctx, iqkvs.OpPersist, key); err != nil {
		return false, err
	}
	return s.updateLive(ctx, iqkvs.OpPersist, r, key, func(Stmt) {})
}

// updateLive runs a write whose WHERE names one live row and reports whether
// it changed one. Every such statement moves the write counter, so the rows
// it changed are the rows it matched on every engine, MySQL's
// changed-rows count included.
func (s *Store) updateLive(ctx context.Context, op iqkvs.Operation, r *Rendered, key string, bind func(Stmt)) (bool, error) {
	var changed bool
	err := s.write(ctx, op, func(c Conn, at Instant) error {
		st, err := c.Stmt(r)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		bind(st)
		s.bindClock(st, at)
		n, err := st.Exec()
		if cerr := st.Close(); err == nil {
			err = cerr
		}
		changed = n > 0
		return err
	})
	return changed && err == nil, err
}
