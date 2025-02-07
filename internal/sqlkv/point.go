package sqlkv

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
)

// keyBytes is a key as the bytes a statement binds. The executors copy what
// they bind before returning, so the bytes are only read; under the
// iqkvs_unsafe build they alias the string, which is never written.
func keyBytes(key string) []byte { return unsafeutil.Bytes(key) }

// Ping runs the engine's liveness statement on a reader.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.guardCtx(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	return s.read(ctx, iqkvs.OpPing, func(c Conn, _ Instant) error {
		st, err := c.Stmt(s.ping)
		if err != nil {
			return err
		}
		_, err = one(st, func(Stmt) {})
		return err
	})
}

// Get reads a live key. A found empty value is an empty slice, never nil,
// because nil is what a miss looks like.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	var (
		value []byte
		found bool
	)
	err := s.read(ctx, iqkvs.OpGet, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.get)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) { value = st.ColumnBlob(0, nil) })
		return err
	})
	if err != nil || !found {
		return nil, false, err
	}
	if value == nil {
		value = []byte{}
	}
	return value, true, nil
}

// View calls fn with a live key's value as the executor lends it, without a
// copy: SQLite's column memory, pgconn's receive buffer or the
// sql.RawBytes go-sql-driver fills from its own. The slice is valid only
// while fn runs, because the connection and its row are held until it
// returns; fn must not keep it or write to it, and a call back into the store
// from fn takes a second connection. An executor that does not lend has
// already copied, and View is withdrawn there (ErrUnsupported). fn's error
// is returned unchanged; a panic in fn releases the connection first.
func (s *Store) View(ctx context.Context, key string, fn func(value []byte) error) (bool, error) {
	op := iqkvs.OpGet
	if !s.exec.Traits().LendsBuffers {
		return false, driverutil.Unsupported(op, s.spec.Driver)
	}
	if err := s.guard(ctx, op, key); err != nil {
		return false, err
	}
	if fn == nil {
		return false, driverutil.Invalid(op, s.spec.Driver,
			fmt.Errorf("%w: sqlkv: View's callback is nil", iqkvs.ErrInvalidArgument))
	}
	var (
		found, panicked bool
		recovered       any
		fnErr           error
	)
	err := s.read(ctx, op, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.get)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		found, err = one(st, func(st Stmt) {
			value := st.ColumnRaw(0)
			if value == nil {
				value = []byte{}
			}
			defer func() {
				if r := recover(); r != nil {
					panicked, recovered = true, r
				}
			}()
			fnErr = fn(value)
		})
		return err
	})
	if panicked {
		panic(recovered)
	}
	if err != nil || !found {
		return false, err
	}
	return true, fnErr
}

// Set writes a value with no deadline. A row that had lapsed is reclaimed
// with a fresh life and a write counter of one, by the engine's statement.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.guard(ctx, iqkvs.OpSet, key); err != nil {
		return err
	}
	if err := s.guardValue(iqkvs.OpSet, value); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpSet, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.set)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		st.BindBlob(ParamValue, value)
		st.BindInt64(ParamLife, s.newLife())
		s.bindClock(st, at)
		return execOnce(st)
	})
}

// Delete removes a key. Deleting an absent key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	return s.write(ctx, iqkvs.OpDelete, func(c Conn, at Instant) error {
		st, err := c.Stmt(s.del)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		return execOnce(st)
	})
}
