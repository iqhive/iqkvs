package sqlkv

import (
	"context"
	"fmt"
	"slices"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Atomic batches are the batch paths of batch.go run with every check made
// before any input or output, and as one unit whose locks make the whole
// batch indivisible against every other writer, not only against readers.
//
// A write is SetMany's path, which is already one unit on every engine: one
// statement, one pipeline (one implicit transaction), or one transaction (at
// BEGIN IMMEDIATE on SQLite, READ COMMITTED elsewhere). Every item is an
// upsert, which holds its row, present or newly inserted, until the end, so
// no other writer comes between two of its keys.
//
// A delete holds no row for a key that is absent, so it runs in one
// transaction of TxnSpec.Atomic's mode:
//
//   - SQLite: BEGIN IMMEDIATE, which holds the database's one write lock.
//   - PostgreSQL: READ COMMITTED, first locking every row of its keys
//     (StmtTxnLock), in key order, and then deleting them by a statement
//     whose snapshot is taken after the locks: a row a concurrent writer
//     updated is locked before it is deleted, and a key inserted after the
//     snapshot was inserted after the delete, and survives it, as it would
//     serially.
//   - MySQL and MariaDB: REPEATABLE READ, where a DELETE locks the gap of an
//     absent key as well as a present key's row, so that no key of the
//     batch can be inserted between two of its statements.
//
// A batch is never split into several units, and one larger than
// Tuning.MaxBatchOps items or Tuning.MaxBatchBytes bytes is refused with
// ErrBatchTooLarge before anything is sent.

// AtomicReady reports whether the spec and the engine's statements give the
// atomic batches what they run.
func (s *Store) AtomicReady() bool {
	t := s.spec.Txn
	return t.Atomic != 0 && (!t.AtomicLock || (s.spec.Arrays != ArrayNone && s.Has(StmtTxnLock)))
}

// AtomicSetMany writes every item or none. An invalid item refuses the whole
// batch before anything is sent; a key named twice is written once, with its
// last item.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	const op = iqkvs.OpSetMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	if !s.AtomicReady() {
		return driverutil.Unsupported(op, s.spec.Driver)
	}
	if len(items) == 0 {
		return nil
	}
	last := make(map[string]int, len(items))
	var size int64
	for i, it := range items {
		if err := driverutil.ValidateKey(op, s.spec.Driver, it.Key, s.spec.Limits, true); err != nil {
			return err
		}
		if err := s.guardValue(op, it.Value); err != nil {
			return err
		}
		if it.TTL < 0 {
			return driverutil.Invalid(op, s.spec.Driver,
				fmt.Errorf("%w: %s: the expiry is %v", iqkvs.ErrInvalidTTL, s.spec.Driver, it.TTL))
		}
		size += int64(len(it.Key) + len(it.Value))
		last[it.Key] = i
	}
	if err := s.checkAtomicSize(op, len(items), size); err != nil {
		return err
	}
	return s.setMany(ctx, op, distinctItems(items, last))
}

// AtomicDeleteMany removes every key or none. An invalid key refuses the
// whole batch before anything is sent.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	const op = iqkvs.OpDeleteMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	if !s.AtomicReady() {
		return driverutil.Unsupported(op, s.spec.Driver)
	}
	if len(keys) == 0 {
		return nil
	}
	var size int64
	for _, key := range keys {
		if err := driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true); err != nil {
			return err
		}
		size += int64(len(key))
	}
	if err := s.checkAtomicSize(op, len(keys), size); err != nil {
		return err
	}
	sorted := slices.Compact(slices.Sorted(slices.Values(keys)))
	return s.atomicTx(ctx, op, func(c Conn, at Instant) error {
		if s.spec.Txn.AtomicLock {
			st, err := c.Stmt(s.table.Lookup(StmtTxnLock))
			if err != nil {
				return err
			}
			st.BindBlobs(ParamKeys, keyArray(sorted))
			s.bindClock(st, at)
			if _, err := s.clockRow(st, "txn_lock", 1); err != nil {
				return err
			}
		}
		return s.deleteKeys(c, at, sorted)
	})
}

// checkAtomicSize refuses a batch beyond the store's batch limits: it is one
// transaction and cannot be split into several.
func (s *Store) checkAtomicSize(op iqkvs.Operation, n int, size int64) error {
	switch {
	case s.tuning.MaxBatchOps > 0 && n > s.tuning.MaxBatchOps:
		return driverutil.Invalid(op, s.spec.Driver, fmt.Errorf(
			"%w: %s: an indivisible batch of %d items is more than the store's limit of %d; it is one transaction and is never split",
			iqkvs.ErrBatchTooLarge, s.spec.Driver, n, s.tuning.MaxBatchOps))
	case s.tuning.MaxBatchBytes > 0 && size > s.tuning.MaxBatchBytes:
		return driverutil.Invalid(op, s.spec.Driver, fmt.Errorf(
			"%w: %s: an indivisible batch of %d bytes is more than the store's limit of %d; it is one transaction and is never split",
			iqkvs.ErrBatchTooLarge, s.spec.Driver, size, s.tuning.MaxBatchBytes))
	}
	return nil
}

// atomicTx runs fn inside one transaction in TxnSpec.Atomic's mode: under
// WriteImmediate the write path's own, and otherwise one begun here and
// committed after the caller's context is checked.
func (s *Store) atomicTx(ctx context.Context, op iqkvs.Operation, fn func(c Conn, at Instant) error) error {
	if s.spec.Write == WriteImmediate {
		return s.write(ctx, op, fn)
	}
	return s.write(ctx, op, func(c Conn, at Instant) error {
		if err := c.Begin(s.spec.Txn.Atomic); err != nil {
			return err
		}
		if err := fn(c, at); err != nil {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return &ExecError{Phase: PhaseCommit, NotSent: true, Err: cerr}
		}
		return c.Commit()
	})
}
