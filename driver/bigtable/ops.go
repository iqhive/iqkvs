package bigtable

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	bt "cloud.google.com/go/bigtable"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// cell returns the value of one column's cell in a row a filter produced.
func cell(row bt.Row, family, qualifier string) ([]byte, bool) {
	column := family + ":" + qualifier
	for _, item := range row[family] {
		if item.Column == column {
			if item.Value == nil {
				return []byte{}, true
			}
			return item.Value, true
		}
	}
	return nil, false
}

// pick returns what a read of the key returns: its value, or, for a key that
// holds a counter, the counter's eight big-endian bytes, which is what the
// descriptor's native counter encoding says an ordinary read returns.
func (s *Store) pick(row bt.Row) ([]byte, bool) {
	if v, ok := cell(row, s.cfg.Family, s.cfg.Qualifier); ok {
		return v, true
	}
	if s.cfg.IncumbentCounters {
		return nil, false
	}
	return cell(row, s.cfg.CounterFamily, s.cfg.CounterQualifier)
}

// Get returns the latest cell of the key's value column, or of its counter
// column if it holds a counter.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	if err := s.validateKey(iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	row, err := s.table.ReadRow(ctx, key, bt.RowFilter(s.either))
	if err != nil {
		return nil, false, s.wrap(iqkvs.OpGet, err, false)
	}
	v, found := s.pick(row)
	return v, found, nil
}

// Append appends what Get would return to dst. The response message is
// decoded by the client library before this driver sees it, so the one copy
// Append saves is the one into a fresh slice.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	v, found, err := s.Get(ctx, key)
	if err != nil || !found {
		return dst, found, err
	}
	return append(dst, v...), true, nil
}

// Exists reports whether the key holds a value or a counter, reading neither.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	if err := s.validateKey(iqkvs.OpExists, key); err != nil {
		return false, err
	}
	row, err := s.table.ReadRow(ctx, key, bt.RowFilter(bt.ChainFilters(s.either, bt.StripValueFilter())))
	if err != nil {
		return false, s.wrap(iqkvs.OpExists, err, false)
	}
	_, found := s.pick(row)
	return found, nil
}

// setMutation writes value as the key's only value cell and removes a counter
// the key held, in one row mutation, which Bigtable applies whole.
//
// The older cells are deleted rather than left to a garbage-collection policy,
// because this driver creates no policy and cannot see one, and the value's
// timestamp is the server's, so a writer whose clock is behind another's
// cannot write a value that the latest-cell rule then ignores.
func (s *Store) setMutation(value []byte) *bt.Mutation {
	m := bt.NewMutation()
	m.DeleteCellsInColumn(s.cfg.Family, s.cfg.Qualifier)
	m.Set(s.cfg.Family, s.cfg.Qualifier, bt.ServerTime, value)
	if !s.cfg.IncumbentCounters {
		m.DeleteCellsInColumn(s.cfg.CounterFamily, s.cfg.CounterQualifier)
	}
	return m
}

// deleteMutation removes the key's value and counter cells. Other columns in
// the row are not this store's and are left alone.
//
// It writes a cell first, which the deletion after it removes in the same
// mutation, so the row ends as it would have without it. The cell is there for
// its timestamp, the server's, which is the one thing the client library takes
// as a reason not to send a mutation again. A deletion sent again after its
// reply was lost would take a value another client has written since.
func (s *Store) deleteMutation() *bt.Mutation {
	m := bt.NewMutation()
	m.Set(s.cfg.Family, s.cfg.Qualifier, bt.ServerTime, nil)
	m.DeleteCellsInColumn(s.cfg.Family, s.cfg.Qualifier)
	if !s.cfg.IncumbentCounters {
		m.DeleteCellsInColumn(s.cfg.CounterFamily, s.cfg.CounterQualifier)
	}
	return m
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.check(ctx, iqkvs.OpSet); err != nil {
		return err
	}
	if err := s.validateWrite(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	if err := s.table.Apply(ctx, key, s.setMutation(value)); err != nil {
		return s.wrap(iqkvs.OpSet, err, true)
	}
	return nil
}

// Delete removes key. Removing a key that is not there is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := s.validateKey(iqkvs.OpDelete, key); err != nil {
		return err
	}
	if err := s.table.Apply(ctx, key, s.deleteMutation()); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// Create stores value only if the key holds neither a value nor a counter.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	matched, err := s.conditional(ctx, iqkvs.OpCreate, key, value, o, bt.ChainFilters(s.either, bt.StripValueFilter()), false)
	return !matched && err == nil, err
}

// Replace stores value only if the key holds a value or a counter.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.conditional(ctx, iqkvs.OpReplace, key, value, o, bt.ChainFilters(s.either, bt.StripValueFilter()), true)
}

// CompareAndSwapValue replaces the value only if the key's latest value cell
// holds exactly old.
//
// The comparison is a value range from old to the next string after it,
// rather than a regular expression, so that it is exact for any bytes and
// costs no quoting.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	end := append(append(make([]byte, 0, len(old)+1), old...), 0)
	predicate := bt.ChainFilters(s.value, bt.ValueRangeFilter(old, end), bt.StripValueFilter())
	return s.conditional(ctx, iqkvs.OpCompareAndSwap, key, replacement, o, predicate, true)
}

// conditional is one CheckAndMutate: the server evaluates predicate against
// the row and writes value if its answer is onMatch. It reports whether the
// predicate matched.
func (s *Store) conditional(ctx context.Context, op iqkvs.Operation, key string, value []byte,
	o iqkvs.WriteOptions, predicate bt.Filter, onMatch bool,
) (bool, error) {
	if err := s.check(ctx, op); err != nil {
		return false, err
	}
	if err := s.validateWrite(op, key, value); err != nil {
		return false, err
	}
	if err := refuseTTL(op, o.TTL); err != nil {
		return false, err
	}
	set := s.setMutation(value)
	var cond *bt.Mutation
	switch {
	case onMatch:
		cond = bt.NewCondMutation(predicate, set, nil)
	default:
		cond = bt.NewCondMutation(predicate, nil, set)
	}
	var matched bool
	if err := s.table.Apply(ctx, key, cond, bt.GetCondMutationResult(&matched)); err != nil {
		return false, s.wrap(op, err, true)
	}
	return matched, nil
}

// Increment adds delta to the key's counter with Bigtable's own
// read-modify-write, which is atomic at the server.
//
// Two things are checked around it that the server does not check. A key that
// holds a value is refused with ErrNotAnInteger before anything is written;
// the check and the increment are two requests, and the mapping says what a
// Set landing between them leaves. And Bigtable's addition wraps, so a result
// that wrapped is undone by adding the delta's negation, which restores the
// counter exactly because increments commute, and reported as ErrOverflow.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.check(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if err := s.validateKey(iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if err := refuseTTL(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}

	row, err := s.table.ReadRow(ctx, key, bt.RowFilter(s.value))
	if err != nil {
		return 0, s.wrap(iqkvs.OpIncrement, err, false)
	}
	if v, ok := cell(row, s.cfg.Family, s.cfg.Qualifier); ok {
		if !s.cfg.IncumbentCounters {
			return 0, errNotAnInteger(iqkvs.OpIncrement, "the key holds a value, and counters are kept in a column of their own")
		}
		if len(v) != 8 {
			return 0, errNotAnInteger(iqkvs.OpIncrement, fmt.Sprintf("the value is %d bytes and a counter is eight", len(v)))
		}
	}

	got, err := s.add(ctx, key, delta)
	if err != nil {
		return 0, err
	}
	prev := got - delta // wraps back to the value before the increment
	if _, err := driverutil.AddChecked(prev, delta); err != nil {
		if _, uerr := s.add(ctx, key, -delta); uerr != nil {
			return 0, uerr
		}
		return 0, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return got, nil
}

// add is one ReadModifyWrite increment of the counter column.
func (s *Store) add(ctx context.Context, key string, delta int64) (int64, error) {
	rmw := bt.NewReadModifyWrite()
	rmw.Increment(s.cfg.CounterFamily, s.cfg.CounterQualifier, delta)
	row, err := s.table.ApplyReadModifyWrite(ctx, key, rmw)
	if err != nil {
		return 0, s.wrap(iqkvs.OpIncrement, err, true)
	}
	v, ok := cell(row, s.cfg.CounterFamily, s.cfg.CounterQualifier)
	if !ok || len(v) != 8 {
		return 0, driverutil.Wrap(iqkvs.OpIncrement, driverName,
			fmt.Errorf("%w: bigtable: the increment returned no eight-byte counter", iqkvs.ErrCorrupt),
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}
	return int64(binary.BigEndian.Uint64(v)), nil //nolint:gosec // Bigtable's counter is a two's-complement int64 stored big-endian
}
