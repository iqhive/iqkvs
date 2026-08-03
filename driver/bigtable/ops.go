package bigtable

import (
	bt "cloud.google.com/go/bigtable"
	"context"
	"encoding/binary"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"iter"
	"time"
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
func (s *Store) deleteMutation() *bt.Mutation {
	m := bt.NewMutation()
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

// Scan enumerates keys in row-key order, forwards or backwards, bounded by
// Prefix, Start and End, a page of ScanPage rows per request.
//
// It is not a snapshot. Each page is a read of the table as it is then, so a
// row written or deleted during the scan may or may not be seen, which the
// descriptor says with MayMiss; a row present throughout is always seen,
// because each page resumes after the last key of the one before.
//
// A prefix is a row range rather than a row-key regular expression, so there
// is nothing in it to escape and no key the range could match that does not
// begin with the prefix.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		s.walk(ctx, o, o.Values, func(key string, value []byte) bool {
			return yield(iqkvs.ScanEntry{Key: key, Value: value}, nil)
		}, func(err error) { yield(iqkvs.ScanEntry{}, err) })
	}
}

// Keys enumerates keys without their values, which the server strips.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		s.walk(ctx, o, false, func(key string, _ []byte) bool { return yield(key, nil) },
			func(err error) { yield("", err) })
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Consistent {
		return fmt.Errorf("%w: bigtable: a read of several rows is not a snapshot, and Bigtable offers none",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: bigtable: a scan is not resumable from a cursor; resume with Start instead",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// bounds returns the scan's row range [lo, hi), where an empty hi is the end
// of the table.
func bounds(o iqkvs.ScanOptions) (lo, hi string) {
	lo = max(o.Start, o.Prefix)
	hi = prefixEnd(o.Prefix)
	if o.End != "" && (hi == "" || o.End < hi) {
		hi = o.End
	}
	return lo, hi
}

// prefixEnd returns the smallest string greater than every string with the
// prefix, or the empty string when there is none, which a row range reads as
// the end of the table.
func prefixEnd(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}

type scanned struct {
	key   string
	value []byte
}

// walk visits the rows o selects, a page at a time, with no request open
// while visit runs.
func (s *Store) walk(ctx context.Context, o iqkvs.ScanOptions, values bool,
	visit func(key string, value []byte) bool, fail func(error),
) {
	lo, hi := bounds(o)
	filter := s.either
	if !values {
		filter = bt.ChainFilters(s.either, bt.StripValueFilter())
	}
	reverse := o.Direction == iqkvs.Reverse
	yielded := 0
	page := make([]scanned, 0, s.cfg.ScanPage)
	for hi == "" || lo < hi {
		want := s.cfg.ScanPage
		if !o.Unbounded {
			want = min(want, o.Limit-yielded)
			if want <= 0 {
				return
			}
		}
		opts := []bt.ReadOption{bt.RowFilter(filter), bt.LimitRows(int64(want))}
		if reverse {
			opts = append(opts, bt.ReverseScan())
		}
		page = page[:0]
		err := s.table.ReadRows(ctx, bt.NewRange(lo, hi), func(row bt.Row) bool {
			if v, ok := s.pick(row); ok {
				if !values {
					v = nil
				}
				page = append(page, scanned{key: row.Key(), value: v})
			}
			return true
		}, opts...)
		if err != nil {
			fail(s.wrap(iqkvs.OpScan, err, false))
			return
		}
		for _, e := range page {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}
			yielded++
			if !visit(e.key, e.value) {
				return
			}
		}
		if len(page) < want {
			return
		}
		last := page[len(page)-1].key
		switch {
		case reverse:
			hi = last
		default:
			lo = last + "\x00"
		}
	}
}

// NewIterator returns a cursor-shaped enumeration over the same walk.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	next, stop := iter.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

type iterator struct {
	next  func() (iqkvs.ScanEntry, error, bool)
	stop  func()
	entry iqkvs.ScanEntry
	err   error
	done  bool
}

// Next advances to the next entry and reports whether there is one.
func (it *iterator) Next(context.Context) bool {
	if it.done {
		return false
	}
	entry, err, ok := it.next()
	if !ok || err != nil {
		it.err, it.done = err, true
		it.stop()
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current entry's key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current entry's value.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return iqkvs.Version{} }

// Err returns the error that ended the iteration, if one did.
func (it *iterator) Err() error { return it.err }

// Close releases the iterator.
func (it *iterator) Close() error {
	if !it.done {
		it.done = true
		it.stop()
	}
	return nil
}

// GetMany reads several keys with ReadRows over a row list, a chunk of
// BulkChunk keys per request.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst[:0]
	valid := make([]string, 0, len(keys))
	for _, key := range keys {
		err := s.validateKey(iqkvs.OpGetMany, key)
		out = append(out, iqkvs.GetResult{Key: key, Err: err})
		if err == nil {
			valid = append(valid, key)
		}
	}
	found := make(map[string][]byte, len(valid))
	for _, c := range driverutil.Chunk(len(valid), s.cfg.BulkChunk) {
		err := s.table.ReadRows(ctx, bt.RowList(valid[c[0]:c[1]]), func(row bt.Row) bool {
			if v, ok := s.pick(row); ok {
				found[row.Key()] = v
			}
			return true
		}, bt.RowFilter(s.either))
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
	}
	for i := range out {
		if out[i].Err != nil {
			continue
		}
		if v, ok := found[out[i].Key]; ok {
			out[i].Value, out[i].Found = v, true
		}
	}
	return out, nil
}

// SetMany writes several keys with ApplyBulk. Each row is atomic and the
// batch is not: a failure is reported by position in a BatchError, and the
// rows that succeeded stay written.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	keys := make([]string, 0, len(items))
	muts := make([]*bt.Mutation, 0, len(items))
	pos := make([]int, 0, len(items))
	for i, item := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, item.Key, item.Value); errs[i] == nil {
			errs[i] = refuseTTL(iqkvs.OpSetMany, item.TTL)
		}
		if errs[i] == nil {
			keys, muts, pos = append(keys, item.Key), append(muts, s.setMutation(item.Value)), append(pos, i)
		}
	}
	s.bulk(ctx, iqkvs.OpSetMany, keys, muts, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys with ApplyBulk, reported as SetMany is.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	rows := make([]string, 0, len(keys))
	muts := make([]*bt.Mutation, 0, len(keys))
	pos := make([]int, 0, len(keys))
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] == nil {
			rows, muts, pos = append(rows, key), append(muts, s.deleteMutation()), append(pos, i)
		}
	}
	s.bulk(ctx, iqkvs.OpDeleteMany, rows, muts, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// bulk applies mutations a chunk at a time and records each row's failure at
// its position in the caller's batch.
func (s *Store) bulk(ctx context.Context, op iqkvs.Operation, keys []string, muts []*bt.Mutation, pos []int, errs []error) {
	for _, c := range driverutil.Chunk(len(keys), s.cfg.BulkChunk) {
		rowErrs, err := s.table.ApplyBulk(ctx, keys[c[0]:c[1]], muts[c[0]:c[1]])
		if err != nil {
			// The request as a whole failed, so any row of it may or may
			// not have been applied.
			wrapped := s.wrap(op, err, true)
			for i := c[0]; i < c[1]; i++ {
				errs[pos[i]] = wrapped
			}
			continue
		}
		for j, rowErr := range rowErrs {
			if rowErr != nil {
				errs[pos[c[0]+j]] = s.wrap(op, rowErr, true)
			}
		}
	}
}

// codeNotFound is the status a missing table or instance is reported with.
const codeNotFound = codes.NotFound

// classify turns what the client library returned into a portable
// classification.
//
// The distinction that matters is the one every remote driver here draws: a
// write that reached the server and then failed with Unavailable or a
// deadline may have been applied, so it is ambiguous and must not be retried
// on the caller's behalf. The client library retries some requests itself
// before an error reaches here: reads always, and a mutation only when it is
// idempotent, which this driver's never are, because they carry the server's
// timestamp rather than the client's.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	if err == nil {
		return driverutil.Classification{}
	}
	if code, ok := grpcCode(err); ok {
		return classifyCode(code, isWrite, sent)
	}
	return driverutil.Classify(err, isWrite, sent)
}

// classifyCode maps a transport status.
func classifyCode(code codes.Code, isWrite, sent bool) driverutil.Classification {
	switch code {
	case codes.Unavailable, codes.Aborted, codes.Internal:
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retryClass(isWrite, sent), Ambiguous: isWrite && sent}
	case codes.DeadlineExceeded:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retryClass(isWrite, sent), Ambiguous: isWrite && sent}
	case codes.Canceled:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryNever, Ambiguous: isWrite && sent}
	case codes.ResourceExhausted:
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case codes.InvalidArgument, codes.OutOfRange, codes.PermissionDenied, codes.Unauthenticated,
		codes.FailedPrecondition, codes.NotFound, codes.AlreadyExists:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case codes.DataLoss:
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case codes.Unimplemented:
		return driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}
	default:
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: isWrite && sent}
	}
}

// retryClass says whether a failure of this shape may be retried
// automatically: a write that may have been applied never may.
func retryClass(isWrite, sent bool) iqkvs.RetryClass {
	if isWrite && sent {
		return iqkvs.RetryUnsafe
	}
	return iqkvs.RetryBackoff
}

// grpcCode returns the transport's own code for an error, when it has one.
func grpcCode(err error) (codes.Code, bool) {
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	return codes.Unknown, false
}

// wrap turns a client library error into the portable one.
//
// The status message is dropped and only the code kept. Bigtable's messages
// quote the request they refused, and a request carries a row key, which
// the telemetry contract says never appears in error text.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite bool) error {
	const sent = true // every call site has sent the request by the time it wraps
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	if code, ok := grpcCode(err); ok {
		err = fmt.Errorf("bigtable: the server answered %s", code)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// unsupported reports an operation this store does not offer.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: bigtable: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}
