package sqlkv

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
)

// batchState is the batches' per-store state, embedded in Store.
type batchState struct{}

// stopBatch stops whatever the batches started, which is nothing.
func (s *Store) stopBatch() { _ = s.batchState }

// A batch reaches the engine one of three ways, chosen by what the engine
// and its executor offer, with the same semantics each way:
//
//   - row-group statements (MySQL, and SQLite's GetMany), several keys a statement, the keys of
//     a write chunked into exactly the dialect's row buckets so that no row
//     is written twice;
//   - for GetMany and DeleteMany, one statement over an array of keys
//     (PostgreSQL), up to a thousand keys a statement;
//   - a pipeline (pgx's native executor), every point statement in one
//     round trip and one implicit transaction;
//   - point statements in one transaction (SQLite, and PostgreSQL over a
//     borrowed database/sql pool).
//
// Every way sends the distinct keys in ascending byte order, so that two
// batches over the same keys take their row locks in one order and cannot
// deadlock each other, and a key named twice in one write is written once,
// with the last item that names it.

// GetMany reads several keys and appends their results to dst, in the order
// of keys, a key named twice reported twice.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	op := iqkvs.OpGetMany
	out := dst
	if err := s.guardCtx(ctx, op); err != nil {
		return out, err
	}
	errs := make([]error, len(keys))
	valid := make([]string, 0, len(keys))
	for i, key := range keys {
		if errs[i] = driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true); errs[i] == nil {
			valid = append(valid, key)
		}
	}
	slices.Sort(valid)
	valid = slices.Compact(valid)
	found := &manyFound{keys: valid, vals: make([][]byte, len(valid))}
	var err error
	if len(valid) > 0 {
		err = s.getMany(ctx, op, valid, found)
	}
	given := make([]bool, len(valid))
	for i, key := range keys {
		res := iqkvs.GetResult{Key: key, Err: errs[i]}
		if res.Err == nil {
			switch {
			case err != nil:
				res.Err = err
			default:
				if j, ok := slices.BinarySearch(valid, key); ok && found.vals[j] != nil {
					// A key named twice gets a copy of its own the second time.
					res.Value, res.Found = found.vals[j], true
					if given[j] {
						res.Value = slices.Clip(slices.Clone(res.Value))
						if res.Value == nil {
							res.Value = []byte{}
						}
					}
					given[j] = true
				}
			}
		}
		errs[i] = res.Err
		out = append(out, res)
	}
	return out, driverutil.CollectBatchErrors(errs)
}

// manyFound is what a GetMany found: the value of each of the sorted
// distinct keys it asked for, nil where the key was absent, each copied once
// out of the row into an arena.
type manyFound struct {
	keys []string
	vals [][]byte
	mem  arena
}

// put records a row: a key the batch asked for, and its value.
func (f *manyFound) put(key, value []byte) {
	if i, ok := slices.BinarySearch(f.keys, unsafeutil.String(key)); ok {
		f.vals[i] = f.mem.copy(value)
	}
}

// maxArrayKeys bounds the keys one array statement carries.
const maxArrayKeys = 1000

// getMany reads sorted distinct keys into found.
func (s *Store) getMany(ctx context.Context, op iqkvs.Operation, keys []string, found *manyFound) error {
	if r := s.table.Lookup(StmtGetManyArray); r != nil {
		run := s.read
		if len(keys) > maxArrayKeys {
			run = s.readTx
		}
		return run(ctx, op, func(c Conn, at Instant) error {
			for _, ch := range driverutil.Chunk(len(keys), maxArrayKeys) {
				st, err := c.Stmt(r)
				if err != nil {
					return err
				}
				st.BindBlobs(ParamKeys, keyArray(keys[ch[0]:ch[1]]))
				s.bindClock(st, at)
				if err := readPairs(st, found); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if buckets := s.table.Buckets(StmtGetManyRows); len(buckets) > 0 {
		biggest := buckets[len(buckets)-1].GroupRows()
		run := s.read
		if len(keys) > biggest {
			run = s.readTx
		}
		return run(ctx, op, func(c Conn, at Instant) error {
			for _, ch := range driverutil.Chunk(len(keys), biggest) {
				part := keys[ch[0]:ch[1]]
				r := smallestBucket(buckets, len(part))
				st, err := c.Stmt(r)
				if err != nil {
					return err
				}
				for row := range r.GroupRows() {
					st.BindBlobAt(ParamKey, row, keyBytes(part[min(row, len(part)-1)]))
				}
				s.bindClock(st, at)
				if err := readPairs(st, found); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if s.exec.Traits().Pipelines {
		return s.read(ctx, op, func(c Conn, at Instant) error {
			p := c.(Pipeliner)
			stmts := make([]Stmt, len(keys))
			for i, key := range keys {
				st, err := p.Queue(s.get)
				if err != nil {
					return err
				}
				st.BindBlob(ParamKey, keyBytes(key))
				s.bindClock(st, at)
				stmts[i] = st
			}
			if err := p.Flush(); err != nil {
				return err
			}
			for i, st := range stmts {
				if _, err := one(st, func(st Stmt) { found.put(keyBytes(keys[i]), st.ColumnRaw(0)) }); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return s.readTx(ctx, op, func(c Conn, at Instant) error {
		for _, key := range keys {
			st, err := c.Stmt(s.get)
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			s.bindClock(st, at)
			if _, err := one(st, func(st Stmt) { found.put(keyBytes(key), st.ColumnRaw(0)) }); err != nil {
				return err
			}
		}
		return nil
	})
}

// readPairs reads a statement's (key, value) rows into found.
func readPairs(st Stmt, found *manyFound) error {
	if err := st.Query(); err != nil {
		_ = st.Close()
		return err
	}
	for st.Next() {
		found.put(st.ColumnRaw(0), st.ColumnRaw(1))
	}
	err := st.Err()
	if cerr := st.Close(); err == nil {
		err = cerr
	}
	return err
}

// smallestBucket is the rendering with the fewest rows that holds n.
func smallestBucket(buckets []*Rendered, n int) *Rendered {
	for _, r := range buckets {
		if r.GroupRows() >= n {
			return r
		}
	}
	return buckets[len(buckets)-1]
}

// setItem is one distinct key of a write batch.
type setItem struct {
	key   string
	value []byte
	ttlMS int64
}

// SetMany writes several keys in one transaction. An item that fails
// validation is reported by its position and the rest are written; a key
// named twice is written once, with its last item.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	op := iqkvs.OpSetMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	errs := make([]error, len(items))
	last := make(map[string]int, len(items))
	for i, it := range items {
		errs[i] = driverutil.ValidateKey(op, s.spec.Driver, it.Key, s.spec.Limits, true)
		if errs[i] == nil {
			errs[i] = s.guardValue(op, it.Value)
		}
		if errs[i] == nil && it.TTL < 0 {
			errs[i] = driverutil.Invalid(op, s.spec.Driver,
				fmt.Errorf("%w: %s: the expiry is %v", iqkvs.ErrInvalidTTL, s.spec.Driver, it.TTL))
		}
		if errs[i] == nil {
			last[it.Key] = i
		}
	}
	batch := distinctItems(items, last)
	if len(batch) > 0 {
		if err := s.setMany(ctx, op, batch); err != nil {
			fill(errs, err)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// distinctItems is the batch a write sends: for each key named, the last
// item that names it, at the position last records, in ascending key order.
func distinctItems(items []iqkvs.SetItem, last map[string]int) []setItem {
	batch := make([]setItem, 0, len(last))
	for key, i := range last {
		var ms int64
		if items[i].TTL > 0 {
			ms = driverutil.TTLMilliseconds(items[i].TTL)
		}
		batch = append(batch, setItem{key: key, value: items[i].Value, ttlMS: ms})
	}
	slices.SortFunc(batch, func(a, b setItem) int {
		switch {
		case a.key < b.key:
			return -1
		case a.key > b.key:
			return 1
		}
		return 0
	})
	return batch
}

// setMany writes sorted distinct items, in one statement where one
// statement holds them, in one pipeline, and otherwise in one transaction.
func (s *Store) setMany(ctx context.Context, op iqkvs.Operation, batch []setItem) error {
	if s.table.Lookup(StmtSetTTL) == nil {
		for _, it := range batch {
			if it.ttlMS > 0 {
				return driverutil.Unsupported(op, s.spec.Driver)
			}
		}
	}
	run := s.writeTx
	switch buckets := s.table.Buckets(StmtSetManyRows); {
	case len(buckets) > 0:
		if len(exactParts(buckets, len(batch))) == 1 {
			run = s.write
		}
	default:
		if s.exec.Traits().Pipelines {
			run = s.write
		}
	}
	return run(ctx, op, func(c Conn, at Instant) error { return s.setItems(c, at, batch) })
}

// setItems writes sorted distinct items on a connection the caller holds:
// as row-group statements, a pipeline, or point statements.
func (s *Store) setItems(c Conn, at Instant, batch []setItem) error {
	if buckets := s.table.Buckets(StmtSetManyRows); len(buckets) > 0 {
		off := 0
		for _, r := range exactParts(buckets, len(batch)) {
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			for row := range r.GroupRows() {
				it := batch[off+row]
				st.BindBlobAt(ParamKey, row, keyBytes(it.key))
				st.BindBlobAt(ParamValue, row, it.value)
				st.BindInt64At(ParamLife, row, s.newLife())
				st.BindInt64At(ParamTTL, row, it.ttlMS)
			}
			off += r.GroupRows()
			s.bindClock(st, at)
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	ttl := s.table.Lookup(StmtSetTTL)
	pick := func(it setItem) *Rendered {
		if it.ttlMS > 0 {
			return ttl
		}
		return s.set
	}
	if p, ok := c.(Pipeliner); ok && s.exec.Traits().Pipelines {
		stmts := make([]Stmt, 0, len(batch))
		for _, it := range batch {
			st, err := p.Queue(pick(it))
			if err != nil {
				return err
			}
			bindPut(s, st, at, it)
			stmts = append(stmts, st)
		}
		if err := p.Flush(); err != nil {
			return err
		}
		for _, st := range stmts {
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	for _, it := range batch {
		st, err := c.Stmt(pick(it))
		if err != nil {
			return err
		}
		bindPut(s, st, at, it)
		if err := execOnce(st); err != nil {
			return err
		}
	}
	return nil
}

// bindPut binds Set or SetTTL's parameters for one item.
func bindPut(s *Store, st Stmt, at Instant, it setItem) {
	st.BindBlob(ParamKey, keyBytes(it.key))
	st.BindBlob(ParamValue, it.value)
	st.BindInt64(ParamLife, s.newLife())
	st.BindInt64(ParamTTL, it.ttlMS)
	s.bindClock(st, at)
}

// exactParts splits n rows into renderings whose row counts sum to n
// exactly, largest first, so that no row of a write is padded or repeated.
// The dialect's smallest bucket must be one row.
func exactParts(buckets []*Rendered, n int) []*Rendered {
	var out []*Rendered
	for i := len(buckets) - 1; i >= 0 && n > 0; {
		if rows := buckets[i].GroupRows(); rows <= n {
			out = append(out, buckets[i])
			n -= rows
			continue
		}
		i--
	}
	return out
}

// DeleteMany deletes several keys in one transaction.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	op := iqkvs.OpDeleteMany
	if err := s.guardCtx(ctx, op); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	valid := make([]string, 0, len(keys))
	for i, key := range keys {
		if errs[i] = driverutil.ValidateKey(op, s.spec.Driver, key, s.spec.Limits, true); errs[i] == nil {
			valid = append(valid, key)
		}
	}
	slices.Sort(valid)
	valid = slices.Compact(valid)
	if len(valid) > 0 {
		if err := s.deleteMany(ctx, op, valid); err != nil {
			fill(errs, err)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// keyArray is keys as the byte strings an array parameter binds.
func keyArray(keys []string) [][]byte {
	out := make([][]byte, len(keys))
	for i, k := range keys {
		out[i] = keyBytes(k)
	}
	return out
}

// deleteMany deletes sorted distinct keys, in one statement where one
// statement holds them and in one transaction where it does not.
func (s *Store) deleteMany(ctx context.Context, op iqkvs.Operation, keys []string) error {
	single := false
	switch {
	case s.table.Lookup(StmtDeleteManyArray) != nil:
		single = len(keys) <= maxArrayKeys
	case len(s.table.Buckets(StmtDeleteManyRows)) > 0:
		buckets := s.table.Buckets(StmtDeleteManyRows)
		single = len(keys) <= buckets[len(buckets)-1].GroupRows()
	case s.exec.Traits().Pipelines:
		single = true
	}
	run := s.writeTx
	if single {
		run = s.write
	}
	return run(ctx, op, func(c Conn, at Instant) error { return s.deleteKeys(c, at, keys) })
}

// deleteKeys deletes sorted distinct keys on a connection the caller holds:
// over arrays of keys, row-group statements, a pipeline, or point
// statements.
func (s *Store) deleteKeys(c Conn, at Instant, keys []string) error {
	if r := s.table.Lookup(StmtDeleteManyArray); r != nil {
		for _, ch := range driverutil.Chunk(len(keys), maxArrayKeys) {
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			st.BindBlobs(ParamKeys, keyArray(keys[ch[0]:ch[1]]))
			s.bindClock(st, at)
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	if buckets := s.table.Buckets(StmtDeleteManyRows); len(buckets) > 0 {
		biggest := buckets[len(buckets)-1].GroupRows()
		for _, ch := range driverutil.Chunk(len(keys), biggest) {
			part := keys[ch[0]:ch[1]]
			r := smallestBucket(buckets, len(part))
			st, err := c.Stmt(r)
			if err != nil {
				return err
			}
			for row := range r.GroupRows() {
				st.BindBlobAt(ParamKey, row, keyBytes(part[min(row, len(part)-1)]))
			}
			s.bindClock(st, at)
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	if p, ok := c.(Pipeliner); ok && s.exec.Traits().Pipelines {
		stmts := make([]Stmt, 0, len(keys))
		for _, key := range keys {
			st, err := p.Queue(s.del)
			if err != nil {
				return err
			}
			st.BindBlob(ParamKey, keyBytes(key))
			s.bindClock(st, at)
			stmts = append(stmts, st)
		}
		if err := p.Flush(); err != nil {
			return err
		}
		for _, st := range stmts {
			if err := execOnce(st); err != nil {
				return err
			}
		}
		return nil
	}
	for _, key := range keys {
		st, err := c.Stmt(s.del)
		if err != nil {
			return err
		}
		st.BindBlob(ParamKey, keyBytes(key))
		s.bindClock(st, at)
		if err := execOnce(st); err != nil {
			return err
		}
	}
	return nil
}

// fill sets err on every item that had none.
func fill(errs []error, err error) {
	for i := range errs {
		if errs[i] == nil {
			errs[i] = err
		}
	}
}

// expiresAt is a deadline column as a time, zero for none.
func expiresAt(st Stmt, i int) time.Time {
	if st.ColumnNull(i) {
		return time.Time{}
	}
	return time.UnixMilli(st.ColumnInt64(i))
}
