package etcd

import (
	"context"
	"iter"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

// Scan enumerates the store's entries in key order.
//
// Every enumeration is pinned to a revision, whether or not the caller asked
// for a consistent one. That is the difference etcd makes: a paged enumeration
// that took each page at the present would miss a key inserted behind its
// cursor and would see one inserted ahead of it, and pinning costs nothing the
// cluster was not already keeping. So the scan descriptor says ordered,
// snapshot-bearing, resumable and neither duplicating nor missing, and all four
// are properties of this choice rather than claims about etcd.
//
// The cost is the other half of the same fact. A cluster that compacts past the
// pinned revision while the enumeration is running ends it with an error
// carrying [ErrCompacted], rather than returning the part it could still read,
// because a short answer to an enumeration is indistinguishable from a complete
// one.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return s.Enumerate(ctx, o).Entries()
}

// Enumerate is [Store.Scan] with the resumption point kept.
//
// It is this driver's own surface rather than the portable model's, and it
// exists because the portable model has a gap: [iqkvs.ScanOptions.Cursor]
// resumes an enumeration from an opaque token, and no portable call hands one
// out. A store that claimed a resumable enumeration and gave nobody a cursor
// would be claiming something no caller could use, so the cursor is here.
//
// The enumeration is consumed through [Enumeration.Entries]; afterwards
// [Enumeration.Cursor] is the token that resumes just past the last entry
// yielded, whether the enumeration ran out, hit its limit or the consumer
// stopped early.
func (s *Store) Enumerate(ctx context.Context, o iqkvs.ScanOptions) *Enumeration {
	return &Enumeration{store: s, ctx: ctx, options: o}
}

// Enumeration is one run of [Store.Enumerate].
//
// It is not safe for concurrent use and is consumed once: the cursor it reports
// is the position its own iteration reached.
type Enumeration struct {
	store   *Store
	ctx     context.Context //nolint:containedctx // the enumeration is a single run and its context governs every page of it
	options iqkvs.ScanOptions

	revision int64
	lastKey  string
	started  bool
}

// Entries yields the enumeration's entries.
func (e *Enumeration) Entries() iter.Seq2[iqkvs.ScanEntry, error] {
	if err := e.store.beforeScan(e.ctx, e.options); err != nil {
		return iqkvs.ScanError(err)
	}
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		e.store.enumerate(e.ctx, e.options, func(kv keyValue) bool {
			key, inScope := e.store.portable(kv.key)
			if !inScope {
				return true
			}
			entry := iqkvs.ScanEntry{Key: key, Version: versionOf(kv.modRevision)}
			if e.options.Values {
				entry.Value = kv.value
			}
			e.lastKey = kv.key
			e.started = true
			return yield(entry, nil)
		}, func(err error) {
			yield(iqkvs.ScanEntry{}, err)
		}, func(revision int64) {
			e.revision = revision
		})
	}
}

// Revision is the revision this enumeration was taken at, or zero before it has
// read anything.
func (e *Enumeration) Revision() int64 { return e.revision }

// Cursor returns the token that resumes just past the last entry yielded.
//
// It is empty before anything has been yielded, because there is nothing to
// resume past. It carries the revision as well as the key, so a resumption
// continues the same observation of the keyspace rather than starting a new one
// against whatever the present happens to be.
func (e *Enumeration) Cursor() string {
	if !e.started {
		return ""
	}
	return encodeCursor(e.revision, e.lastKey)
}

// Keys enumerates the store's keys without transferring the values.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	if err := s.beforeScan(ctx, o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	o.Values = false
	return func(yield func(string, error) bool) {
		s.enumerate(ctx, o, func(kv keyValue) bool {
			key, inScope := s.portable(kv.key)
			if !inScope {
				return true
			}
			return yield(key, nil)
		}, func(err error) {
			yield("", err)
		}, func(int64) {})
	}
}

// NewIterator enumerates the store through the iterator interface.
//
// It is the sequence above adapted, rather than a second enumeration: two
// implementations of one enumeration is two places for a paging mistake to
// live.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.beforeScan(ctx, o); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}

// keyValue is one entry as the cluster returned it, with the prefix still on
// the key.
type keyValue struct {
	key         string
	value       []byte
	modRevision int64
}

// enumerate pages through a range at one revision, calling visit for each entry
// and fail once for the first failure.
//
// The revision is chosen by the first page and carried by every page after it,
// or taken from the caller's cursor. Everything else here is paging: how far to
// go, which direction, and where the next page starts.
func (s *Store) enumerate(ctx context.Context, o iqkvs.ScanOptions, visit func(keyValue) bool, fail func(error), pinned func(int64)) {
	key, end, whole := s.rangeOptions(o)
	revision := int64(0)

	if o.Cursor != "" {
		cursorRevision, lastKey, err := s.decodeCursor(o.Cursor)
		if err != nil {
			fail(err)
			return
		}
		revision = cursorRevision
		pinned(revision)
		switch o.Direction {
		case iqkvs.Reverse:
			// Resuming backwards bounds the range above by the key the cursor
			// names, and a bound is a bound whatever its bytes are, so the
			// sentinel is gone from here on.
			end, whole = lastKey, false
		default:
			key = successorOf(lastKey)
		}
	}

	remaining := o.Limit
	if o.Unbounded {
		remaining = -1
	}
	page := o.BatchSize
	if page <= 0 {
		page = s.cfg.ScanBatchSize
	}

	for {
		// A range whose end is not the sentinel and is at or below where the
		// next page would start covers nothing. Reverse paging reaches that
		// state by walking the end downwards, and the smallest key there is
		// makes the end equal to the whole-keyspace sentinel: without the flag
		// above the request would ask for the whole keyspace again and the
		// enumeration would never finish.
		if remaining == 0 || (!whole && key >= end) {
			return
		}
		limit := page
		if remaining > 0 && remaining < limit {
			limit = remaining
		}

		resp, err := s.client.Get(ctx, key, s.pageOptions(o, end, limit, revision)...)
		if err != nil {
			fail(s.wrap(iqkvs.OpScan, err, false, true))
			return
		}
		if revision == 0 {
			// The first page fixes the enumeration's point in time. Every page
			// after it names the same revision, which is what makes the whole
			// enumeration one observation rather than several.
			revision = resp.Header.Revision
			pinned(revision)
		}
		if len(resp.Kvs) == 0 {
			return
		}

		for _, kv := range resp.Kvs {
			if !visit(keyValue{key: string(kv.Key), value: kv.Value, modRevision: kv.ModRevision}) {
				return
			}
			if remaining > 0 {
				remaining--
				if remaining == 0 {
					return
				}
			}
		}

		last := string(resp.Kvs[len(resp.Kvs)-1].Key)
		switch o.Direction {
		case iqkvs.Reverse:
			end, whole = last, false
		default:
			key = successorOf(last)
		}
		if !resp.More && len(resp.Kvs) < limit {
			return
		}
	}
}

// pageOptions are the options one page of an enumeration carries.
func (s *Store) pageOptions(o iqkvs.ScanOptions, end string, limit int, revision int64) []clientv3.OpOption {
	options := []clientv3.OpOption{
		clientv3.WithRange(end),
		clientv3.WithLimit(int64(limit)),
	}
	if revision > 0 {
		options = append(options, clientv3.WithRev(revision))
	}
	if !o.Values {
		options = append(options, clientv3.WithKeysOnly())
	}
	switch o.Direction {
	case iqkvs.Reverse:
		options = append(options, clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
	default:
		options = append(options, clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
	}
	return s.readOptions(options...)
}

// beforeScan refuses an enumeration before anything is sent.
func (s *Store) beforeScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.guard(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	return o.Validate()
}

// Len returns the number of entries in this store's scope.
//
// It is a count-only range request, so the keys and the values stay on the
// cluster, and it is exact: etcd counts the keys the range covers at the
// revision the request was answered at rather than estimating.
func (s *Store) Len(ctx context.Context) (int64, error) {
	key, end := s.scopeRange()
	return s.count(ctx, iqkvs.OpLen, key, end)
}

// LenPrefix returns the number of entries under a prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	key, end := prefixRange(s.cfg.Prefix + prefix)
	return s.count(ctx, iqkvs.OpLen, key, end)
}

// count issues the count-only range both of the above are.
func (s *Store) count(ctx context.Context, op iqkvs.Operation, key, end string) (int64, error) {
	if err := s.guard(ctx, op); err != nil {
		return 0, err
	}
	resp, err := s.client.Get(ctx, key, s.readOptions(clientv3.WithRange(end), clientv3.WithCountOnly())...)
	if err != nil {
		return 0, s.wrap(op, err, false, true)
	}
	return resp.Count, nil
}

// Bytes reports the size of this store's contents, which etcd cannot answer.
//
// The cluster can weigh its whole backend database and not this store's scope,
// and reporting the cluster's size would be reporting somebody else's number.
// Minus one is the documented unknown, the capability's support level is
// Unknown, and a strict Require refuses this store for it.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	return -1, nil
}

// DeletePrefix removes every key under a prefix, inside this store's scope.
//
// It is one delete over a range rather than an enumeration and a delete per
// key, so it is indivisible and takes one round trip whatever the prefix holds.
//
// An empty prefix is refused by name. It would mean the whole of this store's
// scope, which is what Clear means, and a method whose name says prefix should
// not quietly become the method whose name says everything.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if prefix == "" {
		return invalid(iqkvs.OpDelete, iqkvs.ErrInvalidArgument,
			"the prefix is empty, which would remove everything this store can see; Clear is the call that says so")
	}
	key, end := prefixRange(s.cfg.Prefix + prefix)
	if _, err := s.client.Delete(ctx, key, clientv3.WithRange(end)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true, true)
	}
	return nil
}

// Clear removes everything in this store's scope.
//
// Its scope is Config.Prefix, and a store with no prefix has the cluster's
// whole keyspace as its scope, which section 16 forbids a Clearer to be: a
// clear would remove keys this store never wrote and another application
// depends on. Such a store does not advertise the capability, does not offer
// the interface through [Store.Features], and this method refuses, so that the
// three views agree. Config.AllowFlush is how a caller says that emptying the
// cluster is what they meant.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.guard(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	if !s.scopeIsOwn() {
		return unsupported(iqkvs.OpClear,
			"this store has no prefix, so its scope is the cluster's whole keyspace; set Config.Prefix to give it a scope of its own, or Config.AllowFlush to say that emptying the cluster is what was meant")
	}
	key, end := s.scopeRange()
	if _, err := s.client.Delete(ctx, key, clientv3.WithRange(end)); err != nil {
		return s.wrap(iqkvs.OpClear, err, true, true)
	}
	return nil
}
