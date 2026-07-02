package consul

import (
	"context"
	"fmt"
	"iter"
	"slices"
	"strings"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// list reads every entry under the prefix in one request, which the agent
// answers from one index, so a scan is a snapshot of the store as it was at
// that index. The agent returns keys in byte order.
func (s *Store) list(ctx context.Context, o iqkvs.ScanOptions, values bool) ([]*api.KVPair, error) {
	if values {
		pairs, _, err := s.kv.List(s.path(o.Prefix), s.read(ctx))
		if err != nil {
			return nil, s.wrap(iqkvs.OpScan, err, false)
		}
		return pairs, nil
	}
	keys, _, err := s.kv.Keys(s.path(o.Prefix), "", s.read(ctx))
	if err != nil {
		return nil, s.wrap(iqkvs.OpScan, err, false)
	}
	pairs := make([]*api.KVPair, len(keys))
	for i, k := range keys {
		pairs[i] = &api.KVPair{Key: k}
	}
	return pairs, nil
}

// selected applies the range, the direction and the limit to a listing, and
// strips the store's prefix from each key.
func (s *Store) selected(pairs []*api.KVPair, o iqkvs.ScanOptions) []*api.KVPair {
	out := pairs[:0]
	for _, p := range pairs {
		key, ok := strings.CutPrefix(p.Key, s.cfg.Prefix)
		if !ok || (o.Start != "" && key < o.Start) || (o.End != "" && key >= o.End) {
			continue
		}
		p.Key = key
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b *api.KVPair) int { return strings.Compare(a.Key, b.Key) })
	if o.Direction == iqkvs.Reverse {
		slices.Reverse(out)
	}
	if !o.Unbounded && len(out) > o.Limit {
		out = out[:o.Limit]
	}
	return out
}

// Scan enumerates the store's entries in byte order, from one listing.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		pairs, err := s.list(ctx, o, o.Values)
		if err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		for _, p := range s.selected(pairs, o) {
			entry := iqkvs.ScanEntry{Key: p.Key}
			if o.Values {
				entry.Value, entry.Version = value(p), versionOf(p.ModifyIndex)
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}

// Keys enumerates keys alone.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		pairs, err := s.list(ctx, o, false)
		if err != nil {
			yield("", err)
			return
		}
		for _, p := range s.selected(pairs, o) {
			if !yield(p.Key, nil) {
				return
			}
		}
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: consul: a scan is one listing and has no cursor", driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// NewIterator returns a cursor-shaped enumeration over the same scan.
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
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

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

// Len counts the store's keys, from one listing of them.
func (s *Store) Len(ctx context.Context) (int64, error) { return s.LenPrefix(ctx, "") }

// Bytes sums the lengths of the store's values, from one listing of them,
// which transfers every value.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpBytes); err != nil {
		return 0, err
	}
	pairs, _, err := s.kv.List(s.cfg.Prefix, s.read(ctx))
	if err != nil {
		return 0, s.wrap(iqkvs.OpBytes, err, false)
	}
	var n int64
	for _, p := range pairs {
		n += int64(len(p.Value))
	}
	return n, nil
}

// LenPrefix counts the keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return 0, err
	}
	keys, _, err := s.kv.Keys(s.path(prefix), "", s.read(ctx))
	if err != nil {
		return 0, s.wrap(iqkvs.OpLen, err, false)
	}
	return int64(len(keys)), nil
}

// DeletePrefix removes every key beginning with prefix, with one recursive
// delete, which the agent applies at one index.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if s.cfg.Prefix == "" && prefix == "" {
		return errUnscopedClear(iqkvs.OpDelete)
	}
	if _, err := s.kv.DeleteTree(s.path(prefix), write(ctx)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// Clear removes every key under the store's prefix. A store with no prefix
// refuses it: its scope is the agent's whole key-value store, and a Clear of
// that is not something one caller's store should be able to do.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	if s.cfg.Prefix == "" {
		return errUnscopedClear(iqkvs.OpClear)
	}
	if _, err := s.kv.DeleteTree(s.cfg.Prefix, write(ctx)); err != nil {
		return s.wrap(iqkvs.OpClear, err, true)
	}
	return nil
}

func errUnscopedClear(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: consul: the store has no prefix, so clearing it would clear every key the agent holds", iqkvs.ErrUnsupported),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}
