package nats

import (
	"context"
	"fmt"
	"iter"
	"strings"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Scan enumerates the bucket's keys, filtered by Prefix, in no defined order.
//
// The key list is the bucket's own, which the server builds from the last
// message on each subject when the listing starts, and it is read whole before
// the first entry is yielded, so no subscription is open while the caller's
// loop runs. A value is read when its entry is yielded, so a key deleted in
// between is skipped rather than yielded without one.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		keys, err := s.listKeys(ctx, o)
		if err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		for _, key := range keys {
			r, err := s.read(ctx, iqkvs.OpScan, key)
			if err != nil {
				yield(iqkvs.ScanEntry{}, err)
				return
			}
			if !r.found {
				continue
			}
			entry := iqkvs.ScanEntry{Key: key, Version: versionOf(r.rev)}
			if o.Values {
				entry.Value = r.value
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}

// Keys enumerates the keys alone.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		keys, err := s.listKeys(ctx, o)
		if err != nil {
			yield("", err)
			return
		}
		for _, key := range keys {
			if !yield(key, nil) {
				return
			}
		}
	}
}

// listKeys reads the bucket's key list and applies the prefix and the limit.
func (s *Store) listKeys(ctx context.Context, o iqkvs.ScanOptions) ([]string, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	// A watcher rather than the client library's ListKeys, whose goroutine
	// blocks for good on a listing left before its end, and which reports a
	// listing a lost connection cut short as a whole one.
	w, err := s.kv.WatchAll(ctx, jetstream.IgnoreDeletes(), jetstream.MetaOnly())
	if err != nil {
		return nil, s.wrap(iqkvs.OpScan, err, false, true)
	}
	defer stopWatcher(w)
	var out []string
	for {
		select {
		case <-ctx.Done():
			return nil, driverutil.Wrap(iqkvs.OpScan, driverName, ctx.Err(), driverutil.Classify(ctx.Err(), false, false))
		case entry, ok := <-w.Updates():
			if !ok {
				if err := s.check(ctx, iqkvs.OpScan); err != nil {
					return nil, err
				}
				return nil, s.wrap(iqkvs.OpScan, natsgo.ErrConnectionClosed, false, true)
			}
			if entry == nil {
				return out, nil
			}
			key, ok := s.keyOf(entry.Key())
			if !ok || !strings.HasPrefix(key, o.Prefix) {
				continue
			}
			out = append(out, key)
			if !o.Unbounded && len(out) >= o.Limit {
				return out, nil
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
	switch {
	case o.Direction == iqkvs.Reverse:
		return fmt.Errorf("%w: nats: a bucket's keys have no order", driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Start != "" || o.End != "":
		return fmt.Errorf("%w: nats: a bucket's keys have no order, so a range has no meaning",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Consistent:
		return fmt.Errorf("%w: nats: the key list and the values are read separately, so a scan is not a snapshot",
			driverutil.Unsupported(iqkvs.OpScan, driverName))
	case o.Cursor != "":
		return fmt.Errorf("%w: nats: a scan is not resumable from a cursor", driverutil.Unsupported(iqkvs.OpScan, driverName))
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
