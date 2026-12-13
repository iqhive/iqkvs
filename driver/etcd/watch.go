package etcd

import (
	"context"
	"iter"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Watch subscribes to changes in this store's scope.
//
// It is the first subscription in this tree at the revisioned tier, and the
// three things that makes true are worth stating separately. It is resumable:
// [iqkvs.WatchOptions.FromVersion] names a version this caller has already
// seen, and the subscription begins with the change after it, so a consumer
// that stopped and started again misses nothing in between. It is complete
// while it runs: the consumer's pace holds the cluster's stream back rather
// than events being dropped, so there is no lagged event here and
// WatchOptions.Buffer is unread. And it is subject to compaction: a resumption
// from a revision the cluster has discarded arrives as an
// [iqkvs.EventResyncRequired] with Compacted set, which is section 35's
// answer.
//
// Section 7 gives EventReset for a subscription that cannot continue, and
// section 35 gives EventResyncRequired for a compaction. This driver follows
// 9.4, because [iqkvs.Event.Compacted] exists for exactly this case and a
// consumer that branches on it would never see it if the event were a reset.
// The mapping document records that this is a choice between two sentences of
// the design rather than a reading of one.
//
// An expiry arrives as a deletion. etcd deletes a key whose lease has gone and
// its event says delete; nothing in the response distinguishes that from a
// deletion somebody asked for, so this driver does not invent the distinction.
//
// Closing the store ends the watch with [iqkvs.ErrClosed], over a borrowed
// client as over the store's own.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.guard(ctx, iqkvs.OpWatch); err != nil {
		return watchError(err)
	}
	from, err := s.watchFrom(o)
	if err != nil {
		return watchError(err)
	}

	return func(yield func(iqkvs.Event, error) bool) {
		closed := func() bool {
			if !s.closed.Load() {
				return false
			}
			yield(iqkvs.Event{}, driverutil.Closed(iqkvs.OpWatch, driverName))
			return true
		}
		if closed() {
			return
		}
		// The subscription's own context, so that a consumer who stops
		// iterating stops the stream. Without it the watcher would outlive the
		// loop and the goroutines behind it would be a leak a Close could not
		// reach.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-s.done:
				cancel()
			case <-ctx.Done():
			}
		}()

		// A watcher of this subscription's own rather than the client's shared
		// one, so that closing it ends this subscription's stream and nothing
		// else's.
		watcher := clientv3.NewWatcher(s.client)
		defer func() { _ = watcher.Close() }()

		key, end := prefixRange(s.cfg.Prefix + o.Prefix)
		options := []clientv3.OpOption{clientv3.WithRange(end)}
		if from > 0 {
			options = append(options, clientv3.WithRev(from))
		}
		if o.PrevValue {
			options = append(options, clientv3.WithPrevKV())
		}

		for resp := range watcher.Watch(ctx, key, options...) {
			// Before the response is read, because what a closing client
			// sends is its own cancellation, which says nothing of Close.
			if closed() || !s.deliver(resp, o, yield) {
				return
			}
		}
		closed()
	}
}

// deliver turns one watch response into events, and reports whether the
// subscription continues.
func (s *Store) deliver(resp clientv3.WatchResponse, o iqkvs.WatchOptions, yield func(iqkvs.Event, error) bool) bool {
	if resp.Canceled {
		if resp.CompactRevision > 0 {
			// The history the caller asked to resume from has been discarded.
			// It is reported as an event rather than as an error because the
			// consumer's next move is to resynchronise and subscribe again,
			// and an error would tell them only that something went wrong.
			yield(iqkvs.Event{
				Type:      iqkvs.EventResyncRequired,
				Compacted: true,
				Version:   versionOf(resp.CompactRevision),
				Time:      time.Now(),
			}, nil)
			return false
		}
		if err := resp.Err(); err != nil {
			yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
		}
		return false
	}
	if err := resp.Err(); err != nil {
		yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
		return false
	}

	for _, ev := range resp.Events {
		event, ok := s.event(ev, o)
		if !ok {
			continue
		}
		if !yield(event, nil) {
			return false
		}
	}
	return true
}

// event turns one change into a portable event, or reports that it is not one
// this subscription asked for.
func (s *Store) event(ev *clientv3.Event, o iqkvs.WatchOptions) (iqkvs.Event, bool) {
	key, inScope := s.portable(string(ev.Kv.Key))
	if !inScope {
		return iqkvs.Event{}, false
	}
	// Prefix is already the range the subscription took; Keys is the filter
	// etcd has no equivalent of, because a watch covers one key or one range
	// and a set of keys is neither.
	if len(o.Keys) > 0 && !slices.Contains(o.Keys, key) {
		return iqkvs.Event{}, false
	}

	event := iqkvs.Event{
		Key:     key,
		Version: versionOf(ev.Kv.ModRevision),
		Time:    time.Now(),
	}
	switch ev.Type {
	case mvccpb.DELETE:
		event.Type = iqkvs.EventDelete
	default:
		event.Type = iqkvs.EventPut
		if o.WithValues {
			// Non-nil even when the value holds no bytes: protocol buffers give
			// back a nil slice for an empty field, and nil is what the portable
			// event uses to say there is no value at all. A subscriber reading
			// events would otherwise be told that a key holding no bytes has
			// none, which is a different fact, and a typed store reading the
			// same events would decode it as a valid zero value while every
			// other read of that key reports it as corrupt.
			event.Value = presentValue(ev.Kv.Value)
		}
	}
	if o.PrevValue && ev.PrevKv != nil {
		event.Prev = presentValue(ev.PrevKv.Value)
	}
	return event, true
}

// presentValue returns a value that is there, distinguishing it from one that
// is not.
//
// etcd hands back a nil slice for a value of no bytes, because that is what a
// protocol buffers field of zero length decodes to, and the portable event uses
// nil to mean no value.
func presentValue(v []byte) []byte {
	if v == nil {
		return []byte{}
	}
	return v
}

// watchFrom turns a caller's resumption point into the revision the
// subscription starts at.
//
// One past the version the caller names, because the caller has seen the change
// at that version and delivering it again would be a duplicate rather than a
// resumption. A zero version starts from the present, which is what a
// subscription with no resumption point means.
func (s *Store) watchFrom(o iqkvs.WatchOptions) (int64, error) {
	if o.FromVersion.IsZero() {
		return 0, nil
	}
	revision, err := revisionOf(iqkvs.OpWatch, o.FromVersion)
	if err != nil {
		return 0, err
	}
	return revision + 1, nil
}

// watchError returns a subscription that yields one error and ends, so that a
// refusal reaches the caller through the sequence they are already ranging
// over.
func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) {
		yield(iqkvs.Event{}, err)
	}
}
