package nats

import (
	"context"
	"iter"
	"slices"
	"strings"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Watch subscribes to the bucket's changes.
//
// It is revisioned: a key's revision is a stream sequence, and a subscription
// given FromVersion resumes with the first message after it, so a consumer
// that stopped and started again is given what happened while it was away.
// It is complete while the consumer keeps up. The server sends to a consumer
// that falls behind no faster than it reads, but nothing holds the writers
// back, and the bucket discards a message once its key has newer ones than
// the history it keeps. So a consumer far enough behind never sees some
// changes, and is told: EventLagged arrives before the next event with the
// number of messages missing between the two, found from the stream's
// sequence, which has no gap of its own. The count covers the whole bucket,
// so with Prefix or Keys set it can include changes to keys the watch did not
// ask for. A message already delivered and purged later is not counted. A
// message removed before it was delivered is reported once a later one
// arrives. WatchOptions.Buffer is unread.
//
// A bucket keeps a bounded history per key, one message unless configured
// otherwise, and a purge or an age limit removes messages outright, so the
// history a resumption asks for may be gone. When any message from the one
// asked for onwards is no longer in the stream, the subscription opens with
// EventResyncRequired and Compacted set rather than delivering what is left as
// though nothing were missing. A superseded value is a change the consumer
// did not see, so a bucket that keeps one message per key resynchronises a
// resumption across any update, which is what that configuration can offer.
//
// A deletion and a purge arrive as EventDelete, and so does an expiry on a
// bucket that places delete markers, which is the message that says so; the
// client library's entries do not expose its reason. Without markers the
// server removes an expired message and tells nobody.
//
// Closing the store ends the watch with [iqkvs.ErrClosed], over a lent
// connection as over its own.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.check(ctx, iqkvs.OpWatch); err != nil {
		return watchError(err)
	}
	for _, key := range o.Keys {
		if err := s.validateKey(iqkvs.OpWatch, key); err != nil {
			return watchError(err)
		}
	}
	var from uint64
	if !o.FromVersion.IsZero() {
		rev, err := revisionOf(iqkvs.OpWatch, o.FromVersion)
		if err != nil {
			return watchError(err)
		}
		from = rev + 1
	}

	return func(yield func(iqkvs.Event, error) bool) {
		if err := s.check(ctx, iqkvs.OpWatch); err != nil {
			yield(iqkvs.Event{}, err)
			return
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		// The subscription's context ends with the store, so that Close stops
		// one whose consumer is inside its own loop body, which the select
		// below is not there to see.
		go func() {
			select {
			case <-s.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		fail := func(err error) {
			switch {
			case s.isClosed():
				yield(iqkvs.Event{}, driverutil.Closed(iqkvs.OpWatch, driverName))
			case err != nil:
				yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
			}
		}

		info, err := s.api.StreamInfo(s.streamName(), &natsgo.StreamInfoRequest{DeletedDetails: from > 0}, natsgo.Context(ctx))
		if err != nil {
			fail(err)
			return
		}
		// last is the sequence the next message is held against. Starting
		// after a known one, rather than at whatever is new when the server
		// gets to it, is what lets a loss before the first event be seen.
		last := info.State.LastSeq
		if from > 0 {
			if gap := gapFrom(info.State, from); gap > 0 {
				yield(iqkvs.Event{Type: iqkvs.EventResyncRequired, Compacted: true, Version: versionOf(gap)}, nil)
				return
			}
			last = from - 1
		}
		opts := []jetstream.WatchOpt{jetstream.ResumeFromRevision(last + 1)}
		if !o.WithValues {
			opts = append(opts, jetstream.MetaOnly())
		}
		w, err := s.kv.WatchAll(ctx, opts...)
		if err != nil {
			fail(err)
			return
		}
		defer stopWatcher(w)

		for {
			select {
			case <-ctx.Done():
				fail(nil)
				return
			case entry, ok := <-w.Updates():
				switch {
				case s.isClosed(), ctx.Err() != nil:
					fail(nil)
					return
				case !ok:
					fail(natsgo.ErrConnectionClosed)
					return
				}
				if entry == nil {
					continue // the end of the values a resumption replays
				}
				rev := entry.Revision()
				if rev > last+1 && !yield(iqkvs.Event{Type: iqkvs.EventLagged, Dropped: rev - last - 1, Time: entry.Created()}, nil) {
					return
				}
				last = rev
				key, decoded := s.keyOf(entry.Key())
				if !decoded || !strings.HasPrefix(key, o.Prefix) || (len(o.Keys) > 0 && !slices.Contains(o.Keys, key)) {
					continue
				}
				event := iqkvs.Event{Key: key, Version: versionOf(entry.Revision()), Time: entry.Created()}
				switch entry.Operation() {
				case jetstream.KeyValuePut:
					event.Type = iqkvs.EventPut
					if o.WithValues {
						event.Value = entry.Value()
						if event.Value == nil {
							event.Value = []byte{}
						}
					}
				default:
					event.Type = iqkvs.EventDelete
				}
				if !yield(event, nil) {
					return
				}
			}
		}
	}
}

func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}

// stopWatcher ends a watcher and lets its goroutine finish.
//
// The client library hands entries over from the subscription's goroutine,
// which blocks while the channel is full and would stay blocked once nobody
// reads it. Emptying the channel once is enough: a stopped subscription
// finishes the message it is on and takes no other, and the channel then has
// room for what that message still sends.
func stopWatcher(w jetstream.KeyWatcher) {
	_ = w.Stop()
	for {
		select {
		case _, ok := <-w.Updates():
			if !ok {
				return
			}
		default:
			return
		}
	}
}

// gapFrom returns the first sequence from seq onwards that the stream no
// longer holds, or zero when it holds every one.
func gapFrom(state natsgo.StreamState, seq uint64) uint64 {
	if state.FirstSeq > seq {
		return seq
	}
	gap := uint64(0)
	for _, d := range state.Deleted {
		if d >= seq && (gap == 0 || d < gap) {
			gap = d
		}
	}
	return gap
}
