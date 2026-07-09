package nats

import (
	"context"
	"iter"
	"slices"
	"strings"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
)

// Watch subscribes to the bucket's changes.
//
// It is revisioned: a key's revision is a stream sequence, and a subscription
// given FromVersion resumes with the first message after it, so a consumer
// that stopped and started again is given what happened while it was away.
// It is complete while it runs, because the client library's ordered consumer
// is flow-controlled: a consumer that falls behind holds the stream back
// rather than losing events, so there is no lagged event and
// WatchOptions.Buffer is unread.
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
// A deletion, a purge and an expiry all arrive as EventDelete. The server
// marks an expiry with a reason the client library's entries do not expose.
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
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		opts := []jetstream.WatchOpt{jetstream.UpdatesOnly()}
		if from > 0 {
			gap, err := s.gapFrom(ctx, from)
			if err != nil {
				yield(iqkvs.Event{}, err)
				return
			}
			if gap > 0 {
				yield(iqkvs.Event{Type: iqkvs.EventResyncRequired, Compacted: true, Version: versionOf(gap)}, nil)
				return
			}
			opts = []jetstream.WatchOpt{jetstream.ResumeFromRevision(from)}
		}
		if !o.WithValues {
			opts = append(opts, jetstream.MetaOnly())
		}
		w, err := s.kv.WatchAll(ctx, opts...)
		if err != nil {
			yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false, true))
			return
		}
		defer func() { _ = w.Stop() }()

		for {
			select {
			case <-ctx.Done():
				return
			case entry, ok := <-w.Updates():
				if !ok {
					return
				}
				if entry == nil {
					continue // the end of the values a resumption replays
				}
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

// gapFrom returns the first sequence from seq onwards that the stream no
// longer holds, or zero when it holds every one.
func (s *Store) gapFrom(ctx context.Context, seq uint64) (uint64, error) {
	info, err := s.stream.Info(ctx, jetstream.WithDeletedDetails(true))
	if err != nil {
		return 0, s.wrap(iqkvs.OpWatch, err, false, true)
	}
	if info.State.FirstSeq > seq {
		return seq, nil
	}
	gap := uint64(0)
	for _, d := range info.State.Deleted {
		if d >= seq && (gap == 0 || d < gap) {
			gap = d
		}
	}
	return gap, nil
}
