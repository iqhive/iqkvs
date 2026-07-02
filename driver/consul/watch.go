package consul

import (
	"context"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Watch subscribes to changes under a prefix with blocking queries: a listing
// that the agent holds until the prefix's index moves past the one last seen,
// compared with the listing before it.
//
// A comparison of two listings sees states, not writes. A key written twice
// between two answers is one event with the second value, and a key deleted
// and written again between them is a put. That is the best-effort tier: an
// event says the key changed and what it holds now. Consul keeps no history
// to resume from, so FromVersion is refused.
//
// Closing the store ends the watch: the blocking query in flight is
// interrupted rather than left for the agent to answer, and the watch reports
// [iqkvs.ErrClosed] and asks nothing more.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.check(ctx, iqkvs.OpWatch); err != nil {
		return watchError(err)
	}
	for _, key := range o.Keys {
		if err := s.validateKey(iqkvs.OpWatch, key); err != nil {
			return watchError(err)
		}
	}
	if !o.FromVersion.IsZero() {
		return watchError(unsupportedWatch("Consul keeps no history, so a watch cannot resume from a version"))
	}
	return func(yield func(iqkvs.Event, error) bool) {
		closed := func() bool {
			if !s.isClosed() {
				return false
			}
			yield(iqkvs.Event{}, driverutil.Closed(iqkvs.OpWatch, driverName))
			return true
		}
		if closed() {
			return
		}
		// Every query the watch makes is on a context Close cancels, so that
		// Close interrupts a blocking query rather than waiting for the agent
		// to answer it, which it does only when the prefix changes or
		// WatchWait has passed.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-s.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		// over reports whether the watch has ended, by Close or by the
		// caller's context, and reports ErrClosed if it was Close. The
		// context is read first: Close closes the store before it cancels the
		// context, so a context Close cancelled is never taken for the
		// caller's.
		over := func() bool {
			if ctx.Err() == nil && !s.isClosed() {
				return false
			}
			closed()
			return true
		}
		prefix := s.path(o.Prefix)
		pairs, meta, err := s.kv.List(prefix, s.read(ctx))
		if closed() {
			return
		}
		if err != nil {
			yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false))
			return
		}
		seen := index(pairs)
		last := meta.LastIndex
		for !over() {
			q := (&api.QueryOptions{WaitIndex: last, WaitTime: s.cfg.WatchWait, RequireConsistent: s.cfg.Consistent}).WithContext(ctx)
			pairs, meta, err = s.kv.List(prefix, q)
			if over() {
				return
			}
			if err != nil {
				yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false))
				return
			}
			// An index that went backwards is a restored or rebuilt
			// server; Consul's guidance is to start again from zero.
			switch {
			case meta.LastIndex < last:
				last = 0
			default:
				last = meta.LastIndex
			}
			now := index(pairs)
			for _, ev := range s.changes(seen, now, o, last) {
				if !yield(ev, nil) {
					return
				}
			}
			seen = now
		}
	}
}

func index(pairs []*api.KVPair) map[string]*api.KVPair {
	m := make(map[string]*api.KVPair, len(pairs))
	for _, p := range pairs {
		m[p.Key] = p
	}
	return m
}

// changes is what differs between two listings, as events in index order,
// with the deletions last because a deletion leaves no index to order it by.
func (s *Store) changes(before, after map[string]*api.KVPair, o iqkvs.WatchOptions, at uint64) []iqkvs.Event {
	var puts []*api.KVPair
	for k, p := range after {
		if old, ok := before[k]; !ok || old.ModifyIndex != p.ModifyIndex {
			puts = append(puts, p)
		}
	}
	slices.SortFunc(puts, func(a, b *api.KVPair) int { return int(a.ModifyIndex - b.ModifyIndex) }) //nolint:gosec // indexes are far below 2^63
	var events []iqkvs.Event
	wanted := func(full string) (string, bool) {
		key, ok := strings.CutPrefix(full, s.cfg.Prefix)
		return key, ok && (len(o.Keys) == 0 || slices.Contains(o.Keys, key))
	}
	now := time.Now()
	for _, p := range puts {
		if key, ok := wanted(p.Key); ok {
			ev := iqkvs.Event{Type: iqkvs.EventPut, Key: key, Version: versionOf(p.ModifyIndex), Time: now}
			if o.WithValues {
				ev.Value = value(p)
			}
			events = append(events, ev)
		}
	}
	var gone []string
	for k := range before {
		if _, ok := after[k]; !ok {
			gone = append(gone, k)
		}
	}
	slices.Sort(gone)
	for _, k := range gone {
		if key, ok := wanted(k); ok {
			events = append(events, iqkvs.Event{Type: iqkvs.EventDelete, Key: key, Version: versionOf(at), Time: now})
		}
	}
	return events
}

func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}
