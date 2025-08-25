package generic

import "iter"

// Snapshot returns a point-in-time view of the store.
//
// The view is unaffected by later writes. It holds the generations it was taken
// from alive, so a long-lived snapshot of a store that is being written to
// keeps every superseded generation in memory, and with it every K and V those
// generations held: release it when done.
//
// It is on [ReadMostly] alone because only the copy-on-write structure has
// published generations to hand out. A structure that mutates in place would
// have to copy everything, and a method that quietly cost that much would be a
// trap.
//
// This one copies nothing, which is not the same as costing nothing. Taking it
// holds every shard's writer lock at once, so writers are stalled for as long
// as the whole collection takes rather than for a shard of it, and a caller who
// takes snapshots in a loop will be felt by every writer in the store. Readers
// never take those locks and are unaffected.
func (r *ReadMostly[K, V]) Snapshot() *Snapshot[K, V] {
	sn, ok := r.tbl.(snapshotter[K, V])
	if !ok {
		return nil
	}
	return &Snapshot[K, V]{view: sn.snapshot(), store: r.genericStore}
}

// Snapshot is a point-in-time view of a [ReadMostly] store.
//
// It answers from the generations that were published when it was taken.
// Expiry still applies: an entry whose deadline passes after the snapshot was
// taken becomes invisible in the snapshot too, because an expiry is a property
// of the entry rather than of the view.
type Snapshot[K comparable, V any] struct {
	view  view[K, V]
	store *genericStore[K, V]
}

// Get returns the value stored under key as of the snapshot.
func (s *Snapshot[K, V]) Get(key K) (V, bool) {
	var zero V
	if s == nil || s.view == nil {
		return zero, false
	}
	e, ok := s.view.get(s.store.tbl.hash(key), key, s.store.nowIfNeeded())
	if !ok {
		return zero, false
	}
	return s.store.out(e.val), true
}

// Len returns how many entries are visible in the snapshot.
//
// It asks the view to count rather than walking it, for the reason
// [genericStore.Len] asks the table: a walk exists to hand every entry to a
// callback, and a caller who wants a number should not allocate one to be given
// it.
//
// Counting is not the same as the size of the generations the view holds.
// Expiry belongs to the entry rather than to the view, so an entry whose
// deadline has passed since the snapshot was taken is invisible here and is not
// counted, exactly as [Snapshot.Get] will not return it.
func (s *Snapshot[K, V]) Len() int64 {
	if s == nil || s.view == nil {
		return 0
	}
	return s.view.count(s.store.nowIfNeeded())
}

// All returns an iterator over every visible entry in the snapshot.
//
// Unlike the store's walk this one is a single instant, and it is one because
// the shards' generations were collected with every writer held off rather than
// one at a time while writing continued. What that buys is an order: the view
// cannot show the later of two ordered writes without the earlier one, which a
// view assembled from several moments can.
func (s *Snapshot[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if s == nil || s.view == nil {
			return
		}
		s.view.walk(s.store.nowIfNeeded(), func(k K, e entry[V]) bool {
			return yield(k, s.store.out(e.val))
		})
	}
}

// Release drops the view, so that the generations it holds can be collected.
//
// Forgetting to call it is how a snapshot becomes a memory leak: it keeps every
// generation it was taken from alive for as long as it exists.
func (s *Snapshot[K, V]) Release() {
	if s != nil && s.view != nil {
		s.view.release()
		s.view = nil
	}
}
