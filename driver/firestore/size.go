package firestore

import (
	"context"

	"github.com/iqhive/iqkvs"
)

// Len counts the store's keys with COUNT aggregations over its key space.
//
// When the expiry field is queryable, which Open probes, it counts the key
// space and the documents in it that have lapsed, both at one read time, and
// the difference is exact. When it is not, the first count is all there is,
// and it includes lapsed documents Firestore has not reclaimed yet; the
// descriptor then does not claim an exact length. A document outside the key
// space, which this store never wrote, is never counted; in raw mode every
// string ID is in the key space, and a document in it that is not in this
// driver's layout is counted, because a count cannot judge fields.
func (s *Store) Len(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return 0, err
	}
	n, readTime, err := s.count(ctx, s.rangeQuery(s.keys.spaceLo(), s.keys.spaceHi()), nil)
	if err != nil {
		return 0, s.wrap(iqkvs.OpLen, err, false)
	}
	if !s.exactLen {
		return n, nil
	}
	lapsed, _, err := s.count(ctx, s.rangeQuery(s.keys.spaceLo(), s.keys.spaceHi(), lapsedBy(timestamp(s.now()))), readTime)
	if err != nil {
		return 0, s.wrap(iqkvs.OpLen, err, false)
	}
	return n - lapsed, nil
}

// Bytes returns -1: Firestore reports no size for a collection.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpBytes); err != nil {
		return 0, err
	}
	return -1, nil
}
