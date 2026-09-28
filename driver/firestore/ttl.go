package firestore

import (
	"context"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"

	"github.com/iqhive/iqkvs"
)

// Touch gives a live key a new expiry.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, found, err := s.retime(ctx, iqkvs.OpTouch, key, ttl, maskExpiry)
	return found, err
}

// GetAndTouch is Touch returning the value it read.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return s.retime(ctx, iqkvs.OpGetAndTouch, key, ttl, maskAll)
}

// retime reads a key and, if it is live, commits a new expiry and nothing
// else on the update time the read saw.
func (s *Store) retime(ctx context.Context, op iqkvs.Operation, key string, ttl time.Duration, mask []string) ([]byte, bool, error) {
	if err := s.guard(ctx, op, key); err != nil {
		return nil, false, err
	}
	if err := requirePositiveTTL(op, ttl); err != nil {
		return nil, false, err
	}
	var value []byte
	var found bool
	err := s.loop(ctx, op, func() (bool, error) {
		d, err := s.read(ctx, op, key, mask)
		if err != nil {
			return false, err
		}
		if !d.live(s.now()) {
			return true, nil
		}
		f := map[string]*pb.Value{fieldExpiry: timeValue(expiryAfter(s.now(), ttl))}
		if _, err := s.commitOne(ctx, s.maskedWrite(key, f, []string{fieldExpiry}, preAt, d.update)); err != nil {
			if refused(err, preAt) {
				return false, nil
			}
			return false, s.wrap(op, err, true)
		}
		value, found = d.value, true
		return true, nil
	})
	if err != nil {
		return nil, false, err
	}
	return value, found, nil
}

// Persist removes a live key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpPersist, key); err != nil {
		return false, err
	}
	var found bool
	err := s.loop(ctx, iqkvs.OpPersist, func() (bool, error) {
		d, err := s.read(ctx, iqkvs.OpPersist, key, maskExpiry)
		if err != nil {
			return false, err
		}
		if !d.live(s.now()) {
			return true, nil
		}
		if d.expiry.IsZero() {
			found = true
			return true, nil
		}
		// The expiry is named in the mask and not given, which removes it.
		if _, err := s.commitOne(ctx, s.maskedWrite(key, nil, []string{fieldExpiry}, preAt, d.update)); err != nil {
			if refused(err, preAt) {
				return false, nil
			}
			return false, s.wrap(iqkvs.OpPersist, err, true)
		}
		found = true
		return true, nil
	})
	return found, err
}

// Expiration reports the key's expiry, to the millisecond every expiry this
// driver writes is rounded to.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := s.guard(ctx, iqkvs.OpExpiration, key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	d, err := s.read(ctx, iqkvs.OpExpiration, key, maskExpiry)
	now := s.now()
	switch {
	case err != nil:
		return iqkvs.ExpirationInfo{}, err
	case !d.live(now):
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	case d.expiry.IsZero():
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	return iqkvs.ExpirationInfo{
		State: iqkvs.ExpirationScheduled, ExpiresAt: d.expiry, Remaining: max(d.expiry.Sub(now), 0), Precision: time.Millisecond,
	}, nil
}
