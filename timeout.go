package iqkvs

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

// TimeoutStore is a store that gives every operation a deadline.
type TimeoutStore struct {
	inner   Store
	timeout time.Duration
	desc    Descriptor

	// features is what callers see; innerFeatures is what this wrapper
	// forwards through.
	features      FeatureSet
	innerFeatures FeatureSet
}

// WithTimeout returns a store that applies a deadline to every operation.
//
// It is for the case where a caller has no deadline of their own and a
// backend that stops responding would otherwise block them indefinitely. A
// context that already has an earlier deadline keeps it: this adds an upper
// bound, it does not extend anything.
//
// Watches are exempt. A subscription is meant to last, and applying an
// operation timeout to it would end every subscription after the timeout with
// no explanation a caller could act on.
func WithTimeout(inner Store, timeout time.Duration) *TimeoutStore {
	if inner == nil {
		panic("iqkvs: WithTimeout requires a store")
	}
	if timeout <= 0 {
		panic("iqkvs: WithTimeout requires a positive timeout")
	}

	t := &TimeoutStore{inner: inner, timeout: timeout}
	t.desc = RebuildDescriptor(inner, Rebuild{
		Wrapper: "timeout",
		Mutate: func(d *Descriptor) {
			d.Notes = append(d.Notes, "every operation except Watch is bounded by "+timeout.String())
		},
	})
	t.innerFeatures = FeaturesOf(inner)
	t.features = FeatureSetOf(t).Without(^t.desc.Capabilities)
	return t
}

// Descriptor describes the store.
func (t *TimeoutStore) Descriptor() Descriptor { return t.desc }

// Features returns the optional interfaces this store offers.
func (t *TimeoutStore) Features() FeatureSet { return t.features }

// Unwrap returns the store underneath, whose operations are unbounded.
func (t *TimeoutStore) Unwrap() Store { return t.inner }

// with returns a context bounded by the timeout.
func (t *TimeoutStore) with(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, t.timeout)
}

// Get returns the value stored under key.
func (t *TimeoutStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	ctx, cancel := t.with(ctx)
	defer cancel()
	return t.inner.Get(ctx, key)
}

// Set stores value under key.
func (t *TimeoutStore) Set(ctx context.Context, key string, value []byte) error {
	ctx, cancel := t.with(ctx)
	defer cancel()
	return t.inner.Set(ctx, key, value)
}

// Delete removes key.
func (t *TimeoutStore) Delete(ctx context.Context, key string) error {
	ctx, cancel := t.with(ctx)
	defer cancel()
	return t.inner.Delete(ctx, key)
}

// Close closes the store underneath, if it owns anything.
func (t *TimeoutStore) Close() error { return Close(t.inner) }

// SetTTL stores value under key with an expiry.
func (t *TimeoutStore) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := t.innerFeatures.TTLWriter()
	if !ok {
		return t.unsupported(OpSet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return w.SetTTL(ctx, key, value, ttl)
}

// Exists reports whether key is present.
func (t *TimeoutStore) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := t.innerFeatures.Exister()
	if !ok {
		return false, t.unsupported(OpExists)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return e.Exists(ctx, key)
}

// Increment adds delta to the value under key.
func (t *TimeoutStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := t.innerFeatures.Counter()
	if !ok {
		return 0, t.unsupported(OpIncrement)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.Increment(ctx, key, delta, ttl)
}

// GetMany reads several keys.
func (t *TimeoutStore) GetMany(ctx context.Context, keys []string, dst []GetResult) ([]GetResult, error) {
	br, ok := t.innerFeatures.BatchReader()
	if !ok {
		return dst, t.unsupported(OpGetMany)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return br.GetMany(ctx, keys, dst)
}

// Scan yields entries matching o.
//
// The deadline covers the whole enumeration, not each element: a scan that has
// yielded a million entries and is still going has taken as long as a scan that
// is stuck, from the caller's point of view.
func (t *TimeoutStore) Scan(ctx context.Context, o ScanOptions) PairVisitor[ScanEntry, error] {
	sc, ok := t.innerFeatures.Scanner()
	if !ok {
		return ScanError(t.unsupported(OpScan))
	}
	return func(yield func(ScanEntry, error) bool) {
		ctx, cancel := t.with(ctx)
		defer cancel()

		advance, finish := sequtil.Pull2(sc.Scan(ctx, o))
		defer finish()
		for {
			entry, err, available :=

				// Keys yields the keys matching o.
				advance()
			if !available {
				break
			}

			if !yield(entry, err) {
				return
			}

		}
		finish()

	}
}

func (t *TimeoutStore) Keys(ctx context.Context, o ScanOptions) PairVisitor[string, error] {
	sc, ok := t.innerFeatures.Scanner()
	if !ok {
		return KeyScanError(t.unsupported(OpScan))
	}
	return func(yield func(string, error) bool) {
		ctx, cancel := t.with(ctx)
		defer cancel()

		advance2, finish2 := sequtil.Pull2(sc.Keys(ctx, o))
		defer finish2()
		for {
			key, err, available2 :=

				// Watch yields events matching o.
				//
				// The caller's context is passed through untouched. A subscription is meant to
				// last, and ending one after the operation timeout would look like the backend
				// failing.
				advance2()
			if !available2 {
				break
			}

			if !yield(key, err) {
				return
			}

		}
		finish2()

	}
}

func (t *TimeoutStore) Watch(ctx context.Context, o WatchOptions) PairVisitor[Event, error] {
	w, ok := t.innerFeatures.Watcher()
	if !ok {
		err := t.unsupported(OpWatch)
		return func(yield func(Event, error) bool) { yield(Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// Ping reports whether the backend responds.
func (t *TimeoutStore) Ping(ctx context.Context) error {
	p, ok := t.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return p.Ping(ctx)
}

func (t *TimeoutStore) unsupported(op Operation) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}
