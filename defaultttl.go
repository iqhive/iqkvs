package iqkvs

import (
	"context"
	"time"
)

// TTLStore is a store that gives every write an expiry unless one is specified.
type TTLStore struct {
	inner  Store
	writer TTLWriter
	ttl    time.Duration
	desc   Descriptor

	// features is what callers see; innerFeatures is what this wrapper
	// forwards through.
	features      FeatureSet
	innerFeatures FeatureSet
}

// DefaultTTL returns a store whose ordinary writes carry an expiry.
//
// It is for caches whose entries should never be permanent, where forgetting an
// expiry on one code path is how a cache becomes a leak. Writes that specify an
// expiry keep theirs.
//
// It returns an error rather than silently doing nothing when the inner store
// has no expiry, because doing nothing would produce exactly the permanent
// entries the caller was trying to prevent. The expiry must be positive.
func DefaultTTL(inner Store, ttl time.Duration) (*TTLStore, error) {
	if inner == nil {
		panic("iqkvs: DefaultTTL requires a store")
	}
	if err := ValidateTTL(ttl); err != nil {
		return nil, err
	}

	features := FeaturesOf(inner)
	writer, ok := features.TTLWriter()
	if !ok {
		return nil, &OpError{
			Operation: OpOpen,
			Driver:    Inspect(inner).Driver,
			Kind:      KindUnsupported,
			Retry:     RetryNever,
			Err: wrapf(ErrUnsupported,
				"DefaultTTL needs a store that supports expiry; wrapping one that does not would silently store permanent values"),
		}
	}

	t := &TTLStore{inner: inner, writer: writer, ttl: ttl}
	t.desc = RebuildDescriptor(inner, Rebuild{
		Wrapper: "defaultttl",
		Mutate: func(d *Descriptor) {
			d.Notes = append(d.Notes, "writes without an explicit expiry receive a default of "+ttl.String())
		},
	})
	t.innerFeatures = features
	t.features = FeatureSetOf(t).Without(^t.desc.Capabilities)
	return t, nil
}

// Descriptor describes the store.
func (t *TTLStore) Descriptor() Descriptor { return t.desc }

// Features returns the optional interfaces this store offers.
func (t *TTLStore) Features() FeatureSet { return t.features }

// Unwrap returns the store underneath, whose writes have no default expiry.
func (t *TTLStore) Unwrap() Store { return t.inner }

// Default returns the expiry applied to writes that do not specify one.
func (t *TTLStore) Default() time.Duration { return t.ttl }

// Get returns the value stored under key.
func (t *TTLStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return t.inner.Get(ctx, key)
}

// Set stores value under key with the default expiry.
func (t *TTLStore) Set(ctx context.Context, key string, value []byte) error {
	return t.writer.SetTTL(ctx, key, value, t.ttl)
}

// SetTTL stores value under key with the given expiry, overriding the default.
func (t *TTLStore) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return t.writer.SetTTL(ctx, key, value, ttl)
}

// Delete removes key.
func (t *TTLStore) Delete(ctx context.Context, key string) error { return t.inner.Delete(ctx, key) }

// Close closes the store underneath, if it owns anything.
func (t *TTLStore) Close() error { return Close(t.inner) }

// Create stores value only if the key does not exist, with the default expiry
// when none is given.
func (t *TTLStore) Create(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpCreate)
	}
	return c.Create(ctx, key, value, t.withDefault(o))
}

// Replace stores value only if the key already exists, with the default expiry
// when none is given.
func (t *TTLStore) Replace(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpReplace)
	}
	return c.Replace(ctx, key, value, t.withDefault(o))
}

// withDefault fills in the expiry when the caller did not give one.
//
// A caller who asked to preserve the existing expiry meant that, so the default
// is not imposed on them.
func (t *TTLStore) withDefault(o WriteOptions) WriteOptions {
	if o.TTL == 0 && !o.PreserveTTL {
		o.TTL = t.ttl
	}
	return o
}

// Exists reports whether key is present.
func (t *TTLStore) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := t.innerFeatures.Exister()
	if !ok {
		return false, t.unsupported(OpExists)
	}
	return e.Exists(ctx, key)
}

// Increment adds delta to the value under key, giving a newly created counter
// the default expiry.
func (t *TTLStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := t.innerFeatures.Counter()
	if !ok {
		return 0, t.unsupported(OpIncrement)
	}
	if ttl == 0 {
		ttl = t.ttl
	}
	return c.Increment(ctx, key, delta, ttl)
}

// Ping reports whether the backend responds.
func (t *TTLStore) Ping(ctx context.Context) error {
	p, ok := t.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

func (t *TTLStore) unsupported(op Operation) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}
