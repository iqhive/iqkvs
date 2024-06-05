package validate

import (
	"context"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
)

// Options configures what is checked.
type Options struct {
	// Portable applies the rules every supported backend accepts: at most 250
	// bytes, no spaces and no control characters.
	//
	// It is off by default, because a store that accepts more should be
	// allowed to. Turning it on is how a caller says they intend to move.
	Portable bool

	// MaxKeyBytes and MaxValueBytes override the store's declared limits.
	// Zero leaves the declared limit in place; a value larger than the store's
	// own is refused at construction, since it could not be honoured.
	MaxKeyBytes   int
	MaxValueBytes int

	// MaxBatchOps bounds a batch. Zero leaves the store's declared limit.
	MaxBatchOps int

	// RejectEmptyKey refuses the empty key even where the store accepts it.
	//
	// An empty key is almost always an uninitialised variable rather than a
	// deliberate choice, and a store that accepts it turns that mistake into a
	// value nobody can find again.
	RejectEmptyKey bool
}

// Option configures the wrapper.
type Option func(*Options)

// Portable applies the rules every supported backend accepts.
func Portable() Option { return func(o *Options) { o.Portable = true } }

// MaxKeyBytes bounds the key length more tightly than the store does.
func MaxKeyBytes(n int) Option { return func(o *Options) { o.MaxKeyBytes = n } }

// MaxValueBytes bounds the value length more tightly than the store does.
func MaxValueBytes(n int) Option { return func(o *Options) { o.MaxValueBytes = n } }

// MaxBatchOps bounds the size of a batch.
func MaxBatchOps(n int) Option { return func(o *Options) { o.MaxBatchOps = n } }

// RejectEmptyKey refuses the empty key even where the store accepts it.
func RejectEmptyKey() Option { return func(o *Options) { o.RejectEmptyKey = true } }

// Store checks requests before passing them on.
type Store struct {
	inner iqkvs.Store
	opts  Options
	desc  iqkvs.Descriptor

	// limits are the effective bounds, settled once so that the check is a
	// comparison rather than a walk through a descriptor.
	maxKey, maxValue, maxBatch int
	allowEmptyKey              bool

	features      iqkvs.FeatureSet
	innerFeatures iqkvs.FeatureSet
}

// Wrap returns a store that validates before forwarding.
//
// It panics on a limit looser than the store's own, because such a limit
// cannot be enforced and a wrapper that silently ignored it would be worse
// than one that never existed.
func Wrap(inner iqkvs.Store, opts ...Option) *Store {
	if inner == nil {
		panic("iqkvs/validate: Wrap requires a store")
	}

	var o Options
	for _, fn := range opts {
		fn(&o)
	}

	d := iqkvs.Inspect(inner)
	s := &Store{inner: inner, opts: o}

	s.maxKey = tighter("MaxKeyBytes", o.MaxKeyBytes, d.Limits.MaxKeyBytes)
	s.maxValue = tighter("MaxValueBytes", o.MaxValueBytes, d.Limits.MaxValueBytes)
	s.maxBatch = tighter("MaxBatchOps", o.MaxBatchOps, d.Limits.MaxBatchOps)
	if o.Portable {
		s.maxKey = tighter("MaxKeyBytes", iqkvs.MaxPortableKeyBytes, s.maxKey)
	}
	s.allowEmptyKey = d.Capabilities.Has(iqkvs.CapEmptyKey) && !o.RejectEmptyKey && !o.Portable

	s.desc = iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "validate",
		Limits: func(l iqkvs.Limits) iqkvs.Limits {
			l.MaxKeyBytes = s.maxKey
			l.MaxValueBytes = s.maxValue
			l.MaxBatchOps = s.maxBatch
			return l
		},
		Mutate: func(d *iqkvs.Descriptor) {
			if !s.allowEmptyKey {
				d.Capabilities &^= iqkvs.CapEmptyKey
				delete(d.Support, iqkvs.CapEmptyKey)
			}
			d.Notes = append(d.Notes, s.note())
		},
	})
	s.innerFeatures = iqkvs.FeaturesOf(inner)
	// Within as well, because one capability covers several interfaces and
	// this wrapper forwards each one to one: over a store that has only part
	// of a group, the set would otherwise offer a method whose every call
	// refuses.
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.innerFeatures, 0)
	return s
}

// tighter picks the smaller of two limits, treating zero as no limit, and
// refuses a request looser than what the store itself declares.
func tighter(name string, requested, declared int) int {
	switch {
	case requested < 0:
		panic(fmt.Sprintf("iqkvs/validate: %s is %d", name, requested))
	case requested == 0:
		return declared
	case declared == 0 || requested <= declared:
		return requested
	default:
		panic(fmt.Sprintf(
			"iqkvs/validate: %s is %d but the store accepts at most %d; a limit this wrapper cannot enforce would be ignored",
			name, requested, declared))
	}
}

func (s *Store) note() string {
	if s.opts.Portable {
		return "requests are checked against the portable key rules before they are sent"
	}
	return "requests are checked against the store's declared limits before they are sent"
}

// Descriptor describes the store.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the store underneath, whose requests are not checked.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// Close closes the store underneath.
func (s *Store) Close() error { return iqkvs.Close(s.inner) }

// key checks one key.
//
// It returns a plain error rather than building an *iqkvs.OpError, because the
// sentinel is what callers match on and the operation is already evident from
// the call that returned it.
func (s *Store) key(key string) error {
	if s.opts.Portable {
		return iqkvs.ValidatePortableKey(key)
	}
	if len(key) == 0 && !s.allowEmptyKey {
		return fmt.Errorf("%w: the key is empty", iqkvs.ErrInvalidKey)
	}
	if s.maxKey > 0 && len(key) > s.maxKey {
		return fmt.Errorf("%w: the key is %d bytes; this store accepts %d",
			iqkvs.ErrKeyTooLarge, len(key), s.maxKey)
	}
	return nil
}

// value checks one value.
func (s *Store) value(value []byte) error {
	if s.maxValue > 0 && len(value) > s.maxValue {
		return fmt.Errorf("%w: the value is %d bytes; this store accepts %d",
			iqkvs.ErrValueTooLarge, len(value), s.maxValue)
	}
	return nil
}

// batch checks a batch's size.
func (s *Store) batch(n int) error {
	if s.maxBatch > 0 && n > s.maxBatch {
		return fmt.Errorf("%w: the batch has %d operations; this store accepts %d",
			iqkvs.ErrBatchTooLarge, n, s.maxBatch)
	}
	return nil
}

// ttl checks an expiry for a call that requires a positive one.
func (s *Store) ttl(ttl time.Duration) error { return iqkvs.ValidateTTL(ttl) }

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.key(key); err != nil {
		return nil, false, err
	}
	return s.inner.Get(ctx, key)
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.key(key); err != nil {
		return err
	}
	if err := s.value(value); err != nil {
		return err
	}
	return s.inner.Set(ctx, key, value)
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.key(key); err != nil {
		return err
	}
	return s.inner.Delete(ctx, key)
}

// Scan yields entries matching o, after checking the prefix and bounds.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	if err := s.scanOptions(o); err != nil {
		return iqkvs.ScanError(err)
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys matching o.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	if err := s.scanOptions(o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return sc.Keys(ctx, o)
}

// scanOptions checks what a scan asks for.
//
// The limit is not checked here: a store's own bounded-scan rule is its
// business, and duplicating it would mean two places to keep in step.
func (s *Store) scanOptions(o iqkvs.ScanOptions) error {
	if o.Prefix != "" && s.maxKey > 0 && len(o.Prefix) > s.maxKey {
		return fmt.Errorf("%w: the prefix is %d bytes; no key in this store can be that long",
			iqkvs.ErrInvalidArgument, len(o.Prefix))
	}
	return nil
}

func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op, Driver: s.desc.Driver, Kind: iqkvs.KindUnsupported,
		Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
	}
}
