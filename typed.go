package iqkvs

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

// Codec converts between a Go value and the bytes a store holds.
//
// The encoding half appends to a caller-supplied buffer rather than returning a
// fresh slice. That composes with [AppendReader] and with a buffer pool, so a
// hot loop encoding and storing values need not allocate per operation, which a
// Marshal-shaped interface cannot offer however it is used. Codecs written the
// other way are still usable through [FromMarshaler].
//
// A codec must never panic on malformed input: stored bytes may be corrupt,
// may come from an older version of the program, or may have been written by
// something else entirely. Decode failures wrap [ErrCorrupt].
type Codec[T any] interface {
	// Encode appends the encoding of v to dst and returns the result. It
	// allocates only when dst lacks the capacity.
	Encode(dst []byte, v T) ([]byte, error)

	// Decode returns the value encoded in src. It must not retain src: the
	// caller may reuse the buffer, and a store may have handed over memory it
	// still owns.
	Decode(src []byte) (T, error)
}

// IdentityCodec is implemented by codecs that do not change the bytes they are
// given.
//
// It matters because a wrapper that transforms stored bytes invalidates
// operations the backend performs on those bytes: an atomic increment of
// ciphertext is nonsense, and so is a value comparison against compressed data.
// A codec that changes nothing invalidates nothing, and a typed store built on
// one keeps every capability its inner store had.
type IdentityCodec interface {
	// Identity reports that this codec passes bytes through unchanged.
	Identity() bool
}

// TypedStore is a store of Go values rather than bytes.
//
// It forwards only the capabilities whose meaning survives the codec. With a
// transforming codec that means counters and value comparison are gone, because
// the backend can no longer interpret what it holds; with an identity codec
// nothing is lost. The descriptor says which, so a caller need not work it out
// from the codec they passed.
type TypedStore[T any] struct {
	inner         Store
	codec         Codec[T]
	desc          Descriptor
	innerFeatures FeatureSet
	identity      bool
}

// TypedResult is one entry of a typed batch read.
type TypedResult[T any] struct {
	// Key is the key this result is for.
	Key string
	// Value is the decoded value, when Found and Err is nil.
	Value T
	// Found reports whether the key was present.
	Found bool
	// Err is the error for this key alone, including a decode failure.
	Err error
}

// TypedEntry is one entry of a typed enumeration.
type TypedEntry[T any] struct {
	// Key is the entry's key.
	Key string
	// Value is the decoded value, when the enumeration requested values.
	Value T
	// Version identifies this state of the key.
	Version Version
	// ExpiresAt is when the entry expires, when the store reports it.
	ExpiresAt time.Time
}

// Typed returns a store of values of type T over a store of bytes.
//
// It panics if either argument is nil, which is a programming error at
// construction rather than a failure at the first call.
func Typed[T any](store Store, codec Codec[T]) *TypedStore[T] {
	switch {
	case store == nil:
		panic("iqkvs: Typed requires a store")
	case codec == nil:
		panic("iqkvs: Typed requires a codec")
	}

	identity := false
	if ic, ok := codec.(IdentityCodec); ok {
		identity = ic.Identity()
	}

	t := &TypedStore[T]{inner: store, codec: codec, identity: identity}

	rebuild := Rebuild{Wrapper: "typed"}
	if !identity {
		// The rules for any wrapper that changes what the backend sees.
		//
		// Counters go because an atomic increment of an encoded value is not an
		// increment of the value. Value comparison goes for the same reason: two
		// encodings of one value need not be identical, and one encoding of two
		// values might be. Borrowed reads go because there is nothing stored to
		// borrow, only bytes that must be decoded into something new. Images go
		// because an image of encoded bytes restored into a differently typed
		// store would decode into nonsense.
		//
		// Version-based compare-and-swap survives: a version identifies a state
		// of the key, and that is unaffected by how the value is written.
		rebuild.Drop = CapCounter | CapValueCAS | CapView | CapImage

		rebuild.Limits = func(l Limits) Limits {
			// The limit a caller cares about is how large a value they may
			// store, and encoding it may make it larger. The honest answer for
			// an arbitrary codec is that the limit is not known, which is more
			// useful than a number that is wrong in the dangerous direction.
			if l.MaxValueBytes > 0 {
				l.MaxValueBytes = 0
				l.ConfigDependent = true
			}
			return l
		}
	}

	t.desc = RebuildDescriptor(store, rebuild)
	// The inner store's interfaces, deliberately, and unlike every other
	// wrapper here. A typed store is not an iqkvs.Store: its Get returns a
	// value, not bytes. So this set is what the typed methods forward to after
	// encoding, and it is not exposed to callers, who would otherwise obtain a
	// byte-shaped Scanner from a store that promised them values.
	t.innerFeatures = FeaturesOf(store).Without(rebuild.Drop)
	return t
}

// Descriptor describes the typed store.
func (t *TypedStore[T]) Descriptor() Descriptor { return t.desc }

// Unwrap returns the byte store underneath.
//
// Reading through it yields the encoded bytes, and writing through it stores
// bytes this store will fail to decode. It is an escape hatch, and it escapes
// the typing.
func (t *TypedStore[T]) Unwrap() Store { return t.inner }

// Get returns the value stored under key.
func (t *TypedStore[T]) Get(ctx context.Context, key string) (T, bool, error) {
	var zero T
	raw, found, err := t.inner.Get(ctx, key)
	if err != nil || !found {
		return zero, false, err
	}
	v, err := t.codec.Decode(raw)
	if err != nil {
		return zero, false, t.decodeErr(OpGet, err)
	}
	return v, true, nil
}

// Set stores v under key, without an expiry.
func (t *TypedStore[T]) Set(ctx context.Context, key string, v T) error {
	raw, err := t.codec.Encode(nil, v)
	if err != nil {
		return t.encodeErr(OpSet, err)
	}
	return t.inner.Set(ctx, key, raw)
}

// SetTTL stores v under key with an expiry.
func (t *TypedStore[T]) SetTTL(ctx context.Context, key string, v T, ttl time.Duration) error {
	w, ok := t.innerFeatures.TTLWriter()
	if !ok {
		return t.unsupported(OpSet)
	}
	raw, err := t.codec.Encode(nil, v)
	if err != nil {
		return t.encodeErr(OpSet, err)
	}
	return w.SetTTL(ctx, key, raw, ttl)
}

// Delete removes key.
func (t *TypedStore[T]) Delete(ctx context.Context, key string) error {
	return t.inner.Delete(ctx, key)
}

// Close closes the store underneath, if it owns anything.
func (t *TypedStore[T]) Close() error { return Close(t.inner) }

// Exists reports whether key is present, without decoding anything.
func (t *TypedStore[T]) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := t.innerFeatures.Exister()
	if !ok {
		return false, t.unsupported(OpExists)
	}
	return e.Exists(ctx, key)
}

// Create stores v only if the key does not exist.
func (t *TypedStore[T]) Create(ctx context.Context, key string, v T, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpCreate)
	}
	raw, err := t.codec.Encode(nil, v)
	if err != nil {
		return false, t.encodeErr(OpCreate, err)
	}
	return c.Create(ctx, key, raw, o)
}

// Replace stores v only if the key already exists.
func (t *TypedStore[T]) Replace(ctx context.Context, key string, v T, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpReplace)
	}
	raw, err := t.codec.Encode(nil, v)
	if err != nil {
		return false, t.encodeErr(OpReplace, err)
	}
	return c.Replace(ctx, key, raw, o)
}

// GetVersioned returns the value with its version.
func (t *TypedStore[T]) GetVersioned(ctx context.Context, key string) (T, Version, bool, error) {
	var zero T
	r, ok := t.innerFeatures.VersionedReader()
	if !ok {
		return zero, Version{}, false, t.unsupported(OpGet)
	}
	vv, found, err := r.GetVersioned(ctx, key)
	if err != nil || !found {
		return zero, Version{}, false, err
	}
	v, err := t.codec.Decode(vv.Value)
	if err != nil {
		return zero, Version{}, false, t.decodeErr(OpGet, err)
	}
	return v, vv.Version, true, nil
}

// CompareAndSwap replaces the value if the version matches.
//
// Version-based comparison survives encoding, because a version identifies a
// state of the key rather than the bytes it holds. Value-based comparison does
// not, and is not offered.
func (t *TypedStore[T]) CompareAndSwap(ctx context.Context, key string, expected Version, v T, o WriteOptions) (bool, Version, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, Version{}, t.unsupported(OpCompareAndSwap)
	}
	raw, err := t.codec.Encode(nil, v)
	if err != nil {
		return false, Version{}, t.encodeErr(OpCompareAndSwap, err)
	}
	return c.CompareAndSwap(ctx, key, expected, raw, o)
}

// CompareAndDelete removes the key if the version matches.
func (t *TypedStore[T]) CompareAndDelete(ctx context.Context, key string, expected Version) (bool, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, t.unsupported(OpCompareAndDelete)
	}
	return c.CompareAndDelete(ctx, key, expected)
}

// Swap stores v and returns the previous value.
func (t *TypedStore[T]) Swap(ctx context.Context, key string, v T, o WriteOptions) (T, bool, error) {
	var zero T
	sw, ok := t.innerFeatures.Swapper()
	if !ok {
		return zero, false, t.unsupported(OpSwap)
	}
	raw, err := t.codec.Encode(nil, v)
	if err != nil {
		return zero, false, t.encodeErr(OpSwap, err)
	}
	prev, found, err := sw.Swap(ctx, key, raw, o)
	if err != nil || !found {
		return zero, false, err
	}
	decoded, err := t.codec.Decode(prev)
	if err != nil {
		return zero, false, t.decodeErr(OpSwap, err)
	}
	return decoded, true, nil
}

// GetMany reads several keys and decodes each.
//
// A value that fails to decode fails that key alone: one unreadable entry does
// not discard the rest of the batch.
func (t *TypedStore[T]) GetMany(ctx context.Context, keys []string) ([]TypedResult[T], error) {
	br, ok := t.innerFeatures.BatchReader()
	if !ok {
		return nil, t.unsupported(OpGetMany)
	}
	raw, err := br.GetMany(ctx, keys, make([]GetResult, 0, len(keys)))
	if err != nil {
		return nil, err
	}

	out := make([]TypedResult[T], len(raw))
	for i, r := range raw {
		out[i] = TypedResult[T]{Key: r.Key, Found: r.Found, Err: r.Err}
		if r.Err != nil || !r.Found {
			continue
		}
		v, derr := t.codec.Decode(r.Value)
		if derr != nil {
			out[i].Found = false
			out[i].Err = t.decodeErr(OpGetMany, derr)
			continue
		}
		out[i].Value = v
	}
	return out, nil
}

// SetMany stores several values.
func (t *TypedStore[T]) SetMany(ctx context.Context, items map[string]T) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	encoded := make([]SetItem, 0, len(items))
	for k, v := range items {
		raw, err := t.codec.Encode(nil, v)
		if err != nil {
			return t.encodeErr(OpSetMany, err)
		}
		encoded = append(encoded, SetItem{Key: k, Value: raw})
	}
	return bw.SetMany(ctx, encoded)
}

// DeleteMany removes several keys.
func (t *TypedStore[T]) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpDeleteMany)
	}
	return bw.DeleteMany(ctx, keys)
}

// Scan yields decoded entries matching o.
//
// Values are decoded rather than passed through: a typed store never hands back
// raw bytes, because a caller who asked for values of type T and received bytes
// would have to guess whether they were encoded.
func (t *TypedStore[T]) Scan(ctx context.Context, o ScanOptions) PairVisitor[TypedEntry[T], error] {
	sc, ok := t.innerFeatures.Scanner()
	if !ok {
		err := t.unsupported(OpScan)
		return func(yield func(TypedEntry[T], error) bool) { yield(TypedEntry[T]{}, err) }
	}

	return func(yield func(TypedEntry[T], error) bool) {

		advance, finish := sequtil.Pull2(sc.Scan(ctx, o))
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			if err != nil {
				yield(TypedEntry[T]{}, err)
				return
			}
			out := TypedEntry[T]{Key: entry.Key, Version: entry.Version, ExpiresAt: entry.ExpiresAt}
			if o.Values {
				v, derr := t.codec.Decode(entry.Value)
				if derr != nil {
					if !yield(TypedEntry[T]{Key: entry.Key}, t.decodeErr(OpScan, derr)) {
						return
					}
					continue
				}
				out.Value = v
			}
			if !yield(out, nil) {
				return
			}

		}
		finish(

		// Keys yields the keys matching o.
		)

	}
}

func (t *TypedStore[T]) Keys(ctx context.Context, o ScanOptions) PairVisitor[string, error] {
	sc, ok := t.innerFeatures.Scanner()
	if !ok {
		return KeyScanError(t.unsupported(OpScan))
	}
	return sc.Keys(ctx, o)
}

// Len returns the number of entries.
func (t *TypedStore[T]) Len(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	return sz.Len(ctx)
}

// Clear removes everything in this store's scope.
func (t *TypedStore[T]) Clear(ctx context.Context) error {
	c, ok := t.innerFeatures.Clearer()
	if !ok {
		return t.unsupported(OpClear)
	}
	return c.Clear(ctx)
}

// Ping reports whether the backend responds.
func (t *TypedStore[T]) Ping(ctx context.Context) error {
	p, ok := t.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

func (t *TypedStore[T]) unsupported(op Operation) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}

func (t *TypedStore[T]) encodeErr(op Operation, err error) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindInvalid,
		Retry: RetryNever, Err: err,
	}
}

// decodeErr classifies a decode failure as corrupt data.
//
// From the caller's side that is what it is: the bytes in the store are not
// something this codec can read, whether because they were damaged, written by
// an older version, or written by something else.
func (t *TypedStore[T]) decodeErr(op Operation, err error) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindCorrupt,
		Retry: RetryNever, Err: err,
	}
}
