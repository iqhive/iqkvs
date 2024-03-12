package iqkvs

import (
	"context"
	"io"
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
//
// Declaring it is a promise about Decode as well as about Encode: every input
// is accepted and returned unchanged. A codec that leaves bytes alone and
// refuses some of them, a UTF-8 or schema check that transforms nothing, meets
// the words "does not change the bytes" and does not meet this. It matters
// because a typed store over an identity codec may hand a caller the stored
// bytes without calling Decode at all, which [TypedStore.View] does, so such a
// codec's check would be made on some paths and skipped on others. A codec that
// validates is a transforming codec that happens to transform nothing, and
// saying Identity is false of it costs it the capabilities a transformation
// invalidates and nothing else.
type IdentityCodec interface {
	// Identity reports that this codec passes bytes through unchanged and
	// accepts every input on the way back.
	Identity() bool
}

// TypedStore is a store of Go values rather than bytes.
//
// It forwards only the capabilities whose meaning survives the codec. With a
// transforming codec that means counters, value comparison, borrowed reads and
// images are gone, because the backend can no longer interpret what it holds;
// with an identity codec nothing is lost. The descriptor says which, so a caller
// need not work it out from the codec they passed.
//
// Its methods are the portable ones with the value type generalised, so a
// TypedStore of []byte is an ordinary [Store] that satisfies every optional
// interface its descriptor advertises, and [FeaturesOf] and
// [CheckDescriptorConsistency] apply to it as to any other store. It was not
// always so. The descriptor was forwarded from the store beneath while the
// methods had other shapes or were missing, so a typed store of bytes over a
// store with every capability advertised fourteen it had no method for, and
// the test toolkit hid that by rebuilding the descriptor a second time.
type TypedStore[T any] struct {
	inner Store
	codec Codec[T]
	desc  Descriptor

	// features is what callers see; innerFeatures is what the methods forward
	// through, as in every wrapper.
	features      FeatureSet
	innerFeatures FeatureSet
	identity      bool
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

	// Every capability a method set can imply is decided here, one at a time,
	// and each has a method below. Those whose meaning survives any codec are
	// forwarded whatever the codec: time to live, existence, batches and
	// atomic batches, conditional writes, versions, swap, scan, watch, sizes,
	// clear, flush, transactions, and prefix deletion and counting. Keys,
	// versions and expiries are untouched by encoding, and every value those
	// operations carry is encoded or decoded on its own, so nothing about them
	// depends on the backend understanding what it holds. Swap, scan and watch
	// values are decoded before a caller sees them, never passed through raw.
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
	// What the methods forward through, less what the codec invalidates. The
	// four identity-only methods refuse because their interfaces are gone from
	// this set, removed by the same drop set that removes their capabilities
	// from the descriptor, so the refusal and the descriptor cannot disagree.
	t.innerFeatures = FeaturesOf(store).Without(rebuild.Drop)
	// Only a typed store of bytes has the portable shapes, so only it has a
	// feature set to offer. The assertion is made once, here, because T fixes
	// the answer for the life of the store.
	if s, ok := any(t).(Store); ok {
		t.features = FeatureSetOf(s).Without(^t.desc.Capabilities).Within(t.innerFeatures, 0)
	}
	return t
}

// Descriptor describes the typed store.
func (t *TypedStore[T]) Descriptor() Descriptor { return t.desc }

// Features returns the optional interfaces this store offers.
//
// For a store of []byte they are its own methods, less what the descriptor
// does not advertise and less any whose counterpart the store beneath lacks,
// so that the feature set, the descriptor and the methods agree. They are
// built from this store rather than the one it wraps, because an interface
// taken from the inner store would hand a caller a path around the codec.
//
// For any other T the set is empty, because [FeaturesOf] takes a [Store] and a
// typed store of anything but bytes is not one. Some of its methods do satisfy
// byte-shaped interfaces whatever T is, Increment and the prefix operations
// among them, and a caller who reaches them by type assertion gets what they
// ask for; what they cannot get is a set built from the store underneath, which
// would hand a caller who asked for values a Scanner of encoded bytes, the one
// thing a typed contract promises never to do. A caller of a typed store reads
// the descriptor and calls the methods.
func (t *TypedStore[T]) Features() FeatureSet { return t.features }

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
	raw, err := t.encode(v)
	if err != nil {
		return t.encodeErr(OpSet, err)
	}
	return t.inner.Set(ctx, key, raw)
}

// Delete removes key.
func (t *TypedStore[T]) Delete(ctx context.Context, key string) error {
	return t.inner.Delete(ctx, key)
}

// Close closes the store underneath, if it owns anything.
func (t *TypedStore[T]) Close() error { return Close(t.inner) }

// SetTTL stores v under key with an expiry.
//
// This and the four methods after it are the time-to-live capability, which
// survives any codec because an expiry belongs to the key and not to the bytes
// it holds.
func (t *TypedStore[T]) SetTTL(ctx context.Context, key string, v T, ttl time.Duration) error {
	w, ok := t.innerFeatures.TTLWriter()
	if !ok {
		return t.unsupported(OpSet)
	}
	raw, err := t.encode(v)
	if err != nil {
		return t.encodeErr(OpSet, err)
	}
	return w.SetTTL(ctx, key, raw, ttl)
}

// Touch sets a new expiry on an existing key, without decoding anything.
func (t *TypedStore[T]) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := t.innerFeatures.Toucher()
	if !ok {
		return false, t.unsupported(OpTouch)
	}
	return x.Touch(ctx, key, ttl)
}

// Persist removes the expiry from key, without decoding anything.
func (t *TypedStore[T]) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := t.innerFeatures.Persister()
	if !ok {
		return false, t.unsupported(OpPersist)
	}
	return p.Persist(ctx, key)
}

// GetAndTouch returns the value stored under key and sets a new expiry on it.
func (t *TypedStore[T]) GetAndTouch(ctx context.Context, key string, ttl time.Duration) (T, bool, error) {
	var zero T
	g, ok := t.innerFeatures.GetToucher()
	if !ok {
		return zero, false, t.unsupported(OpGetAndTouch)
	}
	raw, found, err := g.GetAndTouch(ctx, key, ttl)
	if err != nil || !found {
		return zero, false, err
	}
	v, err := t.codec.Decode(raw)
	if err != nil {
		// The expiry has already been extended, which is the write half of this
		// call, so the same rule as Swap applies: the key is there and the
		// failure is about reading its value.
		return zero, true, t.appliedButUndecodable(OpGetAndTouch, err)
	}
	return v, true, nil
}

// Expiration reports when key expires, without decoding anything.
func (t *TypedStore[T]) Expiration(ctx context.Context, key string) (ExpirationInfo, error) {
	e, ok := t.innerFeatures.ExpirationReader()
	if !ok {
		return ExpirationInfo{}, t.unsupported(OpExpiration)
	}
	return e.Expiration(ctx, key)
}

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
	raw, err := t.encode(v)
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
	raw, err := t.encode(v)
	if err != nil {
		return false, t.encodeErr(OpReplace, err)
	}
	return c.Replace(ctx, key, raw, o)
}

// GetVersioned returns the value with its version.
//
// The result has the shape of [VersionedReader]'s, so that a typed store of
// bytes is a versioned reader like any other store with versions, and the
// compare-and-swap it advertises can be driven by the version it hands out.
func (t *TypedStore[T]) GetVersioned(ctx context.Context, key string) (TypedVersionedValue[T], bool, error) {
	r, ok := t.innerFeatures.VersionedReader()
	if !ok {
		return TypedVersionedValue[T]{}, false, t.unsupported(OpGet)
	}
	vv, found, err := r.GetVersioned(ctx, key)
	if err != nil || !found {
		return TypedVersionedValue[T]{}, false, err
	}
	v, err := t.codec.Decode(vv.Value)
	if err != nil {
		return TypedVersionedValue[T]{}, false, t.decodeErr(OpGet, err)
	}
	return TypedVersionedValue[T]{Value: v, Version: vv.Version, ExpiresAt: vv.ExpiresAt}, true, nil
}

// Revision returns the current revision of key, without decoding anything.
func (t *TypedStore[T]) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := t.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, t.unsupported(OpGet)
	}
	return n.Revision(ctx, key)
}

// CompareAndSwap replaces the value if the version matches.
//
// Version-based comparison survives encoding, because a version identifies a
// state of the key rather than the bytes it holds. Value-based comparison does
// not, and [TypedStore.CompareAndSwapValue] is offered only over an identity
// codec.
func (t *TypedStore[T]) CompareAndSwap(ctx context.Context, key string, expected Version, v T, o WriteOptions) (bool, Version, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, Version{}, t.unsupported(OpCompareAndSwap)
	}
	raw, err := t.encode(v)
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

// CompareAndSwapValue replaces the value under key if the current value equals
// old.
//
// It refuses unless the codec is the identity. The backend compares the bytes
// it holds, and two encodings of one value need not be identical while one
// encoding of two values might be, so over a transforming codec the comparison
// would answer a question nobody asked.
func (t *TypedStore[T]) CompareAndSwapValue(ctx context.Context, key string, old, replacement T, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, t.unsupported(OpCompareAndSwap)
	}
	rawOld, err := t.encode(old)
	if err != nil {
		return false, t.encodeErr(OpCompareAndSwap, err)
	}
	rawNew, err := t.encode(replacement)
	if err != nil {
		return false, t.encodeErr(OpCompareAndSwap, err)
	}
	return c.CompareAndSwapValue(ctx, key, rawOld, rawNew, o)
}

// Increment adds delta to the integer under key and returns the result.
//
// It refuses unless the codec is the identity, because the backend increments
// the bytes it holds, and an increment of an encoded value is not an increment
// of the value. Over an identity codec such as codec.String the stored bytes
// are the counter's own decimal text, and the increment means what it says.
func (t *TypedStore[T]) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := t.innerFeatures.Counter()
	if !ok {
		return 0, t.unsupported(OpIncrement)
	}
	return c.Increment(ctx, key, delta, ttl)
}

// Swap stores v and returns the previous value, decoded.
func (t *TypedStore[T]) Swap(ctx context.Context, key string, v T, o WriteOptions) (T, bool, error) {
	var zero T
	sw, ok := t.innerFeatures.Swapper()
	if !ok {
		return zero, false, t.unsupported(OpSwap)
	}
	raw, err := t.encode(v)
	if err != nil {
		return zero, false, t.encodeErr(OpSwap, err)
	}
	prev, found, err := sw.Swap(ctx, key, raw, o)
	if err != nil || !found {
		return zero, false, err
	}
	decoded, err := t.codec.Decode(prev)
	if err != nil {
		// The write has already been applied, so the failure is about reading
		// what was there before and not about storing what the caller asked to
		// store. Reporting it as an ordinary decode failure denied both facts:
		// found said there had been no previous value, and an error whose
		// Ambiguous is false tells a caller the write did not happen, which is
		// how a caller swapping over values their codec cannot read, the case
		// an envelope codec exists for, would retry a write that had taken
		// effect. The previous value cannot be handed back, because it is not
		// a T, so what is left is to say plainly that it was replaced.
		return zero, true, t.appliedButUndecodable(OpSwap, err)
	}
	return decoded, true, nil
}

// GetMany reads several keys, decodes each, and appends one result per key to
// dst, in the order the keys were given.
//
// A value that fails to decode fails that key alone: one unreadable entry does
// not discard the rest of the batch. The dst parameter is the portable one, so
// that a caller with a reusable buffer of results reuses it here too.
func (t *TypedStore[T]) GetMany(ctx context.Context, keys []string, dst []TypedResult[T]) ([]TypedResult[T], error) {
	br, ok := t.innerFeatures.BatchReader()
	if !ok {
		return dst, t.unsupported(OpGetMany)
	}

	// Over bytes with an identity codec the caller's own slice is the right
	// shape for the store underneath, because GetResult is TypedResult of
	// bytes, and the values need no decoding. So it is passed straight
	// through, and a caller reusing a buffer allocates nothing per batch, which
	// is what [BatchReader]'s destination exists for and what this used to
	// promise while allocating a second slice on every call.
	if through, same := any(dst).([]GetResult); same && t.identity {
		out, err := br.GetMany(ctx, keys, through)
		results, _ := any(out).([]TypedResult[T])
		return results, err
	}

	raw, err := br.GetMany(ctx, keys, make([]GetResult, 0, len(keys)))
	if err != nil {
		return dst, err
	}

	for _, r := range raw {
		out := TypedResult[T]{Key: r.Key, Found: r.Found, Err: r.Err}
		if r.Err == nil && r.Found {
			v, derr := t.codec.Decode(r.Value)
			switch {
			case derr != nil:
				out.Found = false
				out.Err = t.decodeErr(OpGetMany, derr)
			default:
				out.Value = v
			}
		}
		dst = append(dst, out)
	}
	return dst, nil
}

// SetMany stores each item.
//
// Every value is encoded before anything is written, so a value that cannot be
// encoded fails the whole batch with nothing applied, rather than leaving the
// caller to work out which items reached the store.
func (t *TypedStore[T]) SetMany(ctx context.Context, items []TypedItem[T]) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	encoded, err := t.encodeItems(OpSetMany, items)
	if err != nil {
		return err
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

// AtomicSetMany stores every item or none.
//
// Atomicity is the backend's and survives encoding, since which items are
// applied together has nothing to do with how their values are written.
func (t *TypedStore[T]) AtomicSetMany(ctx context.Context, items []TypedItem[T]) error {
	ab, ok := t.innerFeatures.AtomicBatcher()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	encoded, err := t.encodeItems(OpSetMany, items)
	if err != nil {
		return err
	}
	return ab.AtomicSetMany(ctx, encoded)
}

// AtomicDeleteMany removes every key or none.
func (t *TypedStore[T]) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := t.innerFeatures.AtomicBatcher()
	if !ok {
		return t.unsupported(OpDeleteMany)
	}
	return ab.AtomicDeleteMany(ctx, keys)
}

// Scan yields decoded entries matching o.
//
// Values are decoded rather than passed through: a typed store never hands back
// raw bytes, because a caller who asked for values of type T and received bytes
// would have to guess whether they were encoded. A value that fails to decode
// is yielded as an error for that entry alone, and the enumeration carries on.
func (t *TypedStore[T]) Scan(ctx context.Context, o ScanOptions) PairVisitor[TypedEntry[T], error] {
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		err := t.unsupported(OpScan)
		return func(yield func(TypedEntry[T], error) bool) { yield(TypedEntry[T]{}, err) }
	}

	// Asked for now rather than when the caller starts to iterate, so that
	// whatever the store fixes at the call, a snapshot or a validation, is
	// fixed at the same moment as it would be without the typing.
	entries := sc.Scan(ctx, o)
	return func(yield func(TypedEntry[T], error) bool) {

		advance, finish := sequtil.Pull2(entries)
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
					// The key, its version and its expiry are this store's to
					// report whatever the value turned out to be, and a caller
					// who means to replace or remove the entry it could not
					// read needs the version to do it safely. The watch keeps
					// them for the same reason; the scan used to drop them.
					if !yield(TypedEntry[T]{
						Key: entry.Key, Version: entry.Version, ExpiresAt: entry.ExpiresAt,
					}, t.decodeErr(OpScan, derr)) {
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
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return KeyScanError(t.unsupported(OpScan))
	}
	return sc.Keys(ctx, o)
}

// Watch yields changes matching o, with their values decoded.
//
// the design settles this rather than leaving it open: under a
// typed contract watch values are decoded explicitly and never exposed raw. So
// Value and Prev are each decoded when the event carries one, and only then,
// since a removal, a lagged notice or a reset carries none and decoding an
// absent value would report corruption that is not there. A value that fails
// to decode fails that event alone, which arrives with its type, key, version
// and time, no values, and a corrupt error, and the subscription carries on as
// Scan does: one unreadable value does not end a caller's view of every change
// after it.
func (t *TypedStore[T]) Watch(ctx context.Context, o WatchOptions) PairVisitor[TypedEvent[T], error] {
	w, ok := t.innerFeatures.Watcher()
	if !ok {
		err := t.unsupported(OpWatch)
		return func(yield func(TypedEvent[T], error) bool) { yield(TypedEvent[T]{}, err) }
	}

	// Subscribed now rather than when the caller starts to iterate, for the
	// reason Scan asks early: a store that begins watching at the call would
	// otherwise miss, under the typing, a change it reports without it.
	events := w.Watch(ctx, o)
	return func(yield func(TypedEvent[T], error) bool) {

		advance2, finish2 := sequtil.Pull2(events)
		defer finish2()
		for {
			event, err, available2 := advance2()
			if !available2 {
				break
			}

			if err != nil {
				yield(TypedEvent[T]{}, err)
				return
			}
			out, derr := t.decodeEvent(event)
			if derr != nil {
				if !yield(out, t.decodeErr(OpWatch, derr)) {
					return
				}
				continue
			}
			if !yield(out, nil) {
				return
			}

		}
		finish2(

		// decodeEvent decodes the values an event carries. On failure the event keeps
		// everything but its values, so a caller tracking state still learns which key
		// changed and at which version.
		)

	}
}

func (t *TypedStore[T]) decodeEvent(e Event) (TypedEvent[T], error) {
	out := TypedEvent[T]{
		Type: e.Type, Key: e.Key, Version: e.Version, Time: e.Time,
		Dropped: e.Dropped, Compacted: e.Compacted,
	}
	var value, prev T
	var err error
	if e.Value != nil {
		if value, err = t.codec.Decode(e.Value); err != nil {
			return out, err
		}
	}
	if e.Prev != nil {
		if prev, err = t.codec.Decode(e.Prev); err != nil {
			return out, err
		}
	}
	out.Value, out.Prev = value, prev
	return out, nil
}

// Len returns the number of entries.
//
// This and Bytes are one interface, [Sizer], and so one capability decision:
// both survive any codec. Bytes reports what the store beneath holds, which
// under a transforming codec is the size of the encoded values, because the
// size in bytes of a Go value is not a quantity this store could report.
func (t *TypedStore[T]) Len(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	return sz.Len(ctx)
}

// Bytes returns the size of what the store beneath holds, or -1 if unknown.
func (t *TypedStore[T]) Bytes(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpBytes)
	}
	return sz.Bytes(ctx)
}

// Clear removes everything in this store's scope.
func (t *TypedStore[T]) Clear(ctx context.Context) error {
	c, ok := t.innerFeatures.Clearer()
	if !ok {
		return t.unsupported(OpClear)
	}
	return c.Clear(ctx)
}

// Flush blocks until earlier writes have reached the declared durability,
// which encoding does not change.
func (t *TypedStore[T]) Flush(ctx context.Context) error {
	f, ok := t.innerFeatures.Flusher()
	if !ok {
		return t.unsupported(OpFlush)
	}
	return f.Flush(ctx)
}

// DeletePrefix removes every key beginning with prefix.
//
// It and LenPrefix survive any codec because they are about keys, which a
// typed store stores unchanged.
func (t *TypedStore[T]) DeletePrefix(ctx context.Context, prefix string) error {
	p, ok := t.innerFeatures.PrefixDeleter()
	if !ok {
		return t.unsupported(OpDelete)
	}
	return p.DeletePrefix(ctx, prefix)
}

// LenPrefix counts the keys beginning with prefix.
func (t *TypedStore[T]) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	p, ok := t.innerFeatures.PrefixCounter()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	return p.LenPrefix(ctx, prefix)
}

// View calls fn with the value stored under key, if present.
//
// It refuses unless the codec is the identity. A borrowed read exists to avoid
// a copy, and over a transforming codec there is nothing stored to borrow, only
// bytes that must be decoded into something new, which [TypedStore.Get]
// already does. Over an identity codec of bytes the borrowed slice is passed to
// fn as it is, with the borrowing rules of [Viewer.View]: decoding it would
// copy exactly what the borrow is for not copying.
func (t *TypedStore[T]) View(ctx context.Context, key string, fn func(value T) error) (bool, error) {
	v, ok := t.innerFeatures.Viewer()
	if !ok {
		return false, t.unsupported(OpGet)
	}
	if borrow, same := any(fn).(func([]byte) error); same && t.identity {
		// The borrowed bytes are handed over without decoding, which is what a
		// borrow is for and which rests on [IdentityCodec]'s promise that such
		// a codec accepts every input and returns it unchanged. A codec that
		// validates must not declare identity, for exactly this reason.
		return v.View(ctx, key, borrow)
	}
	return v.View(ctx, key, func(raw []byte) error {
		decoded, err := t.codec.Decode(raw)
		if err != nil {
			return t.decodeErr(OpGet, err)
		}
		return fn(decoded)
	})
}

// Txn runs fn within a transaction, over values of type T.
//
// The handle fn receives decodes on Get and encodes on Set, so a transaction
// over a typed store never sees the bytes beneath it. Everything else is the
// store's own and survives encoding, [Transactor.Txn]'s rules among them: fn
// may run more than once, and must have no effect outside the handle.
func (t *TypedStore[T]) Txn(ctx context.Context, fn func(TypedTx[T]) error) error {
	tr, ok := t.innerFeatures.Transactor()
	if !ok {
		return t.unsupported(OpTxn)
	}
	return tr.Txn(ctx, func(tx Tx) error { return fn(typedTx[T]{tx: tx, store: t}) })
}

// typedTx is the handle a typed transaction gives its function.
type typedTx[T any] struct {
	tx    Tx
	store *TypedStore[T]
}

// Get returns the decoded value under key, as the transaction sees it.
func (x typedTx[T]) Get(key string) (T, bool, error) {
	var zero T
	raw, found, err := x.tx.Get(key)
	if err != nil || !found {
		return zero, false, err
	}
	v, err := x.store.codec.Decode(raw)
	if err != nil {
		return zero, false, x.store.decodeErr(OpTxn, err)
	}
	return v, true, nil
}

// Set encodes v and stores it under key within the transaction.
func (x typedTx[T]) Set(key string, v T, o WriteOptions) error {
	raw, err := x.store.encode(v)
	if err != nil {
		return x.store.encodeErr(OpTxn, err)
	}
	return x.tx.Set(key, raw, o)
}

// Delete removes key within the transaction.
func (x typedTx[T]) Delete(key string) error { return x.tx.Delete(key) }

// SaveImage writes an image of the store beneath.
//
// It refuses unless the codec is the identity. An image records the bytes the
// backend holds, and an image of encoded bytes restored into a store read with
// another codec, or none, decodes into nonsense.
func (t *TypedStore[T]) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := t.innerFeatures.Imager()
	if !ok {
		return t.unsupported(OpSaveImage)
	}
	return im.SaveImage(ctx, w)
}

// LoadImage replaces the contents of the store beneath with an image. It
// refuses unless the codec is the identity, for the reason SaveImage does.
func (t *TypedStore[T]) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := t.innerFeatures.Imager()
	if !ok {
		return t.unsupported(OpLoadImage)
	}
	return im.LoadImage(ctx, r)
}

// Ping reports whether the backend responds.
func (t *TypedStore[T]) Ping(ctx context.Context) error {
	p, ok := t.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// encode returns the encoding of v, which is never nil.
//
// An append-style codec encoding an empty value into a nil buffer returns nil,
// and nil is not always read as empty: driver/file's value comparison reads a
// nil old value as "only if absent". Encoding into an empty buffer that is not
// nil keeps an empty value empty on its way to the store, so the typing never
// changes what a request asks for. The empty literal does not allocate.
func (t *TypedStore[T]) encode(v T) ([]byte, error) { return t.codec.Encode([]byte{}, v) }

// encodeItems encodes a batch before any of it is written.
func (t *TypedStore[T]) encodeItems(op Operation, items []TypedItem[T]) ([]SetItem, error) {
	out := make([]SetItem, len(items))
	for i, it := range items {
		raw, err := t.encode(it.Value)
		if err != nil {
			return nil, t.encodeErr(op, err)
		}
		out[i] = SetItem{Key: it.Key, Value: raw, TTL: it.TTL}
	}
	return out, nil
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

// appliedButUndecodable is a decode failure on a call whose write has already
// happened.
//
// It is corrupt data, as any decode failure is, and it is marked ambiguous
// because the alternative is worse than imprecise: Ambiguous false is the
// statement that the write did not take effect, and here it did. A caller who
// reads the flag and retries repeats a write that was already applied, and a
// caller who reads it and gives up believes the store still holds what it held
// before. Ambiguous overstates only the uncertainty, which is the direction the
// error model is built to fail in.
func (t *TypedStore[T]) appliedButUndecodable(op Operation, err error) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindCorrupt,
		Retry: RetryNever, Ambiguous: true, Err: err,
	}
}
