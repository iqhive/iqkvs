package iqkvs

import (
	"context"
	"iter"
	"slices"
	"sync/atomic"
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

	// closed is set by Close and read only where NewIterator, over a store
	// with only a sequence, refuses a walk itself; see [refusedScan]. Nothing
	// else reads it. A call passed to the store underneath learns from that
	// store whether it is closed, and a call answered here answers the same
	// whether or not this store is closed. Among those are a refusal as
	// unsupported where the store underneath lacks what the call asks for,
	// and Ping over a store with no Ping.
	closed atomic.Bool
}

// DefaultTTL returns a store whose ordinary writes carry an expiry.
//
// It is for caches whose entries should never be permanent, where forgetting an
// expiry on one code path is how a cache becomes a leak. Writes that specify an
// expiry keep theirs, and so do writes that ask to preserve the expiry already
// there, because both are decisions the caller made rather than ones they
// forgot.
//
// A preserving write to a key that is not there keeps nothing, so it receives
// the default like any other write that named no expiry. Create and a
// compare-and-swap expecting the key to be absent know that in advance; a swap
// finds out by reading the key and writing against the version it read, which
// needs versions and is refused on a store without them; a write inside a
// transaction reads the key in the same transaction.
//
// Every capability the store underneath has is kept, with the default applied
// on each path that writes and every read and removal forwarded, except images,
// for the reason given where the descriptor is built.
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
	// The descriptor is asked as well as the method set, because a store may
	// carry a SetTTL that its configuration has turned into an ordinary write:
	// the in-memory store with expiry disabled is one. Wrapping such a store
	// passed this check, dropped CapTTL from the wrapper's own descriptor and
	// left every write permanent, which is the outcome this refusal exists to
	// prevent and the hardest one to notice, because the wrapper's descriptor
	// and feature set then agree with each other and every check in this
	// repository passes.
	if !ok || !Inspect(inner).Capabilities.Has(CapTTL) {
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
		// Images are dropped rather than forwarded. LoadImage restores every
		// entry with the expiry the image recorded, so an image holding
		// permanent entries, saved from a store nobody wrapped or before this
		// one was, puts them back through a path the default never sees, which
		// is the leak this wrapper exists to prevent. The default cannot be
		// applied inside the load, because the image's format belongs to the
		// store underneath and differs between stores, and applying it after
		// the load would leave the entries permanent until it ran and permanent
		// for good if it failed part way. Saving an image is harmless on its
		// own, but Imager is one interface and one capability, so the two go
		// together. A caller who means to restore permanent entries can load
		// through Unwrap, which says so where it is done.
		Drop: CapImage,
		Mutate: func(d *Descriptor) {
			d.Notes = append(d.Notes, "writes without an explicit expiry receive a default of "+ttl.String())
		},
	})
	t.innerFeatures = features
	// Within, because one capability covers several interfaces and this
	// wrapper forwards each of them one to one: over a store with SetTTL and
	// no Touch, or a batch read and no batch write, the set would otherwise
	// offer a method whose every call refuses. Nothing here is composed rather
	// than forwarded, so the second argument is zero; the enumeration, which
	// this store builds out of whichever shape it finds, Within keeps of its
	// own accord.
	t.features = FeatureSetOf(t).Without(^t.desc.Capabilities).Within(features, 0)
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
func (t *TTLStore) Close() error {
	t.closed.Store(true)
	return Close(t.inner)
}

// Create stores value only if the key does not exist, with the default expiry
// when none is given.
func (t *TTLStore) Create(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpCreate)
	}
	// A Create that succeeds wrote a key that was not there, so it creates.
	return c.Create(ctx, key, value, t.creating(o))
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
// A caller who asked to preserve the expiry already there meant that, so the
// default is not imposed on them. This is the form for a write that may find
// the key present, where preserving is a decision the store can carry out.
func (t *TTLStore) withDefault(o WriteOptions) WriteOptions {
	if o.TTL == 0 && !o.PreserveTTL {
		o.TTL = t.ttl
	}
	return o
}

// creating is withDefault for a write that can only succeed on a key that is
// not there.
//
// Preserving an expiry on such a key keeps nothing, and the portable contract
// says the value is then stored with no expiry at all, so a caller who asked
// for the expiry to be kept was given a permanent entry: the leak this wrapper
// exists to prevent, arriving through the option that reads as the careful one.
// A key that is absent has no expiry to keep, so there is nothing to weigh
// against the default, and the default is what it gets.
func (t *TTLStore) creating(o WriteOptions) WriteOptions {
	if o.TTL == 0 {
		o.TTL = t.ttl
		o.PreserveTTL = false
	}
	return o
}

// itemsWithDefault is withDefault for a batch, whose items carry an expiry
// each and have no way to ask for the existing one to be kept, so an item
// with no expiry is exactly an item whose expiry was not given.
//
// The caller's slice is copied rather than filled in, because a batch is often
// built once and written to several stores, and one of them quietly rewriting
// it would give every later store this wrapper's default. A batch in which
// every item already has an expiry is passed through without the copy.
func (t *TTLStore) itemsWithDefault(items []SetItem) []SetItem {
	first := slices.IndexFunc(items, func(it SetItem) bool { return it.TTL == 0 })
	if first < 0 {
		return items
	}
	out := slices.Clone(items)
	for i := first; i < len(out); i++ {
		if out[i].TTL == 0 {
			out[i].TTL = t.ttl
		}
	}
	return out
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

// The rest of this file is every other capability the descriptor keeps from
// the store underneath, decided one capability at a time. The descriptor
// forwards them because a default expiry takes none of them away, and a
// capability advertised with no method behind it is a promise the caller finds
// broken at the call. Each write below applies the default where the caller
// gave no expiry, because a write path that skipped it would be the one path
// through which a cache becomes a leak; each read and removal is forwarded
// untouched, because none of them can create an entry. Every method refuses
// when the store underneath lacks the interface, and goes through the inner
// feature set rather than this store's own, which would call itself.
//
// SetString is left out on purpose. It writes with no expiry and has no way to
// be given one, so forwarding it would be a way round the default, and
// rewriting it as SetTTL would spend the conversion it exists to save; a
// caller who finds no StringWriter here converts and calls Set, which costs
// the same and gets the default.

// Expiry (CapTTL) was already kept through SetTTL; the rest of its group is
// forwarded, so that a caller can extend, remove and read an expiry through
// this store as through the one underneath, and can read back the default.

// Touch sets a new expiry on key.
//
// It is forwarded as it is, because it can only replace one expiry with
// another that the caller named, and it cannot be asked for no expiry at all.
func (t *TTLStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := t.innerFeatures.Toucher()
	if !ok {
		return false, t.unsupported(OpTouch)
	}
	return x.Touch(ctx, key, ttl)
}

// Persist removes the expiry of key.
//
// It is forwarded rather than refused, although it is the one call here whose
// whole purpose is a permanent entry. This wrapper exists to stop an expiry
// being forgotten, not to overrule one being removed: a caller who calls
// Persist asked for exactly that, which is the same standing as a caller who
// names an expiry of their own, and nobody reaches Persist by leaving
// something out.
func (t *TTLStore) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := t.innerFeatures.Persister()
	if !ok {
		return false, t.unsupported(OpPersist)
	}
	return p.Persist(ctx, key)
}

// GetAndTouch returns the value under key and sets a new expiry on it.
//
// It is forwarded as it is, for the reason Touch is.
func (t *TTLStore) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := t.innerFeatures.GetToucher()
	if !ok {
		return nil, false, t.unsupported(OpGetAndTouch)
	}
	return g.GetAndTouch(ctx, key, ttl)
}

// Expiration reports when key expires, which is how a caller confirms that a
// write through this store received the default.
func (t *TTLStore) Expiration(ctx context.Context, key string) (ExpirationInfo, error) {
	e, ok := t.innerFeatures.ExpirationReader()
	if !ok {
		return ExpirationInfo{}, t.unsupported(OpExpiration)
	}
	return e.Expiration(ctx, key)
}

// Batch (CapBatch) is implemented. GetMany and DeleteMany forward, because
// neither can create an entry; SetMany can, and gives each item that names no
// expiry the default.

// GetMany reads several keys.
func (t *TTLStore) GetMany(ctx context.Context, keys []string, dst []GetResult) ([]GetResult, error) {
	br, ok := t.innerFeatures.BatchReader()
	if !ok {
		return dst, t.unsupported(OpGetMany)
	}
	return br.GetMany(ctx, keys, dst)
}

// SetMany writes several keys, giving each item that has no expiry the
// default.
func (t *TTLStore) SetMany(ctx context.Context, items []SetItem) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	return bw.SetMany(ctx, t.itemsWithDefault(items))
}

// DeleteMany removes several keys.
func (t *TTLStore) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpDeleteMany)
	}
	return bw.DeleteMany(ctx, keys)
}

// Atomic batch (CapAtomicBatch) is implemented for the same reasons as batch.
// The default is filled in before the batch is handed on, so the batch is
// still one indivisible operation underneath.

// AtomicSetMany writes several keys as one indivisible operation, giving each
// item that has no expiry the default.
func (t *TTLStore) AtomicSetMany(ctx context.Context, items []SetItem) error {
	ab, ok := t.innerFeatures.AtomicBatcher()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	return ab.AtomicSetMany(ctx, t.itemsWithDefault(items))
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (t *TTLStore) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := t.innerFeatures.AtomicBatcher()
	if !ok {
		return t.unsupported(OpDeleteMany)
	}
	return ab.AtomicDeleteMany(ctx, keys)
}

// Version (CapVersion) is implemented. GetVersioned, Revision and
// CompareAndDelete forward, because none of them can create an entry, and a
// version from the store underneath is the version of this store's entry,
// since the wrapper changes no key and no value. CompareAndSwap writes, and
// gets the default.

// GetVersioned returns the value under key with its version.
func (t *TTLStore) GetVersioned(ctx context.Context, key string) (VersionedValue, bool, error) {
	v, ok := t.innerFeatures.VersionedReader()
	if !ok {
		return VersionedValue{}, false, t.unsupported(OpGet)
	}
	return v.GetVersioned(ctx, key)
}

// Revision returns the numeric revision of key.
func (t *TTLStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := t.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, t.unsupported(OpGet)
	}
	return n.Revision(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is unchanged,
// with the default expiry when none is given.
func (t *TTLStore) CompareAndSwap(ctx context.Context, key string, expected Version,
	replacement []byte, o WriteOptions,
) (bool, Version, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, Version{}, t.unsupported(OpCompareAndSwap)
	}
	// The zero version expects the key to be absent, so a swap that takes
	// effect creates it; any other version requires it to be there.
	if expected.IsZero() {
		return c.CompareAndSwap(ctx, key, expected, replacement, t.creating(o))
	}
	return c.CompareAndSwap(ctx, key, expected, replacement, t.withDefault(o))
}

// CompareAndDelete removes key if its version is unchanged.
func (t *TTLStore) CompareAndDelete(ctx context.Context, key string, expected Version) (bool, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, t.unsupported(OpCompareAndDelete)
	}
	return c.CompareAndDelete(ctx, key, expected)
}

// Value compare-and-swap (CapValueCAS) is implemented with the default,
// because it writes.

// CompareAndSwapValue replaces the value under key if it equals old, with the
// default expiry when none is given.
func (t *TTLStore) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o WriteOptions,
) (bool, error) {
	c, ok := t.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, t.unsupported(OpCompareAndSwap)
	}
	return c.CompareAndSwapValue(ctx, key, old, replacement, t.withDefault(o))
}

// Swap (CapSwap) is implemented with the default, because it writes.

// Swap stores value under key and returns the previous value, with the default
// expiry when none is given.
func (t *TTLStore) Swap(ctx context.Context, key string, value []byte, o WriteOptions) ([]byte, bool, error) {
	sw, ok := t.innerFeatures.Swapper()
	if !ok {
		return nil, false, t.unsupported(OpSwap)
	}
	if o.TTL == 0 && o.PreserveTTL {
		return t.swapPreserving(ctx, key, value, o)
	}
	return sw.Swap(ctx, key, value, t.withDefault(o))
}

// swapPreserving carries out a swap that asked to keep the expiry already
// there, on a key that may not be there at all.
//
// A swap replaces whatever it finds, so the wrapper cannot tell in advance
// whether it is about to create the key, and a preserving write to a key that
// is absent is stored with no expiry at all: the permanent entry this wrapper
// exists to prevent. Reading first and then swapping would answer about a
// moment that has passed by the time the write lands, so the write is made as a
// compare-and-swap against the version the read saw, which refuses rather than
// writes if anything changed in between, and the absent case becomes a create
// carrying the default.
//
// It needs versions. A store that has none cannot be asked to do this safely at
// all, so the combination is refused there rather than served with a permanent
// entry; a caller on such a store names an expiry instead.
func (t *TTLStore) swapPreserving(ctx context.Context, key string, value []byte, o WriteOptions) ([]byte, bool, error) {
	reader, canRead := t.innerFeatures.VersionedReader()
	cas, canSwap := t.innerFeatures.CompareAndSwapper()
	if !canRead || !canSwap {
		return nil, false, &OpError{
			Operation: OpSwap, Driver: t.desc.Driver, Kind: KindUnsupported, Retry: RetryNever,
			Err: wrapf(ErrUnsupported,
				"this store has no versions, so a swap cannot both keep an expiry that may not exist "+
					"and refuse to store the value for ever; give the write an expiry of its own"),
		}
	}

	// Bounded rather than indefinite: a key rewritten by others faster than
	// this loop can read and swap is a caller's contention problem, and
	// reporting it as a conflict is more use than a call that never returns.
	const attempts = 8
	for range attempts {
		cur, found, err := reader.GetVersioned(ctx, key)
		if err != nil {
			return nil, false, err
		}
		expected, write := cur.Version, o
		if !found {
			// The zero version expects the key to be absent, which is what the
			// read just saw, and a swap that takes effect creates it.
			expected, write = Version{}, t.creating(o)
		}
		swapped, _, err := cas.CompareAndSwap(ctx, key, expected, value, write)
		if err != nil {
			return nil, false, err
		}
		if swapped && !found {
			return nil, false, nil
		}
		if swapped {
			return cur.Value, true, nil
		}
	}
	return nil, false, &OpError{
		Operation: OpSwap, Driver: t.desc.Driver, Kind: KindConflict, Retry: RetryBackoff,
		Err: wrapf(ErrConflict,
			"the key changed under every attempt to swap it while keeping its expiry"),
	}
}

// Scan (CapScan) is implemented by forwarding, because an enumeration reads.

// Scan yields entries matching o.
func (t *TTLStore) Scan(ctx context.Context, o ScanOptions) iter.Seq2[ScanEntry, error] {
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return ScanError(t.unsupported(OpScan))
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys matching o.
func (t *TTLStore) Keys(ctx context.Context, o ScanOptions) iter.Seq2[string, error] {
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return KeyScanError(t.unsupported(OpScan))
	}
	return sc.Keys(ctx, o)
}

// NewIterator returns a pull-style enumeration.
//
// The store underneath's own iterator is used when it has one. When it has
// only a sequence, the sequence is adapted instead of the call being refused,
// because the scan capability this store advertises is met by either, and a
// caller who found an iterator in the feature set is owed one that works.
func (t *TTLStore) NewIterator(ctx context.Context, o ScanOptions) (Iterator, error) {
	if is, ok := t.innerFeatures.IteratorScanner(); ok {
		return is.NewIterator(ctx, o)
	}
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return nil, t.unsupported(OpScan)
	}
	// Checked here because a sequence can report a bad option only once it is
	// pulled, and an iterator is expected to refuse one when it is created.
	// A walk the descriptor does not offer is refused here for the same
	// reason: a store underneath that refuses it does so from its sequence,
	// which is too late for an iterator. The scan half of this store's
	// descriptor is the store underneath's, so over a store that refuses what
	// its descriptor withholds this refuses the walks that store would. A nil
	// or cancelled context, and a store closed through this one, are reported
	// ahead of the refusal; see [refusedScan]. A walk passed on is answered by
	// the store underneath, which says for itself whether it is closed.
	if err := o.Validate(); err != nil || !scanOffered(t.desc, o) {
		return nil, refusedScan(ctx, t.closed.Load(), t.desc.Driver, err)
	}
	return IterSeq(sc.Scan(ctx, o)), nil
}

// Watch (CapWatch) is implemented by forwarding, because a subscription
// reads, and the wrapper changes no key and no value, so an event from the
// store underneath needs no translation.

// Watch yields events matching o.
func (t *TTLStore) Watch(ctx context.Context, o WatchOptions) iter.Seq2[Event, error] {
	w, ok := t.innerFeatures.Watcher()
	if !ok {
		err := t.unsupported(OpWatch)
		return func(yield func(Event, error) bool) { yield(Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// Len and Bytes (CapLen, CapBytes) are implemented by forwarding. They are
// one interface, Sizer, so they are decided together, and the counts are the
// store underneath's own because the wrapper adds and hides no entries.

// Len returns the number of entries.
func (t *TTLStore) Len(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	return sz.Len(ctx)
}

// Bytes returns the size of the stored data.
func (t *TTLStore) Bytes(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpBytes)
	}
	return sz.Bytes(ctx)
}

// Clear and Flush (CapClear, CapFlush) are implemented by forwarding: one
// removes entries and the other moves them to durability, and neither can
// make one permanent.

// Clear removes everything in the store's scope.
func (t *TTLStore) Clear(ctx context.Context) error {
	c, ok := t.innerFeatures.Clearer()
	if !ok {
		return t.unsupported(OpClear)
	}
	return c.Clear(ctx)
}

// Flush forces buffered writes to the declared durability.
func (t *TTLStore) Flush(ctx context.Context) error {
	f, ok := t.innerFeatures.Flusher()
	if !ok {
		return t.unsupported(OpFlush)
	}
	return f.Flush(ctx)
}

// View (CapView) is implemented by forwarding, because it reads, and the
// borrowed value is the stored one since the wrapper does not transform it.

// View calls fn with the value under key.
func (t *TTLStore) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := t.innerFeatures.Viewer()
	if !ok {
		return false, t.unsupported(OpGet)
	}
	return v.View(ctx, key, fn)
}

// Prefix delete and prefix len (CapPrefixDelete, CapPrefixLen) are
// implemented by forwarding, because the wrapper does not change keys, so a
// prefix here is the same prefix underneath.

// DeletePrefix removes every key beginning with prefix.
func (t *TTLStore) DeletePrefix(ctx context.Context, prefix string) error {
	p, ok := t.innerFeatures.PrefixDeleter()
	if !ok {
		return t.unsupported(OpDelete)
	}
	return p.DeletePrefix(ctx, prefix)
}

// LenPrefix counts the keys beginning with prefix.
func (t *TTLStore) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	p, ok := t.innerFeatures.PrefixCounter()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	return p.LenPrefix(ctx, prefix)
}

// Transactions (CapTxn) are implemented, with the default applied to every
// Set inside one.

// Txn groups operations with the declared isolation, giving every Set within
// the transaction that names no expiry the default.
//
// A transaction is a write path like any other, and one that skipped the
// default would be the way round this wrapper that nobody notices, because
// the code that writes through it looks no different from a Set.
func (t *TTLStore) Txn(ctx context.Context, fn func(Tx) error) error {
	tr, ok := t.innerFeatures.Transactor()
	if !ok {
		return t.unsupported(OpTxn)
	}
	return tr.Txn(ctx, func(tx Tx) error {
		return fn(ttlTx{Tx: tx, store: t})
	})
}

// ttlTx is a transaction handle whose writes receive the default expiry.
//
// Get and Delete are the handle underneath's own, because neither can create
// an entry.
type ttlTx struct {
	Tx
	store *TTLStore
}

// Set stores value under key within the transaction, with the default expiry
// when none is given.
//
// A write that asks to keep the expiry already there is the one case that needs
// a read: a key that is not there has no expiry to keep, and the portable
// contract then stores the value with none, so the transaction would commit
// exactly the permanent entry this wrapper exists to prevent. The read is made
// inside the transaction, so it is the same answer the write acts on. It costs
// the key a place in the transaction's read set, which on a backend that
// detects conflicts optimistically is one more thing a conflict can be about.
func (x ttlTx) Set(key string, value []byte, o WriteOptions) error {
	if o.TTL == 0 && o.PreserveTTL {
		_, found, err := x.Get(key)
		if err != nil {
			return err
		}
		if !found {
			return x.Tx.Set(key, value, x.store.creating(o))
		}
	}
	return x.Tx.Set(key, value, x.store.withDefault(o))
}
