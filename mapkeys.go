package iqkvs

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

// KeyMapper transforms keys on their way to and from a store.
//
// It exists for backends whose key rules a program's natural keys do not
// satisfy: one that forbids spaces, or caps keys at 250 bytes, or accepts only
// a restricted alphabet. Rather than force every call site to encode, the
// mapping happens once, in one place.
type KeyMapper interface {
	// To converts a caller's key into the stored form.
	To(key string) (string, error)

	// From converts a stored key back. It reports false for a key this mapper
	// did not produce, which a scan uses to skip keys that are not its own.
	//
	// A mapper that cannot reverse its transformation, such as a hash, returns
	// false always. That is honest and it costs the store its enumeration: a
	// scan cannot return keys it cannot express.
	From(stored string) (string, bool)

	// Name identifies the mapping, for the descriptor.
	Name() string
}

// MappedStore is a store whose keys pass through a [KeyMapper].
type MappedStore struct {
	inner  Store
	mapper KeyMapper
	desc   Descriptor

	// features is what callers see; innerFeatures is what this wrapper
	// forwards through. Forwarding through its own set would call itself.
	features      FeatureSet
	innerFeatures FeatureSet
	// reversible records whether the mapper can recover a caller's key. When it
	// cannot, enumeration is not offered rather than returning keys the caller
	// cannot use.
	reversible bool

	// closed is set by Close and read only where an enumeration is refused
	// here rather than passed on; see [MappedStore.scanOf]. Nothing else reads
	// it. A call passed to the store underneath learns from that store whether
	// it is closed, and a call answered here answers the same whether or not
	// this store is closed. Among those are a refusal where the store
	// underneath or the mapper cannot serve the call, and Ping over a store
	// with no Ping.
	closed atomic.Bool
}

// MapKeys returns a store whose keys are transformed by mapper.
//
// Every operation that names its keys keeps working, because naming a key is
// exactly what the mapper rewrites: batches, conditional and versioned writes,
// expiries, swaps, views and transactions are all offered where the store
// underneath offers them. What goes is every operation that asks about the
// store underneath as a whole, since it may hold keys this mapper did not
// produce, and with a mapper that cannot map a stored key back, enumeration and
// watching go as well.
func MapKeys(inner Store, mapper KeyMapper) *MappedStore {
	switch {
	case inner == nil:
		panic("iqkvs: MapKeys requires a store")
	case mapper == nil:
		panic("iqkvs: MapKeys requires a mapper")
	}

	// Probed once, with a key the mapper is certain to accept, rather than
	// asked: a mapper that says it is reversible and is not would produce a
	// store whose scans return unusable keys.
	const probe = "iqkvs-reversibility-probe"
	reversible := false
	if stored, err := mapper.To(probe); err == nil {
		if back, ok := mapper.From(stored); ok && back == probe {
			reversible = true
		}
	}

	rebuild := Rebuild{Wrapper: "mapkeys(" + mapper.Name() + ")"}

	// Each capability the store underneath may advertise is decided on its own.
	// Forwarding one with no method behind it is what this wrapper used to do
	// with most of them, and the line that builds the feature set below cannot
	// catch that: it removes what the descriptor does not advertise and cannot
	// supply what was never implemented.
	//
	// Kept, each with a method below that maps the key it names and forwards
	// through the store underneath: expiry with all five of its methods, batch,
	// atomic batch, conditional writes, versions with numeric revisions, value
	// compare-and-swap, swap, view and transactions. Naming a key is exactly
	// what a mapper rewrites, so none of them needs anything the mapping loses.
	// Flush is kept and forwarded as it is, because it names no key at all.
	// Existence and counters were already kept on the same reasoning.
	//
	// Kept for a reversible mapper only: scan and watch, which map each stored
	// key back and skip one the mapper did not produce.
	//
	// Dropped whatever the mapper, because each asks about the store underneath
	// as a whole and that store may hold keys this mapper did not produce, which
	// is why Scan skips them. Len and Bytes would report those keys as this
	// store's, and Clear would remove keys this store never wrote. An image, a
	// prefix removal and a prefix count all work in the transformed keyspace,
	// where the caller's prefix may mean nothing at all. The exactness claims
	// go with the sizes they qualify. Order goes because even a reversible
	// mapping need not preserve it.
	rebuild.Drop = CapLen | CapExactLen | CapBytes | CapExactBytes | CapClear |
		CapImage | CapPrefixDelete | CapPrefixLen | CapOrderedScan
	if !reversible {
		// Enumeration would yield stored keys the caller cannot map back, and a
		// watch would report changes to keys it cannot name.
		rebuild.Drop |= CapScan | CapConsistentScan |
			CapWatch | CapWatchValues | CapWatchPrev
	}
	rebuild.Limits = func(l Limits) Limits {
		// The published key limit is about stored keys, and a caller validating
		// against it is holding their own keys to it. A mapper changes a key's
		// length, by a fixed amount for an escaping one and to a fixed length
		// for a hashing one, so the number is wrong in both directions: it
		// refuses keys this store accepts, and accepts keys it refuses. Which
		// number is right is the mapper's to know and it is not asked, so what
		// is published is that there is a limit and it depends on how this
		// store was built, which is what ConfigDependent says.
		if l.MaxKeyBytes > 0 {
			l.MaxKeyBytes = 0
			l.ConfigDependent = true
		}
		return l
	}
	rebuild.Mutate = func(d *Descriptor) {
		d.Ordering = Unordered
		// The key rules are about stored keys too. A mapper that encodes an
		// empty key into a non-empty one, or arbitrary bytes into a restricted
		// alphabet, makes them true of a keyspace the caller never sees, and
		// the probe below cannot decide them without keys to try, so they go
		// rather than being guessed at.
		d.Capabilities &^= CapEmptyKey | CapBinaryKey
		delete(d.Support, CapEmptyKey)
		delete(d.Support, CapBinaryKey)
		if !reversible {
			// Nothing enumerates or watches, so nothing is claimed about how.
			d.Scan = ScanDescriptor{}
			d.Watch = WatchDescriptor{}
			return
		}
		// The scan descriptor has to agree with the dropped order. The
		// caller's prefix is applied here after fetching rather than by the
		// backend, and a range or a reverse enumeration is refused; see
		// [MappedStore.scanOf].
		d.Scan.Ordered = false
		d.Scan.ServerSide = false
	}

	m := &MappedStore{inner: inner, mapper: mapper, reversible: reversible}
	m.desc = RebuildDescriptor(inner, rebuild)
	m.innerFeatures = FeaturesOf(inner)
	// Within, because one capability covers several interfaces and a store
	// underneath may have only some of them: the mapped store's own methods
	// forward one to one, so an interface with nothing beneath it could only
	// refuse. The scan pair is the exception and is put back below, because
	// this store builds its own enumeration rather than forwarding one.
	m.features = FeatureSetOf(m).Without(^m.desc.Capabilities).Within(m.innerFeatures, 0)
	return m
}

// Descriptor describes the mapped store.
func (m *MappedStore) Descriptor() Descriptor { return m.desc }

// Features returns the optional interfaces this store still offers.
func (m *MappedStore) Features() FeatureSet { return m.features }

// Unwrap returns the store underneath, whose keys are the transformed ones.
func (m *MappedStore) Unwrap() Store { return m.inner }

// Get returns the value stored under key.
func (m *MappedStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	mapped, err := m.to(OpGet, key)
	if err != nil {
		return nil, false, err
	}
	return m.inner.Get(ctx, mapped)
}

// Set stores value under key.
func (m *MappedStore) Set(ctx context.Context, key string, value []byte) error {
	mapped, err := m.to(OpSet, key)
	if err != nil {
		return err
	}
	return m.inner.Set(ctx, mapped, value)
}

// Delete removes key.
func (m *MappedStore) Delete(ctx context.Context, key string) error {
	mapped, err := m.to(OpDelete, key)
	if err != nil {
		return err
	}
	return m.inner.Delete(ctx, mapped)
}

// Close closes the store underneath, if it owns anything.
func (m *MappedStore) Close() error {
	m.closed.Store(true)
	return Close(m.inner)
}

// SetTTL stores value under key with an expiry.
func (m *MappedStore) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := m.innerFeatures.TTLWriter()
	if !ok {
		return m.unsupported(OpSet)
	}
	mapped, err := m.to(OpSet, key)
	if err != nil {
		return err
	}
	return w.SetTTL(ctx, mapped, value, ttl)
}

// Touch resets the expiry of key.
//
// It and the three methods after it are here because the expiry capability is
// a group and [FeatureSet.Without] removes the whole group under one bit, so a
// caller holding the capability is entitled to look for each of them.
func (m *MappedStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := m.innerFeatures.Toucher()
	if !ok {
		return false, m.unsupported(OpTouch)
	}
	mapped, err := m.to(OpTouch, key)
	if err != nil {
		return false, err
	}
	return x.Touch(ctx, mapped, ttl)
}

// Persist removes the expiry of key.
func (m *MappedStore) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := m.innerFeatures.Persister()
	if !ok {
		return false, m.unsupported(OpPersist)
	}
	mapped, err := m.to(OpPersist, key)
	if err != nil {
		return false, err
	}
	return p.Persist(ctx, mapped)
}

// GetAndTouch returns the value under key and resets its expiry.
func (m *MappedStore) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := m.innerFeatures.GetToucher()
	if !ok {
		return nil, false, m.unsupported(OpGetAndTouch)
	}
	mapped, err := m.to(OpGetAndTouch, key)
	if err != nil {
		return nil, false, err
	}
	return g.GetAndTouch(ctx, mapped, ttl)
}

// Expiration reports when key expires.
func (m *MappedStore) Expiration(ctx context.Context, key string) (ExpirationInfo, error) {
	e, ok := m.innerFeatures.ExpirationReader()
	if !ok {
		return ExpirationInfo{}, m.unsupported(OpExpiration)
	}
	mapped, err := m.to(OpExpiration, key)
	if err != nil {
		return ExpirationInfo{}, err
	}
	return e.Expiration(ctx, mapped)
}

// Exists reports whether key is present.
func (m *MappedStore) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := m.innerFeatures.Exister()
	if !ok {
		return false, m.unsupported(OpExists)
	}
	mapped, err := m.to(OpExists, key)
	if err != nil {
		return false, err
	}
	return e.Exists(ctx, mapped)
}

// Increment adds delta to the value under key.
func (m *MappedStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := m.innerFeatures.Counter()
	if !ok {
		return 0, m.unsupported(OpIncrement)
	}
	mapped, err := m.to(OpIncrement, key)
	if err != nil {
		return 0, err
	}
	return c.Increment(ctx, mapped, delta, ttl)
}

// Create stores value under key only if key is absent.
func (m *MappedStore) Create(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := m.innerFeatures.ConditionalWriter()
	if !ok {
		return false, m.unsupported(OpCreate)
	}
	mapped, err := m.to(OpCreate, key)
	if err != nil {
		return false, err
	}
	return c.Create(ctx, mapped, value, o)
}

// Replace stores value under key only if key is present.
func (m *MappedStore) Replace(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := m.innerFeatures.ConditionalWriter()
	if !ok {
		return false, m.unsupported(OpReplace)
	}
	mapped, err := m.to(OpReplace, key)
	if err != nil {
		return false, err
	}
	return c.Replace(ctx, mapped, value, o)
}

// GetVersioned returns the value under key with its version.
//
// The version is the store underneath's own token, passed through untouched: it
// identifies a state of the stored key, which is this store's key under another
// name, and the store that issued it is the one that will check it.
func (m *MappedStore) GetVersioned(ctx context.Context, key string) (VersionedValue, bool, error) {
	v, ok := m.innerFeatures.VersionedReader()
	if !ok {
		return VersionedValue{}, false, m.unsupported(OpGet)
	}
	mapped, err := m.to(OpGet, key)
	if err != nil {
		return VersionedValue{}, false, err
	}
	return v.GetVersioned(ctx, mapped)
}

// Revision returns the numeric revision of key.
func (m *MappedStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := m.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, m.unsupported(OpGet)
	}
	mapped, err := m.to(OpGet, key)
	if err != nil {
		return 0, false, err
	}
	return n.Revision(ctx, mapped)
}

// CompareAndSwap replaces the value under key if its version is unchanged.
func (m *MappedStore) CompareAndSwap(ctx context.Context, key string, expected Version,
	replacement []byte, o WriteOptions,
) (bool, Version, error) {
	c, ok := m.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, Version{}, m.unsupported(OpCompareAndSwap)
	}
	mapped, err := m.to(OpCompareAndSwap, key)
	if err != nil {
		return false, Version{}, err
	}
	return c.CompareAndSwap(ctx, mapped, expected, replacement, o)
}

// CompareAndDelete removes key if its version is unchanged.
func (m *MappedStore) CompareAndDelete(ctx context.Context, key string, expected Version) (bool, error) {
	c, ok := m.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, m.unsupported(OpCompareAndDelete)
	}
	mapped, err := m.to(OpCompareAndDelete, key)
	if err != nil {
		return false, err
	}
	return c.CompareAndDelete(ctx, mapped, expected)
}

// CompareAndSwapValue replaces the value under key if it equals old.
func (m *MappedStore) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o WriteOptions,
) (bool, error) {
	c, ok := m.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, m.unsupported(OpCompareAndSwap)
	}
	mapped, err := m.to(OpCompareAndSwap, key)
	if err != nil {
		return false, err
	}
	return c.CompareAndSwapValue(ctx, mapped, old, replacement, o)
}

// Swap stores value under key and returns the previous value.
func (m *MappedStore) Swap(ctx context.Context, key string, value []byte, o WriteOptions) ([]byte, bool, error) {
	sw, ok := m.innerFeatures.Swapper()
	if !ok {
		return nil, false, m.unsupported(OpSwap)
	}
	mapped, err := m.to(OpSwap, key)
	if err != nil {
		return nil, false, err
	}
	return sw.Swap(ctx, mapped, value, o)
}

// View calls fn with the value under key, borrowed for the duration of the
// call.
func (m *MappedStore) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := m.innerFeatures.Viewer()
	if !ok {
		return false, m.unsupported(OpGet)
	}
	mapped, err := m.to(OpGet, key)
	if err != nil {
		return false, err
	}
	return v.View(ctx, mapped, fn)
}

// GetMany reads several keys.
//
// Each result carries the key the caller asked for, not the stored one: the
// results are matched to the input by position, which is the one thing the
// batch read promises, so the caller's key is restored by position rather than
// by mapping the stored key back, which a mapper that cannot reverse would
// refuse. A key the mapper refuses fails in its own result and the rest of the
// batch is read, because that is what a per-key failure means in a batch read.
func (m *MappedStore) GetMany(ctx context.Context, keys []string, dst []GetResult) ([]GetResult, error) {
	br, ok := m.innerFeatures.BatchReader()
	if !ok {
		return dst, m.unsupported(OpGetMany)
	}

	mapped := make([]string, 0, len(keys))
	var refused []error
	for i, key := range keys {
		stored, err := m.to(OpGetMany, key)
		if err != nil {
			if refused == nil {
				refused = make([]error, len(keys))
			}
			refused[i] = err
			continue
		}
		mapped = append(mapped, stored)
	}

	if refused == nil {
		start := len(dst)
		out, err := br.GetMany(ctx, mapped, dst)
		if err != nil {
			// A failure of the batch as a whole, after which no result describes
			// a key, so the caller's own slice is returned rather than whatever
			// the store underneath appended under the stored spelling of the
			// caller's keys. Its length is untouched, which also holds when the
			// store returned nil with the error.
			return dst, err
		}
		for i := start; i < len(out) && i-start < len(keys); i++ {
			out[i].Key = keys[i-start]
		}
		return out, nil
	}

	got, err := br.GetMany(ctx, mapped, make([]GetResult, 0, len(mapped)))
	if err != nil {
		return dst, err
	}
	for i, key := range keys {
		r := GetResult{Err: refused[i]}
		if r.Err == nil && len(got) > 0 {
			r, got = got[0], got[1:]
		}
		r.Key = key
		dst = append(dst, r)
	}
	return dst, nil
}

// SetMany stores several items.
//
// A key the mapper refuses fails the whole batch before anything is written,
// as a store refuses an invalid item it can find from the items alone.
func (m *MappedStore) SetMany(ctx context.Context, items []SetItem) error {
	bw, ok := m.innerFeatures.BatchWriter()
	if !ok {
		return m.unsupported(OpSetMany)
	}
	mapped, err := m.items(OpSetMany, items)
	if err != nil {
		return err
	}
	return bw.SetMany(ctx, mapped)
}

// DeleteMany removes several keys.
func (m *MappedStore) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := m.innerFeatures.BatchWriter()
	if !ok {
		return m.unsupported(OpDeleteMany)
	}
	mapped, err := m.keys(OpDeleteMany, keys)
	if err != nil {
		return err
	}
	return bw.DeleteMany(ctx, mapped)
}

// AtomicSetMany stores every item or none.
//
// Every key is mapped before the store underneath is asked for anything, so a
// key the mapper refuses leaves the whole batch unwritten, which is the only
// answer an atomic batch can give.
func (m *MappedStore) AtomicSetMany(ctx context.Context, items []SetItem) error {
	ab, ok := m.innerFeatures.AtomicBatcher()
	if !ok {
		return m.unsupported(OpSetMany)
	}
	mapped, err := m.items(OpSetMany, items)
	if err != nil {
		return err
	}
	return ab.AtomicSetMany(ctx, mapped)
}

// AtomicDeleteMany removes every key or none.
func (m *MappedStore) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := m.innerFeatures.AtomicBatcher()
	if !ok {
		return m.unsupported(OpDeleteMany)
	}
	mapped, err := m.keys(OpDeleteMany, keys)
	if err != nil {
		return err
	}
	return ab.AtomicDeleteMany(ctx, mapped)
}

// Scan yields entries whose keys map back into the caller's keyspace.
func (m *MappedStore) Scan(ctx context.Context, o ScanOptions) PairVisitor[ScanEntry, error] {
	sc, ok := ScannerOf(m.innerFeatures)
	if !ok || !m.reversible {
		// The descriptor dropped enumeration for a mapper that cannot map back,
		// and the method has to agree with it rather than yield nothing.
		return ScanError(m.unsupported(OpScan))
	}
	asked, r, err := m.scanOf(ctx, o)
	if err != nil {
		return ScanError(err)
	}

	return mappedEnumeration(r, asked,
		func(o ScanOptions) PairVisitor[ScanEntry, error] { return sc.Scan(ctx, o) },
		func(entry ScanEntry) (string, ScanEntry, bool) {
			key, ok := m.ours(entry.Key)
			entry.Key = key
			return key, entry, ok
		})
}

// Keys yields the keys that map back into the caller's keyspace.
func (m *MappedStore) Keys(ctx context.Context, o ScanOptions) PairVisitor[string, error] {
	sc, ok := ScannerOf(m.innerFeatures)
	if !ok || !m.reversible {
		return KeyScanError(m.unsupported(OpScan))
	}
	asked, r, err := m.scanOf(ctx, o)
	if err != nil {
		return KeyScanError(err)
	}

	return mappedEnumeration(r, asked,
		func(o ScanOptions) PairVisitor[string, error] { return sc.Keys(ctx, o) },
		func(stored string) (string, string, bool) {
			key, ok := m.ours(stored)
			return key, key, ok
		})
}

// mappedEnumeration applies a caller's prefix and limit to an enumeration of
// stored keys, asking the store underneath for as little as it can.
//
// A bounded request is asked of the store underneath first, for exactly the
// caller's limit. When every entry it returns maps back into the caller's
// prefix, those entries are the answer and nothing else is read: the ordinary
// case, a store holding only this mapper's keys and a caller who asked for ten
// of them, costs one bounded request as it did before any of this. When the
// store underneath runs out inside that page, the answer is also complete,
// whatever was skipped, because there is nothing further to find.
//
// Only a full page with something skipped in it leaves the answer possibly
// short, and then the page is thrown away and the enumeration is made again
// without a limit, which is what the caller's limit means here: it counts what
// the caller receives, not what the store underneath reads past. Asking for
// that walk in every case, which is what this did when the limit moved to this
// side, turned every bounded scan into a read of the whole keyspace: a limit of
// one over a hundred thousand keys took about thirty-five thousand times as
// long and copied every value on the way.
//
// Nothing is yielded before the choice is made, because the walk starts from
// the beginning and a caller that had already received the page would see those
// entries twice.
func mappedEnumeration[T any](r mappedRange, asked ScanOptions,
	enumerate func(ScanOptions) PairVisitor[T, error],
	mapBack func(T) (key string, out T, ok bool),
) PairVisitor[T, error] {
	return func(yield func(T, error) bool) {
		var zero T
		if r.limit > 0 {
			page, complete, err := mappedPage(r, asked, enumerate, mapBack)
			if err != nil {
				yield(zero, err)
				return
			}
			if complete {
				for _, out := range page {
					if !yield(out, nil) {
						return
					}
				}
				return
			}
		}

		yielded := 0

		advance, finish := sequtil.Pull2(enumerate(asked))
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			if err != nil {
				yield(zero, err)
				return
			}
			key, out, ok := mapBack(entry)
			if !ok || !r.admits(key) {
				continue
			}
			if !yield(out, nil) {
				return
			}
			yielded++
			if r.limit > 0 && yielded >= r.limit {
				return
			}

		}
		finish(

		// mappedPage reads one bounded page from the store underneath and reports
		// whether what it kept is the whole answer.
		//
		// It is the whole answer when nothing in the page was skipped, so the caller's
		// limit was reached out of entries that all belong to them, or when the store
		// underneath returned fewer entries than were asked for, which says there are
		// no more to return.
		)

	}
}

func mappedPage[T any](r mappedRange, asked ScanOptions,
	enumerate func(ScanOptions) PairVisitor[T, error],
	mapBack func(T) (key string, out T, ok bool),
) (page []T, complete bool, err error) {
	bounded := asked
	bounded.Limit, bounded.Unbounded = r.limit, false

	seen, skipped := 0, false

	advance2, finish2 := sequtil.Pull2(enumerate(bounded))
	defer finish2()
	for {
		entry, ierr, available2 := advance2()
		if !available2 {
			break
		}

		if ierr != nil {
			return nil, false, ierr
		}
		seen++
		key, out, ok := mapBack(entry)
		if !ok || !r.admits(key) {
			skipped = true
			continue
		}
		page = append(page, out)

	}
	finish2()

	return page, !skipped || seen < r.limit, nil
}

// NewIterator returns an iterator over the entries whose keys map back into the
// caller's keyspace.
//
// It is built on this store's Scan rather than forwarded to an iterator
// underneath, which would yield stored keys. It is here because the scan
// capability is a group, as the expiry one is, and it validates first because
// an iterator, unlike a sequence, can refuse an invalid option at once.
func (m *MappedStore) NewIterator(ctx context.Context, o ScanOptions) (Iterator, error) {
	if _, ok := ScannerOf(m.innerFeatures); !ok || !m.reversible {
		return nil, m.unsupported(OpScan)
	}
	if _, _, err := m.scanOf(ctx, o); err != nil {
		return nil, err
	}
	return IterSeq(m.Scan(ctx, o)), nil
}

// mappedRange is the part of a caller's enumeration that is applied here, after
// mapping back, because it is stated in the caller's keys. A range is not part
// of it, because it is refused; see [MappedStore.scanOf].
type mappedRange struct {
	prefix string
	// limit is the most entries to yield, or zero for no limit.
	limit int
}

// admits reports whether a caller's key is inside the caller's prefix.
func (r mappedRange) admits(key string) bool {
	switch {
	case r.prefix != "" && !hasPrefix(key, r.prefix):
		return false
	default:
		return true
	}
}

// scanOf splits a caller's enumeration into what is asked of the store
// underneath and what is applied here.
//
// The prefix means nothing in the transformed keyspace, so it is applied after
// mapping back, and a range, which would mean nothing either and has no order
// to be taken in, is refused. The limit is applied here too, because it
// has to count what the caller receives: passed through, it counted stored
// keys this store then skipped, whether they were outside the caller's prefix
// or were never produced by the mapper at all, and a scan could end short while
// matching keys remained. The store underneath is therefore asked for an
// enumeration without a limit, which it abandons when this one stops.
//
// A consistent walk and a cursor are passed to the store underneath where this
// store's descriptor offers them, and refused here where it does not.
//
// What is refused here reaches no store, so a nil or cancelled context, and a
// store closed through this one, are reported ahead of the refusal, in the
// order in which the memory engines at their default report them; see
// [refusedScan]. A store underneath that checks them in another order, or not
// at all, would have answered differently had it been asked. A walk passed on
// is answered by the store underneath, which says for itself whether it is
// closed.
func (m *MappedStore) scanOf(ctx context.Context, o ScanOptions) (ScanOptions, mappedRange, error) {
	if err := o.Validate(); err != nil {
		return o, mappedRange{}, m.refused(ctx, err)
	}
	if o.Direction == Reverse {
		// The descriptor offers no order, and reversing the stored keys' order
		// would reverse something the caller never sees.
		return o, mappedRange{}, m.refused(ctx, nil)
	}
	if o.Start != "" || o.End != "" {
		// Nor a range, for the same reason: the caller's keys come back in
		// the stored keys' order, which is none of theirs, so a range has no
		// first key and a limited one is an arbitrary part of it. It used to
		// be filtered here after mapping back, which answered with the right
		// keys in no order and, under a limit, with some of them.
		return o, mappedRange{}, m.refused(ctx, nil)
	}
	if !scanOffered(m.desc, o) {
		// A consistent walk and a cursor are the store underneath's to serve,
		// and are passed to it where this store's descriptor, which keeps the
		// store underneath's claims about them, offers them. Where it does
		// not, they are refused here rather than by the store underneath,
		// because this is asked by NewIterator too, and a refusal from the
		// sequence it adapts would reach the caller only from the iterator's
		// Err.
		return o, mappedRange{}, m.refused(ctx, nil)
	}
	r := mappedRange{prefix: o.Prefix}
	if !o.Unbounded {
		r.limit = o.Limit
	}
	o.Prefix, o.Start, o.End = "", "", ""
	o.Limit, o.Unbounded = 0, true
	return o, r, nil
}

// Watch yields events for keys that map back into the caller's keyspace.
//
// A change to a key the mapper did not produce is skipped, as Scan skips the
// key. The caller's prefix is applied after mapping back, as Scan applies it,
// because it means nothing in the transformed keyspace; the subscription
// underneath therefore carries every change, and the count on an
// [EventLagged] includes changes this store would have skipped, so it is an
// upper bound on what this subscriber missed rather than an exact count.
func (m *MappedStore) Watch(ctx context.Context, o WatchOptions) PairVisitor[Event, error] {
	w, ok := m.innerFeatures.Watcher()
	if !ok || !m.reversible {
		return m.watchError(m.unsupported(OpWatch))
	}

	callerPrefix := o.Prefix
	o.Prefix = ""
	if len(o.Keys) > 0 {
		keys, err := m.keys(OpWatch, o.Keys)
		if err != nil {
			return m.watchError(err)
		}
		o.Keys = keys
	}

	inner := w.Watch(ctx, o)
	return func(yield func(Event, error) bool) {

		advance3, finish3 := sequtil.Pull2(inner)
		defer finish3()
		for {
			e, err, available3 := advance3()
			if !available3 {
				break
			}

			if err != nil {
				yield(Event{}, err)
				return
			}
			out, keep := m.translateEvent(e, callerPrefix)
			if !keep {
				continue
			}
			if !yield(out, nil) {
				return
			}

		}
		finish3(

		// ours reports whether a stored key is one this mapper produced, and returns the
		// caller's key when it is.
		//
		// From alone is not enough. A mapper decides for itself what it accepts, and an
		// escape-style mapper, which is what a caller writes when a backend forbids some
		// bytes, accepts strings its own To never produces: the standard library's path
		// unescaping reads both %2f and %2F. A scan admitting those hands the caller a
		// key whose Get reads a different stored key, or the same caller key twice from
		// two stored ones, in a store whose descriptor says an enumeration never
		// repeats a key. The constructor probes the mapper with one key, which cannot
		// see this, so each key is checked as it is yielded: the mapping is undone and
		// redone, and only a key that arrives back where it started is the caller's.
		)

	}
}

func (m *MappedStore) ours(stored string) (string, bool) {
	key, ok := m.mapper.From(stored)
	if !ok {
		return "", false
	}
	back, err := m.mapper.To(key)
	if err != nil || back != stored {
		return "", false
	}
	return key, true
}

// translateEvent turns one event from the store underneath into one for the
// caller, and reports whether it is theirs to see.
//
// An event about the subscription always reaches the subscriber, as it does in
// the reference model and in the in-memory store: a lag count or a reset notice
// dropped because its key did not map back is a subscriber that is not told
// about a gap it has to act on. Its key is mapped where it can be and cleared
// where it cannot, because a stored key is not the caller's to read. A change to
// a key is the caller's only when this mapper produced it and the caller's
// prefix admits it.
func (m *MappedStore) translateEvent(e Event, callerPrefix string) (Event, bool) {
	key, ok := m.ours(e.Key)
	if aboutTheSubscription(e) {
		if !ok {
			key = ""
		}
		e.Key = key
		return e, true
	}
	if !ok || (callerPrefix != "" && !hasPrefix(key, callerPrefix)) {
		return Event{}, false
	}
	e.Key = key
	return e, true
}

// aboutTheSubscription reports whether an event describes the subscription
// rather than a change to a key.
//
// It is decided by the type rather than by whether the key is empty, because
// the empty string can be a stored key, and passing a change to it through
// unmapped would hand the caller a key this mapper never produced.
func aboutTheSubscription(e Event) bool {
	switch e.Type {
	case EventLagged, EventReset, EventResyncRequired:
		return true
	default:
		return false
	}
}

// watchError returns a subscription that yields only err.
func (m *MappedStore) watchError(err error) PairVisitor[Event, error] {
	return func(yield func(Event, error) bool) { yield(Event{}, err) }
}

// Flush forces buffered writes to the declared durability.
//
// It is forwarded as it is because it names no key: flushing the store
// underneath flushes every write this store made, and flushing other writers'
// writes as well changes nothing they can observe.
func (m *MappedStore) Flush(ctx context.Context) error {
	f, ok := m.innerFeatures.Flusher()
	if !ok {
		return m.unsupported(OpFlush)
	}
	return f.Flush(ctx)
}

// Txn runs fn within a transaction of the store underneath, with every key the
// transaction names mapped as this store maps its own.
//
// A transaction is expressed entirely in keys, and a key is what this wrapper
// rewrites, so the isolation is the backend's and does not change.
func (m *MappedStore) Txn(ctx context.Context, fn func(Tx) error) error {
	tr, ok := m.innerFeatures.Transactor()
	if !ok {
		return m.unsupported(OpTxn)
	}
	if fn == nil {
		// The store underneath says what a transaction with nothing to run is.
		return tr.Txn(ctx, nil)
	}
	return tr.Txn(ctx, func(tx Tx) error { return fn(mappedTx{tx: tx, store: m}) })
}

// mappedTx maps a transaction's keys the way the store maps its own.
//
// A key the mapper refuses is an error from the call that named it, and the
// transaction function returning it aborts the transaction as any other error
// does.
type mappedTx struct {
	tx    Tx
	store *MappedStore
}

// Get returns the value under key, including anything this transaction has
// already written to it.
func (t mappedTx) Get(key string) ([]byte, bool, error) {
	mapped, err := t.store.to(OpTxn, key)
	if err != nil {
		return nil, false, err
	}
	return t.tx.Get(mapped)
}

// Set stores value under key within the transaction.
func (t mappedTx) Set(key string, value []byte, o WriteOptions) error {
	mapped, err := t.store.to(OpTxn, key)
	if err != nil {
		return err
	}
	return t.tx.Set(mapped, value, o)
}

// Delete removes key within the transaction.
func (t mappedTx) Delete(key string) error {
	mapped, err := t.store.to(OpTxn, key)
	if err != nil {
		return err
	}
	return t.tx.Delete(mapped)
}

// Ping reports whether the backend responds.
func (m *MappedStore) Ping(ctx context.Context) error {
	p, ok := m.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// to maps one caller's key, reporting a refusal as the operation's own error.
func (m *MappedStore) to(op Operation, key string) (string, error) {
	mapped, err := m.mapper.To(key)
	if err != nil {
		return "", m.mapErr(op, err)
	}
	return mapped, nil
}

// keys maps every key of a batch, or none of them if the mapper refuses one.
func (m *MappedStore) keys(op Operation, keys []string) ([]string, error) {
	out := make([]string, len(keys))
	for i, key := range keys {
		mapped, err := m.to(op, key)
		if err != nil {
			return nil, err
		}
		out[i] = mapped
	}
	return out, nil
}

// items maps every key of a batch write into a copy, leaving the caller's
// items as they were.
func (m *MappedStore) items(op Operation, items []SetItem) ([]SetItem, error) {
	out := make([]SetItem, len(items))
	for i, it := range items {
		mapped, err := m.to(op, it.Key)
		if err != nil {
			return nil, err
		}
		out[i] = it
		out[i].Key = mapped
	}
	return out, nil
}

// mapErr reports a key this store's mapper would not transform.
//
// The mapper's own error is kept in the chain for errors.Is and errors.As and
// is not printed, because the natural way to write a refusal is to quote the key
// it refused, and [OpError] promises a message that never includes a key or a
// value. A caller who wants the mapper's words unwraps for them.
func (m *MappedStore) mapErr(op Operation, err error) error {
	return &OpError{
		Operation: op, Driver: m.desc.Driver, Kind: KindInvalid,
		Retry: RetryNever, Err: quietError{sentinel: ErrInvalidArgument, cause: err},
	}
}

// quietError is an error whose text says what happened and whose cause is
// reachable without being printed.
type quietError struct {
	sentinel error
	cause    error
}

// Error returns the text, which names no key.
func (q quietError) Error() string {
	return q.sentinel.Error() + ": the key mapper refused the key"
}

// Unwrap returns both the sentinel and the mapper's own error, so that
// errors.Is finds the first and errors.As finds a type the mapper returned.
func (q quietError) Unwrap() []error { return []error{q.sentinel, q.cause} }

// refused is the error owed a caller whose enumeration [MappedStore.scanOf]
// answers itself: invalid is what [ScanOptions.Validate] returned, and nil for
// a walk refused as unsupported.
func (m *MappedStore) refused(ctx context.Context, invalid error) error {
	return refusedScan(ctx, m.closed.Load(), m.desc.Driver, invalid)
}

func (m *MappedStore) unsupported(op Operation) error {
	return &OpError{
		Operation: op, Driver: m.desc.Driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
