// Package namespace scopes a store to a key prefix.
//
// One backend, several logical stores: a prefix is added to every key going in
// and stripped from every key coming out, so that callers see their own
// keyspace and nothing else.
//
// # This is not a security boundary
//
// A prefixed store cannot see other prefixes, but nothing stops the program
// from unwrapping it, constructing another with a different prefix, or talking
// to the backend directly. The design says so in its non-goals and this
// package says so here, because the pattern looks enough like isolation that it
// gets used as isolation.
package namespace

import (
	"context"
	"strings"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

// Options configure a prefixed store.
type Options struct {
	// Separator is appended to the prefix, if the prefix does not already end
	// with it. It defaults to ":".
	//
	// It exists to stop one namespace from reaching into another by accident:
	// without a separator the prefixes "user" and "users" overlap, and a scan of
	// the first returns the second's keys.
	Separator string

	// AllowFlush permits Clear to use the inner store's own Clear when the
	// inner store cannot delete by prefix.
	//
	// It is off by default and should stay off. Clearing a namespace must not
	// empty a backend that other namespaces share, and the failure is silent,
	// immediate and total.
	AllowFlush bool
}

// Store is a store scoped to a key prefix.
type Store struct {
	inner  iqkvs.Store
	prefix string
	opts   Options
	desc   iqkvs.Descriptor

	// features is what callers see: this wrapper's own implementations.
	features iqkvs.FeatureSet
	// innerFeatures is what this wrapper forwards through. The two must not be
	// confused: forwarding through its own set makes every method call itself.
	innerFeatures iqkvs.FeatureSet

	// closed is set by Close and read only where NewIterator refuses a walk
	// itself; see [Store.refuseScan]. Nothing else reads it. A call passed to
	// the store underneath learns from that store whether it is closed, and a
	// call answered here answers the same whether or not this store is
	// closed. Among those are a refusal as unsupported where the store
	// underneath lacks what the call asks for, Ping over a store with no Ping,
	// and Bytes.
	closed atomic.Bool
}

// Prefix returns a store scoped to the given prefix.
//
// It panics on a nil store or an empty prefix: a prefixed store with no prefix
// is a mistake that would otherwise be discovered by finding another
// namespace's data.
func Prefix(inner iqkvs.Store, prefix string, opts ...Options) *Store {
	if inner == nil {
		panic("namespace: Prefix requires a store")
	}
	if prefix == "" {
		panic("namespace: Prefix requires a non-empty prefix; an empty one scopes nothing")
	}

	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.Separator == "" {
		o.Separator = ":"
	}
	if !strings.HasSuffix(prefix, o.Separator) {
		prefix += o.Separator
	}

	s := &Store{inner: inner, prefix: prefix, opts: o}

	innerFeatures := iqkvs.FeaturesOf(inner)
	_, hasPrefixDelete := innerFeatures.PrefixDeleter()
	_, hasScan := iqkvs.ScannerOf(innerFeatures)
	_, hasBatchWrite := innerFeatures.BatchWriter()
	_, hasPrefixLen := innerFeatures.PrefixCounter()

	rebuild := iqkvs.Rebuild{
		Wrapper: "namespace",
		Limits: func(l iqkvs.Limits) iqkvs.Limits {
			// Every key carries the prefix, so the caller's usable key length
			// is shorter. A caller validating against the inner limit would be
			// validating against the wrong number and would find out from the
			// backend.
			if l.MaxKeyBytes > 0 {
				l.MaxKeyBytes -= len(prefix)
				if l.MaxKeyBytes < 0 {
					l.MaxKeyBytes = 0
				}
			}
			return l
		},
	}

	// Counting and sizing the whole backend is not counting this namespace.
	// Where the backend can count a prefix, the capability survives; otherwise
	// it goes, rather than reporting somebody else's numbers.
	switch {
	case !hasPrefixLen:
		rebuild.Drop |= iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes
	default:
		// A backend that can count a prefix cannot generally weigh one, so the
		// size is reported as unknown and the exactness claim goes.
		rebuild.Drop |= iqkvs.CapExactBytes
	}

	// Clearing is a namespace operation or it is nothing.
	//
	// composed names the capability this wrapper provides from others when
	// the inner store has none of its own, so that the feature set offers
	// the interface the descriptor now claims.
	var composed iqkvs.Capability
	switch {
	case hasPrefixDelete:
		// Native, and the best case: one request rather than an enumeration.
	case hasScan && hasBatchWrite:
		// An enumeration and a batch delete, which is not atomic. Over a
		// store that clears it is a weaker Clear; over one that cannot, it
		// is a Clear this wrapper adds, and describing it as a downgrade of
		// something the store does not have is a panic in RebuildDescriptor.
		// A Clear the inner store publishes as Unknown is already weaker than
		// EmulatedWeak and keeps its level, because a rebuild that raised it
		// would panic.
		switch d := iqkvs.Inspect(inner); {
		case d.Capabilities.Has(iqkvs.CapClear):
			if d.SupportFor(iqkvs.CapClear) > iqkvs.EmulatedWeak {
				rebuild.Downgrade = mergeDowngrade(rebuild.Downgrade,
					iqkvs.CapClear, iqkvs.EmulatedWeak)
			}
		default:
			rebuild.Add = map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapClear: iqkvs.EmulatedWeak}
			composed = iqkvs.CapClear
		}
	case o.AllowFlush:
		// Falls through to the inner store's Clear, which empties everything.
	default:
		rebuild.Drop |= iqkvs.CapClear
	}

	// An image of one namespace is not something the inner store can produce:
	// it would contain every namespace.
	rebuild.Drop |= iqkvs.CapImage

	s.desc = iqkvs.RebuildDescriptor(inner, rebuild)
	// From this wrapper, not from the store it wraps. Building it from the
	// inner store would hand callers interfaces that skip the prefixing
	// entirely, and every one of them would return another namespace's keys.
	s.innerFeatures = innerFeatures
	// Within as well, because one capability covers several interfaces and
	// this wrapper forwards each one to one: over a store that has only part
	// of a group, the set would otherwise offer a method whose every call
	// refuses.
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.innerFeatures, composed)
	return s
}

func mergeDowngrade(m map[iqkvs.Capability]iqkvs.SupportLevel, c iqkvs.Capability, l iqkvs.SupportLevel) map[iqkvs.Capability]iqkvs.SupportLevel {
	if m == nil {
		m = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}
	m[c] = l
	return m
}

// Descriptor describes the prefixed store.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store still offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the store underneath.
//
// Keys read or written through it are not prefixed, so it sees every
// namespace's data and writes into none of them.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// PrefixString returns the prefix in use, including its separator.
func (s *Store) PrefixString() string { return s.prefix }

// key adds the prefix.
//
// Short keys are built on the stack, so the common case costs no allocation
// beyond the string itself.
func (s *Store) key(k string) string {
	if len(s.prefix)+len(k) <= 128 {
		var buf [128]byte
		n := copy(buf[:], s.prefix)
		n += copy(buf[n:], k)
		return string(buf[:n])
	}
	return s.prefix + k
}

// strip removes the prefix, reporting whether the key belonged to this
// namespace at all.
func (s *Store) strip(k string) (string, bool) {
	if !strings.HasPrefix(k, s.prefix) {
		return "", false
	}
	return k[len(s.prefix):], true
}

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.inner.Get(ctx, s.key(key))
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.inner.Set(ctx, s.key(key), value)
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, s.key(key))
}

// Close closes the store underneath, if it owns anything.
func (s *Store) Close() error {
	s.closed.Store(true)
	return iqkvs.Close(s.inner)
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := s.innerFeatures.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	return w.SetTTL(ctx, s.key(key), value, ttl)
}

// Touch sets a new expiry on an existing key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	t, ok := s.innerFeatures.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	return t.Touch(ctx, s.key(key), ttl)
}

// Persist removes a key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := s.innerFeatures.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	return p.Persist(ctx, s.key(key))
}

// GetAndTouch reads a value and sets a new expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := s.innerFeatures.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	return g.GetAndTouch(ctx, s.key(key), ttl)
}

// Expiration returns the key's expiry state.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	r, ok := s.innerFeatures.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return r.Expiration(ctx, s.key(key))
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := s.innerFeatures.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	return e.Exists(ctx, s.key(key))
}

// Create stores value only if the key does not exist.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	return c.Create(ctx, s.key(key), value, o)
}

// Replace stores value only if the key already exists.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	return c.Replace(ctx, s.key(key), value, o)
}

// GetVersioned returns the value with its version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	r, ok := s.innerFeatures.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	return r.GetVersioned(ctx, s.key(key))
}

// Revision returns the key's revision.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := s.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	return n.Revision(ctx, s.key(key))
}

// CompareAndSwap replaces the value if the version matches.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	return c.CompareAndSwap(ctx, s.key(key), expected, replacement, o)
}

// CompareAndDelete removes the key if the version matches.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	return c.CompareAndDelete(ctx, s.key(key), expected)
}

// CompareAndSwapValue replaces the value if the current value matches.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	return c.CompareAndSwapValue(ctx, s.key(key), old, replacement, o)
}

// Increment adds delta to the value under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := s.innerFeatures.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	return c.Increment(ctx, s.key(key), delta, ttl)
}

// Swap stores value and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := s.innerFeatures.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	return sw.Swap(ctx, s.key(key), value, o)
}

// View calls fn with the value, borrowed for the duration of the call.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := s.innerFeatures.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	return v.View(ctx, s.key(key), fn)
}

// GetMany reads several keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := s.innerFeatures.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}

	prefixed := make([]string, len(keys))
	for i, k := range keys {
		prefixed[i] = s.key(k)
	}

	start := len(dst)
	dst, err := br.GetMany(ctx, prefixed, dst)
	if err != nil {
		return dst, err
	}
	// The caller asked about their keys and must get their keys back, not the
	// backend's spelling of them.
	for i := start; i < len(dst); i++ {
		if stripped, ok := s.strip(dst[i].Key); ok {
			dst[i].Key = stripped
		}
	}
	return dst, nil
}

// SetMany stores several items.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return bw.SetMany(ctx, s.prefixItems(items))
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return bw.DeleteMany(ctx, s.prefixKeys(keys))
}

// AtomicSetMany stores every item or none.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return ab.AtomicSetMany(ctx, s.prefixItems(items))
}

// AtomicDeleteMany removes every key or none.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return ab.AtomicDeleteMany(ctx, s.prefixKeys(keys))
}

func (s *Store) prefixItems(items []iqkvs.SetItem) []iqkvs.SetItem {
	out := make([]iqkvs.SetItem, len(items))
	for i, it := range items {
		out[i] = it
		out[i].Key = s.key(it.Key)
	}
	return out
}

func (s *Store) prefixKeys(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = s.key(k)
	}
	return out
}

// scoped rewrites scan options into the backend's keyspace.
func (s *Store) scoped(o iqkvs.ScanOptions) iqkvs.ScanOptions {
	o.Prefix = s.prefix + o.Prefix
	if o.Start != "" {
		o.Start = s.prefix + o.Start
	}
	if o.End != "" {
		o.End = s.prefix + o.End
	}
	return o
}

// Scan yields entries matching o, within this namespace.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	inner := sc.Scan(ctx, s.scoped(o))

	return func(yield func(iqkvs.ScanEntry, error) bool) {

		advance, finish := sequtil.Pull2(inner)
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			if err != nil {
				yield(iqkvs.ScanEntry{}, err)
				return
			}
			stripped, ok := s.strip(entry.Key)
			if !ok {
				// The backend returned something outside this namespace.
				// Skipping it is the only safe answer: returning it would leak
				// another namespace's key.
				continue
			}
			entry.Key = stripped
			if !yield(entry, nil) {
				return
			}

		}
		finish(

		// Keys yields the keys matching o, within this namespace.
		)

	}
}

func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	inner := sc.Keys(ctx, s.scoped(o))

	return func(yield func(string, error) bool) {

		advance2, finish2 := sequtil.Pull2(inner)
		defer finish2()
		for {
			key, err, available2 := advance2()
			if !available2 {
				break
			}

			if err != nil {
				yield("", err)
				return
			}
			stripped, ok := s.strip(key)
			if !ok {
				continue
			}
			if !yield(stripped, nil) {
				return
			}

		}
		finish2(

		// NewIterator returns an iterator over entries within this namespace.
		//
		// It is built on this store's Scan, and a sequence can refuse only once it is
		// pulled, so what an iterator refuses when it is created is checked here: the
		// options, and a walk the descriptor does not offer. A store underneath that
		// refuses such a walk does so from its sequence, and the refusal used to reach
		// the caller from the iterator's Err after Next had returned false. The scan
		// half of this store's descriptor is the store underneath's, so over a store
		// that refuses what its descriptor withholds this refuses the walks that store
		// would, when the iterator is created; see [Store.refuseScan] for what is
		// reported ahead of the refusal.
		)

	}
}

func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if _, ok := iqkvs.ScannerOf(s.innerFeatures); !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	if err := o.Validate(); err != nil || !scanOffered(s.desc, o) {
		return nil, s.refuseScan(ctx, err)
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}

// refuseScan returns the error owed a caller whose walk NewIterator answers
// itself rather than passing on: invalid, when [iqkvs.ScanOptions.Validate]
// refused the options, and otherwise unsupported.
//
// The store underneath, had it been asked, might have said something else
// first. The memory engines at their default report a nil context, then a
// closed store, then a cancelled context, before they validate options or
// judge a walk, and an answer in their place that said unsupported instead
// would tell a closed store's caller to change the request when what has to
// change is when it is made. So those three come first here too, in that
// order. A store underneath that was closed other than through this one is not
// seen: only this store's Close sets the flag read here. A walk passed on is
// answered by the store underneath, which says for itself whether it is
// closed.
func (s *Store) refuseScan(ctx context.Context, invalid error) error {
	switch {
	case ctx == nil:
		return s.opErr(iqkvs.KindInvalid, iqkvs.ErrInvalidArgument)
	case s.closed.Load():
		return s.opErr(iqkvs.KindClosed, iqkvs.ErrClosed)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if invalid != nil {
		return invalid
	}
	return s.unsupported(iqkvs.OpScan)
}

// scanOffered reports whether a descriptor offers the walk o asks for: an
// ordered scan for a range or a reverse walk, [iqkvs.CapConsistentScan] for a
// consistent walk, and a resumable enumeration for a cursor.
func scanOffered(d iqkvs.Descriptor, o iqkvs.ScanOptions) bool {
	ordered := d.Capabilities.Has(iqkvs.CapOrderedScan) && d.Scan.Ordered
	switch {
	case !ordered && (o.Start != "" || o.End != "" || o.Direction == iqkvs.Reverse):
		return false
	case o.Consistent && !d.Capabilities.Has(iqkvs.CapConsistentScan):
		return false
	case o.Cursor != "" && !d.Scan.Resumable:
		return false
	}
	return true
}

// Watch yields events for keys within this namespace.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	w, ok := s.innerFeatures.Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}

	scoped := o
	scoped.Prefix = s.prefix + o.Prefix
	if len(o.Keys) > 0 {
		scoped.Keys = s.prefixKeys(o.Keys)
	}
	inner := w.Watch(ctx, scoped)

	return func(yield func(iqkvs.Event, error) bool) {

		advance3, finish3 := sequtil.Pull2(inner)
		defer finish3()
		for {
			e, err, available3 := advance3()
			if !available3 {
				break
			}

			if err != nil {
				yield(iqkvs.Event{}, err)
				return
			}
			if e.Key != "" {
				stripped, ok := s.strip(e.Key)
				if !ok {
					continue
				}
				e.Key = stripped
			}
			if !yield(e, nil) {
				return
			}

		}
		finish3(

		// Bytes reports that the size of this namespace is unknown.
		//
		// A backend that can count the keys under a prefix cannot generally weigh them,
		// and reporting the whole backend's size would be reporting somebody else's
		// data. The descriptor drops the exact-size capability accordingly.
		)

	}
}

func (s *Store) Bytes(context.Context) (int64, error) { return -1, nil }

// Len returns the number of entries in this namespace.
func (s *Store) Len(ctx context.Context) (int64, error) {
	pc, ok := s.innerFeatures.PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return pc.LenPrefix(ctx, s.prefix)
}

// LenPrefix counts the keys in this namespace beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	pc, ok := s.innerFeatures.PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return pc.LenPrefix(ctx, s.prefix+prefix)
}

// DeletePrefix removes every key in this namespace beginning with prefix.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	pd, ok := s.innerFeatures.PrefixDeleter()
	if !ok {
		return s.unsupported(iqkvs.OpDelete)
	}
	return pd.DeletePrefix(ctx, s.prefix+prefix)
}

// Clear removes everything in this namespace, and nothing outside it.
//
// This is the operation most likely to be implemented carelessly and most
// destructive when it is. A namespaced clear that fell through to the backend's
// own would empty every other namespace sharing it, immediately and silently.
func (s *Store) Clear(ctx context.Context) error {
	if pd, ok := s.innerFeatures.PrefixDeleter(); ok {
		return pd.DeletePrefix(ctx, s.prefix)
	}

	sc, hasScan := iqkvs.ScannerOf(s.innerFeatures)
	bw, hasBatch := s.innerFeatures.BatchWriter()
	if hasScan && hasBatch {
		// Enumerate and delete. Slower than the backend's own clear by a wide
		// margin, and the only correct answer when the backend cannot delete a
		// prefix.
		var keys []string

		advance4, finish4 := sequtil.Pull2(sc.Keys(ctx, iqkvs.ScanOptions{Prefix: s.prefix, Unbounded: true}))
		defer finish4()
		for {
			key, err, available4 := advance4()
			if !available4 {
				break
			}

			if err != nil {
				return err
			}
			keys = append(keys, key)

		}
		finish4()

		if len(keys) == 0 {
			return nil
		}
		return bw.DeleteMany(ctx, keys)
	}

	if s.opts.AllowFlush {
		if c, ok := s.innerFeatures.Clearer(); ok {
			return c.Clear(ctx)
		}
	}
	return s.unsupported(iqkvs.OpClear)
}

// Flush forces buffered writes to their declared durability.
func (s *Store) Flush(ctx context.Context) error {
	f, ok := s.innerFeatures.Flusher()
	if !ok {
		return s.unsupported(iqkvs.OpFlush)
	}
	return f.Flush(ctx)
}

// Ping reports whether the backend responds.
func (s *Store) Ping(ctx context.Context) error {
	p, ok := s.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// Stats returns the inner store's counters.
//
// They describe the whole backend, not this namespace: a prefixed store has no
// counters of its own, and inventing some would mean counting operations rather
// than measuring anything.
func (s *Store) Stats() iqkvs.Stats {
	st, ok := s.innerFeatures.Statser()
	if !ok {
		return iqkvs.Stats{}
	}
	return st.Stats()
}

// Txn runs fn within a transaction of the store underneath, with every key the
// transaction touches scoped to this namespace.
//
// A prefixed store can keep this capability where it has to drop others,
// because a transaction is expressed entirely in keys and a key is exactly what
// this wrapper rewrites. Nothing about the isolation changes: the backend
// decides that, and it is describing the same operations under different names.
// Until this existed the wrapper forwarded the capability in its descriptor and
// implemented no method for it, which the first transactional driver found by
// failing the conformance suite's own consistency check.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	t, ok := s.innerFeatures.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	if fn == nil {
		return t.Txn(ctx, nil)
	}
	return t.Txn(ctx, func(tx iqkvs.Tx) error { return fn(prefixedTx{tx: tx, store: s}) })
}

// prefixedTx scopes a transaction's keys the way the store scopes its own.
//
// It is a value rather than a pointer because it holds two words and is created
// once per attempt, and a transaction may be attempted more than once.
type prefixedTx struct {
	tx    iqkvs.Tx
	store *Store
}

// Get returns the value under key, including anything this transaction has
// already written to it.
func (t prefixedTx) Get(key string) ([]byte, bool, error) {
	return t.tx.Get(t.store.key(key))
}

// Set stores value under key within the transaction.
func (t prefixedTx) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	return t.tx.Set(t.store.key(key), value, o)
}

// Delete removes key within the transaction.
func (t prefixedTx) Delete(key string) error {
	return t.tx.Delete(t.store.key(key))
}

func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op, Driver: s.desc.Driver, Kind: iqkvs.KindUnsupported,
		Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
	}
}

// opErr is an enumeration's error of the given kind.
func (s *Store) opErr(kind iqkvs.ErrorKind, err error) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpScan, Driver: s.desc.Driver, Kind: kind,
		Retry: iqkvs.RetryNever, Err: err,
	}
}
