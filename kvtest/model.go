package kvtest

import (
	"context"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/maputil"
	"github.com/iqhive/iqkvs/internal/sliceutil"
)

// Model is a reference implementation of every operation in the portable
// contract.
//
// It exists to be obviously correct rather than fast: one mutex, one map, no
// concurrency cleverness, and a controllable clock. Differential testing runs
// the same operations against a real store and against this, and any
// disagreement is a defect in the store, because this is short enough to read
// and check by eye.
//
// It must never import an engine, and a test asserts that: an oracle that
// shares code with the thing it checks agrees with it about the bugs too.
type Model struct {
	mu    sync.Mutex
	data  map[string]modelEntry
	rev   uint64
	clock ClockControl

	watchers map[int]*modelWatcher
	nextSub  int

	closed bool
	stats  iqkvs.Stats

	// instance distinguishes version tokens from those of another Model, so
	// that using a token with the wrong store is rejected rather than
	// misinterpreted. It is random rather than a counter, because a counter
	// would be package-level mutable state, and because two processes must not
	// agree on it either.
	instance uint64
}

type modelEntry struct {
	value   string
	rev     uint64
	expires time.Time // the zero time means no expiry
}

// NewModel returns an empty reference store using the given clock. A nil clock
// means real time.
func NewModel(clock ClockControl) *Model {
	if clock == nil {
		clock = realClock{}
	}
	return &Model{
		data:     map[string]modelEntry{},
		clock:    clock,
		watchers: map[int]*modelWatcher{},
		instance: rand.Uint64(),
	}
}

// Descriptor describes the model. What it claims, it implements natively and
// exactly.
//
// It claims no resumable enumeration, because it could not keep one: no
// portable call hands out a cursor, so the one a caller holds came from
// somewhere else, and a resumption of a snapshot enumeration would need the
// history of every key since the first half began, which the model does not
// keep. It used to claim one, accept any cursor and begin the walk again from
// the start, which a caller resuming could not tell from the page it had asked
// for; it refuses a cursor now, as its descriptor says it must.
func (m *Model) Descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter |
		iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan |
		iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev | iqkvs.CapLen |
		iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes | iqkvs.CapClear |
		iqkvs.CapFlush | iqkvs.CapTxn | iqkvs.CapView | iqkvs.CapImage |
		iqkvs.CapEmptyKey | iqkvs.CapBinaryKey | iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}

	return iqkvs.Descriptor{
		Driver:          "kvtest",
		Implementation:  "model",
		Profile:         iqkvs.ProfileVolatileKV,
		Capabilities:    caps,
		Support:         support,
		Probed:          true,
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.Serializable,
		Retention:       iqkvs.NoEviction,
		Durability:      iqkvs.ProcessLocal,
		Consistency:     iqkvs.ProcessLinearizable,
		Atomicity:       iqkvs.MultiKey,
		Ordering:        iqkvs.Bytewise,
		Expiration:      iqkvs.NativeExact,
		TTL:             iqkvs.TTLDescriptor{Resolution: time.Nanosecond},
		Scan:            iqkvs.ScanDescriptor{Ordered: true, Snapshot: true},
		Watch: iqkvs.WatchDescriptor{
			Tier:         iqkvs.WatchCompleteWhileConnected,
			ValueBearing: true,
			PrevBearing:  true,
		},
	}
}

// --- reads -----------------------------------------------------------------

// Get returns the value stored under key.
func (m *Model) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := m.check(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stats.Gets++
	e, ok := m.live(key)
	if !ok {
		m.stats.Misses++
		return nil, false, nil
	}
	m.stats.Hits++
	// A copy: the caller owns what Get returns, and the model must not be
	// mutable through a value it handed out.
	return []byte(e.value), true, nil
}

// GetString returns the value as a string.
func (m *Model) GetString(ctx context.Context, key string) (string, bool, error) {
	if err := m.check(ctx, iqkvs.OpGet); err != nil {
		return "", false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.live(key)
	if !ok {
		return "", false, nil
	}
	return e.value, true, nil
}

// Append appends the value to dst.
func (m *Model) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if err := m.check(ctx, iqkvs.OpGet); err != nil {
		return dst, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.live(key)
	if !ok {
		return dst, false, nil
	}
	return append(dst, e.value...), true, nil
}

// View calls fn with the value, borrowed for the duration of the call.
func (m *Model) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := m.check(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	m.mu.Lock()
	e, ok := m.live(key)
	value := e.value
	m.mu.Unlock()

	if !ok {
		return false, nil
	}
	// The callback runs outside the lock: a callback that called back into the
	// store would otherwise deadlock, and a caller cannot be expected to know
	// that. The borrowed slice is a fresh copy here, which is stricter than the
	// contract requires and keeps the model simple.
	return true, fn([]byte(value))
}

// Exists reports whether key is present.
func (m *Model) Exists(ctx context.Context, key string) (bool, error) {
	if err := m.check(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.live(key)
	return ok, nil
}

// GetVersioned returns the value with its version.
func (m *Model) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := m.check(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.live(key)
	if !ok {
		return iqkvs.VersionedValue{}, false, nil
	}
	return iqkvs.VersionedValue{
		Value:     []byte(e.value),
		Version:   m.version(e.rev),
		ExpiresAt: e.expires,
	}, true, nil
}

// Revision returns the key's revision.
func (m *Model) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := m.check(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.live(key)
	if !ok {
		return 0, false, nil
	}
	return e.rev, true, nil
}

// Expiration returns the key's expiry state.
func (m *Model) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := m.check(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.live(key)
	if !ok {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationMissing}, nil
	}
	if e.expires.IsZero() {
		return iqkvs.ExpirationInfo{State: iqkvs.ExpirationPersistent}, nil
	}
	return iqkvs.ExpirationInfo{
		State:     iqkvs.ExpirationScheduled,
		Remaining: e.expires.Sub(m.clock.Now()),
		ExpiresAt: e.expires,
		Precision: time.Nanosecond,
	}, nil
}

// --- writes ----------------------------------------------------------------

// Set stores value under key without an expiry.
func (m *Model) Set(ctx context.Context, key string, value []byte) error {
	return m.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{})
}

// SetString stores value under key without an expiry.
func (m *Model) SetString(ctx context.Context, key, value string) error {
	return m.write(ctx, iqkvs.OpSet, key, []byte(value), iqkvs.WriteOptions{})
}

// SetTTL stores value under key with an expiry.
func (m *Model) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return err
	}
	return m.write(ctx, iqkvs.OpSet, key, value, iqkvs.WriteOptions{TTL: ttl})
}

func (m *Model) write(ctx context.Context, op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := m.check(ctx, op); err != nil {
		return err
	}
	if o.TTL < 0 {
		return iqkvs.ValidateTTL(o.TTL)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.put(key, string(value), o)
	return nil
}

// put stores a value. The caller holds the lock.
func (m *Model) put(key, value string, o iqkvs.WriteOptions) modelEntry {
	prev, existed := m.live(key)

	expires := time.Time{}
	switch {
	case o.TTL > 0:
		expires = m.clock.Now().Add(o.TTL)
	case o.PreserveTTL && existed:
		expires = prev.expires
	}

	m.rev++
	e := modelEntry{value: value, rev: m.rev, expires: expires}
	m.data[key] = e
	m.stats.Sets++

	m.publish(iqkvs.Event{
		Type:    iqkvs.EventPut,
		Key:     key,
		Value:   []byte(value),
		Prev:    prevBytes(prev, existed),
		Version: m.version(e.rev),
		Time:    m.clock.Now(),
	})
	return e
}

func prevBytes(e modelEntry, existed bool) []byte {
	if !existed {
		return nil
	}
	return []byte(e.value)
}

// Delete removes key.
func (m *Model) Delete(ctx context.Context, key string) error {
	if err := m.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.remove(key)
	return nil
}

// remove deletes a key and notifies watchers that it was deleted. The caller
// holds the lock. Expiry has its own path, in Sweep, because expiring and
// deleting mean different things to a subscriber.
func (m *Model) remove(key string) {
	prev, existed := m.live(key)
	delete(m.data, key)
	if !existed {
		return
	}
	m.stats.Deletes++
	m.rev++
	m.publish(iqkvs.Event{
		Type:    iqkvs.EventDelete,
		Key:     key,
		Prev:    []byte(prev.value),
		Version: m.version(m.rev),
		Time:    m.clock.Now(),
	})
}

// Create stores value only if the key does not exist.
func (m *Model) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := m.check(ctx, iqkvs.OpCreate); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.live(key); exists {
		return false, nil
	}
	m.put(key, string(value), o)
	return true, nil
}

// Replace stores value only if the key already exists.
func (m *Model) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := m.check(ctx, iqkvs.OpReplace); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.live(key); !exists {
		return false, nil
	}
	m.put(key, string(value), o)
	return true, nil
}

// CompareAndSwap replaces the value if the version matches.
func (m *Model) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := m.check(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	if o.TTL < 0 {
		return false, iqkvs.Version{}, iqkvs.ValidateTTL(o.TTL)
	}
	rev, err := m.parseVersion(expected)
	if err != nil {
		return false, iqkvs.Version{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)
	switch {
	case expected.IsZero():
		// The zero version means "I expect this key not to exist".
		if exists {
			return false, iqkvs.Version{}, nil
		}
	case !exists || e.rev != rev:
		return false, iqkvs.Version{}, nil
	}

	next := m.put(key, string(replacement), o)
	return true, m.version(next.rev), nil
}

// CompareAndDelete removes the key if the version matches.
func (m *Model) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := m.check(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	rev, err := m.parseVersion(expected)
	if err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)
	if !exists || e.rev != rev {
		return false, nil
	}
	m.remove(key)
	return true, nil
}

// CompareAndSwapValue replaces the value if the current value matches.
func (m *Model) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := m.check(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	if o.TTL < 0 {
		return false, iqkvs.ValidateTTL(o.TTL)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)
	// An absent key matches no old value, including an empty one: otherwise
	// "replace the empty value" would silently create keys.
	if !exists || e.value != string(old) {
		return false, nil
	}
	m.put(key, string(replacement), o)
	return true, nil
}

// Swap stores value and returns the previous one.
// A negative time to live is refused rather than stored, as it is on Create,
// Replace and the batches. put reads anything that is not positive as no expiry
// at all, so a time to live computed from a deadline that has passed, which is
// how a caller writes one by accident, made a permanent entry out of a write
// that meant the opposite. The reference model is what other stores are
// compared against, so its answer here decides what "correct" means.
func (m *Model) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := m.check(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	if o.TTL < 0 {
		return nil, false, iqkvs.ValidateTTL(o.TTL)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	prev, existed := m.live(key)
	m.put(key, string(value), o)
	if !existed {
		return nil, false, nil
	}
	return []byte(prev.value), true, nil
}

// Touch sets a new expiry on an existing key.
func (m *Model) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := m.check(ctx, iqkvs.OpTouch); err != nil {
		return false, err
	}
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)
	if !exists {
		return false, nil
	}
	e.expires = m.clock.Now().Add(ttl)
	m.data[key] = e
	return true, nil
}

// Persist removes a key's expiry.
func (m *Model) Persist(ctx context.Context, key string) (bool, error) {
	if err := m.check(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)
	if !exists {
		return false, nil
	}
	e.expires = time.Time{}
	m.data[key] = e
	return true, nil
}

// GetAndTouch reads a value and sets a new expiry.
func (m *Model) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := m.check(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)
	if !exists {
		return nil, false, nil
	}
	e.expires = m.clock.Now().Add(ttl)
	m.data[key] = e
	return []byte(e.value), true, nil
}

// Increment adds delta to the value under key.
func (m *Model) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := m.check(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, iqkvs.ValidateTTL(ttl)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	e, exists := m.live(key)

	var current int64
	if exists {
		parsed, err := parseCounter(e.value)
		if err != nil {
			return 0, err
		}
		current = parsed
	}

	next, err := addChecked(current, delta)
	if err != nil {
		// The stored value is left as it was: an overflow must not destroy the
		// counter it failed to advance.
		return 0, err
	}

	o := iqkvs.WriteOptions{PreserveTTL: true}
	if !exists && ttl > 0 {
		// An expiry on increment applies only when this call creates the key.
		o = iqkvs.WriteOptions{TTL: ttl}
	}
	m.put(key, strconv.FormatInt(next, 10), o)
	return next, nil
}

// parseCounter reads the portable counter encoding: canonical decimal text.
func parseCounter(s string) (int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, iqkvs.ErrNotAnInteger
	}
	// Canonical form only. "007" and "+7" parse as seven, but accepting them
	// would mean a value that round-trips differently from how it arrived.
	if strconv.FormatInt(v, 10) != s {
		return 0, iqkvs.ErrNotAnInteger
	}
	return v, nil
}

func addChecked(a, delta int64) (int64, error) {
	sum := a + delta
	// Overflow happened if the operands share a sign that the result does not.
	if (a > 0 && delta > 0 && sum < 0) || (a < 0 && delta < 0 && sum >= 0) {
		return 0, iqkvs.ErrOverflow
	}
	return sum, nil
}

// --- batches ---------------------------------------------------------------

// GetMany reads several keys.
func (m *Model) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := m.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stats.Batches++
	m.stats.BatchKeys += uint64(len(keys))
	for _, k := range keys {
		e, ok := m.live(k)
		r := iqkvs.GetResult{Key: k, Found: ok}
		if ok {
			r.Value = []byte(e.value)
		}
		dst = append(dst, r)
	}
	return dst, nil
}

// SetMany stores several items.
func (m *Model) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := m.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	for _, it := range items {
		if it.TTL < 0 {
			return iqkvs.ValidateTTL(it.TTL)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, it := range items {
		m.put(it.Key, string(it.Value), iqkvs.WriteOptions{TTL: it.TTL})
	}
	return nil
}

// DeleteMany removes several keys.
func (m *Model) DeleteMany(ctx context.Context, keys []string) error {
	if err := m.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		m.remove(k)
	}
	return nil
}

// AtomicSetMany stores every item or none.
func (m *Model) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	// The model holds one lock for the whole batch, so it is already
	// indivisible; validation happens before any write so a rejected batch
	// changes nothing.
	return m.SetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none.
func (m *Model) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return m.DeleteMany(ctx, keys)
}

// --- enumeration -----------------------------------------------------------

// Scan yields entries matching o.
func (m *Model) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	if err := m.check(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := o.Validate(); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := m.refuseScan(o); err != nil {
		return iqkvs.ScanError(err)
	}
	entries := m.snapshotFor(o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for _, e := range entries {
			if !yield(e, nil) {
				return
			}
		}
	}
}

// Keys yields the keys matching o.
func (m *Model) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	if err := m.check(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := o.Validate(); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := m.refuseScan(o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	o.Values = false
	entries := m.snapshotFor(o)
	return func(yield func(string, error) bool) {
		for _, e := range entries {
			if !yield(e.Key, nil) {
				return
			}
		}
	}
}

// NewIterator returns an iterator over entries matching o.
//
// A walk the descriptor does not offer is refused here, as the error, and not
// handed back inside an iterator that reports it from Err once Next has
// returned false. Refusing at creation is what [iqkvs.IteratorScanner] offers
// over a sequence, and a caller who tests the error for
// [iqkvs.ErrUnsupported] to fall back would otherwise take the empty iterator
// for an empty answer.
func (m *Model) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := m.check(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if err := m.refuseScan(o); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(m.Scan(ctx, o)), nil
}

// refuseScan reports the error owed to a caller who has asked an enumeration
// for a walk the model's descriptor does not offer, and nil when the walk can
// be served.
//
// Scan, Keys and NewIterator each ask it, because they are three doors onto
// one walk and a refusal standing at one of them is not a refusal. It is
// judged against the descriptor rather than written out walk by walk, so that
// what the model refuses and what it publishes are one answer: a range or a
// reverse walk without an ordered scan, a consistent walk without
// [iqkvs.CapConsistentScan], and a cursor without a resumable enumeration.
// The descriptor offers an ordered scan and a consistent one, so today a
// cursor is the only walk refused; see [Model.Descriptor].
func (m *Model) refuseScan(o iqkvs.ScanOptions) error {
	d := m.Descriptor()
	ordered := d.Capabilities.Has(iqkvs.CapOrderedScan) && d.Scan.Ordered
	switch {
	case !ordered && (o.Start != "" || o.End != "" || o.Direction == iqkvs.Reverse),
		o.Consistent && !d.Capabilities.Has(iqkvs.CapConsistentScan),
		o.Cursor != "" && !d.Scan.Resumable:
		return &iqkvs.OpError{
			Operation: iqkvs.OpScan, Driver: "kvtest", Kind: iqkvs.KindUnsupported,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
		}
	}
	return nil
}

// snapshotFor materialises the matching entries under the lock, so that the
// enumeration observes one point in time however slowly it is consumed.
func (m *Model) snapshotFor(o iqkvs.ScanOptions) []iqkvs.ScanEntry {
	m.mu.Lock()
	defer m.mu.Unlock()

	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		if _, ok := m.live(k); !ok {
			continue
		}
		if o.Prefix != "" && !hasPrefix(k, o.Prefix) {
			continue
		}
		if o.Start != "" && k < o.Start {
			continue
		}
		if o.End != "" && k >= o.End {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if o.Direction == iqkvs.Reverse {
		slices.Reverse(keys)
	}
	if !o.Unbounded && o.Limit > 0 && len(keys) > o.Limit {
		keys = keys[:o.Limit]
	}

	out := make([]iqkvs.ScanEntry, 0, len(keys))
	for _, k := range keys {
		e := m.data[k]
		entry := iqkvs.ScanEntry{Key: k, Version: m.version(e.rev), ExpiresAt: e.expires}
		if o.Values {
			entry.Value = []byte(e.value)
		}
		out = append(out, entry)
	}
	return out
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// DeletePrefix removes every key beginning with prefix.
func (m *Model) DeletePrefix(ctx context.Context, prefix string) error {
	if err := m.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range sliceutil.Sorted(maputil.Keys(m.data)) {
		if hasPrefix(k, prefix) {
			m.remove(k)
		}
	}
	return nil
}

// LenPrefix counts the keys beginning with prefix.
func (m *Model) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if err := m.check(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var n int64
	for k := range m.data {
		if _, ok := m.live(k); ok && hasPrefix(k, prefix) {
			n++
		}
	}
	return n, nil
}

// --- size and lifecycle ----------------------------------------------------

// Len returns the number of live entries.
func (m *Model) Len(ctx context.Context) (int64, error) {
	if err := m.check(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var n int64
	for k := range m.data {
		if _, ok := m.live(k); ok {
			n++
		}
	}
	return n, nil
}

// Bytes returns the size of the live entries, which is not the size of what is
// held.
//
// An entry whose deadline has passed and which [Model.Sweep] has not reached is
// invisible here, as it is to [Model.Len], and it is still counted by
// [Model.Stats] and by [iqkvs.Stats.KeyBytes], which is the physical view.
// [iqkvs.Sizer] does not say which of the two it wants, so this answers the
// visible one and says so rather than leaving a reader of the oracle to find
// out from a difference.
func (m *Model) Bytes(ctx context.Context) (int64, error) {
	if err := m.check(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var n int64
	for k := range m.data {
		if e, ok := m.live(k); ok {
			n += int64(len(k) + len(e.value))
		}
	}
	return n, nil
}

// Clear removes everything.
func (m *Model) Clear(ctx context.Context) error {
	if err := m.check(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.data = map[string]modelEntry{}
	m.rev++
	// No sequence of individual events describes wholesale replacement, so
	// subscribers are told to rebuild rather than given a delete per key.
	m.publish(iqkvs.Event{Type: iqkvs.EventReset, Time: m.clock.Now()})
	return nil
}

// Sweep removes expired entries and notifies watchers of each.
//
// The model enforces expiry on read, so an expired entry is already invisible
// without this. Sweeping exists because a real engine reclaims expired entries
// in the background and emits an expiry event when it does, and a test that
// wants to observe that behaviour needs a way to make it happen at a known
// moment rather than whenever a sweeper happens to run.
//
// It returns the number of entries reclaimed.
func (m *Model) Sweep() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	var expired []string
	for k, e := range m.data {
		if m.expired(e) {
			expired = append(expired, k)
		}
	}
	slices.Sort(expired)

	for _, k := range expired {
		// Bypass live(), which already treats these as absent.
		prev := m.data[k]
		delete(m.data, k)
		m.rev++
		m.stats.Expired++
		m.publish(iqkvs.Event{
			Type:    iqkvs.EventExpire,
			Key:     k,
			Prev:    []byte(prev.value),
			Version: m.version(m.rev),
			Time:    m.clock.Now(),
		})
	}
	return len(expired)
}

// Flush is a no-op: the model holds everything in memory, so a write is
// durable to exactly the extent it will ever be as soon as it returns.
func (m *Model) Flush(ctx context.Context) error { return m.check(ctx, iqkvs.OpFlush) }

// Ping reports whether the store is usable.
func (m *Model) Ping(ctx context.Context) error { return m.check(ctx, iqkvs.OpPing) }

// Stats returns the model's counters.
func (m *Model) Stats() iqkvs.Stats {
	m.mu.Lock()
	defer m.mu.Unlock()

	s := m.stats
	s.ReadAccounting = true
	// Entries is the physical count, which is what [iqkvs.Stats.Entries] says it
	// is: an entry whose deadline has passed and which no sweep has reached is
	// invisible to every operation and is still occupying its slot. This counted
	// what [Model.live] admits, so the model's Entries was its Len under another
	// name and the one implementation in this module that disagreed with the
	// field was the one a driver author checks their store against.
	// TestTheModelCountsExpiredEntriesInStatsAndNotInLen holds the two apart.
	s.Entries = int64(len(m.data))
	// The byte totals take the physical view too, for the same reason and with
	// the same consequence if they do not. They counted what [Model.live]
	// admits, so a model holding a hundred entries whose deadlines had passed
	// reported a hundred slots and no bytes at all, while every memory store
	// reports both: an entry that no sweep has reached is invisible and its key
	// and its value are still in memory. A driver author checking their store
	// against this oracle would have been told their accounting was wrong when
	// it was right. [iqkvs.Stats.KeyBytes] says which view the fields take.
	// TestTheModelCountsAnExpiredEntrysBytesUntilItIsSwept holds it.
	for k, e := range m.data {
		s.KeyBytes += int64(len(k))
		s.ValueBytes += int64(len(e.value))
	}
	s.Watchers = int64(len(m.watchers))
	if s.Sets+s.Deletes > 0 {
		s.ObservedReadWriteRatio = float64(s.Gets) / float64(s.Sets+s.Deletes)
	}
	return s
}

// Close releases the model's resources and ends every subscription.
func (m *Model) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil
	}
	m.closed = true
	for _, w := range m.watchers {
		w.close()
	}
	m.watchers = map[int]*modelWatcher{}
	return nil
}

// --- transactions ----------------------------------------------------------

// Txn runs fn within a transaction.
//
// The model takes the simplest correct approach: hold the lock for the whole
// transaction, so it is serializable by construction. That makes it a poor
// model of how a real engine achieves the same thing, and a perfect model of
// what the result must look like, which is what an oracle is for.
func (m *Model) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	if err := m.check(ctx, iqkvs.OpTxn); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Work on a copy so that a failed transaction leaves nothing behind.
	staged := maps.Clone(m.data)
	tx := &modelTx{m: m, data: staged}

	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	m.data = staged
	for _, ev := range tx.events {
		m.publish(ev)
	}
	return nil
}

type modelTx struct {
	m      *Model
	data   map[string]modelEntry
	events []iqkvs.Event
}

// Get returns the value under key, including anything this transaction wrote.
func (t *modelTx) Get(key string) ([]byte, bool, error) {
	e, ok := t.data[key]
	if !ok || t.m.expired(e) {
		return nil, false, nil
	}
	return []byte(e.value), true, nil
}

// Set stores a value within the transaction.
func (t *modelTx) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if o.TTL < 0 {
		return iqkvs.ValidateTTL(o.TTL)
	}
	prev, existed := t.data[key]
	if existed && t.m.expired(prev) {
		// An expired entry is an absent one, which Get inside this transaction
		// already answers and this did not: a preserving write over a key whose
		// deadline had passed copied that deadline, so the transaction
		// committed a value that was invisible the moment it landed. The model
		// is the oracle the fuzzing compares a driver against, so a correct
		// driver disagreed with it here.
		existed = false
	}
	expires := time.Time{}
	switch {
	case o.TTL > 0:
		expires = t.m.clock.Now().Add(o.TTL)
	case o.PreserveTTL && existed:
		expires = prev.expires
	}
	t.m.rev++
	t.data[key] = modelEntry{value: string(value), rev: t.m.rev, expires: expires}
	t.events = append(t.events, iqkvs.Event{
		Type:    iqkvs.EventPut,
		Key:     key,
		Value:   append([]byte(nil), value...),
		Version: t.m.version(t.m.rev),
		Time:    t.m.clock.Now(),
	})
	return nil
}

// Delete removes a key within the transaction.
func (t *modelTx) Delete(key string) error {
	// An expired entry is already absent, so removing it changes nothing a
	// subscriber can observe and publishing a removal would tell one that a
	// value it never saw has gone.
	if prev, existed := t.data[key]; existed && !t.m.expired(prev) {
		delete(t.data, key)
		t.m.rev++
		t.events = append(t.events, iqkvs.Event{
			Type: iqkvs.EventDelete, Key: key,
			Version: t.m.version(t.m.rev), Time: t.m.clock.Now(),
		})
	}
	return nil
}

// --- images ----------------------------------------------------------------

type modelImage struct {
	Magic   string
	Version int
	Entries []modelImageEntry
}

type modelImageEntry struct {
	Key     string
	Value   string
	Rev     uint64
	Expires time.Time
}

const modelImageMagic = "kvtest.model.image"

// SaveImage writes the model's contents.
func (m *Model) SaveImage(ctx context.Context, w io.Writer) error {
	if err := m.check(ctx, iqkvs.OpSaveImage); err != nil {
		return err
	}
	m.mu.Lock()
	img := modelImage{Magic: modelImageMagic, Version: 1}
	for _, k := range sliceutil.Sorted(maputil.Keys(m.data)) {
		if e, ok := m.live(k); ok {
			img.Entries = append(img.Entries, modelImageEntry{
				Key: k, Value: e.value, Rev: e.rev, Expires: e.expires,
			})
		}
	}
	m.mu.Unlock()

	return gob.NewEncoder(w).Encode(img)
}

// LoadImage replaces the model's contents.
func (m *Model) LoadImage(ctx context.Context, r io.Reader) error {
	if err := m.check(ctx, iqkvs.OpLoadImage); err != nil {
		return err
	}

	var img modelImage
	// Decoded fully before anything changes: a corrupt image must leave the
	// store exactly as it was.
	if err := gob.NewDecoder(r).Decode(&img); err != nil {
		return errors.Join(iqkvs.ErrCorrupt, err)
	}
	if img.Magic != modelImageMagic {
		return iqkvs.ErrCorrupt
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	next := make(map[string]modelEntry, len(img.Entries))
	for _, e := range img.Entries {
		m.rev++
		next[e.Key] = modelEntry{value: e.Value, rev: m.rev, expires: e.Expires}
	}
	m.data = next
	m.publish(iqkvs.Event{Type: iqkvs.EventReset, Time: m.clock.Now()})
	return nil
}

// --- internals -------------------------------------------------------------

// live returns the entry for a key if it exists and has not expired. The caller
// holds the lock.
//
// Expiry is enforced on read and does not delete: an expired entry is invisible
// immediately, whatever a background reclaimer has or has not got to yet, which
// is what "expired is the same as absent" means.
func (m *Model) live(key string) (modelEntry, bool) {
	e, ok := m.data[key]
	if !ok || m.expired(e) {
		return modelEntry{}, false
	}
	return e, true
}

func (m *Model) expired(e modelEntry) bool {
	return !e.expires.IsZero() && !m.clock.Now().Before(e.expires)
}

// version builds a token that only this instance will accept.
func (m *Model) version(rev uint64) iqkvs.Version {
	token := make([]byte, 16)
	binary.BigEndian.PutUint64(token[:8], m.instance)
	binary.BigEndian.PutUint64(token[8:], rev)
	return iqkvs.Version{Driver: "kvtest", Token: token}
}

// parseVersion decodes a token, rejecting one that belongs to another store.
func (m *Model) parseVersion(v iqkvs.Version) (uint64, error) {
	if v.IsZero() {
		return 0, nil
	}
	if v.Driver != "kvtest" || len(v.Token) != 16 {
		return 0, iqkvs.ErrInvalidVersion
	}
	if binary.BigEndian.Uint64(v.Token[:8]) != m.instance {
		// A token from another instance. Accepting it would let a
		// compare-and-swap succeed against a store the caller never read.
		return 0, iqkvs.ErrInvalidVersion
	}
	return binary.BigEndian.Uint64(v.Token[8:]), nil
}

// check rejects a nil or cancelled context and a closed store.
func (m *Model) check(ctx context.Context, op iqkvs.Operation) error {
	if ctx == nil {
		return &iqkvs.OpError{
			Operation: op, Driver: "kvtest", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return &iqkvs.OpError{
			Operation: op, Driver: "kvtest", Kind: iqkvs.KindClosed,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrClosed,
		}
	}
	return nil
}

// Equal reports whether two models hold the same live entries, ignoring
// revisions, which are an implementation detail.
func (m *Model) Equal(other *Model) bool {
	a, b := m.contents(), other.contents()
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || v != w {
			return false
		}
	}
	return true
}

func (m *Model) contents() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]string, len(m.data))
	for k := range m.data {
		if e, ok := m.live(k); ok {
			out[k] = e.value
		}
	}
	return out
}

// Dump returns the live contents, for a test that wants to compare states.
func (m *Model) Dump() map[string]string { return m.contents() }
