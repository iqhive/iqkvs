package kvtest

import (
	"context"
	"io"
	"time"

	"github.com/iqhive/iqkvs"
)

// FakeOptions configure a fake store.
type FakeOptions struct {
	// Clock controls time. A nil clock means real time.
	Clock ClockControl

	// Withhold names capabilities the fake refuses to perform.
	//
	// This is the point of the fake: real backends differ in what they can do,
	// and code that must work against all of them needs a way to be tested
	// against a store that cannot do everything. A withheld capability
	// disappears from the descriptor and the feature set, and its methods
	// return an unsupported error, so all three views agree.
	//
	// A qualifier has no method of its own, so withholding one refuses the
	// part of an enumeration it covers, as the memory engines and drivers that
	// enumerate without it do: without [iqkvs.CapOrderedScan] a range or
	// a reverse walk, and without [iqkvs.CapConsistentScan] a consistent one.
	// The fake refuses the qualifier only after the checks the model makes
	// before any enumeration, of the context, of whether it is closed and of
	// the options, so an invalid enumeration is refused as invalid whatever it
	// asks for.
	Withhold iqkvs.Capability

	// Limits overrides the published limits, so that a caller's handling of an
	// oversized key or value can be tested without a backend that has one.
	Limits *iqkvs.Limits

	// Consistency, Durability and Retention override the corresponding
	// descriptor fields, so that a caller's requirements checking can be
	// tested against a store that falls short.
	Consistency iqkvs.Consistency
	Durability  iqkvs.Durability
	Retention   iqkvs.Retention
}

// Fake is a store whose behaviour is exact and whose capabilities are
// configurable.
//
// It is the reference model with the ability to refuse things. Where the model
// answers "what should a correct store do", the fake answers "what does my code
// do against a store that cannot do this".
type Fake struct {
	model *Model
	opts  FakeOptions
	desc  iqkvs.Descriptor
}

// NewFake returns a fake store.
func NewFake(o FakeOptions) *Fake {
	m := NewModel(o.Clock)
	f := &Fake{model: m, opts: o}

	d := m.Descriptor().Clone()
	d.Implementation = "fake"
	d.Capabilities &^= o.Withhold
	for c := range d.Support {
		if c&o.Withhold != 0 {
			delete(d.Support, c)
		}
	}
	if o.Limits != nil {
		d.Limits = *o.Limits
	}
	if o.Consistency != iqkvs.ConsistencyUnknown {
		d.Consistency = o.Consistency
	}
	if o.Durability != iqkvs.DurabilityUnknown {
		d.Durability = o.Durability
	}
	if o.Retention != iqkvs.RetentionUnknown {
		d.Retention = o.Retention
	}
	// A fake that withholds a capability and keeps the model's claims about it
	// publishes the descriptor the driver report's sixth item refuses: that keys
	// expire in a store where none will, or that notifications carry values in
	// a store that sends none. It withheld the watch and the scan that way
	// until the wrapper gate ran over it, and a gate whose own inner store is
	// dishonest decides nothing about the wrappers above it.
	d = iqkvs.ApplyRebuild(d, iqkvs.Rebuild{Wrapper: "fake", Drop: o.Withhold})
	f.desc = d
	return f
}

// Descriptor returns the fake's description of itself.
func (f *Fake) Descriptor() iqkvs.Descriptor { return f.desc }

// Features returns the fake's optional interfaces, with the withheld ones
// removed, so that a caller consulting the feature set sees the same store the
// descriptor describes.
//
// The interfaces are the fake's own, as [iqkvs.FeatureSetOf] prescribes for
// anything standing in front of another store. They used to be the model's,
// so a caller reaching the enumeration through the feature set, as the
// conformance suite does, was handed the model's scanner, which knows nothing
// of what the fake withholds, and a string, or a value with an expiry, written
// through it skipped the limits [Fake.Set] applies.
func (f *Fake) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(f).Without(f.opts.Withhold)
}

// Model returns the underlying reference model, for a test that wants to
// inspect or manipulate the fake's contents directly.
func (f *Fake) Model() *Model { return f.model }

// refuse returns the error a withheld capability produces.
func (f *Fake) refuse(op iqkvs.Operation, c iqkvs.Capability) error {
	if f.opts.Withhold&c == 0 {
		return nil
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "kvtest", Kind: iqkvs.KindUnsupported,
		Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
	}
}

// validate applies the configured limits before doing any work, the way a
// driver validates before spending a round trip.
func (f *Fake) validate(op iqkvs.Operation, key string, value []byte) error {
	l := f.desc.Limits
	if l.MaxKeyBytes > 0 && len(key) > l.MaxKeyBytes {
		return &iqkvs.OpError{
			Operation: op, Driver: "kvtest", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrKeyTooLarge,
		}
	}
	if l.MaxValueBytes > 0 && len(value) > l.MaxValueBytes {
		return &iqkvs.OpError{
			Operation: op, Driver: "kvtest", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrValueTooLarge,
		}
	}
	return nil
}

// --- the portable interface, always present --------------------------------

// Get returns the value stored under key.
func (f *Fake) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return f.model.Get(ctx, key)
}

// Set stores value under key.
func (f *Fake) Set(ctx context.Context, key string, value []byte) error {
	if err := f.validate(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	return f.model.Set(ctx, key, value)
}

// GetString returns the value stored under key as a string.
func (f *Fake) GetString(ctx context.Context, key string) (string, bool, error) {
	return f.model.GetString(ctx, key)
}

// Append appends the value stored under key to dst.
func (f *Fake) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	return f.model.Append(ctx, key, dst)
}

// SetString stores value under key, within the limits [Fake.Set] applies.
func (f *Fake) SetString(ctx context.Context, key, value string) error {
	if err := f.validate(iqkvs.OpSet, key, []byte(value)); err != nil {
		return err
	}
	return f.model.SetString(ctx, key, value)
}

// Delete removes key.
func (f *Fake) Delete(ctx context.Context, key string) error { return f.model.Delete(ctx, key) }

// Close releases the fake's resources.
func (f *Fake) Close() error { return f.model.Close() }

// --- optional interfaces, refused when withheld ----------------------------

// SetTTL stores value under key with an expiry.
func (f *Fake) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := f.refuse(iqkvs.OpSet, iqkvs.CapTTL); err != nil {
		return err
	}
	if err := f.validate(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	return f.model.SetTTL(ctx, key, value, ttl)
}

// Touch sets a new expiry on an existing key.
func (f *Fake) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := f.refuse(iqkvs.OpTouch, iqkvs.CapTTL); err != nil {
		return false, err
	}
	return f.model.Touch(ctx, key, ttl)
}

// Persist removes a key's expiry.
func (f *Fake) Persist(ctx context.Context, key string) (bool, error) {
	if err := f.refuse(iqkvs.OpPersist, iqkvs.CapTTL); err != nil {
		return false, err
	}
	return f.model.Persist(ctx, key)
}

// GetAndTouch reads a value and sets a new expiry.
func (f *Fake) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if err := f.refuse(iqkvs.OpGetAndTouch, iqkvs.CapTTL); err != nil {
		return nil, false, err
	}
	return f.model.GetAndTouch(ctx, key, ttl)
}

// Expiration returns the key's expiry state.
func (f *Fake) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if err := f.refuse(iqkvs.OpExpiration, iqkvs.CapTTL); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	return f.model.Expiration(ctx, key)
}

// Exists reports whether key is present.
func (f *Fake) Exists(ctx context.Context, key string) (bool, error) {
	if err := f.refuse(iqkvs.OpExists, iqkvs.CapExists); err != nil {
		return false, err
	}
	return f.model.Exists(ctx, key)
}

// Create stores value only if the key does not exist.
func (f *Fake) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := f.refuse(iqkvs.OpCreate, iqkvs.CapConditional); err != nil {
		return false, err
	}
	return f.model.Create(ctx, key, value, o)
}

// Replace stores value only if the key already exists.
func (f *Fake) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := f.refuse(iqkvs.OpReplace, iqkvs.CapConditional); err != nil {
		return false, err
	}
	return f.model.Replace(ctx, key, value, o)
}

// GetVersioned returns the value with its version.
func (f *Fake) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := f.refuse(iqkvs.OpGet, iqkvs.CapVersion); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return f.model.GetVersioned(ctx, key)
}

// Revision returns the key's revision.
func (f *Fake) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := f.refuse(iqkvs.OpGet, iqkvs.CapVersion); err != nil {
		return 0, false, err
	}
	return f.model.Revision(ctx, key)
}

// CompareAndSwap replaces the value if the version matches.
func (f *Fake) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := f.refuse(iqkvs.OpCompareAndSwap, iqkvs.CapVersion); err != nil {
		return false, iqkvs.Version{}, err
	}
	return f.model.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes the key if the version matches.
func (f *Fake) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := f.refuse(iqkvs.OpCompareAndDelete, iqkvs.CapVersion); err != nil {
		return false, err
	}
	return f.model.CompareAndDelete(ctx, key, expected)
}

// CompareAndSwapValue replaces the value if the current value matches.
func (f *Fake) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := f.refuse(iqkvs.OpCompareAndSwap, iqkvs.CapValueCAS); err != nil {
		return false, err
	}
	return f.model.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// Increment adds delta to the value under key.
func (f *Fake) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := f.refuse(iqkvs.OpIncrement, iqkvs.CapCounter); err != nil {
		return 0, err
	}
	return f.model.Increment(ctx, key, delta, ttl)
}

// Swap stores value and returns the previous one.
func (f *Fake) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := f.refuse(iqkvs.OpSwap, iqkvs.CapSwap); err != nil {
		return nil, false, err
	}
	return f.model.Swap(ctx, key, value, o)
}

// GetMany reads several keys.
func (f *Fake) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := f.refuse(iqkvs.OpGetMany, iqkvs.CapBatch); err != nil {
		return dst, err
	}
	return f.model.GetMany(ctx, keys, dst)
}

// SetMany stores several items.
func (f *Fake) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := f.refuse(iqkvs.OpSetMany, iqkvs.CapBatch); err != nil {
		return err
	}
	return f.model.SetMany(ctx, items)
}

// DeleteMany removes several keys.
func (f *Fake) DeleteMany(ctx context.Context, keys []string) error {
	if err := f.refuse(iqkvs.OpDeleteMany, iqkvs.CapBatch); err != nil {
		return err
	}
	return f.model.DeleteMany(ctx, keys)
}

// AtomicSetMany stores every item or none.
func (f *Fake) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := f.refuse(iqkvs.OpSetMany, iqkvs.CapAtomicBatch); err != nil {
		return err
	}
	return f.model.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none.
func (f *Fake) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := f.refuse(iqkvs.OpDeleteMany, iqkvs.CapAtomicBatch); err != nil {
		return err
	}
	return f.model.AtomicDeleteMany(ctx, keys)
}

// refuseScan returns the error an enumeration asking for a withheld
// capability produces: any enumeration without CapScan, a range or a reverse
// walk without CapOrderedScan, and a consistent one without CapConsistentScan.
//
// Only CapScan was checked, so a fake withholding the order served ranges and
// reverse walks from the model, sorted, while its capability set said it had
// no ordered scan, and code that must cope with a store refusing them was
// never shown one refusing.
//
// A withheld scan capability is refused before options are inspected.
// For a supported scan, model state and option checks precede qualifier
// refusals so the error describes the earliest failing precondition.
func (f *Fake) refuseScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := f.refuse(iqkvs.OpScan, iqkvs.CapScan); err != nil {
		return err
	}
	if err := f.model.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Direction == iqkvs.Reverse || o.Start != "" || o.End != "" {
		if err := f.refuse(iqkvs.OpScan, iqkvs.CapOrderedScan); err != nil {
			return err
		}
	}
	if o.Consistent {
		return f.refuse(iqkvs.OpScan, iqkvs.CapConsistentScan)
	}
	return nil
}

// Scan yields entries matching o.
func (f *Fake) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	if err := f.refuseScan(ctx, o); err != nil {
		return iqkvs.ScanError(err)
	}
	return f.model.Scan(ctx, o)
}

// Keys yields the keys matching o.
func (f *Fake) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	if err := f.refuseScan(ctx, o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return f.model.Keys(ctx, o)
}

// NewIterator returns an iterator over entries matching o.
func (f *Fake) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := f.refuseScan(ctx, o); err != nil {
		return nil, err
	}
	return f.model.NewIterator(ctx, o)
}

// Watch yields events matching o.
func (f *Fake) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	if err := f.refuse(iqkvs.OpWatch, iqkvs.CapWatch); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return f.model.Watch(ctx, o)
}

// Len returns the number of entries.
func (f *Fake) Len(ctx context.Context) (int64, error) {
	if err := f.refuse(iqkvs.OpLen, iqkvs.CapLen); err != nil {
		return -1, err
	}
	return f.model.Len(ctx)
}

// Bytes returns the size in bytes.
func (f *Fake) Bytes(ctx context.Context) (int64, error) {
	if err := f.refuse(iqkvs.OpBytes, iqkvs.CapBytes); err != nil {
		return -1, err
	}
	return f.model.Bytes(ctx)
}

// Clear removes everything.
func (f *Fake) Clear(ctx context.Context) error {
	if err := f.refuse(iqkvs.OpClear, iqkvs.CapClear); err != nil {
		return err
	}
	return f.model.Clear(ctx)
}

// Flush forces buffered writes to their declared durability.
func (f *Fake) Flush(ctx context.Context) error {
	if err := f.refuse(iqkvs.OpFlush, iqkvs.CapFlush); err != nil {
		return err
	}
	return f.model.Flush(ctx)
}

// View calls fn with the value, borrowed for the duration of the call.
func (f *Fake) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if err := f.refuse(iqkvs.OpGet, iqkvs.CapView); err != nil {
		return false, err
	}
	return f.model.View(ctx, key, fn)
}

// Txn runs fn within a transaction.
func (f *Fake) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	if err := f.refuse(iqkvs.OpTxn, iqkvs.CapTxn); err != nil {
		return err
	}
	return f.model.Txn(ctx, fn)
}

// SaveImage writes the fake's contents.
func (f *Fake) SaveImage(ctx context.Context, w io.Writer) error {
	if err := f.refuse(iqkvs.OpSaveImage, iqkvs.CapImage); err != nil {
		return err
	}
	return f.model.SaveImage(ctx, w)
}

// LoadImage replaces the fake's contents.
func (f *Fake) LoadImage(ctx context.Context, r io.Reader) error {
	if err := f.refuse(iqkvs.OpLoadImage, iqkvs.CapImage); err != nil {
		return err
	}
	return f.model.LoadImage(ctx, r)
}

// DeletePrefix removes every key beginning with prefix.
func (f *Fake) DeletePrefix(ctx context.Context, prefix string) error {
	if err := f.refuse(iqkvs.OpDelete, iqkvs.CapPrefixDelete); err != nil {
		return err
	}
	return f.model.DeletePrefix(ctx, prefix)
}

// LenPrefix counts the keys beginning with prefix.
func (f *Fake) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if err := f.refuse(iqkvs.OpLen, iqkvs.CapPrefixLen); err != nil {
		return -1, err
	}
	return f.model.LenPrefix(ctx, prefix)
}

// Ping reports whether the store is usable.
func (f *Fake) Ping(ctx context.Context) error { return f.model.Ping(ctx) }

// Stats returns the fake's counters.
func (f *Fake) Stats() iqkvs.Stats { return f.model.Stats() }
