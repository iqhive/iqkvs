package kvtest_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// errWriteRefused and errReadRefused stand for a backend that refused a write
// or a read. writesFail and readsFail refuse with them, and so do several other
// broken stores in these tests. Neither wraps anything the suite recognises, so
// a case that reports one has reported the store's own error.
var (
	errWriteRefused = errors.New("teeth: the backend refused the write")
	errReadRefused  = errors.New("teeth: the backend refused the read")
)

// writesFail refuses every write through the store's interfaces with an
// error of its own, the way a store pointed at a read-only replica does, and
// reads as the model does.
type writesFail struct{ broken }

func (writesFail) Set(context.Context, string, []byte) error { return errWriteRefused }

func (writesFail) SetString(context.Context, string, string) error { return errWriteRefused }

func (writesFail) SetTTL(context.Context, string, []byte, time.Duration) error {
	return errWriteRefused
}

func (writesFail) Delete(context.Context, string) error { return errWriteRefused }

func (writesFail) Create(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) Replace(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) CompareAndSwap(context.Context, string, iqkvs.Version, []byte, iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	return false, iqkvs.Version{}, errWriteRefused
}

func (writesFail) CompareAndDelete(context.Context, string, iqkvs.Version) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) CompareAndSwapValue(context.Context, string, []byte, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) Swap(context.Context, string, []byte, iqkvs.WriteOptions) ([]byte, bool, error) {
	return nil, false, errWriteRefused
}

func (writesFail) Touch(context.Context, string, time.Duration) (bool, error) {
	return false, errWriteRefused
}

func (writesFail) Persist(context.Context, string) (bool, error) { return false, errWriteRefused }

func (writesFail) GetAndTouch(context.Context, string, time.Duration) ([]byte, bool, error) {
	return nil, false, errWriteRefused
}

func (writesFail) Increment(context.Context, string, int64, time.Duration) (int64, error) {
	return 0, errWriteRefused
}

func (writesFail) SetMany(context.Context, []iqkvs.SetItem) error       { return errWriteRefused }
func (writesFail) DeleteMany(context.Context, []string) error           { return errWriteRefused }
func (writesFail) AtomicSetMany(context.Context, []iqkvs.SetItem) error { return errWriteRefused }
func (writesFail) AtomicDeleteMany(context.Context, []string) error     { return errWriteRefused }
func (writesFail) DeletePrefix(context.Context, string) error           { return errWriteRefused }
func (writesFail) Clear(context.Context) error                          { return errWriteRefused }
func (writesFail) Flush(context.Context) error                          { return errWriteRefused }

func (writesFail) Txn(context.Context, func(iqkvs.Tx) error) error { return errWriteRefused }

func (writesFail) LoadImage(context.Context, io.Reader) error { return errWriteRefused }

// readsFail refuses with an error of its own every read through Get,
// GetString, Append, View, Exists, GetVersioned, Revision, Expiration,
// GetAndTouch, GetMany, Scan, Keys, NewIterator, Len, Bytes, LenPrefix and
// SaveImage, which are the reads of a key, of a count and of the whole
// contents that can return an error, and writes as the model does. Stats, a
// Swap's previous value, a transaction's reads and a subscription's events
// are the model's.
type readsFail struct{ broken }

func (readsFail) Get(context.Context, string) ([]byte, bool, error) {
	return nil, false, errReadRefused
}

func (readsFail) GetString(context.Context, string) (string, bool, error) {
	return "", false, errReadRefused
}

func (readsFail) Append(_ context.Context, _ string, dst []byte) ([]byte, bool, error) {
	return dst, false, errReadRefused
}

func (readsFail) GetAndTouch(context.Context, string, time.Duration) ([]byte, bool, error) {
	return nil, false, errReadRefused
}

func (readsFail) GetVersioned(context.Context, string) (iqkvs.VersionedValue, bool, error) {
	return iqkvs.VersionedValue{}, false, errReadRefused
}

func (readsFail) Revision(context.Context, string) (uint64, bool, error) {
	return 0, false, errReadRefused
}

func (readsFail) Exists(context.Context, string) (bool, error) { return false, errReadRefused }

func (readsFail) Expiration(context.Context, string) (iqkvs.ExpirationInfo, error) {
	return iqkvs.ExpirationInfo{}, errReadRefused
}

func (readsFail) View(context.Context, string, func([]byte) error) (bool, error) {
	return false, errReadRefused
}

func (readsFail) GetMany(_ context.Context, _ []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return dst, errReadRefused
}

func (readsFail) Scan(context.Context, iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return iqkvs.ScanError(errReadRefused)
}

func (readsFail) Keys(context.Context, iqkvs.ScanOptions) iter.Seq2[string, error] {
	return iqkvs.KeyScanError(errReadRefused)
}

func (readsFail) NewIterator(context.Context, iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return nil, errReadRefused
}

func (readsFail) Len(context.Context) (int64, error)               { return 0, errReadRefused }
func (readsFail) Bytes(context.Context) (int64, error)             { return 0, errReadRefused }
func (readsFail) LenPrefix(context.Context, string) (int64, error) { return 0, errReadRefused }

func (readsFail) SaveImage(context.Context, io.Writer) error { return errReadRefused }

// losesTheCause reports each error the methods below return as text that wraps
// nothing, the way a driver whose error mapping formats the cause into a
// message rather than wrapping it does. The text is the model's, so what failed
// is still readable; what a caller can no longer do is ask errors.Is.
type losesTheCause struct{ broken }

// lost is err with its chain cut.
func lost(err error) error {
	if err == nil {
		return nil
	}
	return errors.New("teeth: " + err.Error())
}

func (s losesTheCause) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := s.Model.Get(ctx, key)
	return v, found, lost(err)
}

func (s losesTheCause) Set(ctx context.Context, key string, value []byte) error {
	return lost(s.Model.Set(ctx, key, value))
}

func (s losesTheCause) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return lost(s.Model.SetTTL(ctx, key, value, ttl))
}

func (s losesTheCause) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	n, err := s.Model.Increment(ctx, key, delta, ttl)
	return n, lost(err)
}

func (s losesTheCause) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, value []byte,
	o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	ok, v, err := s.Model.CompareAndSwap(ctx, key, expected, value, o)
	return ok, v, lost(err)
}

func (s losesTheCause) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	ok, err := s.Model.Create(ctx, key, value, o)
	return ok, lost(err)
}

func (s losesTheCause) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	ok, err := s.Model.Replace(ctx, key, value, o)
	return ok, lost(err)
}

func (s losesTheCause) CompareAndSwapValue(ctx context.Context, key string, old, value []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	ok, err := s.Model.CompareAndSwapValue(ctx, key, old, value, o)
	return ok, lost(err)
}

func (s losesTheCause) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	prev, found, err := s.Model.Swap(ctx, key, value, o)
	return prev, found, lost(err)
}

func (s losesTheCause) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return lost(s.Model.SetMany(ctx, items))
}

func (s losesTheCause) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	ok, err := s.Model.Touch(ctx, key, ttl)
	return ok, lost(err)
}

func (s losesTheCause) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	v, found, err := s.Model.GetAndTouch(ctx, key, ttl)
	return v, found, lost(err)
}

func (s losesTheCause) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	inner := s.Model.Keys(ctx, o)
	return func(yield func(string, error) bool) {
		for k, err := range inner {
			if !yield(k, lost(err)) {
				return
			}
		}
	}
}

func (s losesTheCause) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	inner := s.Model.Scan(ctx, o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for e, err := range inner {
			if !yield(e, lost(err)) {
				return
			}
		}
	}
}

func (s losesTheCause) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	it, err := s.Model.NewIterator(ctx, o)
	return it, lost(err)
}

func (s losesTheCause) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	found, err := s.Model.View(ctx, key, fn)
	return found, lost(err)
}

func (s losesTheCause) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return lost(s.Model.Txn(ctx, fn))
}

// phantomHit reports a key nobody wrote as found, with nothing in it.
type phantomHit struct{ broken }

func (s phantomHit) Get(ctx context.Context, key string) ([]byte, bool, error) {
	v, _, err := s.Model.Get(ctx, key)
	return v, err == nil, err
}

// dropsWrites acknowledges every Set and keeps none of them.
type dropsWrites struct{ broken }

func (dropsWrites) Set(ctx context.Context, _ string, _ []byte) error { return ctx.Err() }

// keepsTheFirst keeps the first value Set to a key and acknowledges every
// later Set to it without making it, the way a store that sets with a
// create-only primitive does. Its other writes are the model's.
type keepsTheFirst struct{ broken }

func (s keepsTheFirst) Set(ctx context.Context, key string, value []byte) error {
	_, err := s.Create(ctx, key, value, iqkvs.WriteOptions{})
	return err
}

// emptyIsDeleted drops a value of no bytes, the way a store that cannot hold
// one and treats it as a delete does.
type emptyIsDeleted struct{ broken }

func (s emptyIsDeleted) Set(ctx context.Context, key string, value []byte) error {
	if len(value) == 0 {
		return s.Delete(ctx, key)
	}
	return s.Model.Set(ctx, key, value)
}

// emptyIsMarked stores a value of no bytes as a single marker byte and does not
// take the marker off when it reads it back, the way a store whose backend
// cannot hold an empty value and pads it does when its read path forgets.
type emptyIsMarked struct{ broken }

func (s emptyIsMarked) Set(ctx context.Context, key string, value []byte) error {
	if len(value) == 0 {
		value = []byte{0}
	}
	return s.Model.Set(ctx, key, value)
}

// deleteOfAbsentFails reports deleting a key that is not there as an error.
type deleteOfAbsentFails struct{ broken }

func (s deleteOfAbsentFails) Delete(ctx context.Context, key string) error {
	found, err := s.Exists(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		return iqkvs.ErrNotFound
	}
	return s.Model.Delete(ctx, key)
}

// foldsSeparators stores a key with every slash turned into a colon, so that
// two keys differing only in their separator are one key.
type foldsSeparators struct{ broken }

func fold(key string) string { return strings.ReplaceAll(key, "/", ":") }

func (s foldsSeparators) Set(ctx context.Context, key string, value []byte) error {
	return s.Model.Set(ctx, fold(key), value)
}

func (s foldsSeparators) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.Model.Get(ctx, fold(key))
}

// truncatesValues publishes a value limit of eight kibibytes and keeps only the
// first four kibibytes of a value written with Set, the way a store whose
// backend has a smaller limit than the one it publishes does.
type truncatesValues struct{ broken }

func (s truncatesValues) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxValueBytes = 8 << 10
	return d
}

func (s truncatesValues) Set(ctx context.Context, key string, value []byte) error {
	if len(value) > 4<<10 {
		value = value[:4<<10]
	}
	return s.Model.Set(ctx, key, value)
}

// writesWhenCancelled makes a write whose context was cancelled before it began,
// and then reports the cancellation.
type writesWhenCancelled struct{ broken }

func (s writesWhenCancelled) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(context.WithoutCancel(ctx), key, value); err != nil {
		return err
	}
	return ctx.Err()
}

// keepsTheCallersSlice keeps the slice a caller wrote rather than a copy, so
// that the caller's next use of its buffer changes what is stored.
type keepsTheCallersSlice struct {
	broken
	kept map[string][]byte
}

func (s keepsTheCallersSlice) Set(ctx context.Context, key string, value []byte) error {
	if err := s.Model.Set(ctx, key, value); err != nil {
		return err
	}
	s.kept[key] = value
	return nil
}

func (s keepsTheCallersSlice) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if v, ok := s.kept[key]; ok {
		return bytes.Clone(v), true, nil
	}
	return s.Model.Get(ctx, key)
}

// handsOutItsOwnSlice returns the slice it holds rather than a copy, so that a
// caller changing what it was given changes what is stored.
type handsOutItsOwnSlice struct {
	broken
	held map[string][]byte
}

func (s handsOutItsOwnSlice) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if v, ok := s.held[key]; ok {
		return v, true, nil
	}
	v, found, err := s.Model.Get(ctx, key)
	if found {
		s.held[key] = v
	}
	return v, found, err
}

// closeFails fails every Close.
type closeFails struct{ broken }

func (s closeFails) Close() error {
	_ = s.Model.Close()
	return errors.New("teeth: the connection could not be released")
}

// secondCloseFails closes once and fails every Close after that, the way a
// store that closes a connection pool without checking whether it already has
// does.
type secondCloseFails struct {
	broken
	closes *atomic.Int32
}

func (s secondCloseFails) Close() error {
	if s.closes.Add(1) > 1 {
		return errors.New("teeth: the pool is already closed")
	}
	return s.Model.Close()
}

// servesAfterClose reports Close as done and goes on serving.
type servesAfterClose struct{ broken }

func (servesAfterClose) Close() error { return nil }

// coreOnly publishes the model's descriptor and has, beyond Descriptor and
// Close, only the portable core's methods, so that everything the descriptor
// advertises beyond them is a promise with no method behind it.
type coreOnly struct{ m *kvtest.Model }

func (s coreOnly) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.m.Get(ctx, key)
}

func (s coreOnly) Set(ctx context.Context, key string, value []byte) error {
	return s.m.Set(ctx, key, value)
}

func (s coreOnly) Delete(ctx context.Context, key string) error { return s.m.Delete(ctx, key) }
func (s coreOnly) Descriptor() iqkvs.Descriptor                 { return s.m.Descriptor() }
func (s coreOnly) Close() error                                 { return s.m.Close() }

// swapUndeclared implements Swap, as the model does, and leaves it out of the
// descriptor.
type swapUndeclared struct{ broken }

func (s swapUndeclared) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Capabilities &^= iqkvs.CapSwap
	delete(d.Support, iqkvs.CapSwap)
	return d
}

// boundMode is how a bounded store below keeps, or fails to keep, its bound.
type boundMode int

const (
	// boundIgnored publishes the bound and admits everything.
	boundIgnored boundMode = iota
	// boundOnSetOnly refuses a Set past the bound as a capacity error and
	// admits a new entry through every other door.
	boundOnSetOnly
	// boundWrongError refuses a Set past the bound with an error of its own.
	boundWrongError
	// boundOneShort refuses a Set once it holds one entry fewer than its bound.
	boundOneShort
	// boundByEvicting makes room for a Set past the bound by discarding the
	// oldest entry it was given, and its descriptor says it does not evict.
	boundByEvicting
	// boundCountsOverwrites refuses a Set once it is full even when the Set
	// overwrites an entry it holds, which creates nothing.
	boundCountsOverwrites
	// boundNeverFreesAPlace counts the entries it has admitted and never
	// counts a delete, so a place freed is never given out again.
	boundNeverFreesAPlace
	// boundEvictsAndRefuses says it may evict and refuses a Set past the bound
	// as a capacity error instead.
	boundEvictsAndRefuses
)

// bounded is the model publishing an entry bound and keeping it on Set as mode
// says. A Set decides from the model's count and then writes, holding a lock
// across both so that Sets racing each other are admitted one at a time;
// every other door is the model's own.
type bounded struct {
	broken
	max  int64
	mode boundMode
	sets *boundedSets
}

// boundedSets is what a bounded store's Sets share: the lock they hold, the
// keys they admitted in the order they arrived, which a store that evicts
// evicts from, and how many they admitted, which a store that never frees a
// place counts by.
type boundedSets struct {
	mu       sync.Mutex
	order    []string
	admitted int64
}

func newBounded(m *kvtest.Model, maxEntries int64, mode boundMode) bounded {
	return bounded{broken: broken{m}, max: maxEntries, mode: mode, sets: &boundedSets{}}
}

// mayEvict is the model saying it may discard entries on its own. The suite
// reads what a store may do from the plain store's descriptor, so a bounded
// store saying it may evict needs the plain one to say so too.
type mayEvict struct{ broken }

func (s mayEvict) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Retention = iqkvs.MayEvict
	return d
}

func (s bounded) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	d.Limits.MaxEntries = s.max
	if s.mode == boundEvictsAndRefuses {
		d.Retention = iqkvs.MayEvict
	}
	return d
}

func (s bounded) Set(ctx context.Context, key string, value []byte) error {
	if s.mode == boundIgnored {
		return s.Model.Set(ctx, key, value)
	}
	s.sets.mu.Lock()
	defer s.sets.mu.Unlock()
	exists, err := s.Exists(ctx, key)
	if err != nil {
		return err
	}
	held, err := s.Len(ctx)
	if err != nil {
		return err
	}
	if s.mode == boundNeverFreesAPlace {
		held = s.sets.admitted
	}
	room := s.max
	if s.mode == boundOneShort {
		room--
	}
	if held >= room && (!exists || s.mode == boundCountsOverwrites) {
		switch s.mode {
		case boundWrongError:
			return errWriteRefused
		case boundByEvicting:
			if len(s.sets.order) > 0 {
				oldest := s.sets.order[0]
				s.sets.order = s.sets.order[1:]
				if err := s.Delete(ctx, oldest); err != nil {
					return err
				}
			}
		default:
			return iqkvs.ErrCapacity
		}
	}
	if !exists {
		s.sets.order = append(s.sets.order, key)
		s.sets.admitted++
	}
	return s.Model.Set(ctx, key, value)
}

// overwritesFail refuses a Set or SetTTL to a key that is already there, the
// way a store writing with a create-only primitive and reporting its conflict
// does. Its other writes are the model's.
type overwritesFail struct{ broken }

func (s overwritesFail) Set(ctx context.Context, key string, value []byte) error {
	created, err := s.Create(ctx, key, value, iqkvs.WriteOptions{})
	if err == nil && !created {
		return errWriteRefused
	}
	return err
}

func (s overwritesFail) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := iqkvs.ValidateTTL(ttl); err != nil {
		return err
	}
	created, err := s.Create(ctx, key, value, iqkvs.WriteOptions{TTL: ttl})
	if err == nil && !created {
		return errWriteRefused
	}
	return err
}

// deletesFail refuses every Delete of a key that is there. Its other deletes
// are the model's.
type deletesFail struct{ broken }

func (s deletesFail) Delete(ctx context.Context, key string) error {
	found, err := s.Exists(ctx, key)
	if err != nil || !found {
		return err
	}
	return errWriteRefused
}
