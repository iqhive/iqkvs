package tiered_test

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// strict builds a tier over members that grant the suite no leniency.
//
// The fakes do not duplicate, do not miss, do not evict, and their clock is
// exact, so every hazard the suite then tolerates is this wrapper's own or
// nobody's. That matters more here than for the other two composites: this
// shape's whole point is that a value which disappeared without being deleted
// is a defect, and kvtest.ContractOf would stop asserting it the moment a
// member earned MayEvict or RetentionBackendConfigured.
//
// The tier is on the members' clock too, so that under write-back a waiting
// write's deadline is measured on the time its L1 copy expires on.
func strict(clock *kvtest.Clock, opts ...tiered.Option) *tiered.Store {
	return tiered.Wrap(
		kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
		kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
		append([]tiered.Option{tiered.WithClock(clock)}, opts...)...,
	)
}

// errOf2 keeps the table above readable over methods that return a number too.
func errOf2(_ int64, err error) error { return err }

// expiryAnswer is what a scripted L2 answers a fill that asks how long a value
// has left.
type expiryAnswer func(ctx context.Context, l2 *scriptedExpiryL2, key string) (iqkvs.ExpirationInfo, error)

// scriptedExpiryL2 is a fake whose Expiration answers as the test scripts it.
type scriptedExpiryL2 struct {
	*kvtest.Fake
	clock  *kvtest.Clock
	answer expiryAnswer
}

func (s *scriptedExpiryL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(s) }

func (s *scriptedExpiryL2) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	return s.answer(ctx, s, key)
}

// truthfully answers with what the fake holds.
func truthfully(ctx context.Context, l2 *scriptedExpiryL2, key string) (iqkvs.ExpirationInfo, error) {
	return l2.Fake.Expiration(ctx, key)
}

// contextBlindL1 is a fake that writes whatever its context, as a memory
// engine built with CheckContext set to false does, so that a fill whose own
// context has ended by the time it writes L1 still lands there.
type contextBlindL1 struct{ *kvtest.Fake }

func (c *contextBlindL1) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(c) }

func (c *contextBlindL1) Set(ctx context.Context, key string, value []byte) error {
	return c.Fake.Set(context.WithoutCancel(ctx), key, value)
}

func (c *contextBlindL1) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return c.Fake.SetTTL(context.WithoutCancel(ctx), key, value, ttl)
}

// unreportedExpiryL2 holds an expiry and has no way to report one: Get, Set,
// Delete and SetTTL, and nothing else.
type unreportedExpiryL2 struct{ f *kvtest.Fake }

func (u unreportedExpiryL2) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return u.f.Get(ctx, key)
}

func (u unreportedExpiryL2) Set(ctx context.Context, key string, value []byte) error {
	return u.f.Set(ctx, key, value)
}

func (u unreportedExpiryL2) Delete(ctx context.Context, key string) error {
	return u.f.Delete(ctx, key)
}

func (u unreportedExpiryL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return u.f.SetTTL(ctx, key, value, ttl)
}

// fillPolicies are the write policies a fill runs under, each with and without
// a bound on L1. The fill is the same under all of them.
func fillPolicies() map[string][]tiered.Option {
	return map[string][]tiered.Option{
		"Through":        nil,
		"Around":         {tiered.WithWritePolicy(tiered.WriteAround)},
		"Back":           {tiered.WithWriteBack(8)},
		"ThroughBounded": {tiered.WithL1TTL(time.Minute)},
		"AroundBounded":  {tiered.WithWritePolicy(tiered.WriteAround), tiered.WithL1TTL(time.Minute)},
		"BackBounded":    {tiered.WithWriteBack(8), tiered.WithL1TTL(time.Minute)},
	}
}

// timedOut is the error a store whose own deadline passed returns.
func timedOut(op iqkvs.Operation, err error) error {
	return &iqkvs.OpError{
		Operation: op, Driver: "scripted", Kind: iqkvs.KindTimeout,
		Retry: iqkvs.RetryBackoff, Err: err,
	}
}

// hold is a point at which a test can stop one call and let it go again.
type hold struct {
	armed   atomic.Bool
	skip    atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func newHold() *hold {
	return &hold{entered: make(chan struct{}), release: make(chan struct{})}
}

// arm makes the next call through this point the one that is held.
func (h *hold) arm() { h.armAfter(0) }

// armAfter lets the next n calls through and holds the one after them.
func (h *hold) armAfter(n int32) {
	h.skip.Store(n)
	h.armed.Store(true)
}

// pass holds the call arm chose until the test lets it go, and lets every
// other call straight through.
func (h *hold) pass() {
	if h == nil || !h.armed.Load() || h.skip.Add(-1) >= 0 {
		return
	}
	if h.armed.CompareAndSwap(true, false) {
		close(h.entered)
		<-h.release
	}
}

// reached waits until the held call has arrived.
func (h *hold) reached(t *testing.T) {
	t.Helper()
	select {
	case <-h.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the held call did not arrive within five seconds")
	}
}

// let lets the held call go on.
func (h *hold) let() { close(h.release) }

// heldStore is a fake whose calls can be held part way through.
//
// A read is held after it has read, so that what it answers is decided before
// the test makes its write; everything else is held before it acts, and
// GetAndTouch can be held on either side. It builds its feature set from
// itself so that a tier reaching an optional method through the feature set
// reaches the held one, less what without names: its own methods include a
// prefix delete and a Clear whatever the fake withholds.
type heldStore struct {
	*kvtest.Fake
	without iqkvs.Capability

	get, set, del, touch, persist, getAndTouch, deletePrefix, clear *hold
	// expiration holds an expiry read after it has answered.
	expiration *hold
	// gotAndTouched holds GetAndTouch after it has read and touched.
	gotAndTouched *hold
	// failGet makes the next read fail as a cache that timed out does.
	failGet atomic.Bool
	// failClear makes Clear fail as a store that could not be reached does.
	failClear atomic.Bool
	// failWrite makes Set and Delete fail as a store that could not be
	// reached does, after any hold on them.
	failWrite atomic.Bool
	// failDelete makes the next Delete fail as a store that could not be
	// reached does, after any hold on it.
	failDelete atomic.Bool
}

func (h *heldStore) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(h).Without(h.without) }

func (h *heldStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if h.failGet.CompareAndSwap(true, false) {
		return nil, false, &iqkvs.OpError{
			Operation: iqkvs.OpGet, Driver: "held", Kind: iqkvs.KindTimeout,
			Retry: iqkvs.RetryBackoff, Err: context.DeadlineExceeded,
		}
	}
	value, found, err := h.Fake.Get(ctx, key)
	h.get.pass()
	return value, found, err
}

func (h *heldStore) Set(ctx context.Context, key string, value []byte) error {
	h.set.pass()
	if h.failWrite.Load() {
		return unreachable(iqkvs.OpSet)
	}
	return h.Fake.Set(ctx, key, value)
}

func (h *heldStore) Delete(ctx context.Context, key string) error {
	h.del.pass()
	if h.failWrite.Load() || h.failDelete.CompareAndSwap(true, false) {
		return unreachable(iqkvs.OpDelete)
	}
	return h.Fake.Delete(ctx, key)
}

func (h *heldStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	h.touch.pass()
	return h.Fake.Touch(ctx, key, ttl)
}

func (h *heldStore) Persist(ctx context.Context, key string) (bool, error) {
	h.persist.pass()
	return h.Fake.Persist(ctx, key)
}

func (h *heldStore) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	h.getAndTouch.pass()
	value, found, err := h.Fake.GetAndTouch(ctx, key, ttl)
	h.gotAndTouched.pass()
	return value, found, err
}

func (h *heldStore) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	info, err := h.Fake.Expiration(ctx, key)
	h.expiration.pass()
	return info, err
}

func (h *heldStore) DeletePrefix(ctx context.Context, prefix string) error {
	h.deletePrefix.pass()
	return h.Fake.DeletePrefix(ctx, prefix)
}

func (h *heldStore) Clear(ctx context.Context) error {
	h.clear.pass()
	if h.failClear.Load() {
		return unreachable(iqkvs.OpClear)
	}
	return h.Fake.Clear(ctx)
}

// unreachable is the error a store that could not be reached returns.
func unreachable(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op, Driver: "held", Kind: iqkvs.KindNotAvailable,
		Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable,
	}
}

// wantValue fails the test unless a read of key through store finds want.
// The value is compared and not printed.
func wantValue(t *testing.T, what string, store iqkvs.Store, key, want string) {
	t.Helper()
	value, found, err := store.Get(t.Context(), key)
	switch {
	case err != nil:
		t.Errorf("%s: the read failed: %v", what, err)
	case !found:
		t.Errorf("%s: the key was absent", what)
	case string(value) != want:
		t.Errorf("%s: the read did not return the last value written", what)
	}
}

// wantAbsent fails the test unless a read of key through store finds nothing.
func wantAbsent(t *testing.T, what string, store iqkvs.Store, key string) {
	t.Helper()
	if _, found, err := store.Get(t.Context(), key); err != nil || found {
		t.Errorf("%s: a key that should be absent was read: found=%v err=%v", what, found, err)
	}
}

// wantState is wantValue for a want that is not empty and wantAbsent for one
// that is.
func wantState(t *testing.T, what string, store iqkvs.Store, key, want string) {
	t.Helper()
	if want == "" {
		wantAbsent(t, what, store, key)
		return
	}
	wantValue(t, what, store, key, want)
}

// eventually runs fn in a goroutine and returns what it returned, on a
// channel the test can wait on.
func eventually(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

// settled waits for a call the test started, and fails the test if it failed.
func settled(t *testing.T, what string, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return within five seconds", what)
	}
}

// overtaking gives a call the chance to finish before the one it is racing,
// which it could do before the two were serialised. It returns whether it
// finished. A call that is correctly made to wait does not finish, and the
// test goes on after a tenth of a second.
func overtaking(done <-chan error) (finished bool, err error) {
	select {
	case err := <-done:
		return true, err
	case <-time.After(100 * time.Millisecond):
		return false, nil
	}
}

// twoHeldReads is a fake whose first and second Get are each held after they
// have read, so that what each answers is decided before the test writes.
type twoHeldReads struct {
	*kvtest.Fake
	n             atomic.Int32
	first, second *hold
}

func (r *twoHeldReads) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *twoHeldReads) Get(ctx context.Context, key string) ([]byte, bool, error) {
	value, found, err := r.Fake.Get(ctx, key)
	switch r.n.Add(1) {
	case 1:
		r.first.pass()
	case 2:
		r.second.pass()
	}
	return value, found, err
}

// heldThenUnanswering is a fake whose first Get is held after it has read,
// and whose second Get does not answer until its context ends.
type heldThenUnanswering struct {
	*kvtest.Fake
	n     atomic.Int32
	first *hold
	// second is closed when the second Get has arrived.
	second chan struct{}
}

func (r *heldThenUnanswering) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *heldThenUnanswering) Get(ctx context.Context, key string) ([]byte, bool, error) {
	switch r.n.Add(1) {
	case 1:
		value, found, err := r.Fake.Get(ctx, key)
		r.first.pass()
		return value, found, err
	case 2:
		close(r.second)
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	return r.Fake.Get(ctx, key)
}

// heldThenFailing is a fake whose first Get is held after it has read and
// then fails, as a store that could not be reached fails, and whose later
// Gets answer. It counts every Get.
type heldThenFailing struct {
	*kvtest.Fake
	n     atomic.Int32
	first *hold
}

func (r *heldThenFailing) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *heldThenFailing) Get(ctx context.Context, key string) ([]byte, bool, error) {
	n := r.n.Add(1)
	value, found, err := r.Fake.Get(ctx, key)
	if n == 1 {
		r.first.pass()
		return nil, false, unreachable(iqkvs.OpGet)
	}
	return value, found, err
}

// newerWrites are the writes through the tier, one for each policy, that the
// tests of a read joining a fill make while the fill is held. Each writes
// "new" and takes the key out of L1 without the tier knowing, where the write
// left it there.
func newerWrites() []struct {
	name   string
	policy []tiered.Option
	write  func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error
} {
	return []struct {
		name   string
		policy []tiered.Option
		write  func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error
	}{
		{
			name: "WriteThrough",
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error {
				if err := s.Set(ctx, "k", []byte("new")); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
		{
			name:   "WriteAround",
			policy: []tiered.Option{tiered.WithWritePolicy(tiered.WriteAround)},
			write: func(ctx context.Context, s *tiered.Store, _ *kvtest.Fake) error {
				return s.Set(ctx, "k", []byte("new"))
			},
		},
		{
			name:   "WriteBack",
			policy: []tiered.Option{tiered.WithWriteBack(64)},
			write: func(ctx context.Context, s *tiered.Store, l1 *kvtest.Fake) error {
				if err := s.Set(ctx, "k", []byte("new")); err != nil {
					return err
				}
				if err := s.Flush(ctx); err != nil {
					return err
				}
				return l1.Delete(ctx, "k")
			},
		},
	}
}

// heldFirstRead is a fake whose first Get is held after it has read, and then
// fails as a store that could not be reached fails where fail is set, answers
// absent where miss is set, and otherwise answers what it read. Its later
// Gets answer what they read. It counts every Get.
type heldFirstRead struct {
	*kvtest.Fake
	n          atomic.Int32
	first      *hold
	fail, miss bool
}

func (r *heldFirstRead) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *heldFirstRead) Get(ctx context.Context, key string) ([]byte, bool, error) {
	n := r.n.Add(1)
	value, found, err := r.Fake.Get(ctx, key)
	if n != 1 {
		return value, found, err
	}
	r.first.pass()
	switch {
	case r.fail:
		return nil, false, unreachable(iqkvs.OpGet)
	case r.miss:
		return nil, false, nil
	}
	return value, found, err
}

// valueRefusingL2 is a fake that refuses for good, as invalid, every write of
// one value, and holds such a write before it refuses it.
type valueRefusingL2 struct {
	*kvtest.Fake
	bad  string
	hold *hold
	// deletes, when set, refuses every Delete for good as well.
	deletes bool
	// down, while set, fails every other Set as a store that could not be
	// reached fails it.
	down atomic.Bool
	// taken, when set, holds every other Set before it is made.
	taken *hold
	// deleteHold, when set, holds every Delete before it is made, and
	// deleteDown, while set, then fails it as a store that could not be
	// reached fails it.
	deleteHold *hold
	deleteDown atomic.Bool
}

func (r *valueRefusingL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *valueRefusingL2) Set(ctx context.Context, key string, value []byte) error {
	if string(value) == r.bad {
		r.hold.pass()
		return &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "refusing", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
		}
	}
	r.taken.pass()
	if r.down.Load() {
		return unreachable(iqkvs.OpSet)
	}
	return r.Fake.Set(ctx, key, value)
}

func (r *valueRefusingL2) Delete(ctx context.Context, key string) error {
	if r.deletes {
		return &iqkvs.OpError{
			Operation: iqkvs.OpDelete, Driver: "refusing", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
		}
	}
	r.deleteHold.pass()
	if r.deleteDown.Load() {
		return unreachable(iqkvs.OpDelete)
	}
	return r.Fake.Delete(ctx, key)
}

// ttlHeldL2 is a fake whose SetTTL can be held before it reaches the fake.
type ttlHeldL2 struct {
	*kvtest.Fake
	setTTL *hold
}

func (h *ttlHeldL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(h) }

func (h *ttlHeldL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	h.setTTL.pass()
	return h.Fake.SetTTL(ctx, key, value, ttl)
}

// expiryRefusingL2 is a fake that holds its SetTTL of one key, when armed,
// and then refuses it for good, as invalid and never to be retried, as a
// driver refuses a write its descriptor does not predict, and that refuses
// every Set of the value bad the same way. It takes everything else.
type expiryRefusingL2 struct {
	*kvtest.Fake
	key, bad string
	setTTL   *hold
	// failNextSet makes the next Set it would take fail for now, as a store
	// that could not be reached fails it.
	failNextSet atomic.Bool
}

func (r *expiryRefusingL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *expiryRefusingL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if key != r.key {
		return r.Fake.SetTTL(ctx, key, value, ttl)
	}
	r.setTTL.pass()
	return &iqkvs.OpError{
		Operation: iqkvs.OpSet, Driver: "refusing", Kind: iqkvs.KindInvalid,
		Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
	}
}

func (r *expiryRefusingL2) Set(ctx context.Context, key string, value []byte) error {
	if r.bad != "" && string(value) == r.bad {
		return &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: "refusing", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
		}
	}
	if r.failNextSet.CompareAndSwap(true, false) {
		return unreachable(iqkvs.OpSet)
	}
	return r.Fake.Set(ctx, key, value)
}

// droppedWithItsExpiryPassed is a write-back tier on one clock over a held
// L1 and an expiryRefusingL2 that holds "old" under "k". It writes prev to
// "k" where prev is not empty, then "new" with a second's expiry, starts a
// flush, holds that flush's write of "new" to L2, and moves the clock past
// the deadline, so that L1 no longer has "new". The flush, once let go, drops
// "new" and writes prev to L2 in its place.
func droppedWithItsExpiryPassed(t *testing.T, prev string) (store *tiered.Store, l1 *heldStore, l2 *expiryRefusingL2, flushing <-chan error) {
	t.Helper()
	ctx := t.Context()
	clock := kvtest.NewClock()
	o := keeping
	o.Clock = clock
	l1 = &heldStore{Fake: kvtest.NewFake(o), get: newHold(), del: newHold()}
	l2 = &expiryRefusingL2{Fake: kvtest.NewFake(o), key: "k", bad: "bad", setTTL: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store = tiered.Wrap(l1, l2, tiered.WithWriteBack(64), tiered.WithClock(clock))
	t.Cleanup(func() { _ = store.Close() })

	if prev != "" {
		if err := store.Set(ctx, "k", []byte(prev)); err != nil {
			t.Fatalf("the write the dropped one replaces: %v", err)
		}
	}
	if err := store.SetTTL(ctx, "k", []byte("new"), time.Second); err != nil {
		t.Fatalf("the write L2 refuses: %v", err)
	}
	l2.setTTL.arm()
	flushing = eventually(func() error { return store.Flush(ctx) })
	l2.setTTL.reached(t)
	clock.Advance(2 * time.Second)
	return store, l1, l2, flushing
}

// wantDropReported fails the test unless the flush returns, reporting the
// drop of the write L2 refused.
func wantDropReported(t *testing.T, flushing <-chan error) {
	t.Helper()
	select {
	case err := <-flushing:
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the flush did not report the drop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the flush did not return within five seconds")
	}
}

// wantNoDropNumbersKept fails the test if the store is still keeping the
// number of a write a flush dropped once every flush has returned.
func wantNoDropNumbersKept(t *testing.T, store *tiered.Store) {
	t.Helper()
	if n := tiered.DropNumbersKept(store); n != 0 {
		t.Errorf("%d numbers of dropped writes are kept after every flush returned, want 0", n)
	}
	if n := tiered.ChainsMisCounted(store); n != 0 {
		t.Errorf("%d keys keep a chain of waiting writes that is miscounted or beyond the limit", n)
	}
}

// failWhileTwoWritesAreMade takes k's waiting write "a" into a flush, holds
// that flush's write of it to L2, makes the writes of k in values while it is
// held, and then has L2 fail to take "a" for now, so that the flush puts "a"
// back behind the oldest of them, which the newest keeps behind it. It
// returns the store and L2, with L2 taking writes again.
func failWhileTwoWritesAreMade(t *testing.T, values ...string) (*tiered.Store, *valueRefusingL2) {
	t.Helper()
	ctx := t.Context()
	l2 := &valueRefusingL2{Fake: kvtest.NewFake(keeping), bad: "bad", taken: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithWriteBack(64))
	t.Cleanup(func() { _ = store.Close() })

	if err := store.Set(ctx, "k", []byte("a")); err != nil {
		t.Fatalf("the first write: %v", err)
	}
	l2.taken.arm()
	flushing := eventually(func() error { return store.Flush(ctx) })
	l2.taken.reached(t)
	l2.down.Store(true)
	for _, value := range values {
		if err := store.Set(ctx, "k", []byte(value)); err != nil {
			t.Fatalf("a write made during the flush: %v", err)
		}
	}
	l2.taken.let()
	select {
	case err := <-flushing:
		if !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Errorf("the flush L2 failed did not report it: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the flush did not return within five seconds")
	}
	l2.down.Store(false)
	return store, l2
}

// settledWith waits for a call the test started, and fails the test unless
// what it returned satisfies ok.
func settledWith(t *testing.T, what string, done <-chan error, ok func(error) bool) {
	t.Helper()
	select {
	case err := <-done:
		if !ok(err) {
			t.Errorf("%s returned %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return within five seconds", what)
	}
}

// register adds open to the shared registry under a scheme no earlier run in
// this process has taken, and returns that scheme.
//
// The shared registry lives as long as the test binary and refuses a scheme it
// already holds, so a test that registered a fixed name panicked the second
// time it ran, which is every run after the first under go test -count=2 and
// under make race-long's -count=3. Each run takes the base name with the first
// number after it that is still free.
func register(t *testing.T, base string, open dsn.Opener) string {
	t.Helper()
	taken := dsn.Default().Schemes()
	for i := 0; ; i++ {
		scheme := base + "-" + strconv.Itoa(i)
		if slices.Contains(taken, scheme) {
			continue
		}
		if err := dsn.Default().Register(scheme, open); err != nil {
			t.Fatalf("registering a test scheme: %v", err)
		}
		return scheme
	}
}

// plainStore has the three methods every store has and no descriptor, which
// is a store the constructor accepts like any other.
type plainStore struct{ m map[string][]byte }

func newPlainStore() *plainStore { return &plainStore{m: map[string][]byte{}} }

func (p *plainStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	v, ok := p.m[key]
	return v, ok, nil
}

func (p *plainStore) Set(_ context.Context, key string, value []byte) error {
	p.m[key] = value
	return nil
}

func (p *plainStore) Delete(_ context.Context, key string) error {
	delete(p.m, key)
	return nil
}

// unknownLevels is a fake whose descriptor publishes the capabilities it
// names at Unknown, as the Redis and etcd drivers publish Bytes: present, and
// promising nothing about how well.
type unknownLevels struct {
	*kvtest.Fake
	unknown iqkvs.Capability
}

func (u unknownLevels) Descriptor() iqkvs.Descriptor {
	d := u.Fake.Descriptor().Clone()
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if u.unknown&bit != 0 && d.Capabilities.Has(bit) {
			d.Support[bit] = iqkvs.Unknown
		}
	}
	return d
}

// keeping is a tier that promises everything write-back's descriptor can
// take from a tier: nothing evicted, and every write on more than one machine.
// Over two of them, whatever the write-back descriptor gives up is given up by
// write-back itself.
var keeping = kvtest.FakeOptions{Retention: iqkvs.NoEviction, Durability: iqkvs.Replicated}

// sentFeed is an invalidation feed that yields what the test sends it and
// nothing else, so that the test decides when each event arrives.
func sentFeed(events <-chan iqkvs.Event) tiered.Feed {
	return func(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
		return func(yield func(iqkvs.Event, error) bool) {
			for {
				select {
				case e := <-events:
					if !yield(e, nil) {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// awaitInvalidation waits until the tier has counted an invalidation beyond
// before. A reset is counted after L1 has been emptied, so once the count has
// moved the reset has happened.
func awaitInvalidation(t *testing.T, store *tiered.Store, before uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for store.Invalidations() == before {
		if time.Now().After(deadline) {
			t.Fatal("the feed's event was not acted on within five seconds")
		}
		time.Sleep(time.Millisecond)
	}
}

// onOneClock is a write-back tier over two fakes that keep everything, with
// the tier, L1 and L2 all on one controllable clock, so that a waiting write's
// deadline, L1's expiry and L2's are measured on the same time. L2 holds "old"
// under "k".
func onOneClock(t *testing.T) (store *tiered.Store, l1, l2 *kvtest.Fake, clock *kvtest.Clock) {
	t.Helper()
	clock = kvtest.NewClock()
	o := keeping
	o.Clock = clock
	l1, l2 = kvtest.NewFake(o), kvtest.NewFake(o)
	if err := l2.Set(t.Context(), "k", []byte("old")); err != nil {
		t.Fatalf("seeding L2: %v", err)
	}
	store = tiered.Wrap(l1, l2, tiered.WithWriteBack(8), tiered.WithClock(clock))
	t.Cleanup(func() { closeStore(t, store) })
	return store, l1, l2, clock
}

// coarseL1 is a fake that publishes an expiry resolution, as a store on a
// coarse clock does.
type coarseL1 struct {
	*kvtest.Fake
	resolution time.Duration
}

func (c *coarseL1) Descriptor() iqkvs.Descriptor {
	d := c.Fake.Descriptor()
	d.TTL.Resolution = c.resolution
	return d
}

func (c *coarseL1) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(c) }

// refusedBeforeTheAcknowledgement is what the descriptor's notes say of the
// writes a write-back tier refuses before it acknowledges them.
const refusedBeforeTheAcknowledgement = "a write whose key is beyond L2's key limit, or empty where L2 takes " +
	"no empty key, a delete included, or whose value is beyond L2's value limit, or whose expiry is longer " +
	"than L2's longest or where L2 takes none, is refused before it is acknowledged"

// driverLikeL2 is a fake that checks what it is sent as the drivers in this
// repository that publish limits do, before anything else: a key empty where
// it offers no empty key, then a key beyond its key limit, a delete's
// included, then a value beyond its value limit, each refused as invalid,
// never to be retried and naming its driver. kvtest.Fake checks a written
// value's key and value limits and neither an empty key nor a delete's key.
// Where longest is set, it publishes that as the longest expiry it takes and
// refuses a longer one after the key and the value, as driver/etcd does:
// invalid, never to be retried, wrapping ErrInvalidTTL.
type driverLikeL2 struct {
	*kvtest.Fake
	longest  time.Duration
	withhold iqkvs.Capability
}

func newDriverLikeL2(o kvtest.FakeOptions, longest time.Duration) *driverLikeL2 {
	return &driverLikeL2{Fake: kvtest.NewFake(o), longest: longest, withhold: o.Withhold}
}

func (l *driverLikeL2) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(l).Without(l.withhold)
}

func (l *driverLikeL2) Descriptor() iqkvs.Descriptor {
	d := l.Fake.Descriptor().Clone()
	d.TTL.Max = l.longest
	return d
}

func (l *driverLikeL2) check(op iqkvs.Operation, key string, value []byte) error {
	d := l.Descriptor()
	var refused error
	switch {
	case key == "" && !d.Capabilities.Has(iqkvs.CapEmptyKey):
		refused = iqkvs.ErrInvalidKey
	case d.Limits.MaxKeyBytes > 0 && len(key) > d.Limits.MaxKeyBytes:
		refused = iqkvs.ErrKeyTooLarge
	case d.Limits.MaxValueBytes > 0 && len(value) > d.Limits.MaxValueBytes:
		refused = iqkvs.ErrValueTooLarge
	default:
		return nil
	}
	return &iqkvs.OpError{Operation: op, Driver: d.Driver, Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever, Err: refused}
}

func (l *driverLikeL2) Set(ctx context.Context, key string, value []byte) error {
	if err := l.check(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	return l.Fake.Set(ctx, key, value)
}

func (l *driverLikeL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := l.check(iqkvs.OpSet, key, value); err != nil {
		return err
	}
	if l.longest > 0 && ttl > l.longest {
		return &iqkvs.OpError{
			Operation: iqkvs.OpSet, Driver: l.Descriptor().Driver, Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidTTL,
		}
	}
	return l.Fake.SetTTL(ctx, key, value, ttl)
}

func (l *driverLikeL2) Delete(ctx context.Context, key string) error {
	if err := l.check(iqkvs.OpDelete, key, nil); err != nil {
		return err
	}
	return l.Fake.Delete(ctx, key)
}

// refusingL2 is a fake that refuses every write of one key, by default as
// invalid, as a store refuses a key it cannot represent, whatever its limits
// say.
type refusingL2 struct {
	*kvtest.Fake
	key string
	// err is the refusal. Nil is an OpError naming the write's operation,
	// classified invalid and never to be retried, wrapping ErrInvalidKey.
	err error
	// refused, when set, is called as each refusal is made.
	refused func()
	// down, when set, is a key whose writes fail as a store that could not
	// be reached fails them, or with downErr where that is set.
	down    string
	downErr error
}

func (r *refusingL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

func (r *refusingL2) refuse(op iqkvs.Operation, key string) error {
	switch {
	case r.down != "" && key == r.down && r.downErr != nil:
		return r.downErr
	case r.down != "" && key == r.down:
		return unreachable(op)
	case key != r.key:
		return nil
	}
	if r.refused != nil {
		r.refused()
	}
	if r.err != nil {
		return r.err
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "refusing", Kind: iqkvs.KindInvalid,
		Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidKey,
	}
}

func (r *refusingL2) Set(ctx context.Context, key string, value []byte) error {
	if err := r.refuse(iqkvs.OpSet, key); err != nil {
		return err
	}
	return r.Fake.Set(ctx, key, value)
}

func (r *refusingL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := r.refuse(iqkvs.OpSet, key); err != nil {
		return err
	}
	return r.Fake.SetTTL(ctx, key, value, ttl)
}

func (r *refusingL2) Delete(ctx context.Context, key string) error {
	if err := r.refuse(iqkvs.OpDelete, key); err != nil {
		return err
	}
	return r.Fake.Delete(ctx, key)
}

// errServerRefused is a refusal a server gives in its own words, which a
// driver classifies as a defect in the backend, never to be retried.
var errServerRefused = errors.New("the server refused the item")

// failingL2 is a fake whose writes fail with err while err is set.
type failingL2 struct {
	*kvtest.Fake
	err atomic.Pointer[error]
}

func (f *failingL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *failingL2) Set(ctx context.Context, key string, value []byte) error {
	if err := f.err.Load(); err != nil {
		return *err
	}
	return f.Fake.Set(ctx, key, value)
}

// clearingL2 is a fake that refuses every write with err while err is set, as
// a server refuses writes for as long as a condition lasts that then clears:
// Redis refusing with NOREPLICAS, MISCONF or BUSY, etcd once its quota is
// exhausted, memcached out of memory. It refuses a Set of the value bad for
// good whatever err is.
type clearingL2 struct {
	*kvtest.Fake
	bad string
	err atomic.Pointer[error]
}

func (c *clearingL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(c) }

func (c *clearingL2) refusal(op iqkvs.Operation, value []byte) error {
	if value != nil && string(value) == c.bad {
		return &iqkvs.OpError{
			Operation: op, Driver: "clearing", Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
		}
	}
	if err := c.err.Load(); err != nil {
		return *err
	}
	return nil
}

func (c *clearingL2) Set(ctx context.Context, key string, value []byte) error {
	if err := c.refusal(iqkvs.OpSet, value); err != nil {
		return err
	}
	return c.Fake.Set(ctx, key, value)
}

func (c *clearingL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := c.refusal(iqkvs.OpSet, value); err != nil {
		return err
	}
	return c.Fake.SetTTL(ctx, key, value, ttl)
}

func (c *clearingL2) Delete(ctx context.Context, key string) error {
	if err := c.refusal(iqkvs.OpDelete, nil); err != nil {
		return err
	}
	return c.Fake.Delete(ctx, key)
}

// carriesOpError reports whether any *iqkvs.OpError in err's tree, in any
// branch of a joined error and not only the first, is one match accepts.
func carriesOpError(err error, match func(*iqkvs.OpError) bool) bool {
	if err == nil {
		return false
	}
	//nolint:errorlint // every error in the tree is visited, so none is wrapped past
	if e, ok := err.(*iqkvs.OpError); ok && match(e) {
		return true
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		return carriesOpError(single.Unwrap(), match)
	}
	if several, ok := err.(interface{ Unwrap() []error }); ok {
		for _, each := range several.Unwrap() {
			if carriesOpError(each, match) {
				return true
			}
		}
	}
	return false
}

// unansweringL1 is a fake whose Delete does not answer until its context
// ends, as an L1 that has stopped responding does, or until the test lets it
// go, or, once answering is set, answers at once.
type unansweringL1 struct {
	*kvtest.Fake
	answering atomic.Bool
	release   chan struct{}
}

func (u *unansweringL1) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(u) }

func (u *unansweringL1) Delete(ctx context.Context, key string) error {
	if u.answering.Load() {
		return u.Fake.Delete(ctx, key)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-u.release:
		return unreachable(iqkvs.OpDelete)
	}
}

// flushCountingL2 is refusingL2 counting the calls made to its own Flush, as
// an L2 that holds what it is sent until it is flushed, such as pebble with
// NoSync on, whose Flush forces its write-ahead log to disk. Its Flush fails
// with flushErr where that is set.
type flushCountingL2 struct {
	*refusingL2
	flushes  atomic.Int32
	flushErr error
}

func (f *flushCountingL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *flushCountingL2) Flush(ctx context.Context) error {
	f.flushes.Add(1)
	if f.flushErr != nil {
		return f.flushErr
	}
	return f.refusingL2.Flush(ctx)
}

// bareFailingL1 is a fake whose next Delete fails with a bare sentinel, as a
// store that returns errors nothing has classified does.
type bareFailingL1 struct {
	*kvtest.Fake
	failDelete atomic.Bool
}

func (b *bareFailingL1) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(b) }

func (b *bareFailingL1) Delete(ctx context.Context, key string) error {
	if b.failDelete.CompareAndSwap(true, false) {
		return iqkvs.ErrUnavailable
	}
	return b.Fake.Delete(ctx, key)
}

// heldSetL1 holds an L1 Set of one value, inside the tier's stripe lock.
type heldSetL1 struct {
	*kvtest.Fake
	value string
	h     *hold
}

func (l *heldSetL1) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(l) }

func (l *heldSetL1) Set(ctx context.Context, k string, v []byte) error {
	if string(v) == l.value {
		l.h.pass()
	}
	return l.Fake.Set(ctx, k, v)
}

// gatedL2 holds a Set of one value before it is applied, and a Get of one key
// after it has read.
type gatedL2 struct {
	*kvtest.Fake
	setValue  string
	beforeSet *hold
	getKey    string
	afterGet  *hold
}

func (g *gatedL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(g) }

func (g *gatedL2) Set(ctx context.Context, k string, v []byte) error {
	if string(v) == g.setValue {
		g.beforeSet.pass()
	}
	return g.Fake.Set(ctx, k, v)
}

func (g *gatedL2) Get(ctx context.Context, k string) ([]byte, bool, error) {
	v, f, err := g.Fake.Get(ctx, k)
	if k == g.getKey {
		g.afterGet.pass()
	}
	return v, f, err
}

// appliedThenHeldL2 is a fake whose writes are applied and then held before
// they return, so that a test can make another change to the key between a
// write reaching L2 and the change the tier then makes to L1 for it.
type appliedThenHeldL2 struct {
	*kvtest.Fake
	after *hold
}

func (a *appliedThenHeldL2) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(a) }

func (a *appliedThenHeldL2) Set(ctx context.Context, key string, value []byte) error {
	err := a.Fake.Set(ctx, key, value)
	a.after.pass()
	return err
}

func (a *appliedThenHeldL2) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	err := a.Fake.SetTTL(ctx, key, value, ttl)
	a.after.pass()
	return err
}

func (a *appliedThenHeldL2) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	prev, found, err := a.Fake.Swap(ctx, key, value, o)
	a.after.pass()
	return prev, found, err
}

func (a *appliedThenHeldL2) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	created, err := a.Fake.Create(ctx, key, value, o)
	a.after.pass()
	return created, err
}

func (a *appliedThenHeldL2) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	replaced, err := a.Fake.Replace(ctx, key, value, o)
	a.after.pass()
	return replaced, err
}

func (a *appliedThenHeldL2) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	swapped, next, err := a.Fake.CompareAndSwap(ctx, key, expected, replacement, o)
	a.after.pass()
	return swapped, next, err
}

func (a *appliedThenHeldL2) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	swapped, err := a.Fake.CompareAndSwapValue(ctx, key, old, replacement, o)
	a.after.pass()
	return swapped, err
}

func (a *appliedThenHeldL2) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	next, err := a.Fake.Increment(ctx, key, delta, ttl)
	a.after.pass()
	return next, err
}

func (a *appliedThenHeldL2) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	err := a.Fake.AtomicSetMany(ctx, items)
	a.after.pass()
	return err
}

func (a *appliedThenHeldL2) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	err := a.Fake.Txn(ctx, fn)
	a.after.pass()
	return err
}

// errNotWritten is a conditional write through the tier that did not write.
var errNotWritten = errors.New("the conditional write did not write")

// copyRaceFirst is a write through the tier, held once L2 has applied it.
type copyRaceFirst struct {
	// seed is what both tiers hold for the key beforehand, as an earlier write
	// and fill would have left it; empty for nothing.
	seed string
	do   func(ctx context.Context, s *tiered.Store) error
}

// copyRaceSecond is a change to the key made in full while the first write is
// held, and what it is made over.
type copyRaceSecond struct {
	// feed builds the tier with an invalidation feed the change sends to.
	feed bool
	// expires is a change that gives L2's value an expiry of a second, after
	// which the clock is moved on past it.
	expires bool
	do      func(t *testing.T, ctx context.Context, s *tiered.Store, l2 *kvtest.Fake, events chan<- iqkvs.Event)
}

// inTheSameStripe is a key other than key that shares its lock in s.
func inTheSameStripe(t *testing.T, s *tiered.Store, key string) string {
	t.Helper()
	for i := range 1 << 16 {
		other := "other" + strconv.Itoa(i)
		if other != key && tiered.SameStripe(s, key, other) {
			return other
		}
	}
	t.Fatal("no key shares the key's lock")
	return ""
}

// written is a conditional write's outcome as an error, so that one that did
// not write fails the test rather than racing nothing.
func written(ok bool, err error) error {
	if err == nil && !ok {
		return errNotWritten
	}
	return err
}

// wantAsL2 fails the test unless a read of key through store answers as L2
// does. The values are compared and not printed.
func wantAsL2(t *testing.T, store *tiered.Store, l2 *kvtest.Fake, key string) {
	t.Helper()
	ctx := t.Context()
	want, wantFound, err := l2.Get(ctx, key)
	if err != nil {
		t.Fatalf("reading L2: %v", err)
	}
	got, found, err := store.Get(ctx, key)
	switch {
	case err != nil:
		t.Errorf("a read through the tier failed: %v", err)
	case found != wantFound:
		t.Errorf("a read through the tier found the key: %v; L2 has it: %v", found, wantFound)
	case !bytes.Equal(got, want):
		t.Errorf("a read through the tier returned a value L2 no longer holds")
	}
}
