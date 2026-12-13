package tiered_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestAnAmbiguousWriteLeavesNothingStaleInL1 is every operation that changes
// L2, over an L2 that makes the change and then loses the answer. Each left
// L1 holding what the change replaced, so a caller who read the key back to
// find out what had happened was told that nothing had.
func TestAnAmbiguousWriteLeavesNothingStaleInL1(t *testing.T) {
	const key = "k"
	ctx := t.Context()
	o := iqkvs.WriteOptions{}
	ops := map[string]func(s *tiered.Store, v iqkvs.Version) error{
		"Set":    func(s *tiered.Store, _ iqkvs.Version) error { return s.Set(ctx, key, []byte("2")) },
		"SetTTL": func(s *tiered.Store, _ iqkvs.Version) error { return s.SetTTL(ctx, key, []byte("2"), time.Hour) },
		"Delete": func(s *tiered.Store, _ iqkvs.Version) error { return s.Delete(ctx, key) },
		"SetMany": func(s *tiered.Store, _ iqkvs.Version) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("2")}})
		},
		"DeleteMany": func(s *tiered.Store, _ iqkvs.Version) error { return s.DeleteMany(ctx, []string{key}) },
		"Touch": func(s *tiered.Store, _ iqkvs.Version) error {
			_, err := s.Touch(ctx, key, time.Hour)
			return err
		},
		"Persist": func(s *tiered.Store, _ iqkvs.Version) error {
			_, err := s.Persist(ctx, key)
			return err
		},
		"Create": func(s *tiered.Store, _ iqkvs.Version) error {
			_, err := s.Create(ctx, key, []byte("2"), o)
			return err
		},
		"GetAndTouch": func(s *tiered.Store, _ iqkvs.Version) error {
			_, _, err := s.GetAndTouch(ctx, key, time.Hour)
			return err
		},
		"Increment": func(s *tiered.Store, _ iqkvs.Version) error {
			_, err := s.Increment(ctx, key, 1, 0)
			return err
		},
		"Swap": func(s *tiered.Store, _ iqkvs.Version) error {
			_, _, err := s.Swap(ctx, key, []byte("2"), o)
			return err
		},
		"Replace": func(s *tiered.Store, _ iqkvs.Version) error {
			_, err := s.Replace(ctx, key, []byte("2"), o)
			return err
		},
		"CompareAndSwap": func(s *tiered.Store, v iqkvs.Version) error {
			_, _, err := s.CompareAndSwap(ctx, key, v, []byte("2"), o)
			return err
		},
		"CompareAndDelete": func(s *tiered.Store, v iqkvs.Version) error {
			_, err := s.CompareAndDelete(ctx, key, v)
			return err
		},
		"CompareAndSwapValue": func(s *tiered.Store, _ iqkvs.Version) error {
			_, err := s.CompareAndSwapValue(ctx, key, []byte("1"), []byte("2"), o)
			return err
		},
		"AtomicSetMany": func(s *tiered.Store, _ iqkvs.Version) error {
			return s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: key, Value: []byte("2")}})
		},
		"AtomicDeleteMany": func(s *tiered.Store, _ iqkvs.Version) error { return s.AtomicDeleteMany(ctx, []string{key}) },
		"Txn": func(s *tiered.Store, _ iqkvs.Version) error {
			return s.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(key, []byte("2"), o) })
		},
		"DeletePrefix": func(s *tiered.Store, _ iqkvs.Version) error { return s.DeletePrefix(ctx, key) },
		"Clear":        func(s *tiered.Store, _ iqkvs.Version) error { return s.Clear(ctx) },
	}
	for policy, opts := range map[string][]tiered.Option{
		"Through": nil,
		"Around":  {tiered.WithWritePolicy(tiered.WriteAround)},
	} {
		for name, op := range ops {
			t.Run(policy+"/"+name, func(t *testing.T) {
				holds := kvtest.NewFake(keeping)
				if err := holds.Set(ctx, key, []byte("1")); err != nil {
					t.Fatal(err)
				}
				seeded, _, err := holds.GetVersioned(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				l1 := kvtest.NewFake(keeping)
				store := tiered.Wrap(l1, kvtest.NewFaulty(holds, kvtest.FaultConfig{AmbiguousWriteRate: 1}), opts...)
				defer closeStore(t, store)
				wantValue(t, "the read that fills L1", store, key, "1")
				wantValue(t, "L1 before the write", l1, key, "1")

				if err := op(store, seeded.Version); !iqkvs.IsAmbiguous(err) {
					t.Fatalf("the failure is not L2's ambiguous one: %v", err)
				}
				wantAbsent(t, "L1 after it", l1, key)
				want, found, err := holds.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				got, gotFound, err := store.Get(ctx, key)
				if err != nil || gotFound != found || !bytes.Equal(got, want) {
					t.Errorf("a read after it does not say what L2 holds: found=%v err=%v, L2 found=%v", gotFound, err, found)
				}
			})
		}
	}
}

// endsTheCaller is an L2 that takes a write after its caller's context has
// ended, as a deadline that passes while the request is in flight does.
type endsTheCaller struct {
	*kvtest.Fake
	end context.CancelFunc
}

func (e *endsTheCaller) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(e) }

func (e *endsTheCaller) Set(ctx context.Context, key string, value []byte) error {
	if err := e.Fake.Set(ctx, key, value); err != nil {
		return err
	}
	e.end()
	return context.Canceled // unclassified, as a store that is not a driver's may return it
}

func TestAnAmbiguousWriteIsRemovedFromL1AfterTheCallerHasGone(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	l1 := kvtest.NewFake(keeping)
	l2 := &endsTheCaller{Fake: kvtest.NewFake(keeping), end: cancel}
	if err := l2.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatal(err)
	}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)
	wantValue(t, "the read that fills L1", store, "k", "old")

	if err := store.Set(ctx, "k", []byte("new")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set returned %v", err)
	}
	wantValue(t, "the next read", store, "k", "new")
}

// TestAFillDoesNotLandAfterAnAmbiguousWrite is a read that took the old value
// from L2 before the write, and whose fill arrives after the removal.
func TestAFillDoesNotLandAfterAnAmbiguousWrite(t *testing.T) {
	ctx := t.Context()
	holds := &heldStore{Fake: kvtest.NewFake(keeping), get: newHold()}
	if err := holds.Fake.Set(ctx, "k", []byte("old")); err != nil {
		t.Fatal(err)
	}
	l1 := kvtest.NewFake(keeping)
	store := tiered.Wrap(l1, kvtest.NewFaulty(holds, kvtest.FaultConfig{AmbiguousWriteRate: 1}))
	defer closeStore(t, store)

	holds.get.arm()
	read := eventually(func() error {
		_, _, err := store.Get(ctx, "k")
		return err
	})
	holds.get.reached(t)
	if err := store.Set(ctx, "k", []byte("new")); !iqkvs.IsAmbiguous(err) {
		t.Fatalf("Set returned %v", err)
	}
	holds.get.let()
	settled(t, "the racing read", read)
	wantAbsent(t, "L1 after the racing fill", l1, "k")
	wantValue(t, "the next read", store, "k", "new")
}

// TestARefusedWriteLeavesL1Alone is the other side: L2 certainly did not take
// the write, so what L1 holds is still what L2 holds.
func TestARefusedWriteLeavesL1Alone(t *testing.T) {
	ctx := t.Context()
	l1, l2 := kvtest.NewFake(keeping), &heldStore{Fake: kvtest.NewFake(keeping)}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	l2.failWrite.Store(true)
	if err := store.Set(ctx, "k", []byte("new")); err == nil {
		t.Fatal("the write was not refused")
	}
	wantValue(t, "L1", l1, "k", "v")
}

// TestAClearThatFailedPartWayEmptiesL1 is an L2 that says its last request was
// refused, which says nothing about the ones before it.
func TestAClearThatFailedPartWayEmptiesL1(t *testing.T) {
	ctx := t.Context()
	l1, l2 := kvtest.NewFake(keeping), &heldStore{Fake: kvtest.NewFake(keeping)}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	l2.failClear.Store(true)
	if err := store.Clear(ctx); err == nil {
		t.Fatal("the clear was not refused")
	}
	wantAbsent(t, "L1", l1, "k")
}

// failsKeys is an L2 that fails the writes of the keys it is told to.
type failsKeys struct {
	*kvtest.Fake
	fail map[string]error
}

func (f *failsKeys) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *failsKeys) Set(ctx context.Context, key string, value []byte) error {
	if err := f.fail[key]; err != nil {
		return err
	}
	return f.Fake.Set(ctx, key, value)
}

func (f *failsKeys) Delete(ctx context.Context, key string) error {
	if err := f.fail[key]; err != nil {
		return err
	}
	return f.Fake.Delete(ctx, key)
}

// TestAFailedBatchNamesItsItems is a batch with one item L2 refused and one it
// may have taken. The joined error it used to be named neither, and was
// classified by the first, so the retry wrapper sent the second again.
func TestAFailedBatchNamesItsItems(t *testing.T) {
	ctx := t.Context()
	lost := &iqkvs.OpError{
		Operation: iqkvs.OpSet, Driver: "failing", Kind: iqkvs.KindTimeout,
		Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: iqkvs.ErrTimeout,
	}
	l2 := &failsKeys{kvtest.NewFake(keeping), map[string]error{"b": unreachable(iqkvs.OpSet), "c": lost}}
	store := tiered.Wrap(kvtest.NewFake(keeping), l2)
	defer closeStore(t, store)

	for name, c := range map[string]struct {
		keys    []string
		indexes []int
		partial bool
	}{
		"some": {[]string{"a", "b", "c"}, []int{1, 2}, true},
		"all":  {[]string{"b", "c"}, []int{0, 1}, false},
	} {
		items := make([]iqkvs.SetItem, len(c.keys))
		for i, k := range c.keys {
			items[i] = iqkvs.SetItem{Key: k, Value: []byte("v")}
		}
		for op, err := range map[string]error{"SetMany": store.SetMany(ctx, items), "DeleteMany": store.DeleteMany(ctx, c.keys)} {
			var batch *iqkvs.BatchError
			ok := errors.As(err, &batch)
			if !ok {
				t.Errorf("%s/%s returned %v, want a BatchError", name, op, err)
				continue
			}
			if !slices.Equal(batch.Indexes, c.indexes) || batch.Partial != c.partial {
				t.Errorf("%s/%s: Indexes=%v Partial=%v, want %v and %v", name, op, batch.Indexes, batch.Partial, c.indexes, c.partial)
			}
			if !iqkvs.IsAmbiguous(err) || iqkvs.IsRetryable(err) {
				t.Errorf("%s/%s hides the item L2 may have taken", name, op)
			}
		}
	}
}
