package tiered_test

import (
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// A write-through copy decides whether anything changed under the key's lock,
// not before taking it. The first write has reached L2 and waits; a second
// write reaches L2 and is copying into L1 under the key's lock; the first goes
// on and must wait for that lock. Once both have returned, a read answers as L2
// does. A check made before the lock passes every other test here and fails
// this one.
func TestAWriteThroughCopyIsCheckedUnderTheKeysLock(t *testing.T) {
	ctx := context.Background()
	l1 := &heldSetL1{Fake: kvtest.NewFake(keeping), value: "v2", h: newHold()}
	l2 := &appliedThenHeldL2{Fake: kvtest.NewFake(keeping), after: newHold()}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	l2.after.arm()
	first := eventually(func() error { return store.Set(ctx, "k", []byte("v1")) })
	l2.after.reached(t)

	l1.h.arm()
	second := eventually(func() error { return store.Set(ctx, "k", []byte("v2")) })
	l1.h.reached(t) // the second write's copy is in L1.Set, under the lock

	l2.after.let()                     // the first write goes on to its copy
	time.Sleep(100 * time.Millisecond) // and waits for the lock
	l1.h.let()
	settled(t, "the second write", second)
	settled(t, "the first write", first)

	l1v, l1f, _ := l1.Get(ctx, "k")
	l2v, l2f, _ := l2.Get(ctx, "k")
	t.Logf("L2: %q %v; L1: %q %v", l2v, l2f, l1v, l1f)
	wantAsL2(t, store, l2.Fake, "k")
}

// The removal a write-through write makes in place of its copy counts as a
// change. A write whose count moved (another key in its stripe changed) takes
// its key out of L1; a fill that read L2 before the write, and took its count
// after the other key's change, must not put back the value the write
// replaced, which it would if the removal were not counted.
func TestARemovalInPlaceOfACopyCountsAChange(t *testing.T) {
	ctx := context.Background()
	l1 := kvtest.NewFake(keeping)
	l2 := &gatedL2{Fake: kvtest.NewFake(keeping), setValue: "v1", beforeSet: newHold(), getKey: "k", afterGet: newHold()}
	if err := l2.Fake.Set(ctx, "k", []byte("v0")); err != nil {
		t.Fatal(err)
	}
	store := tiered.Wrap(l1, l2)
	defer closeStore(t, store)

	l2.beforeSet.arm()
	write := eventually(func() error { return store.Set(ctx, "k", []byte("v1")) })
	l2.beforeSet.reached(t) // the write took its count, and has not reached L2

	if err := store.Set(ctx, inTheSameStripe(t, store, "k"), []byte("x")); err != nil {
		t.Fatal(err)
	}

	l2.afterGet.arm()
	read := make(chan string, 1)
	go func() { v, _, _ := store.Get(ctx, "k"); read <- string(v) }()
	l2.afterGet.reached(t) // the fill has read v0 from L2

	l2.beforeSet.let()
	settled(t, "the write", write) // L2 has v1; L1 had the key taken out
	l2.afterGet.let()
	<-read

	l1v, l1f, _ := l1.Get(ctx, "k")
	l2v, l2f, _ := l2.Fake.Get(ctx, "k")
	t.Logf("L2: %q %v; L1: %q %v", l2v, l2f, l1v, l1f)
	wantAsL2(t, store, l2.Fake, "k")
}

// With nothing changed between its L2 write and its copy, a write-through
// write leaves its value in L1, under every policy that copies: the check
// above must not turn write-through into write-around.
func TestAWriteThroughCopyIsMadeWhenNothingChanged(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		opts []tiered.Option
	}{
		{"Through", nil},
		{"ThroughBounded", []tiered.Option{tiered.WithL1TTL(time.Hour)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l1 := kvtest.NewFake(keeping)
			l2 := kvtest.NewFake(keeping)
			store := tiered.Wrap(l1, l2, tc.opts...)
			defer closeStore(t, store)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			v, found, err := l1.Get(ctx, "k")
			if err != nil || !found || string(v) != "v" {
				t.Errorf("L1 after a write-through Set with nothing else changing: found=%v err=%v, want the value written", found, err)
			}
		})
	}
}
