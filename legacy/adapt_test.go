package legacy_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
)

// These cases preserve the incumbent adapter semantics during migration.

// TestQ01ThreeMissRepresentations checks compatibility case Q-01.
func TestQ01ThreeMissRepresentations(t *testing.T) {
	t.Run("TheDefaultIsAnError", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}))
		value, err := g.StorageLoad("absent")
		if err == nil {
			t.Fatal("a miss returned no error; KVSMemory and KVSBigTable returned a 404")
		}
		if !errors.Is(err, legacy.ErrNotFound) {
			t.Errorf("a miss returned %v, want legacy.ErrNotFound", err)
		}
		if !errors.Is(err, iqkvs.ErrNotFound) {
			t.Error("the default miss does not satisfy errors.Is(err, iqkvs.ErrNotFound), " +
				"so a half-migrated call site cannot recognise it")
		}
		if value != nil {
			t.Errorf("a miss returned the value %q", value)
		}
	})

	t.Run("RedisSemanticsAreNilNil", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithRedisMissSemantics())
		value, err := g.StorageLoad("absent")
		if err != nil || value != nil {
			t.Errorf("got (%q, %v), want (nil, nil): KVSRedis returned a miss that way", value, err)
		}
	})

	t.Run("TheCallerSuppliesItsOwn", func(t *testing.T) {
		sentinel := errors.New("the application's own 404")
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}),
			legacy.WithMissError(func() error { return sentinel }))
		if _, err := g.StorageLoad("absent"); !errors.Is(err, sentinel) {
			t.Errorf("a miss returned %v, want the error the caller supplied", err)
		}
	})
}

// TestQ02ExpireOnAnAbsentKey checks compatibility case Q-02.
func TestQ02ExpireOnAnAbsentKey(t *testing.T) {
	t.Run("MemorySemanticsAre404", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}))
		if err := g.StorageExpire("absent", 60); !errors.Is(err, legacy.ErrNotFound) {
			t.Errorf("StorageExpire on an absent key returned %v; KVSMemory returned a 404", err)
		}
	})

	t.Run("RedisSemanticsAreSilence", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithRedisMissSemantics())
		if err := g.StorageExpire("absent", 60); err != nil {
			t.Errorf("StorageExpire on an absent key returned %v; EXPIRE reports zero, not an error", err)
		}
	})
}

// TestQ03SaveAndExpireWereTwoCalls checks compatibility case Q-03.
func TestQ03SaveAndExpireWereTwoCalls(t *testing.T) {
	t.Run("OffByDefaultTheValueIsWrittenImmediately", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store)
		if err := g.StorageSave("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, found, err := store.Get(testutil.CleanupContext(t), "k"); err != nil || !found {
			t.Errorf("the value was not written by StorageSave: found=%v err=%v", found, err)
		}
	})

	t.Run("OnTheSaveIsDeferredAndTheExpiryIsOneCall", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store, legacy.WithAtomicExpire())
		if err := g.StorageSave("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, found, _ := store.Get(testutil.CleanupContext(t), "k"); found {
			t.Error("the value was written before the expiry was known, which is the window this option closes")
		}
		if err := g.StorageExpire("k", 60); err != nil {
			t.Fatal(err)
		}
		value, found, err := store.Get(testutil.CleanupContext(t), "k")
		if err != nil || !found || string(value) != "v" {
			t.Fatalf("after the expiry: %q found=%v err=%v", value, found, err)
		}
		reader, ok := iqkvs.FeaturesOf(store).ExpirationReader()
		if !ok {
			t.Skip("this store cannot report an expiry")
		}
		info, err := reader.Expiration(testutil.CleanupContext(t), "k")
		if err != nil || info.State != iqkvs.ExpirationScheduled {
			t.Errorf("the key has no expiry after SetTTL: state %v err=%v", info.State, err)
		}
	})

	t.Run("AnyOtherCallFlushesTheDeferredSave", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store, legacy.WithAtomicExpire())
		if err := g.StorageSave("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, err := g.StorageExists("other"); err != nil {
			t.Fatal(err)
		}
		if _, found, _ := store.Get(testutil.CleanupContext(t), "k"); !found {
			t.Error("a deferred save survived a later call, so a value could be lost for ever")
		}
	})

	t.Run("TheCallerCanFlushItWithoutAnotherCall", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store, legacy.WithAtomicExpire())
		if err := g.StorageSave("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		flusher, ok := g.(interface{ FlushPendingSave() error })
		if !ok {
			t.Fatal("the documented escape hatch is not there")
		}
		if err := flusher.FlushPendingSave(); err != nil {
			t.Fatal(err)
		}
		if _, found, _ := store.Get(testutil.CleanupContext(t), "k"); !found {
			t.Error("FlushPendingSave did not write the deferred value")
		}
	})
}

// TestQ04PrefixScan is register rows Q-04 and Q-20: the prefix is literal, and
// the incumbent's unbounded materialisation is bounded by default.
func TestQ04PrefixScan(t *testing.T) {
	t.Run("ThePrefixIsLiteralNotAGlob", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store)
		for _, k := range []string{"a[b]c", "aXc", "abc"} {
			if err := g.StorageSave(k, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		keys, err := g.StoragePrefixScan("a[b]")
		if err != nil {
			t.Fatal(err)
		}
		if len(keys) != 1 || keys[0] != "a[b]c" {
			t.Errorf("a prefix containing a glob metacharacter selected %v; "+
				"KEYS would have read it as a character class and this does not", keys)
		}
	})

	t.Run("TheDefaultIsBounded", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithScanLimit(3))
		for _, k := range []string{"k1", "k2", "k3", "k4"} {
			if err := g.StorageSave(k, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := g.StoragePrefixScan("k"); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
			t.Errorf("a scan past the limit returned %v, want ErrBatchTooLarge; "+
				"a truncated list is a wrong answer that looks right", err)
		}
	})

	t.Run("ZeroRestoresTheIncumbentsUnboundedScan", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithScanLimit(0))
		for _, k := range []string{"k1", "k2", "k3", "k4"} {
			if err := g.StorageSave(k, []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		keys, err := g.StoragePrefixScan("k")
		if err != nil {
			t.Fatal(err)
		}
		if len(keys) != 4 {
			t.Errorf("got %d keys, want 4", len(keys))
		}
	})
}

// TestQ05AnEmptyScanReturnsNil checks compatibility case Q-05.
func TestQ05AnEmptyScanReturnsNil(t *testing.T) {
	g := legacy.Adapt(memory.NewBalanced(memory.Config{}))
	keys, err := g.StoragePrefixScan("nothing-here")
	if err != nil {
		t.Fatal(err)
	}
	if keys != nil {
		t.Errorf("an empty scan returned %#v; KVSMemory and KVSRedis returned a nil slice", keys)
	}
}

// TestQ06ExistsKeepsItsError is register row Q-06: the one place the adapter
// refuses to reproduce the incumbent, because reproducing it means destroying
// an error on purpose.
func TestQ06ExistsKeepsItsError(t *testing.T) {
	sentinel := errors.New("the backend's own failure")
	store := kvtest.NewFake(kvtest.FakeOptions{})
	g := legacy.Adapt(failingExists{Store: store, err: sentinel})
	_, err := g.StorageExists("k")
	if !errors.Is(err, sentinel) {
		t.Errorf("StorageExists returned %v; KVSRedis replaced every such error with "+
			"the string \"Database query execution 1\" and this does not", err)
	}
}

// failingExists is a store whose existence check fails with a known error.
type failingExists struct {
	iqkvs.Store
	err error
}

func (f failingExists) Exists(ctx context.Context, key string) (bool, error) { return false, f.err }

func (f failingExists) Descriptor() iqkvs.Descriptor { return iqkvs.Inspect(f.Store) }

// TestQ08AValueAndACounterShareARepresentation is register row Q-08, and it is
// what TestStorageIncr in the ported suite depends on.
func TestQ08AValueAndACounterShareARepresentation(t *testing.T) {
	t.Run("DecimalTextIncrementsInPlace", func(t *testing.T) {
		g := legacy.Adapt(memory.NewBalanced(memory.Config{}))
		if err := g.StorageSave("k", []byte("41")); err != nil {
			t.Fatal(err)
		}
		n, err := g.StorageIncr("k")
		if err != nil {
			t.Fatal(err)
		}
		if n != 42 {
			t.Errorf("incrementing a value saved as the text \"41\" gave %d", n)
		}
	})

	t.Run("AStoreWithAnotherEncodingIsRefusedRatherThanWrong", func(t *testing.T) {
		g := legacy.Adapt(nativeCounters{Fake: kvtest.NewFake(kvtest.FakeOptions{})})
		if _, err := g.StorageIncr("k"); !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("StorageIncr over a store with binary counters returned %v; "+
				"the incumbent's semantics only hold for decimal text", err)
		}
	})

	// KVSBigTable's counters were native, so a call site migrating off it
	// asks for native counters and gets the increment it had, and nothing
	// else: the option does not make a store of another encoding pass.
	t.Run("NativeCountersWhenTheCallerSaysSo", func(t *testing.T) {
		g := legacy.Adapt(nativeCounters{Fake: kvtest.NewFake(kvtest.FakeOptions{})}, legacy.WithNativeCounters())
		for want := 1; want <= 2; want++ {
			if n, err := g.StorageIncr("k"); err != nil || n != want {
				t.Errorf("StorageIncr with native counters allowed gave %d, %v; want %d", n, err, want)
			}
		}
		if n, err := g.StorageDecr("k"); err != nil || n != 1 {
			t.Errorf("StorageDecr gave %d, %v", n, err)
		}
	})
}

// nativeCounters is a store that has counters and declares an encoding the
// incumbent's semantics do not hold for. It embeds the concrete fake rather
// than the Store interface so that everything else, the Counter included, is
// still there: the refusal under test has to be about the encoding and not
// about a missing method.
type nativeCounters struct{ *kvtest.Fake }

func (n nativeCounters) Descriptor() iqkvs.Descriptor {
	d := n.Fake.Descriptor()
	d.CounterEncoding = iqkvs.CounterEncodingNative
	return d
}

// TestQ12ReadyIsALiveCheck checks compatibility case Q-12.
func TestQ12ReadyIsALiveCheck(t *testing.T) {
	t.Run("AStoreWithNoPingerIsAlwaysReady", func(t *testing.T) {
		g := legacy.Adapt(noPinger{kvtest.NewFake(kvtest.FakeOptions{})})
		if !g.Ready() {
			t.Error("an in-process store with no Pinger reported not ready")
		}
	})

	t.Run("ANilStoreIsNotReadyAndRefusesEveryCall", func(t *testing.T) {
		g := legacy.Adapt(nil)
		if g.Ready() {
			t.Error("Adapt(nil).Ready() is true")
		}
		if _, err := g.StorageLoad("k"); !errors.Is(err, legacy.ErrNotReady) {
			t.Errorf("StorageLoad on a nil store returned %v, want ErrNotReady", err)
		}
		if err := g.StorageSave("k", nil); !errors.Is(err, legacy.ErrNotReady) {
			t.Errorf("StorageSave on a nil store returned %v, want ErrNotReady", err)
		}
	})
}

// noPinger hides a store's Pinger, which is how an in-process store looks.
type noPinger struct{ iqkvs.Store }

func (n noPinger) Descriptor() iqkvs.Descriptor { return iqkvs.Inspect(n.Store) }

// TestQ17ANonPositiveExpiry is register row Q-17, where the incumbent's two
// backends did opposite things and an adapter has to choose.
func TestQ17ANonPositiveExpiry(t *testing.T) {
	t.Run("MemorySemanticsMakeTheKeyPermanent", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store)
		if err := g.StorageSave("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := g.StorageExpire("k", 60); err != nil {
			t.Fatal(err)
		}
		if err := g.StorageExpire("k", 0); err != nil {
			t.Fatalf("a zero expiry returned %v; go-cache stored it as no expiry at all", err)
		}
		reader, ok := iqkvs.FeaturesOf(store).ExpirationReader()
		if !ok {
			t.Skip("this store cannot report an expiry")
		}
		info, err := reader.Expiration(testutil.CleanupContext(t), "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("a zero expiry left the key in state %v; go-cache made it permanent", info.State)
		}
	})

	t.Run("RedisSemanticsDeleteTheKey", func(t *testing.T) {
		store := memory.NewBalanced(memory.Config{})
		g := legacy.Adapt(store, legacy.WithRedisMissSemantics())
		if err := g.StorageSave("k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := g.StorageExpire("k", 0); err != nil {
			t.Fatal(err)
		}
		if _, found, _ := store.Get(testutil.CleanupContext(t), "k"); found {
			t.Error("EXPIRE with zero seconds deletes the key, and this one survived")
		}
	})
}

// TestQ18DeletingAnAbsentKeyIsNotAnError checks compatibility case Q-18.
func TestQ18DeletingAnAbsentKeyIsNotAnError(t *testing.T) {
	g := legacy.Adapt(memory.NewBalanced(memory.Config{}))
	if err := g.StorageDelete("absent"); err != nil {
		t.Errorf("deleting an absent key returned %v; all three incumbent backends returned nil", err)
	}
}

// TestExpireTouchesRatherThanRewrites checks the thing the incumbent did by
// rewriting the value with a duration: the value is unchanged afterwards.
func TestExpireTouchesRatherThanRewrites(t *testing.T) {
	store := memory.NewBalanced(memory.Config{})
	g := legacy.Adapt(store)
	if err := g.StorageSave("k", []byte("original")); err != nil {
		t.Fatal(err)
	}
	if err := g.StorageExpire("k", 600); err != nil {
		t.Fatal(err)
	}
	value, err := g.StorageLoad("k")
	if err != nil {
		t.Fatal(err)
	}
	if string(value) != "original" {
		t.Errorf("the value became %q after an expiry", value)
	}
}
