package legacy_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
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

// This file reimplements the incumbent's memory backend so that the adapter can
// be compared with something other than itself.
//
// The sources are the incumbent's own files:
//
//	storage_memory.go   KVSMemory, over github.com/patrickmn/go-cache v2.1.0
//	interface.go        GenericKVStore
//
// and, where a behaviour belongs to the cache rather than to the incumbent,
// github.com/patrickmn/go-cache@v2.1.0 cache.go.

// apiError stands in for *apierror.APIError.
//
// Only one thing about it matters to this repository: the method set that
// decides a miss. apierror.Is404Error is GetErrorCode(err) == 404, and
// GetErrorCode reads the ErrorCode field that *APIError also exposes through
// StatusHTTP() int (apierror/v3 apierror.go:583). legacy.IsIncumbentMiss looks
// for that method and nothing else, so this type exercises the real link.
type apiError struct {
	code    int
	field   string
	message string
}

func (e *apiError) Error() string { return fmt.Sprintf("%s: %s (%d)", e.field, e.message, e.code) }

// StatusHTTP returns the HTTP status code for the error, as
// apierror/v3 apierror.go:583 does, including its zero-means-500 rule.
func (e *apiError) StatusHTTP() int {
	if e == nil || e.code == 0 {
		return 500
	}
	return e.code
}

func newAPIError(code int, field, message string) error {
	return &apiError{code: code, field: field, message: message}
}

// incumbentItem is go-cache's Item: the stored value and an expiry.
//
// go-cache holds the expiry as Unix nanoseconds where zero means none
// (cache.go:20 and :57-64). This holds a time and a flag instead, which encodes
// the same two states without inheriting the one artefact of that
// representation: a deadline before 1970 has a negative UnixNano, which
// go-cache's "greater than zero" test reads as no expiry at all. The
// conformance suite runs a clock set before the epoch on purpose, and failing
// there would be a fact about go-cache's integer encoding rather than about
// anything this repository or the incumbent's own callers can observe.
type incumbentItem struct {
	object    any
	expires   time.Time
	hasExpiry bool
}

// incumbentMemory reimplements KVSMemory over a reimplementation of the parts
// of go-cache it uses.
//
// The clock is injectable because the conformance suite needs to move time and
// go-cache reads time.Now directly; nothing else about it differs.
type incumbentMemory struct {
	mu    sync.Mutex
	items map[string]incumbentItem
	ready bool
	now   func() time.Time
}

func newIncumbentMemory(now func() time.Time) *incumbentMemory {
	if now == nil {
		now = time.Now
	}
	// storage_memory.go:19-24 -- NewKVSMemory sets ready true and builds a
	// cache with no default expiration.
	return &incumbentMemory{items: map[string]incumbentItem{}, ready: true, now: now}
}

// Now returns this store's idea of the time.
//
// go-cache reads time.Now directly and has no such method. This one has it
// because the conformance suite needs to move time, and because legacy.Import
// asks a store underneath for its clock through exactly this method set: the
// expiries it remembers have to be measured on the clock the store expires on.
func (m *incumbentMemory) Now() time.Time { return m.now() }

// Ready reports whether the store is ready. storage_memory.go:27-32 -- a nil
// receiver is not ready, and otherwise the answer is a field fixed at
// construction.
func (m *incumbentMemory) Ready() bool {
	if m == nil {
		return false
	}
	return m.ready
}

// notReady is the error every incumbent method returns when Ready is false.
// storage_memory.go:37, :46, :62, :76, :87, :101, :125 -- the same call with
// the same three arguments in every method.
func notReady() error { return newAPIError(500, "KVSMemory", "not ready") }

// set is go-cache's Set (cache.go:51-68). A duration at or below zero stores no
// expiry at all, which is the behaviour StorageExpire inherits for a
// non-positive number of seconds.
func (m *incumbentMemory) set(k string, v any, d time.Duration) {
	it := incumbentItem{object: v}
	if d > 0 {
		it.expires, it.hasExpiry = m.now().Add(d), true
	}
	m.items[k] = it
}

// get is go-cache's Get (cache.go:120-137): an item past its expiry is not
// found, and is left in place for the janitor.
func (m *incumbentMemory) get(k string) (any, bool) {
	it, ok := m.items[k]
	if !ok {
		return nil, false
	}
	if it.hasExpiry && m.now().After(it.expires) {
		return nil, false
	}
	return it.object, true
}

// StorageSave stores value with no expiry. storage_memory.go:35-41 -- the
// caller's slice is stored as it is, so a later mutation by the caller changes
// what is stored, and cache.NoExpiration clears any expiry the key had.
func (m *incumbentMemory) StorageSave(keyname string, value []byte) error {
	if !m.Ready() {
		return notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.set(keyname, value, -1)
	return nil
}

// StorageLoad returns the value. storage_memory.go:44-57 -- a miss is a 404
// carrying "KVSMemory"/"not found", and a stored value that is not a non-nil
// []byte is a 500 saying the type assertion failed, which is what a value
// stored as nil produces on the way back out.
func (m *incumbentMemory) StorageLoad(keyname string) ([]byte, error) {
	if !m.Ready() {
		return nil, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.get(keyname)
	if !found {
		return nil, newAPIError(404, "KVSMemory", "not found")
	}
	output, ok := value.([]byte)
	if !ok || output == nil {
		return nil, newAPIError(500, "KVSMemory", "type assertion failed")
	}
	return output, nil
}

// StorageExpire sets an expiry on an existing key. storage_memory.go:60-71 --
// an absent key is a 404, and the value is rewritten with the new duration
// rather than touched, so the expiry replaces whatever was there.
func (m *incumbentMemory) StorageExpire(keyname string, seconds int) error {
	if !m.Ready() {
		return notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.get(keyname)
	if !found {
		return newAPIError(404, "KVSMemory", "not found")
	}
	m.set(keyname, value, time.Duration(seconds)*time.Second)
	return nil
}

// StorageExists reports whether the key is present. storage_memory.go:74-82 --
// an absent key is (false, nil), not an error, which is the one place the
// incumbent's memory backend reports a miss without a 404.
func (m *incumbentMemory) StorageExists(keyname string) (bool, error) {
	if !m.Ready() {
		return false, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, found := m.get(keyname)
	return found, nil
}

// StorageDelete removes the key. storage_memory.go:85-91 -- deleting a key that
// is not there is not an error.
func (m *incumbentMemory) StorageDelete(keyname string) error {
	if !m.Ready() {
		return notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.items, keyname)
	return nil
}

// StorageIncr adds one. storage_memory.go:95-97.
func (m *incumbentMemory) StorageIncr(keyname string) (int, error) {
	return m.storageIncrX(keyname, 1)
}

// StorageDecr subtracts one. storage_memory.go:118-120.
func (m *incumbentMemory) StorageDecr(keyname string) (int, error) {
	return m.storageIncrX(keyname, -1)
}

// storageIncrX is StorageIncrX. storage_memory.go:99-115 -- an absent key
// starts at zero; a present one is decoded with strconv.Atoi after an
// unchecked assertion to []byte, so a value that is not an integer is a 500 and
// a value that is not a []byte is a panic; the result is written back as
// decimal text with no expiry, which is why an ordinary value saved as "12345"
// and a counter are the same thing.
func (m *incumbentMemory) storageIncrX(keyname string, incr int) (int, error) {
	if !m.Ready() {
		return 0, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	value, found := m.get(keyname)
	intval := 0
	if found && value != nil {
		var err error
		intval, err = strconv.Atoi(string(value.([]byte)))
		if err != nil {
			return 0, newAPIError(500, "KVSMemory", err.Error())
		}
	}
	intval += incr
	m.set(keyname, []byte(strconv.Itoa(intval)), -1)
	return intval, nil
}

// StoragePrefixScan returns the keys with the prefix. storage_memory.go:123-135
// -- a literal prefix over a copy of the whole key space, in map iteration
// order, returning a nil slice when nothing matches.
func (m *incumbentMemory) StoragePrefixScan(keyprefix string) ([]string, error) {
	if !m.Ready() {
		return nil, notReady()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var matchedKeys []string
	for key := range m.items {
		if _, live := m.get(key); !live {
			continue
		}
		if strings.HasPrefix(key, keyprefix) {
			matchedKeys = append(matchedKeys, key)
		}
	}
	return matchedKeys, nil
}

// TestImportConformance runs the whole conformance suite over the incumbent's
// own semantics, reached through Import.
//
// This is the claim Import makes: that a store behind the incumbent's interface
// can be presented as an iqkvs.Store which does exactly what it says and
// nothing it does not. The suite reads the descriptor and tests what it finds,
// so a capability Import advertised and could not honour fails here.
func TestImportConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return legacy.Import(newIncumbentMemory(clock.Now), legacy.WithIncumbentName("kvsmemory"))
	}, kvtest.WithClock(clock))
}

// TestImportedDescriptorAdvertisesExactlyWhatItCanDo pins the descriptor, since
// the suite above only tests what the descriptor claims: a descriptor that
// claimed less would pass it while being useless, and one that claimed more
// would fail it for the wrong reason.
func TestImportedDescriptorAdvertisesExactlyWhatItCanDo(t *testing.T) {
	d := iqkvs.Inspect(legacy.Import(newIncumbentMemory(nil)))

	want := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapCounter
	if d.Capabilities != want {
		t.Errorf("capabilities are %v, want exactly %v", d.Capabilities, want)
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.EmulatedWeak {
		t.Errorf("ttl support is %v; it is a save followed by an expire, which is %v",
			got, iqkvs.EmulatedWeak)
	}
	if got := d.SupportFor(iqkvs.CapCounter); got != iqkvs.EmulatedWeak {
		t.Errorf("counter support is %v; it is a read, a decode and a write, which is %v",
			got, iqkvs.EmulatedWeak)
	}
	if d.TTL.Resolution != time.Second {
		t.Errorf("ttl resolution is %v; StorageExpire takes whole seconds", d.TTL.Resolution)
	}
	if len(d.Notes) == 0 {
		t.Error("the descriptor publishes no notes, and the context limitation has nowhere else to be said")
	}
	var saysSo bool
	for _, n := range d.Notes {
		if strings.Contains(n, "cancellation") && strings.Contains(n, "in flight") {
			saysSo = true
		}
	}
	if !saysSo {
		t.Errorf("no note says what cancellation does and does not do: %q", d.Notes)
	}
}

// TestRequireRefusesWhatImportDoesNotHave is the other half of publishing a
// descriptor: a caller that needs enumeration is told before it starts rather
// than at the call.
func TestRequireRefusesWhatImportDoesNotHave(t *testing.T) {
	s := legacy.Import(newIncumbentMemory(nil))

	for _, want := range []iqkvs.Capability{
		iqkvs.CapScan, iqkvs.CapWatch, iqkvs.CapBatch, iqkvs.CapConditional,
		iqkvs.CapVersion, iqkvs.CapTxn, iqkvs.CapPersistent, iqkvs.CapClear,
	} {
		if err := iqkvs.Require(s, iqkvs.Requirements{Capabilities: want, Strict: true}); err == nil {
			t.Errorf("Require accepted %v, which this store does not have", want)
		}
	}

	// And it accepts what the store does have, so the test above is not
	// passing because Require refuses everything.
	err := iqkvs.Require(s, iqkvs.Requirements{
		Capabilities:      iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapCounter,
		Strict:            true,
		AllowEmulatedWeak: iqkvs.CapTTL | iqkvs.CapCounter,
	})
	if err != nil {
		t.Errorf("Require refused what the descriptor advertises: %v", err)
	}

	// A caller that insists its counters are atomic is refused, which is the
	// case the support level exists for.
	err = iqkvs.Require(s, iqkvs.Requirements{
		Capabilities: iqkvs.CapCounter,
		MinSupport:   iqkvs.Native,
	})
	if err == nil {
		t.Error("Require accepted a demand for native counters over a read-modify-write")
	}
}

// countingIncumbent records how many times the store underneath was reached.
type countingIncumbent struct {
	*incumbentMemory
	calls int
}

func (c *countingIncumbent) StorageLoad(k string) ([]byte, error) {
	c.calls++
	return c.incumbentMemory.StorageLoad(k)
}

func (c *countingIncumbent) StorageSave(k string, v []byte) error {
	c.calls++
	return c.incumbentMemory.StorageSave(k, v)
}

func (c *countingIncumbent) StorageDelete(k string) error {
	c.calls++
	return c.incumbentMemory.StorageDelete(k)
}

func (c *countingIncumbent) StorageExists(k string) (bool, error) {
	c.calls++
	return c.incumbentMemory.StorageExists(k)
}

func (c *countingIncumbent) StorageExpire(k string, s int) error {
	c.calls++
	return c.incumbentMemory.StorageExpire(k, s)
}

// TestACancelledContextReturnsWithoutTouchingTheStore is the driver report item 2 as
// far as this wrapper can honour it, and the descriptor says so in as many
// words.
//
// What cannot be tested here is the other half, because it does not exist: a
// call already in flight cannot be cancelled, since the interface underneath
// has no context to cancel. That is published in the descriptor's notes and
// pinned by the descriptor test above.
func TestACancelledContextReturnsWithoutTouchingTheStore(t *testing.T) {
	counted := &countingIncumbent{incumbentMemory: newIncumbentMemory(nil)}
	s := legacy.Import(counted)

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	cancel()

	if _, _, err := s.Get(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Get returned %v, want context.Canceled", err)
	}
	if err := s.Set(ctx, "k", []byte("v")); !errors.Is(err, context.Canceled) {
		t.Errorf("Set returned %v, want context.Canceled", err)
	}
	if err := s.Delete(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Delete returned %v, want context.Canceled", err)
	}
	e, _ := iqkvs.FeaturesOf(s).Exister()
	if _, err := e.Exists(ctx, "k"); !errors.Is(err, context.Canceled) {
		t.Errorf("Exists returned %v, want context.Canceled", err)
	}
	c, _ := iqkvs.FeaturesOf(s).Counter()
	if _, err := c.Increment(ctx, "k", 1, 0); !errors.Is(err, context.Canceled) {
		t.Errorf("Increment returned %v, want context.Canceled", err)
	}
	w, _ := iqkvs.FeaturesOf(s).TTLWriter()
	if err := w.SetTTL(ctx, "k", []byte("v"), time.Minute); !errors.Is(err, context.Canceled) {
		t.Errorf("SetTTL returned %v, want context.Canceled", err)
	}

	if counted.calls != 0 {
		t.Errorf("the store underneath was called %d time(s) for a context that was already cancelled", counted.calls)
	}
}

// TestAMissIsNeverAnError holds Import to the rule the whole repository rests
// on, over each of the two miss representations it has to recognise.
func TestAMissIsNeverAnError(t *testing.T) {
	t.Run("A404FromTheIncumbent", func(t *testing.T) {
		s := legacy.Import(newIncumbentMemory(nil))
		value, found, err := s.Get(testutil.CleanupContext(t), "absent")
		if err != nil || found || value != nil {
			t.Errorf("got (%q, %v, %v), want (nil, false, nil)", value, found, err)
		}
	})

	t.Run("NilNilFromTheRedisArm", func(t *testing.T) {
		s := legacy.Import(redisStyleMiss{newIncumbentMemory(nil)})
		value, found, err := s.Get(testutil.CleanupContext(t), "absent")
		if err != nil || found || value != nil {
			t.Errorf("got (%q, %v, %v), want (nil, false, nil)", value, found, err)
		}
	})
}

// redisStyleMiss reports a miss the way KVSRedis did: (nil, nil), from
// storage_redis.go:135-137, where redis.ErrNil becomes a nil error and a nil
// value.
type redisStyleMiss struct{ *incumbentMemory }

func (r redisStyleMiss) StorageLoad(k string) ([]byte, error) {
	v, err := r.incumbentMemory.StorageLoad(k)
	if err != nil && legacy.IsIncumbentMiss(err) {
		return nil, nil
	}
	return v, err
}

// TestAnEmptyValueSurvivesTheRoundTrip is the case the (nil, nil) miss is one
// mistake away from swallowing.
func TestAnEmptyValueSurvivesTheRoundTrip(t *testing.T) {
	s := legacy.Import(redisStyleMiss{newIncumbentMemory(nil)})
	if err := s.Set(testutil.CleanupContext(t), "k", []byte{}); err != nil {
		t.Fatal(err)
	}
	value, found, err := s.Get(testutil.CleanupContext(t), "k")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("an empty value read back as a miss")
	}
	if len(value) != 0 {
		t.Errorf("read back %q", value)
	}
}

// TestTheImportedDescriptorAndTheMethodsAgree runs the check the wrappers gate
// runs over every wrapper in the repository.
//
// That gate does not reach this constructor, and reading why is worth a
// sentence. Its enumerating rule reports an exported function whose first
// parameter is an iqkvs.Store and whose first result has a Descriptor method.
// Import's first parameter is a GenericKVStore, and Adapt's first result is one,
// which has no Descriptor method and does not embed the store interface. Both
// are outside the rule by construction rather than by oversight: neither is a
// wrapper of a store by a store, which is the shape the rule is about.
//
// So the check runs here instead, over each backend, because a descriptor built
// by hand is exactly where a capability can be claimed that no method serves --
// naming BackendBigtable removes CapTTL, and a SetTTL left reachable after that
// would be the defect this check exists to find.
func TestTheImportedDescriptorAndTheMethodsAgree(t *testing.T) {
	for _, b := range []legacy.Backend{
		legacy.BackendUnknown, legacy.BackendMemory, legacy.BackendRedis, legacy.BackendBigtable,
	} {
		t.Run(b.String(), func(t *testing.T) {
			s := legacy.Import(newIncumbentMemory(nil), legacy.WithIncumbentBackend(b))
			if err := iqkvs.CheckDescriptorConsistency(s); err != nil {
				t.Error(err)
			}
		})
	}
}
