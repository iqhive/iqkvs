package iqkvs_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// mapStore is a small store used to exercise the helpers. It implements the
// optional interfaces the helpers need, and nothing else, so that a helper's
// behaviour on a store that lacks them can be tested too.
type mapStore struct {
	mu       sync.Mutex
	data     map[string][]byte
	versions map[string]uint64
	next     uint64
	desc     iqkvs.Descriptor
	closed   bool
	closes   int
}

func newMapStore() *mapStore {
	d := descriptorWith(iqkvs.CapBatch|iqkvs.CapVersion, iqkvs.Native)
	d.Driver = "mapstore"
	return &mapStore{data: map[string][]byte{}, versions: map[string]uint64{}, desc: d}
}

func (m *mapStore) Descriptor() iqkvs.Descriptor { return m.desc }

func (m *mapStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	return v, ok, nil
}

func (m *mapStore) Set(_ context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.next++
	m.data[key] = value
	m.versions[key] = m.next
	return nil
}

func (m *mapStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	delete(m.versions, key)
	return nil
}

func (m *mapStore) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closes++
	m.closed = true
	return nil
}

func (m *mapStore) GetMany(_ context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		v, ok := m.data[k]
		dst = append(dst, iqkvs.GetResult{Key: k, Value: v, Found: ok})
	}
	return dst, nil
}

func (m *mapStore) GetVersioned(_ context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	if !ok {
		return iqkvs.VersionedValue{}, false, nil
	}
	return iqkvs.VersionedValue{Value: v, Version: m.versionOf(key)}, true, nil
}

func (m *mapStore) versionOf(key string) iqkvs.Version {
	n := m.versions[key]
	return iqkvs.Version{Driver: "mapstore", Token: []byte{byte(n), byte(n >> 8)}}
}

func (m *mapStore) CompareAndSwap(_ context.Context, key string, expected iqkvs.Version, replacement []byte, _ iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, exists := m.data[key]
	var current iqkvs.Version
	if exists {
		current = m.versionOf(key)
	}
	if !current.Equal(expected) {
		return false, iqkvs.Version{}, nil
	}
	m.next++
	m.data[key] = replacement
	m.versions[key] = m.next
	return true, m.versionOf(key), nil
}

func (m *mapStore) CompareAndDelete(context.Context, string, iqkvs.Version) (bool, error) {
	return false, iqkvs.ErrUnsupported
}

func TestCloseHandlesBothKinds(t *testing.T) {
	m := newMapStore()
	if err := iqkvs.Close(m); err != nil {
		t.Fatal(err)
	}
	if !m.closed {
		t.Error("Close did not reach a store that owns resources")
	}

	// A store that owns nothing must not require a type assertion at the call
	// site, so `defer iqkvs.Close(store)` is always correct.
	type bare struct{ iqkvs.Store }
	if err := iqkvs.Close(bare{}); err != nil {
		t.Errorf("closing a store that owns nothing returned %v", err)
	}
}

func TestGetErrReportsAMissAsAnUnwrappedSentinel(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	m := newMapStore()

	_, err := iqkvs.GetErr(ctx, m, "absent")
	if !errors.Is(err, iqkvs.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	// Unwrapped, so the comparison is exact and a miss can never be mistaken
	// for an operational failure.
	if err != iqkvs.ErrNotFound { //nolint:errorlint,err113 // exactness is the property under test
		t.Error("ErrNotFound was wrapped; the sentinel must be returned as itself")
	}

	if serr := m.Set(ctx, "k", []byte("v")); serr != nil {
		t.Fatal(serr)
	}
	got, err := iqkvs.GetErr(ctx, m, "k")
	if err != nil || string(got) != "v" {
		t.Errorf("GetErr = %q, %v", got, err)
	}
}

func TestGetOrAndGetOrSet(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	m := newMapStore()

	got, err := iqkvs.GetOr(ctx, m, "absent", []byte("fallback"))
	if err != nil || string(got) != "fallback" {
		t.Errorf("GetOr = %q, %v", got, err)
	}
	if _, found, _ := m.Get(ctx, "absent"); found {
		t.Error("GetOr wrote to the store")
	}

	got, err = iqkvs.GetOrSet(ctx, m, "absent", []byte("stored"))
	if err != nil || string(got) != "stored" {
		t.Errorf("GetOrSet = %q, %v", got, err)
	}
	if v, found, _ := m.Get(ctx, "absent"); !found || string(v) != "stored" {
		t.Error("GetOrSet did not store the fallback")
	}
}

// GetMap refuses to loop, because turning one round trip into one per key is
// exactly what a caller choosing a batch call was avoiding.
func TestGetMapRequiresARealBatchRead(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	m := newMapStore()
	for _, k := range []string{"a", "b"} {
		if err := m.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	got, err := iqkvs.GetMap(ctx, m, []string{"a", "b", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || string(got["a"]) != "a" {
		t.Errorf("GetMap = %v", got)
	}
	if _, present := got["missing"]; present {
		t.Error("an absent key appeared in the map")
	}

	_, err = iqkvs.GetMap(ctx, &minimal{descriptorWith(0, iqkvs.Native)}, []string{"a"})
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("err = %v, want ErrUnsupported", err)
	}
	if !strings.Contains(err.Error(), "emulate") {
		t.Error("the error does not tell the caller how to opt into the loop")
	}
}

func TestUpdateRetriesUntilItWins(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	m := newMapStore()
	if err := m.Set(ctx, "k", []byte("0")); err != nil {
		t.Fatal(err)
	}

	calls := 0
	err := iqkvs.Update(ctx, m, "k", func(current []byte, found bool) ([]byte, error) {
		calls++
		if !found {
			t.Error("the key should exist")
		}
		if calls == 1 {
			// Simulate another writer getting there first, so the swap fails
			// and the function must run again against the new value.
			if err := m.Set(ctx, "k", []byte("intervening")); err != nil {
				t.Fatal(err)
			}
		}
		return append(append([]byte(nil), current...), '!'), nil
	}, iqkvs.TxnOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if calls < 2 {
		t.Errorf("the update function ran %d time(s); a lost race must re-run it", calls)
	}
	if v, _, _ := m.Get(ctx, "k"); string(v) != "intervening!" {
		t.Errorf("final value %q; the retry did not see the intervening write", v)
	}
}

func TestUpdateSkip(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	m := newMapStore()
	if err := m.Set(ctx, "k", []byte("original")); err != nil {
		t.Fatal(err)
	}

	err := iqkvs.Update(ctx, m, "k", func([]byte, bool) ([]byte, error) {
		return nil, iqkvs.ErrSkipUpdate
	}, iqkvs.TxnOptions{})
	if err != nil {
		t.Fatalf("skipping reported an error: %v", err)
	}
	if v, _, _ := m.Get(ctx, "k"); string(v) != "original" {
		t.Errorf("the value changed to %q", v)
	}
}

func TestUpdateGivesUpRatherThanSpinningForever(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	m := newMapStore()
	if err := m.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	// Always lose the race: an unbounded optimistic retry here would be an
	// infinite loop that presents as a hang.
	err := iqkvs.Update(ctx, m, "k", func([]byte, bool) ([]byte, error) {
		if err := m.Set(ctx, "k", []byte("moved")); err != nil {
			t.Fatal(err)
		}
		return []byte("mine"), nil
	}, iqkvs.TxnOptions{MaxAttempts: 3})

	if !errors.Is(err, iqkvs.ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
	if !strings.Contains(err.Error(), "3 attempts") {
		t.Errorf("the error does not say how many attempts were made: %v", err)
	}
}

func TestUpdateRefusesAStoreThatCannotDoItSafely(t *testing.T) {
	err := iqkvs.Update(testutil.CleanupContext(t), newMinimalStore(), "k",
		func([]byte, bool) ([]byte, error) { return []byte("x"), nil }, iqkvs.TxnOptions{})

	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Fatalf("err = %v, want ErrUnsupported", err)
	}
	if !strings.Contains(err.Error(), "silently loses concurrent changes") {
		t.Errorf("the error does not explain why the unsafe version is not offered: %v", err)
	}
}

func newMinimalStore() *minimal { return &minimal{descriptorWith(0, iqkvs.Native)} }

func TestUpdateHonoursContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m := newMapStore()
	if err := m.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	err := iqkvs.Update(ctx, m, "k", func([]byte, bool) ([]byte, error) {
		if err := m.Set(ctx, "k", []byte("moved")); err != nil {
			t.Fatal(err)
		}
		cancel()
		return []byte("mine"), nil
	}, iqkvs.TxnOptions{MaxAttempts: 100})

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

func TestValidatePortableKey(t *testing.T) {
	valid := []string{"a", "user:1", "a/b/c", "key-with.dots_and-dashes", strings.Repeat("k", 250)}
	for _, k := range valid {
		if err := iqkvs.ValidatePortableKey(k); err != nil {
			t.Errorf("ValidatePortableKey(%q) = %v", truncate(k), err)
		}
	}

	invalid := map[string]string{
		"":                       "empty",
		"has space":              "space",
		"has\ttab":               "tab",
		"has\nnewline":           "line feed",
		"has\rreturn":            "carriage return",
		"has\x00null":            "control character",
		"has\x7fdelete":          "delete character",
		strings.Repeat("k", 251): "251 bytes",
	}
	for key, want := range invalid {
		err := iqkvs.ValidatePortableKey(key)
		if err == nil {
			t.Errorf("ValidatePortableKey(%q) accepted an invalid key", truncate(key))
			continue
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("ValidatePortableKey(%q) said %q, expected it to mention %q", truncate(key), err, want)
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("ValidatePortableKey(%q) does not wrap ErrInvalidArgument", truncate(key))
		}
	}
}

func TestValidatePortableKeyIsAllocationFreeWhenValid(t *testing.T) {
	// It sits in front of every write in the validate wrapper, so the success
	// path must cost nothing.
	if n := testing.AllocsPerRun(100, func() {
		if err := iqkvs.ValidatePortableKey("session:0123456789abcdef"); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Errorf("validating a good key allocated %.1f times", n)
	}
}

func TestValidateTTLRejectsZero(t *testing.T) {
	if err := iqkvs.ValidateTTL(0); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("zero was accepted: %v", err)
	}
	if err := iqkvs.ValidateTTL(-time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
		t.Errorf("a negative duration was accepted: %v", err)
	}
	if err := iqkvs.ValidateTTL(time.Second); err != nil {
		t.Errorf("a positive duration was rejected: %v", err)
	}
	// The message must point at what the caller probably meant.
	err := iqkvs.ValidateTTL(0)
	if !strings.Contains(err.Error(), "PreserveTTL") || !strings.Contains(err.Error(), "Set") {
		t.Errorf("the message does not offer the alternatives: %v", err)
	}
}

func truncate(s string) string {
	if len(s) > 20 {
		return s[:20] + "..."
	}
	return s
}

func FuzzValidatePortableKey(f *testing.F) {
	for _, s := range []string{"", "a", "user:1", "with space", "\x00", "\x7f", strings.Repeat("k", 251)} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, key string) {
		err := iqkvs.ValidatePortableKey(key)

		// The rules are the intersection of what every supported backend
		// accepts, so a key that passes must satisfy all of them.
		if err == nil {
			if len(key) == 0 || len(key) > iqkvs.MaxPortableKeyBytes {
				t.Fatalf("a key of %d bytes was accepted", len(key))
			}
			for i := range len(key) {
				if c := key[i]; c <= 0x20 || c == 0x7f {
					t.Fatalf("a key containing byte %#x at %d was accepted", c, i)
				}
			}
			return
		}

		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("rejection did not wrap ErrInvalidArgument: %v", err)
		}

		// The message must not contain the key: error text travels into logs,
		// traces and bug reports. Checking for the key as a substring looks
		// right and is not: the input " spac" appears inside the phrase
		// "contains a space at", which reports a leak that did not happen.
		// The corpus entry testdata/fuzz/FuzzValidatePortableKey/1f9e67046a1e1da3
		// is that input, kept so the naive check cannot come back.
		//
		// Instead the message is compared against the complete set of
		// templates, which is exact: anything derived from the key would not
		// match one.
		if !isKnownKeyRejection(err.Error()) {
			t.Fatalf("the rejection message is not one of the known templates, so it may contain caller data: %q", err.Error())
		}
	})
}

// isKnownKeyRejection reports whether a message is one of the fixed templates
// ValidatePortableKey produces, with byte offsets and lengths normalised.
func isKnownKeyRejection(msg string) bool {
	// Keep only the part this package wrote, before the wrapped sentinel.
	if i := strings.Index(msg, ": iqkvs:"); i >= 0 {
		msg = msg[:i]
	}
	// Normalise every run of digits, so offsets and lengths do not multiply the
	// templates.
	var b strings.Builder
	inDigits := false
	for _, r := range msg {
		if r >= '0' && r <= '9' {
			if !inDigits {
				b.WriteByte('N')
				inDigits = true
			}
			continue
		}
		inDigits = false
		b.WriteRune(r)
	}

	return slices.Contains([]string{
		"the key is empty; a store may permit this through its own option",
		"the key is N bytes; the portable limit is N",
		"the key contains a space at byte N",
		"the key contains a line feed at byte N",
		"the key contains a carriage return at byte N",
		"the key contains a tab at byte N",
		"the key contains a control character at byte N",
		"the key contains a delete character at byte N",
	}, b.String())
}
