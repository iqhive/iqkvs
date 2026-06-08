package sqlite_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/kvtest"
)

// hazardKeys are suite item 1's keys: a key that is a prefix of another, NUL
// bytes inside and at the end, the empty key, a byte that a text binding
// would turn into a letter, a backslash and a byte that is not UTF-8.
func hazardKeys() []string {
	return []string{"a", "a\x00", "a\x00\x00", "", "\x00", "\x41", "\\", "\xff"}
}

func TestTheHazardKeysAreDistinctAndRoundTrip(t *testing.T) {
	s := open(t, func(c *sqlite.Config) { c.Clock = kvtest.NewClock() })
	ctx := t.Context()
	for i, k := range hazardKeys() {
		if err := s.Set(ctx, k, []byte{byte(i), 'v'}); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}
	for i, k := range hazardKeys() {
		v, found, err := s.Get(ctx, k)
		if err != nil || !found {
			t.Fatalf("Get(%q): found=%v err=%v", k, found, err)
		}
		if !bytes.Equal(v, []byte{byte(i), 'v'}) {
			t.Errorf("Get(%q) = %q: the keys were confused with one another", k, v)
		}
	}
	for _, k := range hazardKeys() {
		if err := s.Delete(ctx, k); err != nil {
			t.Fatalf("Delete(%q): %v", k, err)
		}
		if _, found, err := s.Get(ctx, k); err != nil || found {
			t.Errorf("Get(%q) after Delete: found=%v err=%v", k, found, err)
		}
	}
}

func TestTheCoreOperations(t *testing.T) {
	s := open(t, func(c *sqlite.Config) { c.Clock = kvtest.NewClock() })
	ctx := t.Context()

	for _, empty := range [][]byte{nil, {}} {
		if err := s.Set(ctx, "empty", empty); err != nil {
			t.Fatal(err)
		}
		v, found, err := s.Get(ctx, "empty")
		if err != nil || !found || v == nil || len(v) != 0 {
			t.Errorf("an empty value (%#v) read back as %#v found=%v err=%v", empty, v, found, err)
		}
	}
	if err := s.Set(ctx, "", []byte("the empty key")); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.Get(ctx, ""); err != nil || !found || string(v) != "the empty key" {
		t.Errorf("the empty key read back %q found=%v err=%v", v, found, err)
	}
	if err := s.Set(ctx, "k", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "k", []byte("two")); err != nil {
		t.Fatal(err)
	}
	if v, _, _ := s.Get(ctx, "k"); string(v) != "two" {
		t.Errorf("an overwrite read back %q", v)
	}
	if err := s.Delete(ctx, "absent"); err != nil {
		t.Errorf("deleting an absent key: %v", err)
	}
	if v, found, err := s.Get(ctx, "absent"); err != nil || found || v != nil {
		t.Errorf("a miss: %q found=%v err=%v", v, found, err)
	}
	if err := s.Ping(ctx); err != nil {
		t.Errorf("Ping: %v", err)
	}
}

// TestACancelledContextSendsNothing: a write under a context that has ended
// is refused before anything reaches SQLite, definitely, and wraps the
// context's error.
func TestACancelledContextSendsNothing(t *testing.T) {
	s := open(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := s.Set(ctx, "k", []byte("v"))
	if !errors.Is(err, context.Canceled) || iqkvs.IsAmbiguous(err) {
		t.Errorf("a write under a cancelled context: %v", err)
	}
	if _, found, err := s.Get(t.Context(), "k"); err != nil || found {
		t.Errorf("the refused write was applied: found=%v err=%v", found, err)
	}
}

func TestAClosedStoreReportsItClearly(t *testing.T) {
	s := open(t, nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
	ctx := t.Context()
	_, _, getErr := s.Get(ctx, "k")
	for name, err := range map[string]error{"get": getErr, "set": s.Set(ctx, "k", nil), "delete": s.Delete(ctx, "k"), "ping": s.Ping(ctx)} {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close: %v", name, err)
		}
	}
	if n := s.OpenConnections(); n != 0 {
		t.Errorf("%d connections are open after Close", n)
	}
}

// TestAValueOfExactlyTheLimitIsStoredAndRead is suite item 23's point part at
// the default configuration: a value of exactly MaxValueBytes is written by
// the writer and read by a reader, and one byte more is refused before
// anything is sent. The default limit is a connection's memory over eight,
// which is what keeps it from panicking a connection.
func TestAValueOfExactlyTheLimitIsStoredAndRead(t *testing.T) {
	s := open(t, nil)
	ctx := t.Context()
	limit := s.Descriptor().Limits.MaxValueBytes
	if limit != int(sqlite.DefaultMaxMemory/8) {
		t.Fatalf("the published limit is %d, not the default memory over eight", limit)
	}
	value := bytes.Repeat([]byte{0xa5}, limit)
	value[0], value[limit-1] = 1, 2
	if err := s.Set(ctx, "big", value); err != nil {
		t.Fatalf("writing exactly MaxValueBytes: %v", err)
	}
	got, found, err := s.Get(ctx, "big")
	if err != nil || !found || !bytes.Equal(got, value) {
		t.Fatalf("reading exactly MaxValueBytes back: found=%v err=%v len=%d", found, err, len(got))
	}
	err = s.Set(ctx, "bigger", append(value, 0))
	if !errors.Is(err, iqkvs.ErrValueTooLarge) || iqkvs.IsAmbiguous(err) {
		t.Errorf("one byte over the limit: %v", err)
	}
	if _, found, _ := s.Get(ctx, "bigger"); found {
		t.Error("the refused value was stored")
	}
}
