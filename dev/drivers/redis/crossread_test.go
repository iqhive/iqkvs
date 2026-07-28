package redisdrivers

import (
	"bytes"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestAStoreWrittenThroughOneDriverIsReadableThroughTheOther is the promise
// checkpoint 3.3 decided to make, driven in both directions.
//
// Section 34's reason for shipping two drivers is that a caller keeps the
// client library they already own, and it promises nothing about what happens
// when they change it. This checkpoint promises it, because the promise costs
// nothing to keep now that the three formats that go on the wire live in one
// internal package both modules read: an encoder written twice drifts, and an
// encoder written once cannot.
//
// The promise covers everything both drivers write, which is values, expiries
// and counters. It does not cover the compare-and-swap keyspace, which only
// driver/redis has, and the boundary is stated in both drivers' documentation
// rather than left for a caller to find.
func TestAStoreWrittenThroughOneDriverIsReadableThroughTheOther(t *testing.T) {
	for _, direction := range []struct {
		name   string
		writer string
		reader string
	}{
		{name: "RueidisWritesAndGoredisReads", writer: rueidisDriver, reader: goredisDriver},
		{name: "GoredisWritesAndRueidisReads", writer: goredisDriver, reader: rueidisDriver},
	} {
		t.Run(direction.name, func(t *testing.T) {
			h := newHarness(t)
			h.server.FlushAll()
			writer := h.open(t, direction.writer, "writer")
			reader := h.open(t, direction.reader, "reader")
			ctx := t.Context()

			// A value with bytes that are not text, because a driver that
			// treated a value as a string somewhere would pass over text and
			// fail here.
			value := []byte{0x00, 0xff, 0xfe, 'a', '|', 0x00}

			t.Run("AValue", func(t *testing.T) {
				if err := writer.Set(ctx, "cross/value", value); err != nil {
					t.Fatalf("writing: %v", err)
				}
				got, found, err := reader.Get(ctx, "cross/value")
				if err != nil || !found {
					t.Fatalf("reading it back through the other driver: found=%v err=%v", found, err)
				}
				if !bytes.Equal(got, value) {
					t.Errorf("the value read back is %q rather than %q", got, value)
				}
			})

			t.Run("AnExpiry", func(t *testing.T) {
				ttl, ok := writer.(iqkvs.TTLWriter)
				if !ok {
					t.Fatal("the writing driver has no expiry")
				}
				if err := ttl.SetTTL(ctx, "cross/expiring", value, time.Hour); err != nil {
					t.Fatalf("writing with an expiry: %v", err)
				}
				expiry, ok := reader.(iqkvs.ExpirationReader)
				if !ok {
					t.Fatal("the reading driver cannot read an expiry")
				}
				info, err := expiry.Expiration(ctx, "cross/expiring")
				if err != nil {
					t.Fatalf("reading the expiry: %v", err)
				}
				if info.State != iqkvs.ExpirationScheduled {
					t.Errorf("the key's expiry state is %v through the other driver", info.State)
				}
				// The remaining time is the server's countdown, so the check is
				// that it is in the window rather than that it is a number:
				// both drivers send whole milliseconds rounded up, and the
				// server has been running for some of them.
				if info.Remaining <= 0 || info.Remaining > time.Hour {
					t.Errorf("the remaining time is %v for an expiry of an hour", info.Remaining)
				}
			})

			t.Run("ACounter", func(t *testing.T) {
				first, ok := writer.(iqkvs.Counter)
				if !ok {
					t.Fatal("the writing driver has no counter")
				}
				second, ok := reader.(iqkvs.Counter)
				if !ok {
					t.Fatal("the reading driver has no counter")
				}
				if _, err := first.Increment(ctx, "cross/counter", 7, 0); err != nil {
					t.Fatalf("creating the counter: %v", err)
				}
				total, err := second.Increment(ctx, "cross/counter", 5, 0)
				if err != nil {
					t.Fatalf("incrementing it through the other driver: %v", err)
				}
				if total != 12 {
					t.Errorf("the counter is at %d; a counter one driver created is one the other adds to", total)
				}
			})

			t.Run("ABatch", func(t *testing.T) {
				batch, ok := writer.(iqkvs.BatchWriter)
				if !ok {
					t.Fatal("the writing driver has no batch")
				}
				items := []iqkvs.SetItem{
					{Key: "cross/batch/a", Value: []byte("a")},
					{Key: "cross/batch/b", Value: []byte("b")},
				}
				if err := batch.SetMany(ctx, items); err != nil {
					t.Fatalf("writing the batch: %v", err)
				}
				reads, ok := reader.(iqkvs.BatchReader)
				if !ok {
					t.Fatal("the reading driver has no batch")
				}
				results, err := reads.GetMany(ctx, []string{"cross/batch/a", "cross/batch/b"}, nil)
				if err != nil {
					t.Fatalf("reading the batch back: %v", err)
				}
				if len(results) != 2 {
					t.Fatalf("the batch read back %d results", len(results))
				}
				for i, want := range []string{"a", "b"} {
					if !results[i].Found || string(results[i].Value) != want {
						t.Errorf("item %d read back as found=%v %q", i, results[i].Found, results[i].Value)
					}
				}
			})
		})
	}
}

// TestTheKeyAndValueOnTheWireAreTheSameBytes is the promise from underneath.
//
// The test above reads a value back and finds it equal, which would also be
// true of two drivers that each encoded and decoded consistently in their own
// incompatible way. This asserts the thing that actually makes the promise
// keepable: what is in the server's keyspace after a write is the caller's
// bytes under the caller's key, whichever driver wrote it, read through neither
// driver.
func TestTheKeyAndValueOnTheWireAreTheSameBytes(t *testing.T) {
	h := newHarness(t)
	value := []byte{0x00, 0xff, '|', 'v'}

	stored := map[string]string{}
	for _, driver := range driverNames() {
		h.server.FlushAll()
		store := h.open(t, driver, "wire")
		if err := store.Set(t.Context(), "wire/key", value); err != nil {
			t.Fatalf("%s: writing: %v", driver, err)
		}
		got, err := h.server.Get("wire/key")
		if err != nil {
			t.Fatalf("%s: reading the server's own keyspace: %v", driver, err)
		}
		stored[driver] = got
	}

	if stored[rueidisDriver] != stored[goredisDriver] {
		t.Errorf("the two drivers put different bytes in the keyspace for one value: %q and %q",
			stored[rueidisDriver], stored[goredisDriver])
	}
	if stored[rueidisDriver] != string(value) {
		t.Errorf("a plain write stored %q rather than the caller's %q", stored[rueidisDriver], value)
	}
}
