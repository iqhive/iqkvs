package iqkvs_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// FuzzTyped drives the typed layer over arbitrary values and, separately, over
// arbitrary bytes somebody else wrote.
//
// the design names this target, and the two halves are the two
// ways a typed store meets input it did not choose. A caller's value has to
// survive the round trip whatever bytes it holds, which is where an encoding
// that cannot represent something shows itself. Stored bytes are whatever is in
// the store: written by an older version of a program, by another program, or
// damaged. Those must never panic, must be reported as corrupt data, and must
// fail only the key they belong to, because a batch or an enumeration that gave
// up on the first unreadable value would make one bad entry hide every good one.
func FuzzTyped(f *testing.F) {
	for _, seed := range [][]byte{
		nil,
		{},
		{0},
		{0xff},
		[]byte("v"), []byte("{}"), []byte("\xe7\x00\x01"),
		bytes.Repeat([]byte("ab"), 300),
	} {
		f.Add(seed, "k")
	}

	f.Fuzz(func(t *testing.T, value []byte, key string) {
		if err := iqkvs.ValidatePortableKey(key); err != nil {
			t.Skip("the key is not one every store accepts, which is a different test's subject")
		}
		ctx := testutil.CleanupContext(t)

		// The round trip, through a codec that changes nothing and one that
		// changes every byte. Neither may alter what a caller stored.
		for name, c := range map[string]iqkvs.Codec[[]byte]{
			"identity":     codec.Bytes(),
			"transforming": codec.Envelope(codec.Bytes(), 1, nil),
		} {
			inner := kvtest.NewFake(kvtest.FakeOptions{})
			typed := iqkvs.Typed(inner, c)
			if err := typed.Set(ctx, key, value); err != nil {
				t.Fatalf("%s: writing %d bytes: %v", name, len(value), err)
			}
			got, found, err := typed.Get(ctx, key)
			switch {
			case err != nil:
				t.Fatalf("%s: reading back %d bytes: %v", name, len(value), err)
			case !found:
				t.Fatalf("%s: the key written is not there", name)
			case !bytes.Equal(got, value):
				t.Fatalf("%s: read back %d bytes for %d written", name, len(got), len(value))
			}
		}

		// Bytes somebody else wrote, read through a codec that cannot
		// necessarily read them. The store underneath is written directly, so
		// what the typed layer meets is whatever the fuzzer produced.
		inner := kvtest.NewFake(kvtest.FakeOptions{})
		if err := inner.Set(ctx, key, value); err != nil {
			t.Fatalf("writing %d bytes into the store underneath: %v", len(value), err)
		}
		typed := iqkvs.Typed(inner, codec.Envelope(codec.Bytes(), 1, nil))

		_, _, err := typed.Get(ctx, key)
		if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
			t.Fatalf("a value this codec cannot read failed with %v, which is not corrupt data", err)
		}
		readable := err == nil

		// A good value beside the arbitrary one: a batch read and an
		// enumeration must still deliver it.
		const good = "typed-fuzz-good"
		if key != good {
			if err := typed.Set(ctx, good, []byte("v")); err != nil {
				t.Fatalf("writing a value this codec can read: %v", err)
			}
			results, err := typed.GetMany(ctx, []string{key, good}, nil)
			if err != nil {
				t.Fatalf("a batch read over one unreadable value failed as a whole: %v", err)
			}
			if len(results) != 2 {
				t.Fatalf("a batch read of two keys returned %d results", len(results))
			}
			if results[0].Err != nil && !errors.Is(results[0].Err, iqkvs.ErrCorrupt) {
				t.Fatalf("the unreadable value failed with %v", results[0].Err)
			}
			if results[0].Err == nil != readable {
				t.Fatalf("the batch read and the single read disagree about the same value")
			}
			if results[1].Err != nil || !results[1].Found || string(results[1].Value) != "v" {
				t.Fatalf("the readable value was lost beside an unreadable one: %+v", results[1])
			}
		}

		seen := 0

		advance, finish := sequtil.Pull2(typed.Scan(ctx, iqkvs.ScanOptions{Values: true, Limit: 10}))
		defer finish()
		for {
			_, nextValue, available := advance()
			if !available {
				break
			}
			err := nextValue
			{
				if err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
					t.Fatalf("an enumeration failed with %v, which is not corrupt data", err)
				}
				seen++
			}
		}
		finish()

		if seen == 0 {
			t.Fatal("an enumeration over a store with entries yielded nothing")
		}
	})
}
