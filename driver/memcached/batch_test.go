package memcached

import (
	"fmt"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// TestGetManyKeepsWhatTheCallerPutInTheBuffer decides the half of
// [iqkvs.BatchReader] a buffer-reusing caller depends on.
//
// The interface says GetMany appends one result per key to dst, and a driver
// that truncated it instead would discard entries this call was given nothing
// to say about. The toolkit's own case passes a buffer of length nought and
// compares capacities, so it cannot see the difference; this passes a buffer
// with something in it, which is the only shape that can.
//
// The reference is the memory engine rather than a written-out expectation,
// because what a portable contract means is what every store in this repository
// does with it, and a driver that agreed with a constant somebody typed here
// and disagreed with the engine would still be the odd one out.
func TestGetManyKeepsWhatTheCallerPutInTheBuffer(t *testing.T) {
	const carried = "the caller put this here"

	reference := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = reference.Close() })
	if err := reference.Set(t.Context(), "a", []byte("AAAA")); err != nil {
		t.Fatalf("writing to the reference store: %v", err)
	}
	want, err := reference.GetMany(t.Context(), []string{"a"}, []iqkvs.GetResult{{Key: carried}})
	if err != nil {
		t.Fatalf("reading the reference store: %v", err)
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()
			if err := store.Set(ctx, "a", []byte("AAAA")); err != nil {
				t.Fatalf("writing: %v", err)
			}

			got, err := store.GetMany(ctx, []string{"a"}, []iqkvs.GetResult{{Key: carried}})
			if err != nil {
				t.Fatalf("reading: %v", err)
			}
			if len(got) != len(want) {
				t.Fatalf("the buffer held one entry and came back holding %d; the reference store returns %d",
					len(got), len(want))
			}
			if got[0].Key != want[0].Key {
				t.Errorf("the caller's own entry reads as %q and it was %q", got[0].Key, want[0].Key)
			}
			if got[1].Key != want[1].Key || !got[1].Found || string(got[1].Value) != string(want[1].Value) {
				t.Errorf("the result appended after it is %q, found=%v, %q",
					got[1].Key, got[1].Found, got[1].Value)
			}
		})
	}
}

// TestARepeatedKeyIsTwoResultsTheCallerOwnsSeparately decides that two results
// for one key do not share one array.
//
// Section 19 gives the caller the slice a read returns, and GetMany returns one
// result per key including a key asked for twice. Filling both positions from
// the one reply is what this driver does, and doing it without a copy would
// hand a caller two results that are one value: writing through the first would
// change the second, which is the ownership rule broken in the one place the
// toolkit's ownership case does not drive, since it reads a single key rather
// than a repeated one.
func TestARepeatedKeyIsTwoResultsTheCallerOwnsSeparately(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()
			if err := store.Set(ctx, "a", []byte("AAAA")); err != nil {
				t.Fatalf("writing: %v", err)
			}

			got, err := store.GetMany(ctx, []string{"a", "a"}, nil)
			if err != nil {
				t.Fatalf("reading: %v", err)
			}
			if len(got) != 2 || !got[0].Found || !got[1].Found {
				t.Fatalf("a key asked for twice came back as %d results, found=%v and %v",
					len(got), got[0].Found, got[1].Found)
			}
			got[0].Value[0] = 'Z'
			if string(got[1].Value) != "AAAA" {
				t.Errorf("writing through the first result changed the second, which now reads %q; the two share one array",
					got[1].Value)
			}
		})
	}
}

// TestAMultigetKeepsEveryKeyWhenItsReplyOutgrowsOneConnectionBuffer decides the
// rule a batch read breaks first: a reply longer than one connection buffer is
// read across the refills that buffer needs, and every key the server answered
// with still reaches the caller.
//
// It is the operation a cache is most used for and it is the one place where a
// parser that keeps a slice into its own buffer across a read is wrong rather
// than merely fragile. A batch whose reply fits in one buffer never refills it,
// so every case that reads a handful of short values agrees with a parser that
// has this defect and a live server reports no eviction, no error and a value
// short. The two shapes below are the two ways a reply outgrows a buffer, and
// the bound the first of them crosses is this driver's own [bufferSize] rather
// than a length chosen to look large.
//
// Every protocol is held to it, because the rule is about what a caller is
// owed rather than about how one of the four frames a reply, and a case that
// ran against the variant that had the defect would say nothing about the day
// another one grows it.
func TestAMultigetKeepsEveryKeyWhenItsReplyOutgrowsOneConnectionBuffer(t *testing.T) {
	cases := []struct {
		name string
		keys int
		// value is how long each stored value is. The two sizes are the two
		// ways past the buffer: one value longer than the whole of it, and
		// many short ones whose stream crosses it somewhere in the middle of
		// an item.
		value int
	}{
		{name: "one value longer than the buffer", keys: 4, value: bufferSize},
		{name: "many short values", keys: 100, value: 64},
		{name: "the shape the bench suite sweeps", keys: 100, value: 1024},
	}
	for _, protocol := range testProtocols() {
		for _, c := range cases {
			t.Run(string(protocol)+"/"+c.name, func(t *testing.T) {
				h := newHarness(t, protocol)
				store := h.open(t)
				ctx := t.Context()

				keys := make([]string, c.keys)
				value := make([]byte, c.value)
				for i := range value {
					value[i] = byte('a' + i%26)
				}
				for i := range keys {
					keys[i] = fmt.Sprintf("batch-%010d", i)
					if err := store.Set(ctx, keys[i], value); err != nil {
						t.Fatalf("writing %s: %v", keys[i], err)
					}
				}

				got, err := store.GetMany(ctx, keys, nil)
				if err != nil {
					t.Fatalf("reading the batch: %v", err)
				}
				if len(got) != len(keys) {
					t.Fatalf("a batch of %d keys came back as %d results", len(keys), len(got))
				}
				missed := make([]string, 0, len(keys))
				for i, result := range got {
					switch {
					case !result.Found:
						missed = append(missed, keys[i])
					case string(result.Value) != string(value):
						t.Errorf("%s came back holding %d bytes of a value that is %d",
							keys[i], len(result.Value), len(value))
					}
				}
				if len(missed) > 0 {
					t.Errorf("the batch asked for %d keys the server holds and %d of them came back as misses, starting at %s",
						len(keys), len(missed), missed[0])
				}
			})
		}
	}
}
