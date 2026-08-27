package bounded_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// chosenHasher hashes each key to the hash a test chose for it.
type chosenHasher map[string]uint64

func (c chosenHasher) String(s string) uint64 { return c[s] }
func (c chosenHasher) Bytes(b []byte) uint64  { return c[string(b)] }

// A policy tracks an entry by an identifier taken from its key's hash, so two
// resident keys with one hash still have to be told apart: each is held, each
// reads back its own value, and the policy discards the one it chose and not
// the other one that shares its number. A key whose hash is zero is written
// beside them and has to be held and read back too; why zero is never an
// identifier is TestAReadOfAKeyHashingToZeroReachesThePolicy's subject.
func TestKeysWithOneHashAreTrackedApart(t *testing.T) {
	var evicted []string
	tbl := bounded.New(bounded.Config{
		Shards:     1,
		MaxEntries: 3,
		Policy:     "fifo",
		Hasher:     chosenHasher{"first": 5, "second": 5, "zero": 0, "fourth": 7},
		OnEvict:    func(key string, _ engine.Record) { evicted = append(evicted, key) },
	})
	write := func(key string) {
		t.Helper()
		if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "value of " + key}, engine.ActionSet, nil
		}); err != nil {
			t.Fatalf("a write to a table with room failed: %v", err)
		}
	}
	for _, k := range []string{"first", "second", "zero"} {
		write(k)
	}
	for _, k := range []string{"first", "second", "zero"} {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "value of "+k {
			t.Error("a key sharing its hash, or hashing to zero, does not read back its own value")
		}
	}

	// First in is first out: the write past the bound discards the oldest
	// key, which shares its hash with the second.
	write("fourth")
	if !slices.Equal(evicted, []string{"first"}) {
		t.Errorf("the policy discarded %d entries, want exactly one, the oldest", len(evicted))
	}
	for _, k := range []string{"second", "zero", "fourth"} {
		if _, ok := tbl.Get(tbl.Hash(k), k, 0); !ok {
			t.Error("an entry the policy did not choose is gone")
		}
	}
	if n := tbl.Len(); n != 3 {
		t.Errorf("a table bounded at three holds %d entries", n)
	}
}

// A key is never tracked under the identifier zero, even when zero is its
// hash, because the read ring of the policies that record reads in one takes
// zero for an empty slot and drops a read recorded under it. So a read of a
// key hashing to zero reaches each of those policies as any other read does:
// of three entries of which only that key has been read, a write past the
// bound discards one of the others. With three entries and the default sample
// of five, the two sampled policies consider every entry, so which key each
// discards is not left to chance.
func TestAReadOfAKeyHashingToZeroReachesThePolicy(t *testing.T) {
	for _, policy := range []string{"s3fifo", "approxlru", "sampledlfu"} {
		t.Run(policy, func(t *testing.T) {
			var evicted []string
			tbl := bounded.New(bounded.Config{
				Shards:     1,
				MaxEntries: 3,
				Policy:     policy,
				Hasher:     chosenHasher{"zero": 0, "a": 11, "b": 12, "c": 13},
				OnEvict:    func(key string, _ engine.Record) { evicted = append(evicted, key) },
			})
			write := func(key string) {
				t.Helper()
				if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "v"}, engine.ActionSet, nil
				}); err != nil {
					t.Fatalf("a write failed: %v", err)
				}
			}
			for _, k := range []string{"zero", "a", "b"} {
				write(k)
			}
			for range 2 {
				if _, ok := tbl.Get(tbl.Hash("zero"), "zero", 0); !ok {
					t.Fatal("the key hashing to zero does not read back")
				}
			}

			write("c")
			if len(evicted) != 1 {
				t.Fatalf("a write one past the bound discarded %d entries, want one", len(evicted))
			}
			switch evicted[0] {
			case "zero":
				t.Error("the key hashing to zero was read twice and still discarded before keys never read")
			default:
				if _, ok := tbl.Get(tbl.Hash("zero"), "zero", 0); !ok {
					t.Error("the key hashing to zero is gone though the policy did not choose it")
				}
			}
		})
	}
}

// A negative bound is a programming error, and the constructor says so rather
// than building a table that can hold nothing.
func TestANegativeBoundIsRefused(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("a negative MaxEntries was accepted")
		}
		if msg, _ := r.(string); !strings.Contains(msg, "MaxEntries") {
			t.Errorf("the refusal does not name MaxEntries: %v", r)
		}
	}()
	bounded.New(bounded.Config{Shards: 1, MaxEntries: -1})
}
