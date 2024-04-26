package delta_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/delta"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// fuzzKeys is the key space the fuzz driver works in.
//
// It is small on purpose. A program of a few hundred operations over twenty-odd
// keys hits the same key again and again, which is what produces the sequences
// this design can get wrong: a write shadowed by a later write in a younger
// layer, a tombstone over a key the base still holds, a key set and deleted and
// set again inside one chain, and all of those surviving a collapse. A large
// key space would spend the whole program inserting distinct keys and would
// never reach any of it.
func fuzzKeys() []string {
	keys := make([]string, 24)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i) + "/" + strconv.Itoa(i*7919)
	}
	return keys
}

// FuzzTableMatchesAMap drives the table and a plain Go map through the same
// program and requires that they agree on every key after every step.
//
// The map is the design of what a table does, and it has no layers, no
// tombstones and no collapse threshold to get wrong, so a disagreement is
// always this table's fault. Checking every key after every step rather than at
// the end is what makes a failure short enough to read: the shrinker stops at
// the first operation that diverges rather than at the end of the program.
//
// Misses are checked as carefully as hits, and that is the point of running
// this against this engine in particular. A miss is the operation that walks
// the whole chain, so a chain-walking bug shows up first as a key that is
// reported present after it was deleted, or absent while a layer still holds
// it, and only a program that mixes deletion with collapse pressure produces
// that.
func FuzzTableMatchesAMap(f *testing.F) {
	f.Add([]byte{0})
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9})
	f.Add([]byte{0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3})
	f.Add([]byte{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3})
	churn := make([]byte, 500)
	for i := range churn {
		churn[i] = byte(i*13 + i/7)
	}
	f.Add(churn)
	deletes := make([]byte, 400)
	for i := range deletes {
		// Two operations in three are a deletion, so tombstones dominate the
		// chain and every collapse has to drop most of what it folds.
		deletes[i] = byte(i%24)<<2 | byte(2-i%3)
	}
	f.Add(deletes)

	f.Fuzz(func(t *testing.T, program []byte) {
		const maxSteps = 3000
		if len(program) > maxSteps {
			program = program[:maxSteps]
		}
		if len(program) == 0 {
			return
		}

		// The first byte chooses the shape of the table, so one corpus entry
		// means "run this program at every collapse threshold". A threshold of
		// one collapses on every write and a large one never collapses at all,
		// and the bugs live at both ends.
		maxChain := 1 + int(program[0]&7)
		shards := 1 + int(program[0]>>5)

		keys := fuzzKeys()
		tbl := delta.New(delta.Config{Shards: shards, MaxChain: maxChain})
		model := map[string]string{}

		for step, b := range program[1:] {
			key := keys[int(b>>2)%len(keys)]
			switch b & 3 {
			case 0, 1:
				val := "v" + strconv.Itoa(step)
				if err := writeKey(tbl, key, val, 0, 0); err != nil {
					t.Fatalf("step %d: writing %q: %v", step, key, err)
				}
				model[key] = val
			case 2:
				if err := deleteKey(tbl, key); err != nil {
					t.Fatalf("step %d: deleting %q: %v", step, key, err)
				}
				delete(model, key)
			case 3:
				// A read of a key that may or may not be there, which is the
				// operation that walks the chain to its end.
			}

			for _, k := range keys {
				want, wantOK := model[k]
				r, ok := tbl.Get(tbl.Hash(k), k, 0)
				if ok != wantOK {
					t.Fatalf("step %d (chain %d, shards %d): %q present=%v, the map says %v",
						step, maxChain, shards, k, ok, wantOK)
				}
				if ok && r.Val != want {
					t.Fatalf("step %d (chain %d, shards %d): %q is %q, the map says %q",
						step, maxChain, shards, k, r.Val, want)
				}
			}

			if got, want := tbl.Len(), int64(len(model)); got != want {
				t.Fatalf("step %d (chain %d, shards %d): Len is %d, the map holds %d",
					step, maxChain, shards, got, want)
			}
		}

		// The walk is checked once at the end rather than after every step,
		// because it is the one operation whose cost is the whole table and a
		// per-step check would make long programs untestable. It has to agree
		// with the map exactly: no key missing, no key twice.
		var got []string
		tbl.Range(0, func(k string, r engine.Record) bool {
			got = append(got, k)
			if want, ok := model[k]; !ok || r.Val != want {
				t.Errorf("Range yielded %q as %q; the map says %q present=%v", k, r.Val, want, ok)
			}
			return true
		})
		want := make([]string, 0, len(model))
		for k := range model {
			want = append(want, k)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("Range yielded %d keys, the map holds %d", len(got), len(want))
		}
	})
}
