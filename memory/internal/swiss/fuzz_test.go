package swiss

import (
	"strconv"
	"testing"
)

// fuzzKeys is the key space the fuzz driver works in.
//
// It is small on purpose: a program of a few hundred operations over twenty-odd
// keys hits the same key again and again, which is what produces reinsertion
// into a slot that was just cleared, deletion of a key another key's probe runs
// through, and rebuilds with keys already present. A large key space would
// spend the whole program inserting distinct keys and would never reach any of
// it. The lengths vary so that comparing keys is not always answered by their
// first byte.
func fuzzKeys() []string {
	keys := make([]string, 24)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i) + "/" + strconv.Itoa(i*7919)
	}
	return keys
}

// FuzzTableMatchesAMap drives the table and a plain Go map through the same
// program and requires that they agree on every lookup, after every step.
//
// The map is the design of what a hash table does, and it has no
// fingerprints, no probe sequences and no deletion policy to get wrong, so a
// disagreement is always this table's fault. Checking after every step rather
// than at the end is what makes a failure short enough to read: the shrinker
// stops at the first operation that diverges instead of at the end of a
// thousand-operation program.
//
// The structural check runs alongside it, because a table can agree with the
// map for a long time while its probe invariant is already broken, and the
// operation that eventually exposes it is not the operation that broke it.
func FuzzTableMatchesAMap(f *testing.F) {
	f.Add([]byte{0})
	f.Add([]byte{1})
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8})
	f.Add([]byte{1, 4, 8, 12, 16, 20, 24, 28, 32, 36, 5, 9, 13})
	f.Add([]byte{0, 2, 6, 10, 14, 2, 6, 10, 14, 3, 7, 11})
	dense := make([]byte, 600)
	for i := range dense {
		dense[i] = byte(i * 11)
	}
	f.Add(dense)
	churn := make([]byte, 400)
	for i := range churn {
		churn[i] = byte(i%2)<<1 | byte(i/2%20)<<2
	}
	f.Add(churn)

	f.Fuzz(func(t *testing.T, program []byte) {
		const maxSteps = 4000
		if len(program) > maxSteps {
			program = program[:maxSteps]
		}
		if len(program) == 0 {
			return
		}

		// The first byte chooses the hash, so one corpus entry can say "run
		// this program with every key in one of four groups" and exercise the
		// probe sequences a good hash almost never produces.
		hash := hashOf
		if program[0]&1 == 1 {
			hash = clusteredHashOf
		}

		keys := fuzzKeys()
		tbl := New[int](int(program[0] >> 5))
		model := map[string]int{}

		for step, b := range program[1:] {
			key := keys[int(b>>2)%len(keys)]
			switch b & 3 {
			case 0, 1:
				val := step
				prev, replaced := tbl.Put(hash(key), key, val)
				want, wantOK := model[key]
				if replaced != wantOK || (replaced && prev != want) {
					t.Fatalf("step %d: Put(%q) reported (%d, %v), want (%d, %v)", step, key, prev, replaced, want, wantOK)
				}
				model[key] = val
			case 2:
				prev, deleted := tbl.Delete(hash(key), key)
				want, wantOK := model[key]
				if deleted != wantOK || (deleted && prev != want) {
					t.Fatalf("step %d: Delete(%q) reported (%d, %v), want (%d, %v)", step, key, prev, deleted, want, wantOK)
				}
				delete(model, key)
			case 3:
				// Continue on a copy. Everything after this step reads a table
				// that was built by copying rather than by inserting, which is
				// how the copy-on-write engines will use it.
				tbl = tbl.Clone()
			}

			if tbl.Len() != len(model) {
				t.Fatalf("step %d: Len = %d, want %d", step, tbl.Len(), len(model))
			}
			// Every key, present or absent: a probe that stops one group short
			// loses a key that is there, and a probe that walks past an empty
			// slot finds one that is not.
			for _, k := range keys {
				got, ok := tbl.Get(hash(k), k)
				want, wantOK := model[k]
				if ok != wantOK || (ok && got != want) {
					t.Fatalf("step %d: Get(%q) = (%d, %v), want (%d, %v)", step, k, got, ok, want, wantOK)
				}
			}
			checkTable(t, tbl)
		}

		// Range must report the map and nothing else, and a clone taken at the
		// end must read the same as what it was cloned from.
		seen := map[string]int{}
		tbl.Range(func(key string, val int) bool {
			if _, dup := seen[key]; dup {
				t.Fatalf("Range visited %q twice", key)
			}
			seen[key] = val
			return true
		})
		if len(seen) != len(model) {
			t.Fatalf("Range visited %d entries, want %d", len(seen), len(model))
		}
		for k, v := range model {
			if got, ok := seen[k]; !ok || got != v {
				t.Fatalf("Range reported %q as (%d, %v), want %d", k, got, ok, v)
			}
		}

		clone := tbl.Clone()
		checkTable(t, clone)
		for _, k := range keys {
			got, ok := clone.Get(hash(k), k)
			want, wantOK := model[k]
			if ok != wantOK || (ok && got != want) {
				t.Fatalf("the clone's Get(%q) = (%d, %v), want (%d, %v)", k, got, ok, want, wantOK)
			}
		}
		// Emptying the copy must leave the original alone, which is the whole
		// contract the copy-on-write engines rely on.
		for _, k := range keys {
			clone.Delete(hash(k), k)
		}
		if clone.Len() != 0 {
			t.Fatalf("the clone still holds %d entries after every key was deleted", clone.Len())
		}
		if tbl.Len() != len(model) {
			t.Fatalf("emptying the copy changed the original: Len = %d, want %d", tbl.Len(), len(model))
		}
		for k, v := range model {
			if got, ok := tbl.Get(hash(k), k); !ok || got != v {
				t.Fatalf("emptying the copy changed the original's %q: (%d, %v), want %d", k, got, ok, v)
			}
		}
	})
}
