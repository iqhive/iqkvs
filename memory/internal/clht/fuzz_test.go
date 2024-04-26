package clht_test

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/internal/maputil"
	"github.com/iqhive/iqkvs/internal/sliceutil"
	"github.com/iqhive/iqkvs/memory/internal/clht"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// fuzzKeys is the key space the fuzz driver works in.
//
// It is small on purpose. A few hundred operations over three dozen keys keeps
// hitting the same key, which is what produces reinsertion into a slot that was
// just cleared, deletion of a key that shares a bucket with a live one, and
// growth with keys already present. A large key space would spend the whole
// program inserting distinct keys and would reach none of it. The lengths vary
// so that a key comparison is not always settled by the first byte.
func fuzzKeys() []string {
	keys := make([]string, 36)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i) + "/" + strconv.Itoa(i*7919)
	}
	return keys
}

// FuzzTableMatchesAMap drives the table and a plain Go map through the same
// program and requires that they agree after every step.
//
// A map is the design of what a hash table does, and it has no buckets,
// no fingerprints, no generations and no expiry to get wrong, so a disagreement
// is always this table's fault. It is checked after every step rather than at
// the end so that a failure is short enough to read.
//
// Len and Bytes are checked alongside the contents, because the accounting is
// the part that goes wrong quietly: an engine can answer every lookup correctly
// for a week while its byte total drifts, and nothing in the store explains the
// size it reports. Expiring writes are in the program for the same reason, since
// an entry that is invisible and still present is exactly where the two
// disagree.
func FuzzTableMatchesAMap(f *testing.F) {
	f.Add([]byte{0}, uint8(4))
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8}, uint8(1))
	f.Add([]byte{4, 8, 12, 16, 20, 24, 28, 32, 36, 5, 9, 13}, uint8(2))
	f.Add([]byte{2, 6, 10, 14, 2, 6, 10, 14, 3, 7, 11}, uint8(8))
	dense := make([]byte, 900)
	for i := range dense {
		dense[i] = byte(i * 11)
	}
	f.Add(dense, uint8(4))
	churn := make([]byte, 600)
	for i := range churn {
		churn[i] = byte(i%3) | byte(i/3%36)<<2
	}
	f.Add(churn, uint8(1))

	f.Fuzz(func(t *testing.T, program []byte, shards uint8) {
		const maxSteps = 4000
		if len(program) > maxSteps {
			program = program[:maxSteps]
		}
		if len(program) == 0 {
			return
		}

		keys := fuzzKeys()
		e := clht.New(clht.Config{Shards: int(shards%16) + 1})
		// The model holds what is physically there, which is what Len and Bytes
		// count; expiry is applied when the model is consulted, which is what an
		// operation sees.
		model := map[string]engine.Record{}
		// A clock that only moves forward, so that an entry written with an
		// expiry becomes invisible partway through the program rather than
		// never or immediately.
		now := int64(1)

		for step, b := range program {
			key := keys[int(b>>2)%len(keys)]
			h := e.Hash(key)

			switch b & 3 {
			case 0, 1:
				val := strconv.Itoa(step)
				var exp int64
				if b&1 == 1 {
					exp = now + int64(b%7) + 1
				}
				res, err := e.Update(h, key, now, func(_ engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
					if want := visible(model, key, now); found != (want != nil) {
						t.Fatalf("step %d: the table says found=%v for %q, the map says %v", step, found, key, want != nil)
					}
					return engine.Record{Val: val, Exp: exp}, engine.ActionSet, nil
				})
				if err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				if res.Next.Ver == 0 {
					t.Fatalf("step %d: the table assigned revision zero to %q", step, key)
				}
				model[key] = engine.Record{Val: val, Exp: exp, Ver: res.Next.Ver}

			case 2:
				_, err := e.Update(h, key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{}, engine.ActionDelete, nil
				})
				if err != nil {
					t.Fatalf("step %d: %v", step, err)
				}
				// Deleting removes what is physically there, expired or not.
				delete(model, key)

			case 3:
				// Time moves on, which turns some entries invisible without
				// removing them, and then the sweeper takes one of them away.
				now++
				for i := range e.Shards() {
					e.SweepShard(i, now, 1, func(k string, r engine.Record) {
						if got, ok := model[k]; !ok || got.Val != r.Val {
							t.Fatalf("step %d: the sweeper reported %q as %q, the map has %q (present=%v)", step, k, r.Val, got.Val, ok)
						}
						delete(model, k)
					})
				}
			}

			check(t, step, e, model, now)
		}
	})
}

// visible returns the record a caller can see for a key, or nil if the key is
// absent or has expired.
func visible(model map[string]engine.Record, key string, now int64) *engine.Record {
	r, ok := model[key]
	if !ok || r.Expired(now) {
		return nil
	}
	return &r
}

// check holds the table to the map on everything the seam promises: what a read
// sees, what a walk yields, and what the totals say is physically there.
func check(t *testing.T, step int, e engine.Engine, model map[string]engine.Record, now int64) {
	t.Helper()

	var wantKeys, wantValues int64
	for k, r := range model {
		wantKeys += int64(len(k))
		wantValues += int64(len(r.Val))

		got, ok := e.Get(e.Hash(k), k, now)
		want := visible(model, k, now)
		if (want == nil) != !ok {
			t.Fatalf("step %d: Get(%q) found=%v, want %v", step, k, ok, want != nil)
		}
		if want != nil && (got.Val != want.Val || got.Ver != want.Ver) {
			t.Fatalf("step %d: Get(%q) = %q ver %d, want %q ver %d", step, k, got.Val, got.Ver, want.Val, want.Ver)
		}
	}
	if got := e.Len(); got != int64(len(model)) {
		t.Fatalf("step %d: Len is %d, want %d", step, got, len(model))
	}
	if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
		t.Fatalf("step %d: the table reports %d bytes of keys and %d of values, want %d and %d",
			step, keys, values, wantKeys, wantValues)
	}

	seen := map[string]engine.Record{}
	e.Range(now, func(k string, r engine.Record) bool {
		if _, dup := seen[k]; dup {
			t.Fatalf("step %d: Range yielded %q twice", step, k)
		}
		seen[k] = r
		return true
	})
	live := map[string]engine.Record{}
	for k := range model {
		if r := visible(model, k, now); r != nil {
			live[k] = *r
		}
	}
	if len(seen) != len(live) {
		t.Fatalf("step %d: Range yielded %d entries, want %d (%v vs %v)",
			step, len(seen), len(live), sliceutil.Sorted(maputil.Keys(seen)), sliceutil.Sorted(maputil.Keys(live)))
	}
	for k, r := range live {
		if got, ok := seen[k]; !ok || got.Val != r.Val {
			t.Fatalf("step %d: Range gave %q as %q found=%v, want %q", step, k, got.Val, ok, r.Val)
		}
	}
}
