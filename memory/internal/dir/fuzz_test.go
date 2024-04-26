package dir_test

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"testing"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/dir"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// outcome is everything one step reported, so that the two segment types are
// compared on what they said as well as on what they hold. An engine that
// returned the wrong previous value but stored the right one would pass a
// contents comparison and fail every conditional write a caller makes.
type outcome struct {
	results   []engine.Result
	reclaimed int
	next      int64
	failed    bool
}

// refused is the error a step uses when it wants to check that a rejected write
// changes nothing.
var errRefused = errors.New("refused")

// FuzzSegmentTypesAgree drives RM-C and RM-D through the same program and
// requires that they agree on everything observable.
//
// The two share every line of the directory, so this is not a test that two
// engines happen to behave alike: it is the check that the segment interface is
// actually an abstraction, and that nothing in the directory has come to depend
// on how a map iterates, how a swiss table places its slots, or which of the two
// tolerates a mistake in the accounting. The programs include expiry, sweeps,
// atomic batches that touch a key twice, rejected batches and clears, because
// those are the paths where the two could plausibly diverge.
func FuzzSegmentTypesAgree(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0, 1, 2, 3, 3, 1, 0, 0})
	f.Add([]byte{5, 7, 9, 1, 6, 0, 0, 40, 7, 0, 0, 0})
	f.Add([]byte{1, 1, 1, 3, 1, 1, 2, 3, 6, 0, 0, 9})
	seed := make([]byte, 400)
	for i := range seed {
		seed[i] = byte(i * 11)
	}
	f.Add(seed)

	f.Fuzz(func(t *testing.T, program []byte) {
		const maxSteps = 200

		// One hasher instance for both tables, so that a key lands in the same
		// shard and the same segment in each and the shards allocate the same
		// revisions. Without that the two would disagree on revisions for a
		// reason that has nothing to do with the segment type, and the
		// comparison would have to be weakened to hide it.
		cfg := dir.Config{Shards: 2, SegmentSize: 2, Hasher: ihash.NewWyHashSeeded(1)}
		mapped, swissed := dir.New(cfg), dir.NewSwiss(cfg)

		rest := program
		take := func() byte {
			if len(rest) == 0 {
				return 0
			}
			b := rest[0]
			rest = rest[1:]
			return b
		}

		for step := 1; len(rest) > 0 && step <= maxSteps; step++ {
			s := program4{op: take(), key: take(), val: take(), aux: take()}

			got := apply(mapped, s)
			want := apply(swissed, s)
			if !slices.Equal(got.results, want.results) {
				t.Fatalf("step %d (%+v): map segments reported %+v, swiss segments reported %+v",
					step, s, got.results, want.results)
			}
			if got.failed != want.failed || got.reclaimed != want.reclaimed || got.next != want.next {
				t.Fatalf("step %d (%+v): map segments reported %+v, swiss segments reported %+v",
					step, s, got, want)
			}

			now := stepNow(s)
			if a, b := mapped.Len(), swissed.Len(); a != b {
				t.Fatalf("step %d (%+v): Len is %d with map segments and %d with swiss segments", step, s, a, b)
			}
			mappedKeys, mappedValues := mapped.Bytes()
			swissedKeys, swissedValues := swissed.Bytes()
			if mappedKeys != swissedKeys || mappedValues != swissedValues {
				t.Fatalf("step %d (%+v): map segments hold %d bytes of keys and %d of values, "+
					"and swiss segments hold %d and %d",
					step, s, mappedKeys, mappedValues, swissedKeys, swissedValues)
			}
			for k := range keyspace {
				key := fuzzKey(byte(k))
				a, aok := mapped.Get(mapped.Hash(key), key, now)
				b, bok := swissed.Get(swissed.Hash(key), key, now)
				if aok != bok || a != b {
					t.Fatalf("step %d (%+v): %q reads %+v/%v with map segments and %+v/%v with swiss segments",
						step, s, key, a, aok, b, bok)
				}
			}
			if a, b := collect(mapped, now), collect(swissed, now); !maps.Equal(a, b) {
				t.Fatalf("step %d (%+v): Range yields %v with map segments and %v with swiss segments",
					step, s, a, b)
			}
		}
	})
}

// keyspace is small enough that the programs collide on keys constantly, which
// is where overwriting, deleting and batching a key twice actually get
// exercised.
const keyspace = 24

// program4 is one step of a fuzz program.
type program4 struct{ op, key, val, aux byte }

func fuzzKey(b byte) string { return "k" + strconv.Itoa(int(b)%keyspace) }

// stepNow is the clock the step runs at. It moves with the program rather than
// with the wall, so a replayed failure sees exactly the expiries the original
// did.
func stepNow(s program4) int64 { return int64(s.aux) * 50 }

// apply runs one step against one table.
func apply(e *dir.Table, s program4) outcome {
	now := stepNow(s)
	key := fuzzKey(s.key)
	val := "v" + strconv.Itoa(int(s.val))

	switch s.op % 8 {
	case 0, 1, 2:
		exp := int64(0)
		if s.aux%3 == 0 {
			exp = int64(s.aux)*40 + 1
		}
		return single(e, key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: val, Exp: exp}, engine.ActionSet, nil
		})

	case 3:
		return single(e, key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})

	case 4:
		// Declining and failing both have to leave the table exactly as it was,
		// and a copy-on-write engine that published anyway would be caught by
		// the revision comparison rather than by the contents.
		return single(e, key, now, func(cur engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			if s.aux%2 == 0 {
				return engine.Record{Val: cur.Val + "!"}, engine.ActionSet, errRefused
			}
			return engine.Record{Val: val}, engine.ActionNone, nil
		})

	case 5:
		// A batch that names the same key twice, so that the later write sees
		// the earlier one, and that fails on its last key one time in three, so
		// that a batch which changes nothing is exercised as often as one which
		// changes everything.
		keys := []string{key, fuzzKey(s.val), key}
		hs := make([]uint64, len(keys))
		for i, k := range keys {
			hs[i] = e.Hash(k)
		}
		res, err := e.UpdateMany(hs, keys, now, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
			if i == len(keys)-1 && s.aux%3 == 0 {
				return engine.Record{}, engine.ActionNone, errRefused
			}
			if i == 1 && s.aux%5 == 0 {
				return engine.Record{}, engine.ActionDelete, nil
			}
			return engine.Record{Val: val + strconv.Itoa(i)}, engine.ActionSet, nil
		}, true)
		return outcome{results: res, failed: err != nil}

	case 6:
		// A budgeted sweep reclaims whichever expired entries its segment type
		// happened to yield first, so the two engines legitimately keep
		// different expired entries and report different hints afterwards: the
		// contract says how many are reclaimed, not which. Only the count is
		// comparable there.
		//
		// The unbudgeted sweep that follows is what makes the rest of the
		// comparison possible. "Every entry that has expired by now" does not
		// depend on iteration order, so after it both engines hold exactly the
		// same entries again and their totals, their reads and their expiry
		// hints can all be required to match.
		shard := int(s.key) % e.Shards()
		budgeted, _ := e.SweepShard(shard, now, int(s.val)%4, nil)
		rest, next := e.SweepShard(shard, now, 1<<30, nil)
		return outcome{reclaimed: budgeted + rest, next: next}

	default:
		e.Clear()
		return outcome{}
	}
}

// single runs a one-key update and packages what it reported.
func single(e *dir.Table, key string, now int64, fn engine.UpdateFunc) outcome {
	res, err := e.Update(e.Hash(key), key, now, fn)
	return outcome{results: []engine.Result{res}, failed: err != nil}
}

// collect reads the whole table through Range.
func collect(e *dir.Table, now int64) map[string]engine.Record {
	out := map[string]engine.Record{}
	e.Range(now, func(k string, r engine.Record) bool {
		out[k] = r
		return true
	})
	return out
}
