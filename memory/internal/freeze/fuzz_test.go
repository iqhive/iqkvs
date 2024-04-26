package freeze_test

import (
	"errors"
	"maps"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
)

// keyspace is deliberately tiny. The interesting states of this table are the
// ones where a key exists in the frozen table, in the overlay, in both, and as
// a tombstone over a frozen entry, and a program only reaches them by writing
// the same few keys over and over across many merges.
func keyspace() []string {
	keys := make([]string, 12)
	for i := range keys {
		keys[i] = strings.Repeat("k", 1+i%3) + strconv.Itoa(i)
	}
	return keys
}

// held is a snapshot together with the contents it was taken from. Re-checking
// it after every later step is what catches a merge that modified a generation
// somebody was still holding: the live table would look perfectly correct.
type held struct {
	view engine.Snapshot
	want map[string]string
	step int
}

// FuzzOverlayAndFrozenAgreeWithAMap drives arbitrary sequences of writes,
// deletions, batches and clears and checks, after every single one of them,
// that the pair of structures answers exactly as a plain map would: the same
// value for every key, the same entry count, the same byte total and the same
// contents from Range.
//
// The pair is the whole design, and the two halves can disagree in ways neither
// half can. A tombstone that is dropped without dropping the entry it hides
// resurrects a key; an overlay entry that is not merged loses a write; byte
// accounting taken against the wrong one of the two records drifts. Each of
// those leaves the live table looking plausible and the oracle disagreeing.
func FuzzOverlayAndFrozenAgreeWithAMap(f *testing.F) {
	f.Add([]byte{1, 0, 0, 0})
	f.Add([]byte{2, 0, 1, 4, 1, 0, 0, 1})
	f.Add([]byte{1, 0, 1, 4, 1, 3, 0, 2, 0, 2, 4, 2})
	f.Add([]byte{3, 5, 1, 1, 7, 0, 0, 5, 4, 5, 2, 2, 6, 1, 3, 3})
	seed := make([]byte, 256)
	for i := range seed {
		seed[i] = byte(i * 5)
	}
	f.Add(seed)

	f.Fuzz(func(t *testing.T, program []byte) {
		const (
			maxSteps      = 500
			maxSnapshots  = 4
			maxOverlayCap = 8
		)
		if len(program) < 2 {
			t.Skip("a program needs a configuration byte and at least one step")
		}

		keys := keyspace()
		limit := 1 + int(program[0])%maxOverlayCap
		shards := 1 + int(program[0])%3
		table := freeze.New(freeze.Config{Shards: shards, OverlayLimit: limit})

		want := map[string]string{}
		var snapshots []held

		rest := program[1:]
		take := func() byte {
			if len(rest) == 0 {
				return 0
			}
			b := rest[0]
			rest = rest[1:]
			return b
		}

		for step := 1; len(rest) > 0 && step <= maxSteps; step++ {
			op, arg := take(), take()
			key := keys[int(arg)%len(keys)]
			value := "v" + strconv.Itoa(step) + strings.Repeat("x", int(arg)%5)

			switch op % 8 {
			case 0, 1, 2:
				setKey(t, table, key, value)
				want[key] = value

			case 3:
				deleteKey(t, table, key)
				delete(want, key)

			case 4:
				// A batch of three, mixing writes and deletions, applied
				// atomically. The oracle applies them in order because a batch
				// that touches one key twice must behave as two writes would.
				batch := []string{key, keys[int(take())%len(keys)], keys[int(take())%len(keys)]}
				actions := []engine.Action{engine.ActionSet, engine.ActionDelete, engine.ActionSet}
				_, err := table.UpdateMany(hashesOf(table, batch), batch, 0,
					func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: value + strconv.Itoa(i)}, actions[i], nil
					}, true)
				if err != nil {
					t.Fatalf("step %d: batch: %v", step, err)
				}
				for i, k := range batch {
					if actions[i] == engine.ActionDelete {
						delete(want, k)
						continue
					}
					want[k] = value + strconv.Itoa(i)
				}

			case 5:
				// A batch that refuses. Nothing may change, and the pair has
				// two structures to leave untouched rather than one.
				batch := []string{key, keys[int(take())%len(keys)]}
				_, err := table.UpdateMany(hashesOf(table, batch), batch, 0,
					func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
						if i == len(batch)-1 {
							return engine.Record{}, engine.ActionNone, errors.New("refused")
						}
						return engine.Record{Val: value}, engine.ActionSet, nil
					}, true)
				if err == nil {
					t.Fatalf("step %d: the refusing batch was accepted", step)
				}

			case 6:
				table.Clear()
				clear(want)

			case 7:
				if len(snapshots) < maxSnapshots {
					snapshots = append(snapshots, held{view: table.Snapshot(), want: maps.Clone(want), step: step})
				}
			}

			agree(t, table, want, step)
			for _, h := range snapshots {
				agreeWithSnapshot(t, table, h, step)
			}
		}

		for _, h := range snapshots {
			h.view.Release()
		}
	})
}

// agree checks every way the table can be observed against the oracle.
func agree(t *testing.T, table engine.Engine, want map[string]string, step int) {
	t.Helper()

	for _, k := range keyspace() {
		r, ok := table.Get(table.Hash(k), k, 0)
		expected, present := want[k]
		switch {
		case ok && !present:
			t.Fatalf("step %d: %q reads %q but was deleted", step, k, r.Val)
		case !ok && present:
			t.Fatalf("step %d: %q is missing but should read %q", step, k, expected)
		case ok && r.Val != expected:
			t.Fatalf("step %d: %q reads %q, want %q", step, k, r.Val, expected)
		}
	}

	if n := table.Len(); n != int64(len(want)) {
		t.Fatalf("step %d: Len = %d, want %d", step, n, len(want))
	}

	var wantKeys, wantValues int64
	for k, v := range want {
		wantKeys += int64(len(k))
		wantValues += int64(len(v))
	}
	if keys, values := table.Bytes(); keys != wantKeys || values != wantValues {
		t.Fatalf("step %d: the table reports %d bytes of keys and %d of values, want %d and %d",
			step, keys, values, wantKeys, wantValues)
	}

	seen := map[string]string{}
	table.Range(0, func(k string, r engine.Record) bool {
		if _, twice := seen[k]; twice {
			t.Fatalf("step %d: Range visited %q twice", step, k)
		}
		seen[k] = r.Val
		return true
	})
	if !maps.Equal(seen, want) {
		t.Fatalf("step %d: Range yielded %v, want %v", step, seen, want)
	}
}

// agreeWithSnapshot checks that a view taken earlier still reads exactly what
// it was taken from, however many merges have run since.
func agreeWithSnapshot(t *testing.T, table engine.Engine, h held, step int) {
	t.Helper()

	for _, k := range keyspace() {
		// The snapshot selects a shard from the hash exactly as the table does,
		// so it has to be given the same one.
		r, ok := h.view.Get(table.Hash(k), k, 0)
		expected, present := h.want[k]
		switch {
		case ok != present:
			t.Fatalf("step %d: the snapshot from step %d reports %q found=%v, want found=%v",
				step, h.step, k, ok, present)
		case ok && r.Val != expected:
			t.Fatalf("step %d: the snapshot from step %d reads %q for %q, want %q",
				step, h.step, r.Val, k, expected)
		}
	}
	if n := h.view.Len(); n != int64(len(h.want)) {
		t.Fatalf("step %d: the snapshot from step %d holds %d entries, want %d", step, h.step, n, len(h.want))
	}
}

func hashesOf(e engine.Engine, keys []string) []uint64 {
	out := make([]uint64, len(keys))
	for i, k := range keys {
		out[i] = e.Hash(k)
	}
	return out
}

func setKey(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func deleteKey(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}
