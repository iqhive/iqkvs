package rmk_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/pages"
	"github.com/iqhive/iqkvs/memory/internal/rmk"
)

// The table is three structures that are rebuilt on different occasions: the
// index when the key set changes or fills, the payload vector on every write,
// the arena when the waste outgrows the live bytes. A defect in any of those
// rebuilds loses or confuses a key, and it does so only for a particular
// sequence of writes, which is what a fuzz target finds and a hand-written
// case does not.
//
// The model is a map, because a map is what the caller believes it has. The
// smallest page size is used deliberately: it makes the vector page and the
// spine turn over as often as possible for a given number of writes.
func FuzzTableAgainstAMap(f *testing.F) {
	f.Add([]byte{0, 1, 3, 0, 2, 9, 1, 1, 0, 0, 1, 4, 2, 1, 0})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0})
	f.Add(make([]byte, 90))

	f.Fuzz(func(t *testing.T, script []byte) {
		e := rmk.New(rmk.Config{Shards: 2, PageSize: pages.MinPageSize})
		model := make(map[string]string)

		for i := 0; i+2 < len(script); i += 3 {
			key := "k" + strconv.Itoa(int(script[i+1]%16))
			value := strings.Repeat(string(rune('a'+script[i+2]%26)), int(script[i+2]%8))

			switch script[i] % 3 {
			case 0:
				set(t, e, key, value)
				model[key] = value
			case 1:
				del(t, e, key)
				delete(model, key)
			default:
				want, wantFound := model[key]
				r, found := e.Get(e.Hash(key), key, 0)
				if found != wantFound || (found && r.Val != want) {
					t.Fatalf("%q reads %q found=%v, want %q found=%v", key, r.Val, found, want, wantFound)
				}
			}
		}

		if e.Len() != int64(len(model)) {
			t.Fatalf("Len = %d, want %d", e.Len(), len(model))
		}
		var wantKeys, wantValues int64
		for k, v := range model {
			r, found := e.Get(e.Hash(k), k, 0)
			if !found || r.Val != v {
				t.Fatalf("%q reads %q found=%v, want %q", k, r.Val, found, v)
			}
			wantKeys += int64(len(k))
			wantValues += int64(len(v))
		}
		if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
			t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d",
				keys, values, wantKeys, wantValues)
		}

		seen := make(map[string]string, len(model))
		e.Range(0, func(k string, r engine.Record) bool {
			if _, repeated := seen[k]; repeated {
				t.Fatalf("Range visited %q twice", k)
			}
			seen[k] = r.Val
			return true
		})
		if len(seen) != len(model) {
			t.Fatalf("Range visited %d entries, want %d", len(seen), len(model))
		}
		for k, v := range model {
			if seen[k] != v {
				t.Fatalf("Range gave %q for %q, want %q", seen[k], k, v)
			}
		}
	})
}
