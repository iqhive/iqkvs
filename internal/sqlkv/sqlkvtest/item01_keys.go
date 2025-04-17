package sqlkvtest

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
)

// HazardKeys are item 1's keys: a key that is a prefix of another, NUL bytes
// inside and at the end, the empty key, a byte that a text binding or a
// case-folding collation would confuse with a letter, a backslash, a byte
// that is not UTF-8, keys that a PAD SPACE collation would call equal to one
// without the spaces, and an accented letter an accent-folding collation
// would call equal to its base letter.
func HazardKeys() []string {
	return []string{"a", "a\x00", "a\x00\x00", "", "\x00", "\x41", "\\", "\xff", "a ", "a  ", "e", "\xc3\xa9"}
}

// item01Keys is item 1: the hazard keys are distinct, equal to themselves
// and round-trip through Set, Get and Delete, and through the paths that
// carry a key other than the point statements: Exists, GetVersioned, the
// batches and the table itself.
//
// A key bound as text, a column that folds case or pads spaces, or a key cut
// at its first NUL makes two of these keys one row, and the value read back
// for one of them is the other's.
func item01Keys(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := t.Context()
	keys := HazardKeys()
	value := func(i int) []byte { return fmt.Appendf(nil, "%dv", i) }
	for i, k := range keys {
		if err := st.Set(ctx, k, value(i)); err != nil {
			t.Fatalf("item 1: Set(%q): %v", k, err)
		}
	}
	for i, k := range keys {
		v, found, err := st.Get(ctx, k)
		if err != nil || !found {
			t.Fatalf("item 1: Get(%q): found=%v err=%v", k, found, err)
		}
		if !bytes.Equal(v, value(i)) {
			t.Errorf("item 1: Get(%q) read the value written to another key: the keys were confused", k)
		}
	}
	f := iqkvs.FeaturesOf(st)
	if ex, ok := f.Exister(); ok {
		for _, k := range keys {
			if found, err := ex.Exists(ctx, k); err != nil || !found {
				t.Errorf("item 1: Exists(%q): %v, %v", k, found, err)
			}
		}
	}
	if vr, ok := f.VersionedReader(); ok {
		seen := map[string]string{}
		for i, k := range keys {
			vv, found, err := vr.GetVersioned(ctx, k)
			if err != nil || !found || !bytes.Equal(vv.Value, value(i)) {
				t.Errorf("item 1: GetVersioned(%q): found=%v err=%v, value matches %v", k, found, err, bytes.Equal(vv.Value, value(i)))
				continue
			}
			if other, dup := seen[string(vv.Version.Token)]; dup {
				t.Errorf("item 1: %q and %q share a version token", k, other)
			}
			seen[string(vv.Version.Token)] = k
		}
	}
	if br, ok := f.BatchReader(); ok {
		results, err := br.GetMany(ctx, keys, nil)
		if err != nil {
			t.Fatalf("item 1: GetMany of the hazard keys: %v", err)
		}
		for i, r := range results {
			if r.Key != keys[i] || !r.Found || !bytes.Equal(r.Value, value(i)) {
				t.Errorf("item 1: GetMany's result %d is for %q, found=%v: want %q's own value", i, r.Key, r.Found, keys[i])
			}
		}
	}
	if s.Raw != nil {
		raw := s.Raw(t, st)
		rows, err := raw.Rows(ctx)
		_ = raw.Close()
		if err != nil {
			t.Fatal(err)
		}
		stored := make([]string, 0, len(rows))
		for _, r := range rows {
			stored = append(stored, string(r.Key))
		}
		slices.Sort(stored)
		want := slices.Clone(keys)
		slices.Sort(want)
		if !slices.Equal(stored, want) {
			t.Errorf("item 1: the table holds %d rows whose keys are not the hazard keys byte for byte", len(stored))
		}
	}

	// Each key deleted alone leaves every other key in place.
	for i, k := range keys {
		if err := st.Delete(ctx, k); err != nil {
			t.Fatalf("item 1: Delete(%q): %v", k, err)
		}
		if _, found, err := st.Get(ctx, k); err != nil || found {
			t.Errorf("item 1: Get(%q) after its Delete: found=%v err=%v", k, found, err)
		}
		for j, other := range keys[i+1:] {
			if v, found, err := st.Get(ctx, other); err != nil || !found || !bytes.Equal(v, value(i+1+j)) {
				t.Errorf("item 1: deleting %q took %q with it: found=%v err=%v", k, other, found, err)
			}
		}
	}

	// The same through the batch writes.
	if bw, ok := f.BatchWriter(); ok {
		items := make([]iqkvs.SetItem, len(keys))
		for i, k := range keys {
			items[i] = iqkvs.SetItem{Key: k, Value: value(i)}
		}
		if err := bw.SetMany(ctx, items); err != nil {
			t.Fatalf("item 1: SetMany of the hazard keys: %v", err)
		}
		for i, k := range keys {
			if v, found, err := st.Get(ctx, k); err != nil || !found || !bytes.Equal(v, value(i)) {
				t.Errorf("item 1: Get(%q) after SetMany: found=%v err=%v", k, found, err)
			}
		}
		if err := bw.DeleteMany(ctx, keys[:len(keys)/2]); err != nil {
			t.Fatalf("item 1: DeleteMany: %v", err)
		}
		for i, k := range keys {
			_, found, err := st.Get(ctx, k)
			if err != nil || found != (i >= len(keys)/2) {
				t.Errorf("item 1: Get(%q) after DeleteMany of the first half: found=%v err=%v", k, found, err)
			}
		}
	}
	CheckInvariants(t, s, st)
}
