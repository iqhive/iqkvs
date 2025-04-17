package sqlkvtest

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// item02Values is item 2: an empty value is not NULL, and a nil old value
// matches a stored empty one.
//
// Every path that writes a value is given nil and an empty slice, and every
// path that reads one must find the key and hand back an empty value that is
// not nil: Get, View, GetMany, GetVersioned, Swap's previous value,
// GetAndTouch and a scan's entry. CompareAndSwapValue with a nil expected
// value matches a stored empty one, and an empty expected value matches one
// written as nil. A store that binds nil as NULL fails the write against the
// NOT NULL column, or stores a NULL a read takes for a miss; one that reads
// an empty column as nil hands back what a caller cannot tell from a miss.
func item02Values(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	empties := map[string][]byte{"nil": nil, "empty": {}}

	// isEmpty is a found, empty, non-nil value.
	isEmpty := func(what string, v []byte, found bool, err error) {
		t.Helper()
		switch {
		case err != nil:
			t.Errorf("item 2: %s: %v", what, err)
		case !found:
			t.Errorf("item 2: %s: an empty value read as a miss", what)
		case v == nil:
			t.Errorf("item 2: %s: an empty value read back as nil", what)
		case len(v) != 0:
			t.Errorf("item 2: %s: an empty value read back as %d bytes", what, len(v))
		}
	}
	readBack := func(how, key string) {
		t.Helper()
		v, found, err := st.Get(ctx, key)
		isEmpty(how+": Get", v, found, err)
		if vw, ok := f.Viewer(); ok {
			called := false
			found, err := vw.View(ctx, key, func(b []byte) error {
				called = true
				if b == nil || len(b) != 0 {
					t.Errorf("item 2: %s: View lent nil or a value that is not empty", how)
				}
				return nil
			})
			if err != nil || !found || !called {
				t.Errorf("item 2: %s: View of an empty value: found=%v called=%v err=%v", how, found, called, err)
			}
		}
		if br, ok := f.BatchReader(); ok {
			res, err := br.GetMany(ctx, []string{key, key + "\x00absent"}, nil)
			switch {
			case err != nil || len(res) != 2:
				t.Errorf("item 2: %s: GetMany: %d results, %v", how, len(res), err)
			default:
				isEmpty(how+": GetMany", res[0].Value, res[0].Found, res[0].Err)
				if res[1].Found {
					t.Errorf("item 2: %s: GetMany found an absent key beside an empty value", how)
				}
			}
		}
		if vr, ok := f.VersionedReader(); ok {
			vv, found, err := vr.GetVersioned(ctx, key)
			isEmpty(how+": GetVersioned", vv.Value, found, err)
		}
		if ex, ok := f.Exister(); ok {
			if found, err := ex.Exists(ctx, key); err != nil || !found {
				t.Errorf("item 2: %s: Exists of an empty value: %v, %v", how, found, err)
			}
		}
		if sc, ok := f.Scanner(); ok {
			n := 0
			for e, err := range sc.Scan(ctx, iqkvs.ScanOptions{Prefix: key, End: key + "\x00", Values: true, Limit: 10}) {
				if err != nil {
					t.Errorf("item 2: %s: Scan: %v", how, err)
					break
				}
				n++
				isEmpty(how+": Scan", e.Value, true, nil)
			}
			if n != 1 {
				t.Errorf("item 2: %s: Scan of the one key yielded %d entries", how, n)
			}
		}
	}

	for name, empty := range empties {
		key := "item02-set-" + name
		if err := st.Set(ctx, key, empty); err != nil {
			t.Fatalf("item 2: Set of an %s value: %v", name, err)
		}
		readBack("Set "+name, key)

		if ttl, ok := f.TTLWriter(); ok {
			key := "item02-ttl-" + name
			if err := ttl.SetTTL(ctx, key, empty, time.Hour); err != nil {
				t.Fatalf("item 2: SetTTL of an %s value: %v", name, err)
			}
			readBack("SetTTL "+name, key)
			if gt, ok := f.GetToucher(); ok {
				v, found, err := gt.GetAndTouch(ctx, key, time.Hour)
				isEmpty("GetAndTouch "+name, v, found, err)
			}
		}
		if cw, ok := f.ConditionalWriter(); ok {
			key := "item02-create-" + name
			if ok, err := cw.Create(ctx, key, empty, iqkvs.WriteOptions{}); err != nil || !ok {
				t.Fatalf("item 2: Create of an %s value: %v, %v", name, ok, err)
			}
			readBack("Create "+name, key)
			if ok, err := cw.Replace(ctx, key, empty, iqkvs.WriteOptions{}); err != nil || !ok {
				t.Errorf("item 2: Replace of an empty value with an %s one: %v, %v", name, ok, err)
			}
			readBack("Replace "+name, key)
		}
		if sw, ok := f.Swapper(); ok {
			key := "item02-swap-" + name
			if _, found, err := sw.Swap(ctx, key, empty, iqkvs.WriteOptions{}); err != nil || found {
				t.Fatalf("item 2: Swap of an %s value onto an absent key: found=%v %v", name, found, err)
			}
			readBack("Swap "+name, key)
			prev, found, err := sw.Swap(ctx, key, []byte("x"), iqkvs.WriteOptions{})
			isEmpty("Swap's previous "+name+" value", prev, found, err)
		}
		if bw, ok := f.BatchWriter(); ok {
			key := "item02-setmany-" + name
			items := []iqkvs.SetItem{{Key: key, Value: empty}, {Key: key + "-ttl", Value: empty, TTL: time.Hour}}
			if err := bw.SetMany(ctx, items); err != nil {
				t.Fatalf("item 2: SetMany of %s values: %v", name, err)
			}
			readBack("SetMany "+name, key)
			readBack("SetMany with an expiry "+name, key+"-ttl")
		}
		if ab, ok := f.AtomicBatcher(); ok {
			key := "item02-atomic-" + name
			if err := ab.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: key, Value: empty}}); err != nil {
				t.Fatalf("item 2: AtomicSetMany of an %s value: %v", name, err)
			}
			readBack("AtomicSetMany "+name, key)
		}
		if tx, ok := f.Transactor(); ok {
			key := "item02-txn-" + name
			err := tx.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(key, empty, iqkvs.WriteOptions{}) })
			if err != nil {
				t.Fatalf("item 2: a Txn that sets an %s value: %v", name, err)
			}
			readBack("Txn "+name, key)
			err = tx.Txn(ctx, func(tx iqkvs.Tx) error {
				v, found, err := tx.Get(key)
				isEmpty("a Txn's Get of an "+name+" value", v, found, err)
				return err
			})
			if err != nil {
				t.Errorf("item 2: a Txn that reads an empty value: %v", err)
			}
		}
	}

	// A nil expected value matches a stored empty one, and an empty one
	// matches a value written as nil; neither matches a missing key or a
	// value that is not empty.
	if vcas, ok := f.ValueCompareAndSwapper(); ok {
		for _, c := range []struct {
			stored, expected []byte
			name             string
		}{{[]byte{}, nil, "nil expecting a stored empty value"}, {nil, []byte{}, "empty expecting a value written as nil"}} {
			if err := st.Set(ctx, "item02-vcas", c.stored); err != nil {
				t.Fatal(err)
			}
			if ok, err := vcas.CompareAndSwapValue(ctx, "item02-vcas", c.expected, []byte("swapped"), iqkvs.WriteOptions{}); err != nil || !ok {
				t.Errorf("item 2: CompareAndSwapValue with %s: %v, %v", c.name, ok, err)
			}
			if v, _, _ := st.Get(ctx, "item02-vcas"); string(v) != "swapped" {
				t.Errorf("item 2: CompareAndSwapValue with %s did not write", c.name)
			}
			if ok, err := vcas.CompareAndSwapValue(ctx, "item02-vcas", c.expected, []byte("again"), iqkvs.WriteOptions{}); err != nil || ok {
				t.Errorf("item 2: CompareAndSwapValue with %s matched a value that is not empty: %v, %v", c.name, ok, err)
			}
		}
		if ok, err := vcas.CompareAndSwapValue(ctx, "item02-vcas-absent", nil, []byte("x"), iqkvs.WriteOptions{}); err != nil || ok {
			t.Errorf("item 2: CompareAndSwapValue expecting nil matched a missing key: %v, %v", ok, err)
		}
	}

	if s.Raw != nil {
		raw := s.Raw(t, st)
		rows, err := raw.Rows(ctx)
		_ = raw.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if r.Value == nil {
				t.Errorf("item 2: the row for %q holds NULL", r.Key)
			}
		}
	}
	CheckInvariants(t, s, st)
}
