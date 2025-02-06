package sqlkvtest

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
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
	ctx := testutil.CleanupContext(t)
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

// item01Order is item 1b: the hazard keys enumerate in bytewise order and
// bound prefixes exactly.
//
// Every walk is run at a page of one row as well as the default, because
// keyset paging resumes after the last key yielded, and resuming after "a"
// must find "a\x00", which a comparison that ignores a trailing NUL or pads
// with spaces skips or repeats. The prefixes include ones that end in 0xff,
// which have no successor and bound nothing above, and ones a text
// comparison would read as their shorter neighbours. Start and End bound a
// walk as Prefix does, and LenPrefix counts what a walk of the prefix
// yields.
func item01Order(t *testing.T, s Subject) {
	st, _ := s.open(t)
	sc, ok := iqkvs.FeaturesOf(st).Scanner()
	if !ok {
		t.Skip("item 1b: the store offers no scan")
	}
	ctx := testutil.CleanupContext(t)
	all := append(HazardKeys(), "\xff\xff", "\xff\x00", "a\xff", "a\xff\xff", "b", "a\x01", "A\x00")
	index := map[string]byte{}
	for i, k := range all {
		index[k] = byte(i)
		if err := st.Set(ctx, k, []byte{byte(i)}); err != nil {
			t.Fatalf("item 1b: Set(%q): %v", k, err)
		}
	}
	sorted := slices.Clone(all)
	slices.Sort(sorted) // Go compares strings bytewise
	sorted = slices.Compact(sorted)

	// want is the keys a walk with these bounds yields, in its order.
	want := func(o iqkvs.ScanOptions) []string {
		var out []string
		for _, k := range sorted {
			if strings.HasPrefix(k, o.Prefix) && k >= o.Start && (o.End == "" || k < o.End) {
				out = append(out, k)
			}
		}
		if o.Direction == iqkvs.Reverse {
			slices.Reverse(out)
		}
		return out
	}
	walk := func(o iqkvs.ScanOptions) (keys, valueKeys []string) {
		o.Unbounded = true
		for k, err := range sc.Keys(ctx, o) {
			if err != nil {
				t.Fatalf("item 1b: Keys(prefix %q, start %q, end %q): %v", o.Prefix, o.Start, o.End, err)
			}
			keys = append(keys, k)
		}
		o.Values = true
		for e, err := range sc.Scan(ctx, o) {
			if err != nil {
				t.Fatalf("item 1b: Scan(prefix %q, start %q, end %q): %v", o.Prefix, o.Start, o.End, err)
			}
			if want, ok := index[e.Key]; !ok || len(e.Value) != 1 || e.Value[0] != want {
				t.Errorf("item 1b: Scan yielded %q with a value that is not its own", e.Key)
			}
			valueKeys = append(valueKeys, e.Key)
		}
		return keys, valueKeys
	}

	prefixes := []string{"", "a", "a\x00", "a\x00\x00", "\x00", "\xff", "\xff\xff", "a\xff", "A", "a ", "e", "\xc3", "\\"}
	bounds := make([]iqkvs.ScanOptions, 0, len(prefixes)+7)
	for _, p := range prefixes {
		bounds = append(bounds, iqkvs.ScanOptions{Prefix: p})
	}
	bounds = append(bounds,
		iqkvs.ScanOptions{Start: "a", End: "a\x00\x00"},
		iqkvs.ScanOptions{Start: "a\x00", End: "b"},
		iqkvs.ScanOptions{Start: "\x00"},
		iqkvs.ScanOptions{End: "a"},
		iqkvs.ScanOptions{Prefix: "a", Start: "a\x00"},
		iqkvs.ScanOptions{Prefix: "a", End: "a\x01"},
		iqkvs.ScanOptions{Start: "\xff"},
	)
	for _, o := range bounds {
		for _, dir := range []iqkvs.ScanDirection{iqkvs.Forward, iqkvs.Reverse} {
			for _, page := range []int{0, 1, 2} {
				o.Direction, o.BatchSize = dir, page
				exp := want(o)
				got, withValues := walk(o)
				if !slices.Equal(got, exp) {
					t.Errorf("item 1b: Keys(prefix %q, start %q, end %q, reverse %v, page %d) yielded %q; want %q",
						o.Prefix, o.Start, o.End, dir == iqkvs.Reverse, page, got, exp)
				}
				if !slices.Equal(withValues, exp) {
					t.Errorf("item 1b: Scan with values (prefix %q, start %q, end %q, reverse %v, page %d) yielded %q; want %q",
						o.Prefix, o.Start, o.End, dir == iqkvs.Reverse, page, withValues, exp)
				}
			}
		}
	}

	if pc, ok := iqkvs.FeaturesOf(st).PrefixCounter(); ok {
		for _, o := range bounds {
			if o.Start != "" || o.End != "" {
				continue
			}
			n, err := pc.LenPrefix(ctx, o.Prefix)
			if err != nil {
				t.Fatalf("item 1b: LenPrefix(%q): %v", o.Prefix, err)
			}
			if exp := len(want(o)); n != int64(exp) {
				t.Errorf("item 1b: LenPrefix(%q) = %d; a walk of the prefix yields %d", o.Prefix, n, exp)
			}
		}
	}
	CheckInvariants(t, s, st)
}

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
	ctx := testutil.CleanupContext(t)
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

// item03bCounterGuard is the differential that certifies Increment's single
// statement: over values that are counters, values that nearly are, and
// values that are not, and deltas at the int64 bounds, the store must answer
// exactly as driverutil.ParseCounter and AddChecked do, leave a refused
// value unchanged, and, where the subject reports it, serve every counter
// in the one statement rather than through the composed path.
func item03bCounterGuard(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := testutil.CleanupContext(t)
	ctr, ok := iqkvs.FeaturesOf(st).Counter()
	if !ok {
		t.Fatal("the store offers no Counter")
	}
	values := make([]string, 0, 64)
	values = append(values,
		"0", "1", "-1", "7", "42", "-0", "007", "+7", " 7", "7 ", "1e3", "1.0", "0x10", "", "-", "abc",
		"\xff", "12\x00", "1\n", "١٢", "9223372036854775807", "9223372036854775808",
		"-9223372036854775808", "-9223372036854775809", "9223372036854775806", "-9223372036854775807",
		"99999999999999999999", "123456789012345678901234", "00", "-00", "--1", "1-",
		"1\r", "1\r\n", "\n1", "-1\n", "1\u2028", "1\x85",
	)
	r := rand.New(rand.NewPCG(5, 23))
	for range 24 {
		// The difference of two non-negative int64s covers both signs and
		// never overflows.
		values = append(values, strconv.FormatInt(r.Int64()-r.Int64(), 10))
	}
	deltas := []int64{0, 1, -1, 42, math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, math.MinInt64 + 1}
	fallbacks := func() int64 {
		if s.Hooks.CounterFallbacks == nil {
			return 0
		}
		return s.Hooks.CounterFallbacks(st)
	}
	for i, value := range values {
		for j, delta := range deltas {
			if i >= 38 && j%3 != 0 {
				continue
			}
			key := fmt.Sprintf("c%02d-%d", i, j)
			if err := st.Set(ctx, key, []byte(value)); err != nil {
				t.Fatal(err)
			}
			want, wantErr := int64(0), error(nil)
			cur, perr := driverutil.ParseCounter([]byte(value))
			switch {
			case perr != nil:
				wantErr = iqkvs.ErrNotAnInteger
			default:
				if want, wantErr = driverutil.AddChecked(cur, delta); wantErr != nil {
					want = 0
				}
			}
			before := fallbacks()
			got, err := ctr.Increment(ctx, key, delta, 0)
			name := fmt.Sprintf("Increment(%q, %d)", value, delta)
			switch {
			case wantErr != nil && !errors.Is(err, wantErr):
				t.Errorf("%s = %d, %v; want %v", name, got, err, wantErr)
			case wantErr == nil && (err != nil || got != want):
				t.Errorf("%s = %d, %v; want %d", name, got, err, want)
			}
			stored := []byte(value)
			if wantErr == nil {
				stored = driverutil.FormatCounter(want)
			}
			if v, ok, err := st.Get(ctx, key); err != nil || !ok || !bytes.Equal(v, stored) {
				t.Errorf("%s left %q, %v, %v; want %q", name, v, ok, err, stored)
			}
			if s.Hooks.CounterFallbacks != nil {
				ran := fallbacks() - before
				if wantErr == nil && ran != 0 {
					t.Errorf("%s: the guarded statement refused a counter it should have served", name)
				}
				if wantErr != nil && ran != 1 {
					t.Errorf("%s: the guarded statement did not refuse a value ParseCounter refuses (fallbacks %d)", name, ran)
				}
			}
		}
	}
}

// item03Versions holds every write to moving the version, which is what lets
// an UPDATE's changed-rows count stand for its matched-rows count on MySQL:
// a write of the value already stored still changes ver, so it reports one
// row. It also holds CompareAndSwap's returned token to the stored one and a
// key written again after a delete to a token its old one does not match.
func item03Versions(t *testing.T, s Subject) {
	st, _ := s.open(t)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	vr, _ := f.VersionedReader()
	cas, _ := f.CompareAndSwapper()
	cond, _ := f.ConditionalWriter()
	to, _ := f.Toucher()
	pe, _ := f.Persister()
	if vr == nil || cas == nil || cond == nil || to == nil || pe == nil {
		t.Fatal("the store does not offer the v1 common set")
	}
	token := func() iqkvs.Version {
		t.Helper()
		v, ok, err := vr.GetVersioned(ctx, "k")
		if err != nil || !ok {
			t.Fatalf("GetVersioned: %v %v", ok, err)
		}
		return v.Version
	}
	if err := st.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	prev := token()
	moved := func(what string, ok bool, err error) {
		t.Helper()
		if !ok || err != nil {
			t.Fatalf("%s of a live key with nothing to change reported %v, %v; want true", what, ok, err)
		}
		next := token()
		if bytes.Equal(next.Token, prev.Token) {
			t.Errorf("%s did not move the version", what)
		}
		prev = next
	}
	if err := st.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	moved("Set", true, nil)
	ok, err := cond.Replace(ctx, "k", []byte("same"), iqkvs.WriteOptions{PreserveTTL: true})
	moved("Replace", ok, err)
	ok, err = pe.Persist(ctx, "k")
	moved("Persist", ok, err)
	ok, err = to.Touch(ctx, "k", time.Hour)
	moved("Touch", ok, err)
	ok, err = to.Touch(ctx, "k", time.Hour)
	moved("a second Touch", ok, err)
	ok, next, err := cas.CompareAndSwap(ctx, "k", prev, []byte("same"), iqkvs.WriteOptions{PreserveTTL: true})
	stale := prev
	moved("CompareAndSwap", ok, err)
	if !bytes.Equal(next.Token, prev.Token) {
		t.Errorf("CompareAndSwap returned a token the stored row does not carry")
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "k", stale, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("CompareAndSwap with a stale token: %v, %v", ok, err)
	}
	if ok, err := cas.CompareAndDelete(ctx, "k", stale); ok || err != nil {
		t.Errorf("CompareAndDelete with a stale token: %v, %v", ok, err)
	}
	if err := st.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if err := st.Set(ctx, "k", []byte("same")); err != nil {
		t.Fatal(err)
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "k", prev, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a token from before a delete matched the key written after it: %v, %v", ok, err)
	}
	if ok, err := cas.CompareAndDelete(ctx, "k", token()); !ok || err != nil {
		t.Errorf("CompareAndDelete with the current token: %v, %v", ok, err)
	}
}
