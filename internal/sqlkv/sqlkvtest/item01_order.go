package sqlkvtest

import (
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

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
	ctx := t.Context()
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
