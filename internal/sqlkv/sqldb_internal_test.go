package sqlkv

import (
	"strconv"
	"sync/atomic"
	"testing"
)

// TestTheClockIsBoxedOncePerValue is Q1's clock cache: binding the same
// clock value again reuses its interface value, so a statement that binds
// the clock allocates for it once per millisecond rather than every time.
func TestTheClockIsBoxedOncePerValue(t *testing.T) {
	var cache atomic.Pointer[boxed]
	const now = int64(1_767_225_600_000) // far above the integers Go boxes for free
	first := box(&cache, now)
	if allocs := testing.AllocsPerRun(100, func() { _ = box(&cache, now) }); allocs != 0 {
		t.Errorf("rebinding the same clock value allocated %.1f times", allocs)
	}
	if got := box(&cache, now); got != first {
		t.Error("the cached value changed")
	}
	if got := box(&cache, now+1); got.(int64) != now+1 {
		t.Errorf("the next millisecond boxed %v", got)
	}
}

func TestArrayLiterals(t *testing.T) {
	cases := []struct {
		in   [][]byte
		want string
	}{
		{nil, "{}"},
		{[][]byte{}, "{}"},
		{[][]byte{nil}, `{"\\x"}`},
		{[][]byte{{}, {0x01, 0xff}, []byte("A")}, `{"\\x","\\x01ff","\\x41"}`},
	}
	for _, c := range cases {
		v, err := ArrayLiteral(c.in).Value()
		if err != nil || v != c.want {
			t.Errorf("ArrayLiteral(%q) = %v, %v; want %s", c.in, v, err, c.want)
		}
	}
	for _, c := range []struct {
		in   []int64
		want string
	}{{nil, "{}"}, {[]int64{0}, "{0}"}, {[]int64{1, -2, 9223372036854775807}, "{1,-2,9223372036854775807}"}} {
		v, err := Int64ArrayLiteral(c.in).Value()
		if err != nil || v != c.want {
			t.Errorf("Int64ArrayLiteral(%v) = %v, %v; want %s", c.in, v, err, c.want)
		}
	}
}

func TestNilArrayElementsBindEmpty(t *testing.T) {
	in := [][]byte{[]byte("a"), nil, {}, nil}
	out := nonNilBlobs(in)
	for i, b := range out {
		if b == nil {
			t.Errorf("element %d is still nil", i)
		}
	}
	if in[1] != nil {
		t.Error("the caller's slice was modified")
	}
	same := [][]byte{[]byte("a")}
	if got := nonNilBlobs(same); &got[0] != &same[0] {
		t.Error("a slice with no nil element was copied")
	}
	if got := nonNilBlobs(nil); got == nil {
		t.Error("a nil array binds as NULL")
	}
}

// TestParseDecimalAgreesWithStrconv: the allocation-free parser accepts
// exactly what strconv.ParseInt(s, 10, 64) accepts, with the same value.
func TestParseDecimalAgreesWithStrconv(t *testing.T) {
	cases := make([]string, 0, 2100)
	cases = append(cases,
		"", "0", "-0", "+0", "1", "-1", "+1", "007", "-007", "12a", "a12", " 1", "1 ", "1\x00",
		"0x10", "1_000", "1.5", "1e3", "-", "+", "--1", "+-1", "١",
		"9223372036854775807", "9223372036854775808", "-9223372036854775808", "-9223372036854775809",
		"18446744073709551615", "18446744073709551616", "99999999999999999999999",
		"00000000000000000000009223372036854775807",
	)
	for i := range 2000 {
		cases = append(cases, strconv.FormatInt(int64(uint64(i)*0x9E3779B97F4A7C15), 10))
	}
	for _, c := range cases {
		want, werr := strconv.ParseInt(c, 10, 64)
		got, ok := parseDecimal(c)
		gotb, okb := parseDecimal([]byte(c))
		if ok != (werr == nil) || okb != ok || (ok && (got != want || gotb != want)) {
			t.Errorf("%q: parseDecimal %d %v, strconv %d %v", c, got, ok, want, werr)
		}
	}
}

func TestParseDecimalAllocatesNothing(t *testing.T) {
	b := []byte("-9223372036854775808")
	if n := testing.AllocsPerRun(100, func() { _, _ = parseDecimal(b) }); n != 0 {
		t.Errorf("parsing an integer allocated %v times", n)
	}
}
