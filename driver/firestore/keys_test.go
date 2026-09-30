package firestore

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// The longest key each encoding publishes encodes to an ID within Firestore's
// 1500 bytes, and one byte more would not.
func TestTheLongestKeyFitsADocumentID(t *testing.T) {
	for _, tc := range []struct {
		enc      KeyEncoding
		max, id  int
		overflow bool
	}{
		{KeyEncodingSortedBase64, 1124, 1500, true},
		{KeyEncodingHex, 749, 1499, true},
		{KeyEncodingRaw, 1500, 1500, true},
	} {
		c := newCodec(tc.enc)
		if c.maxKeyBytes() != tc.max {
			t.Errorf("%s publishes %d-byte keys, want %d", tc.enc, c.maxKeyBytes(), tc.max)
		}
		if got := len(c.encode(strings.Repeat("\x7f", tc.max))); got != tc.id {
			t.Errorf("%s encodes its longest key to %d bytes, want %d", tc.enc, got, tc.id)
		}
		if got := len(c.encode(strings.Repeat("\x7f", tc.max+1))); got <= 1500 {
			t.Errorf("%s would hold a key one byte longer than it publishes: %d bytes", tc.enc, got)
		}
		if c.prefixLen()+c.maxIDBytes() != tc.id {
			t.Errorf("%s computes its longest ID as %d bytes, want %d", tc.enc, c.prefixLen()+c.maxIDBytes(), tc.id)
		}
	}
}

// Known encodings, so that the alphabet and the bit order are pinned.
func TestKnownEncodings(t *testing.T) {
	b64, hx := newCodec(KeyEncodingSortedBase64), newCodec(KeyEncodingHex)
	for key, want := range map[string]string{"": "k", "\x00": "k--", "\xff": "kzk", "\x00\xff": "k-Ew", "abc": "kNL8Y"} {
		if got := b64.encode(key); got != want {
			t.Errorf("sortedbase64 of a %d-byte key is %q, want %q", len(key), got, want)
		}
	}
	for key, want := range map[string]string{"": "k", "\x00\xff": "k00ff", "k": "k6b"} {
		if got := hx.encode(key); got != want {
			t.Errorf("hex of a %d-byte key is %q, want %q", len(key), got, want)
		}
	}
}

// An ID the codec would never write is refused rather than read as some key.
func TestNonCanonicalIDsAreRefused(t *testing.T) {
	b64, hx := newCodec(KeyEncodingSortedBase64), newCodec(KeyEncodingHex)
	for _, id := range []string{
		"", "j", "l", "K", "k-", "k-1", "kzz", "k--\n", "k-\n-", "k+/", "k==", "kNL8Y=", "k\x00",
	} {
		if _, ok := b64.decode(id); ok {
			t.Errorf("sortedbase64 decoded the non-canonical ID %q", id)
		}
	}
	for _, id := range []string{"", "j00", "k0", "k0G", "k0A", "kAB", "k 0"} {
		if _, ok := hx.decode(id); ok {
			t.Errorf("hex decoded the non-canonical ID %q", id)
		}
	}
}

func TestPrefixEnd(t *testing.T) {
	for prefix, want := range map[string]string{"a": "b", "a\xff": "b", "ab": "ac", "\x00": "\x01"} {
		if got, ok := prefixEnd(prefix); !ok || got != want {
			t.Errorf("the end of the %d-byte prefix is %q, %v; want %q", len(prefix), got, ok, want)
		}
	}
	for _, prefix := range []string{"", "\xff", "\xff\xff"} {
		if _, ok := prefixEnd(prefix); ok {
			t.Errorf("a prefix of %d 0xff bytes has an end", len(prefix))
		}
	}
}

// A scan's bounds are the key space for no bounds, the encoded prefix range
// for a prefix, and the tighter of each for both.
func TestBounds(t *testing.T) {
	c := newCodec(KeyEncodingHex)
	for _, tc := range []struct {
		o      iqkvs.ScanOptions
		lo, hi string
		empty  bool
	}{
		{iqkvs.ScanOptions{}, "k", "l", false},
		{iqkvs.ScanOptions{Prefix: "a"}, "k61", "k62", false},
		{iqkvs.ScanOptions{Prefix: "\xff"}, "kff", "l", false},
		{iqkvs.ScanOptions{Start: "b", End: "d"}, "k62", "k64", false},
		{iqkvs.ScanOptions{Prefix: "a", Start: "a5", End: "z"}, "k6135", "k62", false},
		{iqkvs.ScanOptions{Prefix: "a", Start: "c"}, "k63", "k62", true},
		{iqkvs.ScanOptions{Start: "b", End: "b"}, "k62", "k62", true},
	} {
		r := c.bounds(tc.o)
		if r.lo != tc.lo || r.hi != tc.hi || r.empty != tc.empty || r.filter {
			t.Errorf("the bounds of %+v are [%q, %q) empty %v filtered %v; want [%q, %q) empty %v", tc.o, r.lo, r.hi, r.empty, r.filter, tc.lo, tc.hi, tc.empty)
		}
	}
}

// A raw key is its own ID, and an ID decodes to a key exactly when it is in
// the raw domain.
func TestTheRawCodec(t *testing.T) {
	c := newCodec(KeyEncodingRaw)
	for _, key := range []string{
		"a", "user:42", "\x00", "a\x00b", " ", "...", ".a", "__", "____", "__x", "a__x__", "é", "\U0010ffff",
		strings.Repeat("中", 500),
	} {
		if id := c.encode(key); id != key {
			t.Errorf("a raw key of %d bytes encodes to an ID of %d bytes that is not the key", len(key), len(id))
		}
		if got, ok := c.decode(key); !ok || got != key {
			t.Errorf("a raw ID of %d bytes does not decode to itself", len(key))
		}
	}
	for _, id := range []string{
		"", ".", "..", "a/b", "/", "_____", "__x__", "__id5__", "\xff", "a\xc3",
		strings.Repeat("a", 1501), strings.Repeat("中", 500) + "a",
	} {
		if _, ok := c.decode(id); ok {
			t.Errorf("an ID of %d bytes outside the raw domain decoded", len(id))
		}
	}
	if c.spaceLo() != "\x00" || c.spaceHi() != "" || c.prefixLen() != 0 || c.tag() != 'r' {
		t.Errorf("the raw key space is [%q, %q) with a %d-byte prefix and tag %q", c.spaceLo(), c.spaceHi(), c.prefixLen(), c.tag())
	}
	for enc, tag := range map[KeyEncoding]byte{KeyEncodingSortedBase64: 's', KeyEncodingHex: 'h', KeyEncodingRaw: 'r'} {
		if got := newCodec(enc).tag(); got != tag {
			t.Errorf("%s tags its writes %q, want %q", enc, got, tag)
		}
	}
}

// Each rule of the raw key domain fires on what it names and on nothing
// else, in the order the checks run.
func TestRawKeyErr(t *testing.T) {
	for key, want := range map[string]error{
		"\xff":         errRawKeyNotUTF8,
		"a\xc3":        errRawKeyNotUTF8,
		"\xed\xa0\x80": errRawKeyNotUTF8, // an encoded surrogate
		"\xc0\xaf":     errRawKeyNotUTF8, // an overlong '/'
		"a/b":          errRawKeySlash,
		"/":            errRawKeySlash,
		"__/__":        errRawKeySlash,
		".":            errRawKeyDots,
		"..":           errRawKeyDots,
		"_____":        errRawKeyReserved,
		"__x__":        errRawKeyReserved,
		"__id5__":      errRawKeyReserved,
		"__id-1__":     errRawKeyReserved,
		"__ID1__":      errRawKeyReserved,
	} {
		if err := rawKeyErr(key); !errors.Is(err, want) || !errors.Is(err, iqkvs.ErrInvalidKey) || !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("a key of %d bytes gave %v, want %v", len(key), err, want)
		}
	}
	for _, key := range []string{
		"a", "...", ".a", "a.", "__", "___", "____", "__x", "x__", "_x_", "a__x__", "__x__a",
		"\x00", "\x01", "\t", "\n", "\x7f", "\u0080", "\u200b", "\ufeff", "\uffff", " a ", "*", "`", "\\", "#", "[]", "%2F", "~",
	} {
		if err := rawKeyErr(key); err != nil {
			t.Errorf("a key Firestore accepts, %d bytes, was refused: %v", len(key), err)
		}
	}
}

// A raw scan's bounds are mapped to the least valid ID at or above each, the
// key space is [NUL, ∞), and every span filters its entries by key.
func TestRawBounds(t *testing.T) {
	c := newCodec(KeyEncodingRaw)
	long := strings.Repeat("a", 1500)
	for _, tc := range []struct {
		o      iqkvs.ScanOptions
		lo, hi string
		empty  bool
	}{
		{iqkvs.ScanOptions{}, "\x00", "", false},
		{iqkvs.ScanOptions{Prefix: "a"}, "a", "b", false},
		{iqkvs.ScanOptions{Prefix: "a/"}, "a0", "a0", true},
		{iqkvs.ScanOptions{Start: "a/b"}, "a0", "", false},
		{iqkvs.ScanOptions{Start: "__id5__"}, "__id5__\x00", "", false},
		{iqkvs.ScanOptions{Start: "."}, ".\x00", "", false},
		{iqkvs.ScanOptions{Start: "a", End: ".."}, "a", "..\x00", true},
		{iqkvs.ScanOptions{Start: "a\xff"}, "b", "", false},
		{iqkvs.ScanOptions{Start: "a\xc3"}, "a\u00c0", "", false},
		{iqkvs.ScanOptions{Start: "\xff"}, "", "", true},
		{iqkvs.ScanOptions{End: "\xff"}, "\x00", "", false},
		{iqkvs.ScanOptions{Start: "\U0010ffff\xff"}, "", "", true},
		{iqkvs.ScanOptions{Start: "a\U0010ffff\xff"}, "b", "", false},
		{iqkvs.ScanOptions{Start: long + "b"}, long, "", false},
		// A widened lower bound whose first 1500 bytes are reserved falls to
		// its longest valid prefix, not to the bottom of the key space.
		{iqkvs.ScanOptions{Start: "__" + long[:1496] + "__x"}, "__" + long[:1496] + "_", "", false},
		{iqkvs.ScanOptions{Start: strings.Repeat("_", 1501)}, "____", "", false},
		{iqkvs.ScanOptions{End: long + "b"}, "\x00", "", false},
		{iqkvs.ScanOptions{Start: "b", End: "b"}, "b", "b", true},
	} {
		r := c.bounds(tc.o)
		if !r.filter || r.empty != tc.empty || (!tc.empty && (r.lo != tc.lo || r.hi != tc.hi)) {
			t.Errorf("the raw bounds of prefix %+q start %+q end %+q are [%+q, %+q) empty %v filtered %v; want [%+q, %+q) empty %v",
				tc.o.Prefix, tc.o.Start, tc.o.End, r.lo, r.hi, r.empty, r.filter, tc.lo, tc.hi, tc.empty)
		}
	}
}

// ceilID's answer is a valid ID at or above its input, and for every valid ID
// x, x >= b exactly when x >= ceilID(b). The fuzz target holds the same
// property over random input; this pins the cases a reader checks by hand.
func TestCeilID(t *testing.T) {
	for b, want := range map[string]string{
		"a":                  "a",
		"a/":                 "a0",
		"/":                  "0",
		".":                  ".\x00",
		"..":                 "..\x00",
		"__x__":              "__x__\x00",
		"\xc2":               "\u0080",
		"\x80":               "\u0080",
		"\xed\xa0\x80":       "\ue000",
		"a\xf5":              "b",
		"\U0010ffff\xff\x00": "",
		"_____\xff":          "____`",
		"__x_\xff":           "__x`",
	} {
		got, ok, _ := ceilID(b)
		if want == "" {
			if ok {
				t.Errorf("the ceiling of %+q is %+q; want none", b, got)
			}
			continue
		}
		if !ok || got != want {
			t.Errorf("the ceiling of %+q is %+q, %v; want %+q", b, got, ok, want)
		}
	}
}

// A span's past says the walk is over: going up at a key at or above the
// upper bound, going down at a key below the lower bound, and never for a
// key the range holds or one a later key could still be in range after.
func TestRawSpanPastFollowsTheWalksDirection(t *testing.T) {
	r := newCodec(KeyEncodingRaw).bounds(iqkvs.ScanOptions{Start: "c", End: "f"})
	for _, tc := range []struct {
		key               string
		reverse, in, past bool
	}{
		{"b", false, false, false},
		{"b", true, false, true},
		{"c", false, true, false},
		{"c", true, true, false},
		{"e", true, true, false},
		{"f", false, false, true},
		{"f", true, false, false},
		{"g", true, false, false},
	} {
		if in, past := r.admits(tc.key, tc.reverse); in != tc.in || past != tc.past {
			t.Errorf("key %q reverse %v: in %v past %v, want in %v past %v", tc.key, tc.reverse, in, past, tc.in, tc.past)
		}
	}
}
