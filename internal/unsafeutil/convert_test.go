package unsafeutil_test

import (
	"bytes"
	"testing"
	"unicode/utf8"

	"github.com/iqhive/iqkvs/internal/unsafeutil"
)

// The two implementations must agree on everything a caller is allowed to
// observe. Anything they disagree on is something the contract forbids relying
// on, so these tests define the contract.

func TestStringRoundTrip(t *testing.T) {
	for _, in := range [][]byte{
		nil,
		{},
		[]byte("a"),
		[]byte("hello, world"),
		{0x00, 0xff, 0x7f, 0x80},
		bytes.Repeat([]byte("x"), 4096),
	} {
		got := unsafeutil.String(in)
		if got != string(in) {
			t.Errorf("String(%q) = %q", in, got)
		}
		if len(got) != len(in) {
			t.Errorf("String(%q) has length %d, want %d", in, len(got), len(in))
		}
	}
}

func TestBytesRoundTrip(t *testing.T) {
	for _, in := range []string{"", "a", "hello, world", "\x00\xff\x7f\x80", string(bytes.Repeat([]byte("y"), 4096))} {
		got := unsafeutil.Bytes(in)
		if !bytes.Equal(got, []byte(in)) {
			t.Errorf("Bytes(%q) = %q", in, got)
		}
		if got == nil {
			t.Errorf("Bytes(%q) returned nil; the empty string must yield a non-nil empty slice", in)
		}
	}
}

func TestEmptyIsConsistent(t *testing.T) {
	if s := unsafeutil.String(nil); s != "" {
		t.Errorf("String(nil) = %q", s)
	}
	if s := unsafeutil.String([]byte{}); s != "" {
		t.Errorf("String(empty) = %q", s)
	}
	if b := unsafeutil.Bytes(""); b == nil || len(b) != 0 {
		t.Errorf("Bytes(\"\") = %v, want a non-nil empty slice", b)
	}
}

// Appending to the result of Bytes must not write into the string's backing
// array. In the zero-copy build that would corrupt the string, so the capacity
// is clamped; this test is what stops that clamp being lost.
func TestAppendingToBytesDoesNotWriteThroughTheString(t *testing.T) {
	const s = "abcdef"
	b := unsafeutil.Bytes(s)
	if cap(b) != len(b) {
		t.Fatalf("cap(Bytes(s)) = %d, want %d: appending would write past the string", cap(b), len(b))
	}
	grown := append(b, 'Z') //nolint:gocritic // the point is that append reallocates
	if s != "abcdef" {
		t.Fatalf("the string changed to %q", s)
	}
	if string(grown) != "abcdefZ" {
		t.Errorf("append produced %q", grown)
	}
}

func TestStringIsUsableAsAMapKey(t *testing.T) {
	m := map[string]int{}
	key := []byte("k")
	m[unsafeutil.String(key)] = 1
	if m["k"] != 1 {
		t.Fatal("a converted string did not match an equal literal as a map key")
	}
}

func TestConversionsAreAllocationFree(t *testing.T) {
	if !unsafeutil.Unsafe {
		t.Skip("the copying build allocates by design; this asserts what the unsafe build buys")
	}
	b := []byte("some value")
	if n := testing.AllocsPerRun(100, func() {
		sink = unsafeutil.String(b)
	}); n != 0 {
		t.Errorf("String allocated %.1f times per call", n)
	}
	s := "some value"
	if n := testing.AllocsPerRun(100, func() {
		byteSink = unsafeutil.Bytes(s)
	}); n != 0 {
		t.Errorf("Bytes allocated %.1f times per call", n)
	}
}

var (
	sink     string
	byteSink []byte
)

func FuzzUnsafeutilString(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte(""))
	f.Add([]byte("hello"))
	f.Add([]byte{0, 255, 128})
	f.Fuzz(func(t *testing.T, b []byte) {
		s := unsafeutil.String(b)
		if s != string(b) {
			t.Fatalf("String(%q) = %q", b, s)
		}
		// Converting back must reproduce the input exactly, including invalid
		// UTF-8, which these functions must pass through untouched.
		back := unsafeutil.Bytes(s)
		if len(back) != len(b) || !bytes.Equal(back, b) {
			t.Fatalf("round trip changed %q into %q", b, back)
		}
		if utf8.Valid(b) != utf8.ValidString(s) {
			t.Fatalf("validity changed across conversion of %q", b)
		}
	})
}

func FuzzUnsafeutilBytes(f *testing.F) {
	f.Add("")
	f.Add("hello")
	f.Add("\x00\xff")
	f.Fuzz(func(t *testing.T, s string) {
		b := unsafeutil.Bytes(s)
		if string(b) != s {
			t.Fatalf("Bytes(%q) = %q", s, b)
		}
		if cap(b) != len(b) {
			t.Fatalf("cap %d != len %d: appending could write past the string", cap(b), len(b))
		}
		if b == nil {
			t.Fatal("Bytes returned nil")
		}
	})
}
