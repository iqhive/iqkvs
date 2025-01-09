package sqlkv

import (
	"bytes"
	"encoding/base64"
	"errors"
	"math"
	"testing"

	"github.com/iqhive/iqkvs"
)

func testTag(b byte) StoreTag {
	var tag StoreTag
	for i := range tag {
		tag[i] = b + byte(i)
	}
	return tag
}

func TestTagOf(t *testing.T) {
	id := []byte("0123456789abcdef")
	tag, err := TagOf(id)
	if err != nil {
		t.Fatal(err)
	}
	if string(tag[:]) != "01234567" {
		t.Errorf("the tag is %q, want the first eight bytes", tag[:])
	}
	for _, n := range []int{0, 8, 15, 17} {
		if _, err := TagOf(make([]byte, n)); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("a %d-byte store_id: %v", n, err)
		}
	}
}

func TestTokenRoundTrip(t *testing.T) {
	tag := testTag(1)
	for _, c := range []struct{ life, ver int64 }{
		{1, 1}, {-1, 2}, {math.MaxInt64, math.MaxInt64}, {math.MinInt64, 7}, {0x0102030405060708, 1 << 40},
	} {
		v := iqkvs.Version{Driver: "sqlite", Token: AppendToken(nil, tag, c.life, c.ver)}
		if len(v.Token) != tokenLen || tokenLen != 25 {
			t.Fatalf("a token is %d bytes", len(v.Token))
		}
		life, ver, err := ParseToken(tag, v, "sqlite")
		if err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		if life != c.life || ver != c.ver {
			t.Errorf("round trip of %+v gave life %d ver %d", c, life, ver)
		}
	}
	// Appending keeps what dst held.
	if got := AppendToken([]byte("x"), tag, 1, 1); got[0] != 'x' || len(got) != 26 {
		t.Errorf("AppendToken replaced dst: %q", got)
	}
}

func TestParseTokenRefusesEverythingThatIsNotOurs(t *testing.T) {
	tag := testTag(1)
	good := AppendToken(nil, tag, 42, 7)
	mutate := func(f func(b []byte) []byte) []byte { return f(bytes.Clone(good)) }
	cases := []struct {
		name string
		v    iqkvs.Version
	}{
		{"another driver", iqkvs.Version{Driver: "bbolt", Token: good}},
		{"no driver", iqkvs.Version{Token: good}},
		{"the zero version", iqkvs.Version{}},
		{"too short", iqkvs.Version{Driver: "sqlite", Token: good[:24]}},
		{"too long", iqkvs.Version{Driver: "sqlite", Token: append(bytes.Clone(good), 0)}},
		{"bbolt-shaped", iqkvs.Version{Driver: "sqlite", Token: make([]byte, 16)}},
		{"another format", iqkvs.Version{Driver: "sqlite", Token: mutate(func(b []byte) []byte { b[0] = 2; return b })}},
		{"another store", iqkvs.Version{Driver: "sqlite", Token: AppendToken(nil, testTag(9), 42, 7)}},
		{"one byte of the tag", iqkvs.Version{Driver: "sqlite", Token: mutate(func(b []byte) []byte { b[8] ^= 1; return b })}},
		{"life zero", iqkvs.Version{Driver: "sqlite", Token: AppendToken(nil, tag, 0, 7)}},
		{"ver zero", iqkvs.Version{Driver: "sqlite", Token: AppendToken(nil, tag, 42, 0)}},
		{"ver negative", iqkvs.Version{Driver: "sqlite", Token: AppendToken(nil, tag, 42, -1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, _, err := ParseToken(tag, c.v, "sqlite"); !errors.Is(err, iqkvs.ErrInvalidVersion) {
				t.Errorf("not refused with ErrInvalidVersion: %v", err)
			}
		})
	}
}

func TestCursorRoundTrip(t *testing.T) {
	tag := testTag(3)
	for _, c := range []struct {
		reverse bool
		key     []byte
	}{
		{false, nil}, {true, nil}, {false, []byte("a")}, {true, []byte("a\x00\xff")}, {false, bytes.Repeat([]byte{0xff}, 300)},
	} {
		s := EncodeCursor(tag, c.reverse, c.key)
		reverse, key, err := DecodeCursor(tag, s)
		if err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		if reverse != c.reverse || !bytes.Equal(key, c.key) {
			t.Errorf("round trip of %+v gave reverse %v key %q", c, reverse, key)
		}
	}
}

func TestDecodeCursorRefusesEverythingThatIsNotOurs(t *testing.T) {
	tag := testTag(3)
	enc := base64.RawURLEncoding.EncodeToString
	good := func(dir byte) []byte { return append(append([]byte{1}, tag[:]...), dir, 'k') }
	cases := []struct{ name, s string }{
		{"not base64url", "!!!"},
		{"padded", enc(good(0)) + "="},
		{"standard alphabet", "+/+/"},
		{"empty", ""},
		{"too short", enc(good(0)[:9])},
		{"another format", enc(append([]byte{2}, good(0)[1:]...))},
		{"another store", EncodeCursor(testTag(4), false, []byte("k"))},
		{"no direction", enc(good(2))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, _, err := DecodeCursor(tag, c.s); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("not refused with ErrInvalidArgument: %v", err)
			}
		})
	}
}

func TestPrefixSuccessor(t *testing.T) {
	cases := []struct {
		prefix  string
		succ    string
		bounded bool
	}{
		{"", "", false},
		{"a", "b", true},
		{"a\xff", "b", true},
		{"\xff\xff", "", false},
		{"\xff", "", false},
		{"a\x00", "a\x01", true},
		{"ab\xff\xff", "ac", true},
		{"\xfe\xff", "\xff", true},
	}
	for _, c := range cases {
		in := []byte(c.prefix)
		succ, bounded := PrefixSuccessor(in)
		if bounded != c.bounded || string(succ) != c.succ {
			t.Errorf("PrefixSuccessor(%q) = %q, %v; want %q, %v", c.prefix, succ, bounded, c.succ, c.bounded)
		}
		if string(in) != c.prefix {
			t.Errorf("PrefixSuccessor(%q) modified its argument to %q", c.prefix, in)
		}
		if !bounded && succ != nil {
			t.Errorf("PrefixSuccessor(%q) returned a bound with bounded false", c.prefix)
		}
	}
}
