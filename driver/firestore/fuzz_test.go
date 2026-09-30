package firestore

import (
	"bytes"
	"errors"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzFirestoreConfig holds the connection-string path, parse, ConfigFromDSN
// and Validate, to refusing what it cannot use with ErrInvalidArgument and
// never panicking, and an accepted location to surviving being written back
// into a connection string and read again.
func FuzzFirestoreConfig(f *testing.F) {
	for _, seed := range []string{
		"firestore://my-proj/(default)/kv",
		"firestore://my-proj/orders-db/tenants/acme/kv?keys=hex&opentimeout=3s",
		"firestore://demo/(default)/kv?emulator=127.0.0.1:8080&reverse=offset&scanpage=7",
		"firestore://p/(default)/c?maxvalue=1KiB&casattempts=3&txnattempts=2&getchunk=9&writechunk=9&name=x",
		"firestore://p/(default)",
		"firestore://p//c",
		"firestore://p:1/(default)/c",
		"firestore://u:pw@p/(default)/c",
		"firestore://p/(default)/a/b",
		"firestore://p/(default)/__x__",
		"firestore://p/(default)/%2e%2e",
		"firestore://p/(default)/c?keys=raw",
		"firestore://p/abc/c",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := ConfigFromDSN(u)
		if err == nil {
			err = cfg.Validate()
		}
		if err != nil {
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
			}
			return
		}
		segments := strings.Split(cfg.Collection, "/")
		for i, s := range segments {
			segments[i] = url.PathEscape(s)
		}
		again, err := dsn.Parse("firestore://" + cfg.ProjectID + "/" + url.PathEscape(cfg.DatabaseID) + "/" + strings.Join(segments, "/"))
		if err != nil {
			t.Fatalf("an accepted location does not parse when written back: %v", err)
		}
		back, err := ConfigFromDSN(again)
		if err != nil {
			t.Fatalf("an accepted location is refused when written back: %v", err)
		}
		if back.ProjectID != cfg.ProjectID || back.DatabaseID != cfg.DatabaseID || back.Collection != cfg.Collection {
			t.Fatal("an accepted location reads back as another location")
		}
	})
}

// FuzzFirestoreKeyCodec holds both key encodings to being a bijection between
// keys and the IDs they write that keeps byte order, to writing only IDs
// Firestore accepts, and to refusing, without panicking, every ID they would
// never have written.
func FuzzFirestoreKeyCodec(f *testing.F) {
	for _, seed := range [][2]string{
		{"", "\x00"},
		{"a", "ab"},
		{"\xff", "\xff\xff"},
		{"b\xff", "c"},
		{".", ".."},
		{"__a__", "__"},
		{"k", "kA"},
		{"\x00\x00", "\x00"},
		{"x/y", "x"},
		{"\xc3\x28", "é"},
	} {
		f.Add([]byte(seed[0]), []byte(seed[1]))
	}
	f.Fuzz(func(t *testing.T, a, b []byte) {
		for _, enc := range []KeyEncoding{KeyEncodingSortedBase64, KeyEncodingHex} {
			c := newCodec(enc)
			ea, eb := c.encode(string(a)), c.encode(string(b))
			for _, pair := range []struct {
				key []byte
				id  string
			}{{a, ea}, {b, eb}} {
				got, ok := c.decode(pair.id)
				if !ok || got != string(pair.key) {
					t.Fatalf("%s: a key of %d bytes does not survive its encoding", enc, len(pair.key))
				}
				if !utf8.ValidString(pair.id) || strings.Contains(pair.id, "/") || pair.id == "." || pair.id == ".." ||
					(len(pair.id) > 4 && strings.HasPrefix(pair.id, "__") && strings.HasSuffix(pair.id, "__")) {
					t.Fatalf("%s: a key of %d bytes encodes to an ID Firestore refuses", enc, len(pair.key))
				}
				if len(pair.key) <= c.maxKeyBytes() && len(pair.id) > 1500 {
					t.Fatalf("%s: a key of %d bytes, within the limit, encodes to an ID of %d bytes", enc, len(pair.key), len(pair.id))
				}
				if pair.id < idPrefix || pair.id >= idEnd {
					t.Fatalf("%s: a key of %d bytes encodes outside the key space", enc, len(pair.key))
				}
			}
			if sign(strings.Compare(ea, eb)) != sign(bytes.Compare(a, b)) {
				t.Fatalf("%s: two keys of %d and %d bytes encode out of order", enc, len(a), len(b))
			}
			// Any string at all decodes, or is refused, without a panic, and
			// what decodes is the one ID its key encodes to.
			for _, id := range []string{string(a), idPrefix + string(a), idPrefix + string(b)} {
				if key, ok := c.decode(id); ok && c.encode(key) != id {
					t.Fatalf("%s: an ID of %d bytes decodes and is not its key's encoding", enc, len(id))
				}
			}
		}
	})
}

// reservedForm is Firestore's reserved ID form, written as the server's
// documentation states it rather than as the driver's check is, so that the
// two are compared rather than one copied into the other.
var reservedForm = regexp.MustCompile(`(?s)^__.+__$`)

// FuzzFirestoreRawKey holds the raw key mode to its rules: a key is accepted
// exactly when it is UTF-8 of 1 to 1500 bytes without '/', not "." or "..",
// and not of the reserved form; a refusal is one of the fixed sentinels,
// wrapping ErrInvalidKey or ErrKeyTooLarge, and never quotes the key; an
// accepted key is its own document ID and decodes back; and a scan bound
// mapped to the key domain selects, for every valid key, exactly what the
// bound itself selects.
func FuzzFirestoreRawKey(f *testing.F) {
	for _, seed := range [][3]string{
		{"user:42", "a", "b"},
		{"", "", ""},
		{".", "..", "..."},
		{"__x__", "__id5__", "____"},
		{"a/b", "a/", "a0"},
		{"\xff", "a\xc3", "a\u00c0"},
		{"\x00", "\x00", "a\x00b"},
		{"\U0010ffff", "\U0010ffff\xff", "\U0010fffe"},
		{"_____x", "_____\xff", "____`"},
		{strings.Repeat("a", 1501), strings.Repeat("a", 1500) + "b", strings.Repeat("a", 1500)},
	} {
		f.Add([]byte(seed[0]), []byte(seed[1]), []byte(seed[2]))
	}
	cfg := Config{ProjectID: "p", Collection: "kv", KeyEncoding: KeyEncodingRaw}.normalise()
	s := newStore(cfg, nil, nil, 0)
	c := s.keys
	f.Fuzz(func(t *testing.T, key, bound, other []byte) {
		k := string(key)
		want := k != "" && len(k) <= 1500 && utf8.Valid(key) && !strings.Contains(k, "/") &&
			k != "." && k != ".." && !reservedForm.MatchString(k)
		err := s.validateKey(iqkvs.OpSet, k)
		if (err == nil) != want {
			t.Fatalf("a key of %d bytes: accepted %v, want %v (%v)", len(k), err == nil, want, err)
		}
		if validRawID(k) != want {
			t.Fatalf("a key of %d bytes: validRawID says %v, want %v", len(k), !want, want)
		}
		switch {
		case err != nil:
			if !errors.Is(err, iqkvs.ErrInvalidKey) && !errors.Is(err, iqkvs.ErrKeyTooLarge) {
				t.Fatalf("a refused key of %d bytes gave %v, not ErrInvalidKey or ErrKeyTooLarge", len(k), err)
			}
			if inner := rawKeyErr(k); k != "" && len(k) <= 1500 && !errors.Is(inner, errRawKeyNotUTF8) && !errors.Is(inner, errRawKeySlash) &&
				!errors.Is(inner, errRawKeyDots) && !errors.Is(inner, errRawKeyReserved) {
				t.Fatalf("a refused key of %d bytes gave %v, which is not one of the fixed sentinels", len(k), inner)
			}
			if len(k) >= 8 && strings.Contains(err.Error(), k) {
				t.Fatalf("the refusal of a key of %d bytes quotes it", len(k))
			}
		default:
			if id := c.encode(k); id != k {
				t.Fatalf("an accepted key of %d bytes is not its own ID", len(k))
			}
			if got, ok := c.decode(k); !ok || got != k {
				t.Fatalf("an accepted key of %d bytes does not decode to itself", len(k))
			}
		}

		b, x := string(bound), string(other)
		ceil, ok, exact := ceilID(b)
		if ok {
			if ceil < b {
				t.Fatalf("the ceiling of a %d-byte bound is below it", len(b))
			}
			if exact != (len(ceil) <= 1500) || (exact && !validRawID(ceil)) {
				t.Fatalf("the ceiling of a %d-byte bound is not a valid ID (%d bytes, exact %v)", len(b), len(ceil), exact)
			}
		}
		if validRawID(x) {
			switch {
			case !ok && x >= b:
				t.Fatalf("a %d-byte bound has no ceiling and a valid %d-byte ID is above it", len(b), len(x))
			case ok && (x >= b) != (x >= ceil):
				t.Fatalf("a valid %d-byte ID is on different sides of a %d-byte bound and its ceiling", len(x), len(b))
			}
			// A span over the two as a range holds the ID to the range
			// itself, and the server range it sends never leaves out an ID
			// the range holds.
			for _, o := range []iqkvs.ScanOptions{{Start: b}, {End: b}, {Prefix: b}, {Start: b, End: k}, {Prefix: k, Start: b}} {
				r := c.bounds(o)
				lo := max(o.Start, o.Prefix)
				hi, bounded := "", false
				if o.Prefix != "" {
					hi, bounded = prefixEndOf(o.Prefix)
				}
				if o.End != "" && (!bounded || o.End < hi) {
					hi, bounded = o.End, true
				}
				inRange := x >= lo && strings.HasPrefix(x, o.Prefix) && (o.End == "" || x < o.End)
				for _, reverse := range []bool{false, true} {
					in, past := r.admits(x, reverse)
					if in != inRange || (r.empty && inRange) {
						t.Fatalf("a valid %d-byte ID is admitted %v by a span (empty %v) over a range that holds it %v", len(x), in, r.empty, inRange)
					}
					// Past ends the walk, so it must hold only of an ID that
					// every ID after it in the walk's order is outside too.
					if past && (inRange || (!reverse && (!bounded || x < hi)) || (reverse && x >= lo)) {
						t.Fatalf("a valid %d-byte ID is reported past a range (reverse %v) that a later ID could still be in", len(x), reverse)
					}
				}
				if inRange && (x < r.lo || (r.hi != "" && x >= r.hi)) {
					t.Fatalf("a valid %d-byte ID in a range is outside the server range its span sends", len(x))
				}
				if !validRawID(r.lo) || (r.hi != "" && !validRawID(r.hi)) {
					t.Fatalf("a span sends a bound that is not a valid ID (%d and %d bytes)", len(r.lo), len(r.hi))
				}
				// A lower bound widened on the server falls to the bottom
				// of the key space only when no prefix of the bound is a
				// valid ID, so it never reads the whole space below a
				// bound that has one.
				if lo != "" && !r.empty && r.lo == rawSpaceLo && lo > rawSpaceLo {
					if p := longestValidRunePrefix(lo); p != "" {
						t.Fatalf("a %d-byte lower bound is sent as NUL although its %d-byte prefix is a valid ID", len(lo), len(p))
					}
				}
			}
		}
	})
}

// prefixEndOf is the least string above every string with the prefix,
// written here rather than taken from the driver so that the two are compared.
func prefixEndOf(prefix string) (string, bool) {
	b := []byte(prefix)
	for len(b) > 0 && b[len(b)-1] == 0xff {
		b = b[:len(b)-1]
	}
	if len(b) == 0 {
		return "", false
	}
	b[len(b)-1]++
	return string(b), true
}

// longestValidRunePrefix is the longest prefix of b, cut at a rune boundary,
// that is a valid raw ID of at most 1500 bytes, or "" when none is.
func longestValidRunePrefix(b string) string {
	best := ""
	for i := range b {
		if i > 0 && i <= 1500 && validRawID(b[:i]) {
			best = b[:i]
		}
	}
	if len(b) <= 1500 && validRawID(b) {
		best = b
	}
	return best
}

func sign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	}
	return 0
}

// FuzzFirestoreVersionToken holds the version decoder to never panicking, to
// reading the zero version as "expect absent", to refusing a token of another
// driver, length or store as ErrInvalidVersion, to reading a token of another
// key as matching nothing, and to re-encoding a token it accepts to itself.
func FuzzFirestoreVersionToken(f *testing.F) {
	s := &Store{storeTag: storeTagFor("projects/p/databases/(default)/documents/kv", KeyEncodingSortedBase64)}
	good := s.versionOf("k", timestamp(time37()), time37())
	f.Add("firestore", good.Token, "k")
	f.Add("firestore", good.Token, "other")
	f.Add("firestore", good.Token[:31], "k")
	f.Add("dynamodb", good.Token, "k")
	f.Add("", []byte{}, "k")
	f.Add("firestore", make([]byte, 32), "")
	f.Fuzz(func(t *testing.T, driver string, token []byte, key string) {
		v := iqkvs.Version{Driver: driver, Token: token}
		want, update, expiry, err := s.readVersion(iqkvs.OpCompareAndSwap, key, v)
		switch {
		case v.IsZero():
			if err != nil || want != expectAbsent {
				t.Fatalf("the zero version read as %v, %v; want expect-absent", want, err)
			}
		case !s.ownToken(v):
			if !errors.Is(err, iqkvs.ErrInvalidVersion) {
				t.Fatalf("a foreign token read as %v, %v; want ErrInvalidVersion", want, err)
			}
		case err != nil:
			t.Fatalf("a token of this store was refused: %v", err)
		case want == expectAt:
			if !bytes.Equal(s.versionOf(key, update, expiry).Token, token) {
				t.Fatal("an accepted token does not re-encode to itself")
			}
		case want != expectNothing:
			t.Fatalf("a token of this store read as %v", want)
		}
	})
}
