package firestore

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/iqhive/iqkvs"
)

// sortedAlphabet is base64's sixty-four characters in ASCII order. An unpadded
// big-endian encoding over an alphabet in ASCII order, whose last character
// carries zero fill bits, orders its outputs as the inputs' bytes order: at the
// first byte two keys differ in, their encodings differ in the character
// holding that bit, in the same direction, and a key that is a prefix of
// another encodes to a string that sorts no later than the longer key's.
const sortedAlphabet = "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz"

// idPrefix begins every document ID the encoded modes write. It keeps every
// ID out of the reserved forms (".", ".." and __x__, which also covers the
// numeric __id7__ IDs that sort before every string), and it makes the empty
// key the ID "k". Every encoded ID is therefore in [idPrefix, idEnd).
const (
	idPrefix = "k"
	idEnd    = "l"
)

// The longest key each encoding holds in a 1500-byte document ID, less the
// prefix: 1 + ⌈8·1124/6⌉ = 1500, and 1 + 2·749 = 1499. A raw key is the ID, so
// it holds the whole 1500 bytes.
const (
	maxKeyBase64 = 1124
	maxKeyHex    = 749
	maxIDBytes   = 1500
)

// rawSpaceLo is the lowest document ID of the raw key space. Every string ID
// is at least the one-byte ID NUL, and every numeric ID (__id7__), which a raw
// key cannot name, orders before every string ID, so [rawSpaceLo, ∞) holds
// every raw key and no numeric ID.
const rawSpaceLo = "\x00"

// The reasons a raw key is refused, each a sentinel of its own so that a test
// can say which rule fired, and each wrapping ErrInvalidKey. None of them
// quotes the key.
var (
	errRawKeyNotUTF8 = fmt.Errorf("%w: firestore: a raw key must be valid UTF-8", iqkvs.ErrInvalidKey)
	errRawKeySlash   = fmt.Errorf("%w: firestore: a raw key cannot contain '/', which separates the segments of a document path",
		iqkvs.ErrInvalidKey)
	errRawKeyDots     = fmt.Errorf("%w: firestore: a raw key cannot be \".\" or \"..\"", iqkvs.ErrInvalidKey)
	errRawKeyReserved = fmt.Errorf("%w: firestore: a raw key of five bytes or more cannot begin and end with \"__\", "+
		"a form Firestore reserves or reads as a numeric ID", iqkvs.ErrInvalidKey)
)

// rawKeyErr says why a key of 1 to 1500 bytes is not a raw document ID, or
// returns nil. Its length and emptiness are the caller's to check first,
// against the published limit.
//
// The rules are exactly the ones Firestore enforces on the emulator and in
// production, widened by one: an ID of the form __id<n>__ for a canonical
// non-zero integer is accepted by the server, but stored as a numeric ID that
// orders before every string, which no string key can name and which would
// break the byte order a scan promises. Control characters, NUL,
// noncharacters and spaces are accepted, because the server accepts them.
func rawKeyErr(key string) error {
	switch {
	case !utf8.ValidString(key):
		return errRawKeyNotUTF8
	case strings.IndexByte(key, '/') >= 0:
		return errRawKeySlash
	case key == "." || key == "..":
		return errRawKeyDots
	case reservedID(key):
		return errRawKeyReserved
	}
	return nil
}

// reservedID reports the form __x__, five bytes or more, which Firestore
// refuses or reads as a numeric ID.
func reservedID(id string) bool {
	return len(id) >= 5 && strings.HasPrefix(id, "__") && strings.HasSuffix(id, "__")
}

// validRawID reports whether an ID is one a raw key can be: 1 to 1500 bytes
// and passing every rule of rawKeyErr.
func validRawID(id string) bool {
	return id != "" && len(id) <= maxIDBytes && rawKeyErr(id) == nil
}

// codec turns keys into document IDs and back.
type codec struct {
	encoding KeyEncoding
	b64      *base64.Encoding
}

func newCodec(e KeyEncoding) codec {
	return codec{encoding: e, b64: base64.NewEncoding(sortedAlphabet).WithPadding(base64.NoPadding).Strict()}
}

// raw reports whether the key is the document ID itself.
func (c codec) raw() bool { return c.encoding == KeyEncodingRaw }

// prefixLen is how many bytes the encoding puts in front of every ID.
func (c codec) prefixLen() int {
	if c.raw() {
		return 0
	}
	return len(idPrefix)
}

// tag is the byte every write puts at the start of w to name the encoding it
// was written under, so that a store reading a document written under another
// encoding reports it rather than reading it as one of its own.
func (c codec) tag() byte {
	switch c.encoding {
	case KeyEncodingHex:
		return 'h'
	case KeyEncodingRaw:
		return 'r'
	default:
		return 's'
	}
}

// spaceLo and spaceHi bound the store's key space, the document IDs it reads
// as keys: [k, l) for the encoded modes, and [NUL, ∞) for raw keys, where an
// empty spaceHi means no upper bound.
func (c codec) spaceLo() string {
	if c.raw() {
		return rawSpaceLo
	}
	return idPrefix
}

func (c codec) spaceHi() string {
	if c.raw() {
		return ""
	}
	return idEnd
}

// maxKeyBytes is the longest key this encoding holds.
func (c codec) maxKeyBytes() int {
	switch c.encoding {
	case KeyEncodingHex:
		return maxKeyHex
	case KeyEncodingRaw:
		return maxIDBytes
	default:
		return maxKeyBase64
	}
}

// maxIDBytes is the longest encoded ID, less the prefix.
func (c codec) maxIDBytes() int {
	switch c.encoding {
	case KeyEncodingHex:
		return 2 * maxKeyHex
	case KeyEncodingRaw:
		return maxIDBytes
	default:
		return c.b64.EncodedLen(maxKeyBase64)
	}
}

// encode returns the document ID for a key. A raw key is its own ID; the
// caller has refused every key that is not a valid one.
func (c codec) encode(key string) string {
	switch c.encoding {
	case KeyEncodingHex:
		return idPrefix + hex.EncodeToString([]byte(key))
	case KeyEncodingRaw:
		return key
	default:
		return idPrefix + c.b64.EncodeToString([]byte(key))
	}
}

// decode returns the key a document ID encodes, and false for an ID this
// codec would never have written. The codec is a bijection between keys and
// the IDs it writes, so a refused ID is a document somebody else put in the
// collection, and the caller reports it as corrupt.
func (c codec) decode(id string) (string, bool) {
	if c.raw() {
		// Firestore refuses every string ID outside the raw domain, and a
		// numeric ID orders below the key space, so this refuses only what
		// should not exist.
		return id, validRawID(id)
	}
	body, ok := strings.CutPrefix(id, idPrefix)
	if !ok {
		return "", false
	}
	var raw []byte
	var err error
	switch c.encoding {
	case KeyEncodingHex:
		for i := range len(body) {
			if ch := body[i]; (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
				return "", false
			}
		}
		raw, err = hex.DecodeString(body)
	default:
		// The standard decoder skips carriage returns and line feeds, so the
		// alphabet is checked first rather than left to it.
		for i := range len(body) {
			if strings.IndexByte(sortedAlphabet, body[i]) < 0 {
				return "", false
			}
		}
		raw, err = c.b64.DecodeString(body)
	}
	if err != nil {
		return "", false
	}
	key := string(raw)
	// Canonical form: an ID that decodes but is not what encode writes for
	// its key would make two IDs one key.
	if c.encode(key) != id {
		return "", false
	}
	return key, true
}

// prefixEnd returns the smallest key greater than every key with the prefix,
// and false when there is none: the empty prefix, or one of only 0xff bytes.
func prefixEnd(prefix string) (string, bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

// span is what a scan reads: the half-open range of document IDs the server
// is asked for, [lo, hi), with hi empty for no upper bound; whether it is
// empty; and, for raw keys, the key range [keyLo, keyHi) each entry is held
// to here, because a bound longer than any key is widened on the server.
type span struct {
	lo, hi string
	empty  bool
	// filter says entries are held to the key range client-side, which
	// raw mode always does; keyBounded says keyHi bounds it.
	filter       bool
	keyLo, keyHi string
	keyBounded   bool
}

// admits reports whether a key is in the span's key range, and whether the
// key and every key after it in the walk's order, ascending or descending, is
// past the range: at or above its upper bound going up, below its lower bound
// going down. A walk ends at the first key past its range, so a bound widened
// on the server costs only the documents between it and the bound it stands
// for.
func (r span) admits(key string, reverse bool) (in, past bool) {
	if !r.filter {
		return true, false
	}
	above := r.keyBounded && key >= r.keyHi
	below := key < r.keyLo
	switch {
	case above:
		return false, !reverse
	case below:
		return false, reverse
	}
	return true, false
}

// bounds returns the span a scan reads.
//
// An encoding preserves order and is injective, so a key is in [lo, hi)
// exactly when its ID is in [enc(lo), enc(hi)). A raw key is its own ID, but a
// bound is any bytes and may not be a valid ID, which the server would refuse
// as a reference or, for one of the form __id7__, read as a numeric ID and
// select the wrong range without an error; so each raw bound is mapped to the
// least valid ID at or above it, which selects the same keys (see ceilID).
func (c codec) bounds(o iqkvs.ScanOptions) span {
	loKey := max(o.Start, o.Prefix)
	hiKey, bounded := prefixEnd(o.Prefix)
	if o.End != "" && (!bounded || o.End < hiKey) {
		hiKey, bounded = o.End, true
	}
	r := span{keyLo: loKey, keyHi: hiKey, keyBounded: bounded}
	if bounded && loKey >= hiKey {
		r.empty = true
	}
	if !c.raw() {
		r.lo, r.hi = c.encode(loKey), idEnd
		if bounded {
			r.hi = c.encode(hiKey)
		}
		return r
	}

	r.filter = true
	r.lo = rawSpaceLo
	if loKey != "" {
		id, ok, exact := ceilID(loKey)
		switch {
		case !ok:
			// No key is at or above the lower bound.
			r.empty = true
		case exact:
			r.lo = id
		default:
			r.lo = floorPrefix(loKey)
		}
	}
	if bounded {
		// No valid ID at or above the upper bound, or only one longer than
		// any key, means every key is below it: no upper bound is sent.
		if id, ok, exact := ceilID(hiKey); ok && exact {
			r.hi = id
		}
	}
	if r.hi != "" && r.lo >= r.hi {
		r.empty = true
	}
	return r
}

// ceilID returns the least valid raw document ID that is at least b in byte
// order, ignoring the 1500-byte limit; ok is false when there is none, and
// exact is false when the one there is is longer than 1500 bytes. For every
// valid ID x, x >= b exactly when x >= ceilID(b), so a raw bound can be sent
// as its ceiling: as a lower bound it admits the same keys, and as an
// exclusive upper bound it excludes the same keys.
//
// UTF-8 orders as code points do, so the walk is by runes. The longest prefix
// of b made of runes other than '/' stays; at the first byte that does not
// begin one, the ceiling is that prefix followed by the least rune whose
// encoding is greater than the rest of b, which is '0' when the byte is '/'.
// When no rune is greater, the prefix's last rune is incremented instead,
// carrying left. A result that is ".", ".." or reserved is followed by NUL,
// which gives the next string in byte order, a valid ID.
func ceilID(b string) (id string, ok, exact bool) {
	i := 0
	for i < len(b) {
		r, size := utf8.DecodeRuneInString(b[i:])
		if (r == utf8.RuneError && size <= 1) || r == '/' {
			break
		}
		i += size
	}
	var out string
	switch {
	case i == len(b):
		out = b
	default:
		switch c, found := leastRuneAbove(b[i:]); {
		case found:
			out = b[:i] + string(c)
		default:
			if out, found = incrementLastRune(b[:i]); !found {
				return "", false, false
			}
		}
	}
	if out == "" {
		out = rawSpaceLo
	}
	if out == "." || out == ".." || reservedID(out) {
		out += "\x00"
	}
	return out, true, len(out) <= maxIDBytes
}

// leastRuneAbove returns the least rune other than '/' whose UTF-8 encoding
// is greater than rest, which does not begin with a valid rune other than '/'.
// Encodings order as the runes do, so the runes, surrogates left out, are
// searched in order.
func leastRuneAbove(rest string) (rune, bool) {
	// Runes are ranked without the surrogates, which have no encoding.
	const surrogates = 0xE000 - 0xD800
	n := int(utf8.MaxRune) + 1 - surrogates
	runeAt := func(k int) rune {
		if k >= 0xD800 {
			return rune(k + surrogates) //nolint:gosec // k < n, so k + surrogates is at most utf8.MaxRune
		}
		return rune(k) //nolint:gosec // k < n, which is below utf8.MaxRune
	}
	k := sort.Search(n, func(k int) bool { return string(runeAt(k)) > rest })
	if k == n {
		return 0, false
	}
	if c := runeAt(k); c != '/' {
		return c, true
	}
	return '0', true
}

// incrementLastRune returns the least string of valid runes other than '/'
// that is greater than every string beginning with p, and false when there is
// none: p with its last rune replaced by the next valid one, carrying left
// past U+10FFFF.
func incrementLastRune(p string) (string, bool) {
	for p != "" {
		r, size := utf8.DecodeLastRuneInString(p)
		p = p[:len(p)-size]
		for next := r + 1; next <= utf8.MaxRune; next++ {
			if next == '/' || (next >= 0xD800 && next < 0xE000) {
				continue
			}
			return p + string(next), true
		}
	}
	return "", false
}

// floorPrefix returns a valid raw ID no greater than b, for a lower bound
// whose ceiling is longer than any key: the longest prefix of b of at most
// 1500 bytes, made of whole runes other than '/', that is a valid ID, and the
// bottom of the key space only when no prefix is. A prefix of b is never
// greater than b, and the entries below b it lets through are dropped by the
// span's filter, so the longest valid one keeps them to the keys that share
// it.
//
// A prefix of runes other than '/' is invalid only as ".", ".." or the
// reserved form __x__, and dropping its last rune undoes the reserved form
// unless the rune before it is '_' too, so the loop ends after a few runes
// for any bound but a run of underscores.
func floorPrefix(b string) string {
	i := 0
	for i < len(b) {
		r, size := utf8.DecodeRuneInString(b[i:])
		if (r == utf8.RuneError && size <= 1) || r == '/' || i+size > maxIDBytes {
			break
		}
		i += size
	}
	p := b[:i]
	for p != "" && !validRawID(p) {
		_, size := utf8.DecodeLastRuneInString(p)
		p = p[:len(p)-size]
	}
	if p == "" {
		return rawSpaceLo
	}
	return p
}
