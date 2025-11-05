package memcached

import (
	"bufio"
	"bytes"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// fuzzValueLimit is the item size limit the parser fuzz targets run with.
//
// It is small on purpose. The bound these targets exist to decide is that what
// a parser allocates follows the bytes that arrive rather than the length a
// reply declared, and a small limit makes the difference between the two large:
// a reply announcing four gibibytes must cost a refusal, not four gibibytes.
const fuzzValueLimit = 1024

// fuzzAllocationSlack is what a parser may allocate beyond the bytes it was
// given and the one body it is allowed to be part way through reading.
//
// It covers the small map a stats reply builds, the strings a key becomes and
// the boxing of an item handed to a callback. It is small on purpose, and the
// reason is what the bound is worth rather than what is comfortable: the
// targets run at [fuzzValueLimit], so a slack of a few hundred kibibytes would
// be hundreds of times the largest body any of these parsers may accept, and
// every implementation the code could have would sit under it. A bound nothing
// can exceed decides nothing.
//
// It was chosen by measuring the seeds below, whose largest legitimate
// allocation is a body at the limit and whose parsers otherwise allocate about
// what they read.
const fuzzAllocationSlack = 4 * 1024

// assertBoundedAllocation runs a parser and fails when what it allocated
// followed the reply's declared length rather than its actual one.
//
// It is the bounded-allocation fuzzing section 32 asks for by name, and it is
// the half of these targets that a panic check does not give: a parser that
// never crashes and allocates whatever a reply says it should is a parser an
// attacker can use to exhaust this process.
//
// What a conformant parser may spend is the bytes that arrived, plus one body
// it started to read and could not finish. That body is bounded by the store's
// item size limit, which is [fuzzValueLimit] here, and the growth doubles as it
// goes, so twice the limit is the whole of the allowance for it. Everything
// past that is the slack, and a parser that believed a declared length exceeds
// the sum by orders of magnitude rather than by a margin: the seeds announce
// four gibibytes and more.
func assertBoundedAllocation(t *testing.T, data []byte, parse func()) {
	t.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	parse()
	runtime.ReadMemStats(&after)

	grew := after.TotalAlloc - before.TotalAlloc
	if limit := uint64(len(data)) + 2*fuzzValueLimit + fuzzAllocationSlack; grew > limit {
		t.Fatalf("the parser allocated %d bytes for %d bytes of reply, which is more than the %d it is allowed: what it allocates follows the length the reply declared rather than the bytes that arrived",
			grew, len(data), limit)
	}
}

// fuzzBodyAtTheLimit returns a reply carrying a body of exactly the size these
// targets permit, with the prefix and suffix a protocol frames it with.
//
// It is a seed rather than a fixture because it is the costliest reply a
// conformant parser may be given: the allowance in [assertBoundedAllocation]
// has to admit it, and a bound that refused it would fail on a correct parser
// reading a legitimate reply. Having it in the corpus is what keeps the two
// from drifting apart.
func fuzzBodyAtTheLimit(prefix, suffix string) []byte {
	out := make([]byte, 0, len(prefix)+fuzzValueLimit+len(suffix))
	out = append(out, prefix...)
	out = append(out, bytes.Repeat([]byte("v"), fuzzValueLimit)...)
	return append(out, suffix...)
}

// replyReader is a connection buffer over a fixed reply, built outside the
// measured region so that its own buffer is not counted as the parser's.
func replyReader(data []byte) *bufio.Reader {
	return bufio.NewReaderSize(bytes.NewReader(data), bufferSize)
}

// FuzzMemcachedText_Parser drives the classic protocol's reply reader with
// arbitrary bytes.
func FuzzMemcachedText_Parser(f *testing.F) {
	f.Add([]byte("VALUE k 0 5\r\nhello\r\nEND\r\n"))
	f.Add([]byte("END\r\n"))
	f.Add([]byte("VALUE k 0 3 42\r\nabc\r\nEND\r\n"))
	f.Add([]byte("SERVER_ERROR out of memory storing object\r\n"))
	f.Add([]byte("CLIENT_ERROR bad data chunk\r\n"))
	// A reply that lies about its own length, which is the input the
	// allocation bound exists for.
	f.Add([]byte("VALUE k 0 4294967295\r\n"))
	f.Add([]byte("VALUE k 0 18446744073709551615\r\nx\r\nEND\r\n"))
	f.Add([]byte("VALUE k 99999999999999999999 1\r\nx\r\nEND\r\n"))
	f.Add([]byte("STAT item_size_max 1048576\r\nEND\r\n"))
	// The largest reply a conformant parser may accept whole, which is what
	// stops the allocation bound from being tighter than the code.
	f.Add(fuzzBodyAtTheLimit("VALUE k 0 1024\r\n", "\r\nEND\r\n"))
	// A length above the store's item size limit and below the largest a
	// length field may carry, which is the input the allocation bound is
	// decided by. The seeds that announce four gibibytes are refused by the
	// length parser before a body reader sees them, so they decide that the
	// number is rejected rather than that nothing was allocated for it; this
	// one reaches the body reader, where the store's own limit is the only
	// thing between the declared length and a gibibyte of memory.
	f.Add([]byte("VALUE k 0 1073741824\r\nshort\r\nEND\r\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		client := &textClient{}
		client.label = ProtocolText
		client.limit.Store(fuzzValueLimit)

		r := replyReader(data)
		assertBoundedAllocation(t, data, func() {
			_ = client.streamValues(r, func(item) {})
		})

		stats := replyReader(data)
		assertBoundedAllocation(t, data, func() {
			_, _ = client.readStats(stats)
		})
	})
}

// FuzzMemcachedMeta_Parser drives the meta protocol's reply reader with
// arbitrary bytes.
func FuzzMemcachedMeta_Parser(f *testing.F) {
	f.Add([]byte("VA 5 f0 c1 O0\r\nhello\r\nMN\r\n"))
	f.Add([]byte("EN\r\nMN\r\n"))
	f.Add([]byte("HD t-1 c7\r\n"))
	f.Add([]byte("MN\r\n"))
	f.Add([]byte("NS\r\n"))
	f.Add([]byte("EX\r\n"))
	f.Add([]byte("NF\r\n"))
	// A length nobody could satisfy, and an opaque token outside the batch.
	f.Add([]byte("VA 4294967295 O0\r\n"))
	f.Add([]byte("VA 1 O999999\r\nx\r\nMN\r\n"))
	f.Add([]byte("HD t18446744073709551615\r\n"))
	f.Add(fuzzBodyAtTheLimit("VA 1024 O0\r\n", "\r\nMN\r\n"))
	// The same length the classic target feeds its body reader, for the same
	// reason: it is above the item size limit and below what the field can
	// carry, so the limit is what has to refuse it.
	f.Add([]byte("VA 1073741824 O0\r\nshort\r\nMN\r\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		client := &metaClient{}
		client.label = ProtocolMeta
		client.limit.Store(fuzzValueLimit)
		group := []string{"a", "b"}

		r := replyReader(data)
		assertBoundedAllocation(t, data, func() {
			_ = client.readBatch(r, group, func(item) {})
		})
	})
}

// FuzzMemcachedBinary_Parser drives the binary protocol's reply reader with
// arbitrary bytes.
func FuzzMemcachedBinary_Parser(f *testing.F) {
	var hit bytes.Buffer
	writeBinaryReply(bufio.NewWriter(&hit), binaryOpGet, binaryStatusOK, 0, 7, []byte{0, 0, 0, 0}, nil, []byte("hello"))
	f.Add(hit.Bytes())
	f.Add([]byte{binaryReplyMagic})
	f.Add(make([]byte, binaryHeaderBytes))
	// A header announcing a body of four gibibytes, which is the input the
	// allocation bound exists for: the header is twenty-four bytes and a
	// parser that believed it would allocate four gibibytes to read it.
	huge := make([]byte, binaryHeaderBytes)
	huge[0] = binaryReplyMagic
	huge[8], huge[9], huge[10], huge[11] = 0xff, 0xff, 0xff, 0xff
	f.Add(huge)
	// A body shorter than the key and extras it claims to contain.
	short := make([]byte, binaryHeaderBytes)
	short[0] = binaryReplyMagic
	short[2], short[3] = 0xff, 0xff
	short[4] = 0xff
	f.Add(short)
	// A header announcing a key of sixty-four kibibytes, which no memcached
	// reply carries and which a parser that believed it would allocate out of
	// twenty-four bytes of input. It is a separate seed from the one above
	// because the key and the value are read by different code and only one of
	// them was ever bounded.
	longKey := make([]byte, binaryHeaderBytes)
	longKey[0] = binaryReplyMagic
	longKey[2], longKey[3] = 0xff, 0xff
	longKey[10], longKey[11] = 0xff, 0xff
	f.Add(longKey)

	f.Fuzz(func(t *testing.T, data []byte) {
		client := &binaryClient{}
		client.limit.Store(fuzzValueLimit)

		r := replyReader(data)
		assertBoundedAllocation(t, data, func() {
			for {
				if _, err := client.readReply(r); err != nil {
					return
				}
			}
		})
	})
}

// FuzzMemcachedText_Encoder drives the classic protocol's command builder with
// arbitrary keys and values.
//
// What it decides is the property a parser cannot: that no key this driver
// accepts can change the command it is written into. A space or a newline in a
// key would make one command read as two at the server, which is the injection
// the key rules exist to prevent, so the encoder is checked against the rules
// rather than the rules against themselves.
func FuzzMemcachedText_Encoder(f *testing.F) {
	f.Add("k", []byte("v"), int64(0))
	f.Add("a b", []byte("v"), int64(60))
	f.Add("a\r\nset evil 0 0 1", []byte("x"), int64(0))
	f.Add(strings.Repeat("k", 251), []byte(""), int64(-1))
	f.Add("\x00", []byte("v"), int64(1))

	f.Fuzz(func(t *testing.T, key string, value []byte, expiry int64) {
		assertKeyIsSafeToSend(t, key)
		if checkKeyBytes(key) != nil {
			return
		}
		var b bytes.Buffer
		w := bufio.NewWriter(&b)
		c := &conn{rw: bufio.NewReadWriter(bufio.NewReader(&b), w)}
		if err := writeCommand(c, "delete ", key, ""); err != nil {
			t.Fatalf("writing a command with an accepted key: %v", err)
		}
		assertOneCommandLine(t, b.String())
		_ = value
		_ = expiry
	})
}

// FuzzMemcachedMeta_Encoder drives the meta protocol's command builder.
func FuzzMemcachedMeta_Encoder(f *testing.F) {
	f.Add("k", int64(0))
	f.Add("a b", int64(1))
	f.Add("a\nmg evil", int64(2592000))
	f.Add(strings.Repeat("k", 250), int64(-1))

	f.Fuzz(func(t *testing.T, key string, expiry int64) {
		assertKeyIsSafeToSend(t, key)
		if checkKeyBytes(key) != nil {
			return
		}
		var b bytes.Buffer
		c := &conn{rw: bufio.NewReadWriter(bufio.NewReader(&b), bufio.NewWriter(&b))}
		if err := writeCommand(c, "mg ", key, " v f c"); err != nil {
			t.Fatalf("writing a meta get with an accepted key: %v", err)
		}
		assertOneCommandLine(t, b.String())
	})
}

// FuzzMemcachedBinary_Encoder drives the binary protocol's header writer.
//
// The binary protocol cannot be injected into, because its framing is a length
// rather than a separator, so what this decides is the arithmetic: the header's
// declared body length is the sum of the three parts that follow it, and a
// header that disagreed would desynchronise the connection for every command
// after it.
func FuzzMemcachedBinary_Encoder(f *testing.F) {
	f.Add("k", []byte("v"), []byte{0, 0, 0, 0, 0, 0, 0, 0})
	f.Add("", []byte(nil), []byte(nil))
	f.Add(strings.Repeat("k", 250), bytes.Repeat([]byte("v"), 300), []byte{1, 2, 3, 4})

	f.Fuzz(func(t *testing.T, key string, value, extras []byte) {
		if len(key) > MaxKeyBytes || len(extras) > 255 {
			return
		}
		var b bytes.Buffer
		c := &conn{rw: bufio.NewReadWriter(bufio.NewReader(&b), bufio.NewWriter(&b))}
		client := &binaryClient{}
		if err := client.writeRequest(c, binaryRequest{opcode: binaryOpSet, key: key, value: value, extras: extras}); err != nil {
			t.Fatalf("writing a request: %v", err)
		}
		if err := c.rw.Flush(); err != nil {
			t.Fatalf("flushing: %v", err)
		}
		written := b.Bytes()
		if len(written) < binaryHeaderBytes {
			t.Fatalf("the request is %d bytes, which is shorter than a header", len(written))
		}
		body := int(written[8])<<24 | int(written[9])<<16 | int(written[10])<<8 | int(written[11])
		if want := len(key) + len(value) + len(extras); body != want {
			t.Fatalf("the header declares a body of %d bytes and %d were written", body, want)
		}
		if got := len(written) - binaryHeaderBytes; got != body {
			t.Fatalf("the header declares a body of %d bytes and the request carries %d", body, got)
		}
	})
}

// FuzzMemcachedTTL drives the expiry conversion.
//
// The property is the one that deletes data when it is wrong: an expiry sent to
// memcached is read as a number of seconds from now below the thirty-day
// boundary and as an absolute Unix time at or above it, so a conversion that
// sent an unconverted duration would set an expiry in 1970 and the item would
// be gone at once. What is asserted is that the instant the server would arrive
// at is never earlier than the instant the caller asked for.
func FuzzMemcachedTTL(f *testing.F) {
	f.Add(int64(0), int64(0))
	f.Add(int64(time.Second), int64(1_700_000_000))
	f.Add(int64(30*24*time.Hour), int64(1_700_000_000))
	f.Add(int64(30*24*time.Hour)-int64(time.Second), int64(0))
	f.Add(int64(30*24*time.Hour)+int64(time.Second), int64(1))
	f.Add(int64(1<<62), int64(1_700_000_000))

	f.Fuzz(func(t *testing.T, ttlNanos, nowSeconds int64) {
		if ttlNanos < 0 || nowSeconds < 0 || nowSeconds > 1<<40 {
			return
		}
		ttl := time.Duration(ttlNanos)
		// The clock is read part of the way into a second as often as not, and
		// a whole second alone hid an absolute time cut to the second below the
		// deadline, so each input is also tried at instants inside its second.
		for _, nanos := range []int64{0, 1, 500_000_000, 999_999_999} {
			now := time.Unix(nowSeconds, nanos)
			sent := driverutil.MemcachedExpiry(ttl, now)

			switch {
			case ttl == 0:
				if sent != 0 {
					t.Fatalf("no expiry became %d, which memcached reads as an expiry", sent)
				}
				return
			case sent == 0:
				t.Fatalf("an expiry of %v became zero, which memcached reads as no expiry at all", ttl)
			}

			// The server's own rule, written here from the protocol document
			// rather than taken from the conversion under test.
			var deadline time.Time
			switch {
			case sent > driverutil.MemcachedRelativeLimit:
				deadline = time.Unix(sent, 0)
			default:
				deadline = now.Add(time.Duration(sent) * time.Second)
			}
			if deadline.Before(now.Add(ttl)) {
				t.Fatalf("an expiry of %v from %v became %d, which the server reads as %v, earlier than the caller asked for",
					ttl, now, sent, deadline)
			}
		}
	})
}

// FuzzMemcachedConfig drives the rendering a program logs at startup.
//
// The property is section 26's: no credential appears in it. The credential
// is put into every field that could carry one, and the rendering is compared
// with the renderings of the same configuration holding each of two other
// credentials of the same length: its stand-in, which flips the lowest bit of
// every byte of it, and a run of x's, which owes it nothing but the length. It
// is a comparison rather than a search for the credential's text: the fuzzer
// chose the password " ***", which the rendering contains because
// "Password: ***" is how it redacts, and a search reported the marker as the
// secret.
//
// The comparison fails when the rendering differs from either of theirs, and
// only then, so whatever a rendering shows alike for all three passes: the
// length, which the rendering prints on purpose, since the client key is
// rendered as "<N bytes>", and anything else the three have in common, such as
// being ASCII, for a credential that is. The run of x's is there because the
// stand-in alone passed a rendering that showed a credential and its stand-in
// alike: a renderer that appended whichever of the two sorted first put
// "hunter2" whole in the rendering and passed. With the run of x's it fails on
// "hunter2". What keeps the password's own length out is the second check,
// that its field reads exactly the marker. A renderer that masked the password
// with one star a byte would pass the comparison and fail that.
func FuzzMemcachedConfig(f *testing.F) {
	f.Add("hunter2", "cache.example:11211", "meta")
	f.Add("", "", "")
	f.Add("p", "h", "text")
	f.Add(strings.Repeat("s", 300), "h:1", "binary")
	f.Add(" ***", "0", "0")
	// An address carrying the marker, which a search for the marker would
	// take for the password's field.
	f.Add("hunter2", "Password: ***, ", "meta")

	f.Fuzz(func(t *testing.T, secret, address, protocol string) {
		build := func(secret string) string {
			return Config{
				Addrs:    []string{address},
				Protocol: Protocol(protocol),
				// The user name is not a credential by this repository's rule
				// and is rendered in full, exactly as its Redis sibling renders
				// one. What must not appear is the password and the key
				// material.
				Username:     "",
				Password:     secret,
				Name:         address,
				TLS:          driverutil.TLS{Enabled: true, ClientKeyPEM: []byte(secret)},
				KeyEncoding:  KeyEncodingBase64URL,
				MaxIdleConns: 2,
			}.String()
		}
		// No failure prints a rendering, because each can fire when the
		// rendering carries something of the credential, and a test log is
		// read by more people than a production log. The lengths and the seed
		// the fuzzer reports are what reproduce it.
		withSecret := build(secret)
		for _, other := range otherCredentials(secret) {
			if withOther := build(other.text); withSecret != withOther {
				t.Fatalf("Config.String depends on the credential: the renderings with a %d-byte credential and with the %s in its place, of %d and %d bytes, first differ at byte %d",
					len(secret), other.name, len(withSecret), len(withOther), firstDifference(withSecret, withOther))
			}
		}
		// The marker is counted against the rendering with no password, so
		// that an address that happens to contain the marker does not stand
		// in for the password's field.
		marker := "Password: " + driverutil.RedactedText + ", "
		if secret != "" && strings.Count(withSecret, marker) != strings.Count(build(""), marker)+1 {
			t.Fatalf("a %d-byte credential was set and the %d-byte rendering does not show its field as exactly the redaction marker", len(secret), len(withSecret))
		}
	})
}

// FuzzMemcachedDSN drives the connection-string parser.
//
// A connection string carries a password, so the properties are that the parser
// never panics whatever it is given, and that neither the configuration it
// produces nor the error it returns carries the credential. The second is
// checked by converting the same string, parsed again each time, with its
// password replaced by each of the two others FuzzMemcachedConfig compares
// with, and requiring the texts to be equal, not by searching for the
// password's text: this driver refuses an unknown parameter by name, and the
// corpus keeps two strings, "A://:ter2@?ter2" and "A://:ter2@?teR2", whose
// parameter names the refusal quotes as the same bytes as their passwords. A
// search reported both as leaks; the first was then excused by looking for the
// bytes elsewhere in the string, which the second defeated by differing in
// case.
//
// The comparison fails when a text differs from either of theirs, and only
// then, so, as in FuzzMemcachedConfig, whatever a text shows alike for the
// password and both others passes: a text that gave the password's length
// would pass here. The rendering's password field is held to the bare marker
// by FuzzMemcachedConfig; an error that gave the length would not be caught by
// either. Only the password the parser hands over is replaced, so the
// comparison says nothing of a copy of it anywhere else in the parsed string.
func FuzzMemcachedDSN(f *testing.F) {
	f.Add("memcached://localhost:11211")
	f.Add("memcacheds://user:hunter2@cache.example:11211?protocol=meta")
	f.Add("memcached://h1:11211,h2:11211?protocol=text&requesttimeout=100ms")
	f.Add("memcached://h:11211?keys=base64url&maxvalue=2MiB")
	f.Add("memcached://h:11211/database")
	f.Add("memcached://h:11211?spelledwrong=1")
	f.Add("")

	f.Fuzz(func(t *testing.T, raw string) {
		// Parsed again for each conversion rather than copied, so that each
		// conversion reads parameters of its own: a conversion marks what it
		// read, and a second one over the same parameters would be refused
		// differently.
		withPassword, err := dsn.Parse(raw)
		if err != nil {
			return
		}

		convert := func(u dsn.URL) string {
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				return "refused: " + err.Error()
			}
			return "accepted: " + cfg.String()
		}
		// Each text comes from the same connection string with nothing but
		// the password the parser handed over changed, so two differ only if
		// what ConfigFromDSN returns depends on that password. None is
		// printed, for the reason FuzzMemcachedConfig gives.
		text := convert(withPassword)
		for _, other := range otherCredentials(withPassword.Password) {
			withOther, _ := dsn.Parse(raw)
			withOther.Password = other.text
			if otherText := convert(withOther); text != otherText {
				t.Fatalf("what ConfigFromDSN returns depends on the %d-byte password: the texts with it and with the %s in its place, of %d and %d bytes, first differ at byte %d",
					len(withPassword.Password), other.name, len(text), len(otherText), firstDifference(text, otherText))
			}
		}
	})
}

// otherCredential is a credential a credential property compares one with,
// named for a failure message.
type otherCredential struct{ name, text string }

// otherCredentials returns the two credentials the credential properties
// compare s with, each as long as s: its stand-in, differentText's, and a run
// of x's, which owes s nothing but the length.
func otherCredentials(s string) []otherCredential {
	return []otherCredential{
		{"stand-in", differentText(s)},
		{"run of x's", strings.Repeat("x", len(s))},
	}
}

// differentText returns text of the same length as s that differs from it at
// every position, which is the stand-in the credential properties compare
// against. It flips the lowest bit of every byte and no other, so it can share
// bytes with s, only never in the same place: "bc" becomes "cb".
func differentText(s string) string {
	b := []byte(s)
	for i := range b {
		b[i] ^= 1
	}
	return string(b)
}

// firstDifference returns the index of the first byte at which a and b differ.
func firstDifference(a, b string) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

// assertKeyIsSafeToSend fails when a key the rules accept could change the
// command it is written into.
func assertKeyIsSafeToSend(t *testing.T, key string) {
	t.Helper()
	if checkKeyBytes(key) != nil {
		return
	}
	if strings.ContainsAny(key, " \t\r\n") {
		t.Fatalf("a key carrying whitespace was accepted, and it would be read as more than one token")
	}
	for i := range len(key) {
		if c := key[i]; c < 0x20 || c == 0x7f {
			t.Fatalf("a key carrying byte %#x was accepted", c)
		}
	}
}

// assertOneCommandLine fails when what was written is not exactly one command.
func assertOneCommandLine(t *testing.T, written string) {
	t.Helper()
	if !strings.HasSuffix(written, "\r\n") {
		t.Fatalf("the command does not end with a terminator")
	}
	if strings.Count(written, "\n") != 1 {
		t.Fatalf("the command carries %d line feeds, so it would be read as more than one command", strings.Count(written, "\n"))
	}
}
