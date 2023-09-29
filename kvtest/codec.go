package kvtest

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// IdentityInputs returns the values an identity claim is checked over.
//
// They are the inputs a value transformer differs from a passthrough on: no
// bytes at all, which an envelope makes into a header; a byte that is not
// valid UTF-8, which a text encoding rewrites or refuses; a NUL, which a
// length-prefixed form keeps and a terminated one cannot; a run long enough for
// a compressor to shorten; and bytes that look like another codec's header,
// which is what a codec built on this one would see.
func IdentityInputs() [][]byte {
	return [][]byte{
		{},
		{0},
		{0xff},
		[]byte("a"),
		[]byte("hello"),
		{0xe7, 0x00, 0x01},
		bytes.Repeat([]byte("ab"), 512),
		[]byte("\x00\x01\x02\xff\xfe"),
	}
}

// CheckIdentityCodec holds a codec to the identity it declares, and returns
// what it found rather than nothing.
//
// Identity is self-declared, and declaring it is worth every capability a
// transformation would invalidate: a typed store over an identity codec keeps
// the backend's counters, its value comparison, its borrowed reads and its
// images, and may hand a caller the stored bytes without decoding them at all.
// A codec that declares it wrongly therefore keeps operations the backend
// performs on bytes it no longer holds, which is the precise failure the codec contract
// exists to prevent, and until this existed nothing asked whether any
// declaration was true: the codec package's own test asked four codecs what
// they said and believed each of them.
//
// The property is that Encode appends the value unchanged and Decode returns it
// unchanged, for every input rather than for a convenient one, which is why the
// inputs are [IdentityInputs] and whatever the caller adds. It is exported
// because a codec shipped as a module of its own is held to the same property
// by the same function rather than by a copy of it.
func CheckIdentityCodec[T ~string | ~[]byte](name string, c iqkvs.Codec[T], extra ...[]byte) []string {
	ic, declares := any(c).(iqkvs.IdentityCodec)
	if !declares || !ic.Identity() {
		return []string{name + " does not declare itself an identity codec, so there is no " +
			"declaration to hold it to; a codec that transforms nothing and says so is safe, " +
			"and loses only the capabilities a transformation would have cost it"}
	}

	var complaints []string
	say := func(format string, args ...any) {
		complaints = append(complaints, name+": "+fmt.Sprintf(format, args...))
	}

	for _, in := range append(IdentityInputs(), extra...) {
		encoded, err := c.Encode(nil, T(in))
		switch {
		case err != nil:
			say("Encode refused %s, and an identity codec passes every value through", describeBytes(in))
			continue
		case !bytes.Equal(encoded, in):
			say("Encode turned %s into %s, and an identity codec changes nothing",
				describeBytes(in), describeBytes(encoded))
		}

		// Appended to a buffer that already holds something, because that is
		// how a caller reusing one calls it, and a codec writing from the start
		// of the slice passes the call above and destroys the caller's bytes.
		const prefix = "kept"
		appended, err := c.Encode([]byte(prefix), T(in))
		switch {
		case err != nil:
			say("Encode refused %s when given a buffer to append to", describeBytes(in))
		case !bytes.HasPrefix(appended, []byte(prefix)):
			say("Encode overwrote the buffer it was given rather than appending %s to it",
				describeBytes(in))
		case !bytes.Equal(appended[len(prefix):], in):
			say("Encode appended %s rather than %s",
				describeBytes(appended[len(prefix):]), describeBytes(in))
		}

		decoded, err := c.Decode(in)
		switch {
		case err != nil:
			// An identity codec's Decode accepts every input: a typed store
			// over one may skip Decode entirely, so a codec that validates
			// would have its check made on some paths and not on others.
			say("Decode refused %s, and an identity codec accepts every input", describeBytes(in))
		case !bytes.Equal([]byte(decoded), in):
			say("Decode turned %s into %s", describeBytes(in), describeBytes([]byte(decoded)))
		}
	}
	return complaints
}

// AssertIdentityCodec fails the test with whatever [CheckIdentityCodec] found.
func AssertIdentityCodec[T ~string | ~[]byte](tb testing.TB, name string, c iqkvs.Codec[T], extra ...[]byte) {
	tb.Helper()
	for _, complaint := range CheckIdentityCodec(name, c, extra...) {
		tb.Error(complaint)
	}
}

// describeBytes names a value by its length and its first bytes rather than
// printing it, so that a failure about a codec is readable when the value is a
// kilobyte of repeats.
func describeBytes(b []byte) string {
	if len(b) == 0 {
		return "a value of no bytes"
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "%d bytes (", len(b))
	for i, c := range b {
		if i == 8 {
			sb.WriteString("...")
			break
		}
		if i > 0 {
			sb.WriteByte(' ')
		}
		fmt.Fprintf(&sb, "%02x", c)
	}
	sb.WriteByte(')')
	return sb.String()
}
