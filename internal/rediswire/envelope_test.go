package rediswire_test

import (
	"bytes"
	"testing"

	"github.com/iqhive/iqkvs/internal/rediswire"
)

// FuzzRedis_Envelope drives the wire format criterion 34's candidate
// (a) stores.
//
// It is a fuzz target rather than a table because the envelope is a format
// somebody else's bytes arrive in: a value another client wrote, a value from
// an older version of a driver, and a value the other Redis driver wrote. The
// decoder must never panic on any of them, must never invent a version, and
// must give back exactly what was encoded.
//
// Keeping the target beside the format gives adapters one shared corpus.
// Independent encoder copies could drift while passing their own tests.
func FuzzRedis_Envelope(f *testing.F) {
	f.Add(int64(1), []byte("payload"))
	f.Add(int64(1), []byte(""))
	f.Add(int64(9007199254740993), []byte("beyond what a double counts exactly"))
	f.Add(int64(2), []byte("iq1|3|a value that is itself an envelope"))
	f.Add(int64(7), []byte("bars|everywhere|in|the|payload"))
	f.Add(int64(0), []byte("a version no writer issues"))
	f.Add(int64(-3), []byte("a negative version"))
	f.Add(int64(12), []byte("\x00\xff\xfe binary"))

	f.Fuzz(func(t *testing.T, version int64, payload []byte) {
		encoded := rediswire.EncodeEnvelope(version, payload)
		decoded, read := rediswire.DecodeEnvelope(encoded)

		if version < 1 {
			// Nothing either driver writes carries a version below one, and a
			// value claiming one is another client's whatever its prefix says.
			if read != rediswire.VersionForeign {
				t.Errorf("a version of %d decoded as %d rather than as foreign", version, read)
			}
			return
		}
		if read != version {
			t.Errorf("the version encoded as %d decoded as %d", version, read)
		}
		if !bytes.Equal(decoded, payload) {
			t.Errorf("the payload decoded as %q rather than %q", decoded, payload)
		}
		if !bytes.HasPrefix(encoded, []byte(rediswire.EnvelopeTag)) {
			t.Errorf("the encoding does not begin with the format tag: %q", encoded)
		}
		if overhead := len(encoded) - len(payload); overhead > rediswire.EnvelopeOverheadBound {
			t.Errorf("the envelope added %d bytes and the published limit is reduced by %d",
				overhead, rediswire.EnvelopeOverheadBound)
		}
	})
}

// FuzzRedis_EnvelopeDecodesAnything is the other half: bytes nobody encoded.
//
// A stored value is whatever is in the keyspace, and these drivers share their
// keyspace with everything else on the server. The decoder is the first thing
// that reads it.
func FuzzRedis_EnvelopeDecodesAnything(f *testing.F) {
	f.Add([]byte("iq1|"))
	f.Add([]byte("iq1|1"))
	f.Add([]byte("iq1||payload"))
	f.Add([]byte("iq1|notanumber|payload"))
	f.Add([]byte("iq1|99999999999999999999999999|payload"))
	f.Add([]byte("iq2|1|payload"))
	f.Add([]byte("\x00"))
	f.Add([]byte(""))

	f.Fuzz(func(t *testing.T, stored []byte) {
		payload, version := rediswire.DecodeEnvelope(stored)
		if version == rediswire.VersionForeign {
			if !bytes.Equal(payload, stored) {
				t.Errorf("a value neither driver wrote came back changed: %q from %q", payload, stored)
			}
			return
		}
		if version < 1 {
			t.Errorf("a decoded value reported version %d, and zero means absent", version)
		}
		// A value that decodes must re-encode to itself, or two readers of the
		// same key would disagree about what is stored.
		if again := rediswire.EncodeEnvelope(version, payload); !bytes.Equal(again, stored) {
			t.Errorf("re-encoding %q gave %q", stored, again)
		}
	})
}

// TestTheEnvelopeIsWhatTheScriptReads holds the Go decoder and the Lua one to
// the same rule in the one case a reader most easily gets wrong.
//
// The server-side program decides a version by its own arithmetic, and the two
// implementations are in different languages, so nothing but a stated case
// holds them together. A leading zero is the case: it parses as a number in
// both languages, and only the round-trip rule rejects it, so a decoder that
// dropped that rule would read "iq1|01|x" as version one while the program that
// wrote it would never have produced those bytes.
func TestTheEnvelopeIsWhatTheScriptReads(t *testing.T) {
	for _, stored := range []string{"iq1|01|x", "iq1|+1|x", "iq1| 1|x", "iq1|1.0|x"} {
		payload, version := rediswire.DecodeEnvelope([]byte(stored))
		if version != rediswire.VersionForeign {
			t.Errorf("%q decoded as version %d; the Lua helper rejects it, so the two ends disagree", stored, version)
		}
		if string(payload) != stored {
			t.Errorf("%q came back as %q rather than whole", stored, payload)
		}
	}
}
