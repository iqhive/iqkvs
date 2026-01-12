package goredis

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/internal/rediswire"
)

// TestAPlainValueShapedLikeAnEnvelopeIsStoredWhole is this driver's half of the
// cross-read boundary, in the direction that was not written down.
//
// The promise both Redis drivers publish is symmetrical, and until now its
// stated boundary was not: it said what happens when a key the envelope
// strategy wrote is read by a plain store, and said nothing about the reverse.
// The reverse is what this pins. This driver escapes nothing, so a caller's own
// value that begins with the format's tag, a positive canonical decimal and a
// bar is stored as exactly those bytes, and there is nothing in the keyspace
// that says who wrote them. The other driver's envelope store, opened over the
// same keys, therefore reads such a value as a payload at that version.
//
// This driver has no envelope reader and cannot make that mistake itself, which
// is why the check here is about what reaches the server rather than about what
// comes back. It is what makes the mistake possible at the other end, so it is
// the fact this driver has to keep: if a later change made this driver escape
// or tag a plain value, the collision would be gone and the boundary both
// drivers publish would have to say so.
func TestAPlainValueShapedLikeAnEnvelopeIsStoredWhole(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store, err := Open(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening the store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	const payload = "somebody-elses"
	const version = 5
	// Built from the format's own constants, so that a change to the envelope
	// changes this value and whoever changes it has to look at the boundary
	// these drivers publish.
	written := rediswire.EnvelopeTag + strconv.FormatInt(version, 10) + rediswire.EnvelopeSeparator + payload
	if err := store.Set(t.Context(), "k", []byte(written)); err != nil {
		t.Fatalf("writing a plain value: %v", err)
	}

	// What is on the server, rather than what this driver hands back, because
	// the other driver reads the server and not this store.
	stored, err := h.server.Get("k")
	if err != nil {
		t.Fatalf("reading the key off the server: %v", err)
	}
	if stored != written {
		t.Fatalf("this driver stored %q for a caller who wrote %q; the collision the published boundary describes has changed shape and both doc.go files and both MAPPING.md files have to be restated",
			stored, written)
	}
	if decoded, ver := rediswire.DecodeEnvelope([]byte(stored)); string(decoded) != payload || ver != version {
		t.Fatalf("the shared decoder reads what this driver stored as %q at version %d, and the published boundary says %q at version %d",
			decoded, ver, payload, version)
	}

	// The other direction, which is the half that was already written down: a
	// value the envelope strategy wrote reads here as the bytes that are
	// stored, with nothing pulled out of it.
	enveloped := rediswire.EncodeEnvelope(9, []byte(payload))
	if err := store.Set(t.Context(), "j", enveloped); err != nil {
		t.Fatalf("writing an enveloped value: %v", err)
	}
	back, found, err := store.Get(t.Context(), "j")
	if err != nil || !found {
		t.Fatalf("reading the enveloped key back: found=%v err=%v", found, err)
	}
	if string(back) != string(enveloped) {
		t.Fatalf("this driver read %q, and the published boundary says it reads the stored bytes %q", back, enveloped)
	}
}
