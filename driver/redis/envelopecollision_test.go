package redis

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// envelopeLookalike is a caller's own value that the envelope strategy cannot
// tell from one of its own.
//
// It is built from the format's own constants rather than spelled out, so that
// a change to the envelope changes this value too and the test that reads it
// has to be looked at again. That is the point of pinning the collision rather
// than merely describing it: the boundary these drivers publish is a
// consequence of the format, and a format that changes has to move the
// boundary with it.
func envelopeLookalike(version int64, payload string) string {
	return rediswire.EnvelopeTag + strconv.FormatInt(version, 10) + rediswire.EnvelopeSeparator + payload
}

// TestAPlainValueShapedLikeAnEnvelopeIsReadAsOne pins the reverse direction of
// the cross-driver promise.
//
// The promise both Redis drivers publish is symmetrical and its stated boundary
// was not. One direction is harmless and was written down: a key the envelope
// strategy wrote is read by a plain store as the bytes that are stored, which is
// what they are. The other direction is this one, and it is reinterpretation
// rather than opacity: a caller's own value that begins with the tag, a positive
// canonical decimal and a bar is what an envelope looks like, so an envelope
// store reads it as a payload at that version and a caller is handed part of
// their own value back.
//
// Nothing here is a defect in the decoder. The guards are what make an envelope
// recognisable at all, and the same guards are what make a value shaped like one
// indistinguishable from one; no rule over these bytes can separate them,
// because the two are the same bytes. What this test fixes is that the
// behaviour is stated where a caller reads it, in both drivers' package
// documentation and in both mapping documents, and that a change to the
// envelope cannot leave those statements behind.
func TestAPlainValueShapedLikeAnEnvelopeIsReadAsOne(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	// The plain store is what either driver's Open returns and what a caller
	// with no compare-and-swap requirement uses. It stores the caller's bytes
	// and nothing else, which is the whole of why the collision exists.
	plain, err := Open(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening the plain store: %v", err)
	}
	t.Cleanup(func() { _ = plain.Close() })

	const payload = "somebody-elses"
	const version = 5
	written := envelopeLookalike(version, payload)
	if err := plain.Set(t.Context(), "k", []byte(written)); err != nil {
		t.Fatalf("writing a plain value: %v", err)
	}

	// The same key through the envelope strategy, which is what a caller who
	// wants a version opens.
	versioned, err := OpenCAS(t.Context(), h.config(), WithCAS(CASEnvelope), WithVersioning())
	if err != nil {
		t.Fatalf("opening the envelope store: %v", err)
	}
	t.Cleanup(func() { _ = versioned.Close() })

	got, found, err := versioned.Get(t.Context(), "k")
	if err != nil || !found {
		t.Fatalf("reading the key back: found=%v err=%v", found, err)
	}
	if string(got) != payload {
		t.Fatalf("the envelope store read %q, and the boundary these drivers publish says it reads the payload %q; if this now returns the whole of %q the format has changed and both doc.go files and both MAPPING.md files have to say so",
			got, payload, written)
	}

	reader, ok := versioned.(iqkvs.VersionedReader)
	if !ok {
		t.Fatal("the versioned envelope store reads no version, so the half of the boundary about versions cannot be pinned here")
	}
	read, found, err := reader.GetVersioned(t.Context(), "k")
	if err != nil || !found {
		t.Fatalf("reading the version: found=%v err=%v", found, err)
	}
	if string(read.Value) != payload {
		t.Fatalf("the envelope store read %q at a version, and the published boundary says it reads the payload %q", read.Value, payload)
	}
	// A version is issued for it at all, which is the part that matters: the
	// caller's own bytes have been given a version they never asked for and
	// which a later compare-and-swap will honour.
	if read.Version.IsZero() {
		t.Fatalf("the envelope store read %q and issued no version; the published boundary says a lookalike is read as a versioned value", read.Value)
	}
	revisions, ok := versioned.(iqkvs.NumericVersion)
	if !ok {
		t.Fatal("the versioned envelope store publishes no revision, so the version it read cannot be compared with the one written into the value")
	}
	revision, found, err := revisions.Revision(t.Context(), "k")
	if err != nil || !found {
		t.Fatalf("reading the revision: found=%v err=%v", found, err)
	}
	if revision != version {
		t.Fatalf("the envelope store read revision %d from a value a caller wrote, and the published boundary says it reads the decimal %d out of the caller's own bytes",
			revision, version)
	}

	// The other direction, which is the half that was already written down: an
	// enveloped value read by a plain store is the bytes that are stored, and
	// nothing pulls the payload out of it.
	enveloped := rediswire.EncodeEnvelope(9, []byte(payload))
	if err := plain.Set(t.Context(), "j", enveloped); err != nil {
		t.Fatalf("writing an enveloped value: %v", err)
	}
	back, found, err := plain.Get(t.Context(), "j")
	if err != nil || !found {
		t.Fatalf("reading the enveloped key back: found=%v err=%v", found, err)
	}
	if string(back) != string(enveloped) {
		t.Fatalf("the plain store read %q, and the published boundary says it reads the stored bytes %q", back, enveloped)
	}
}

// TestAnEnvelopeAndALookalikeAreTheSameBytes is the same fact at the format
// rather than at the store.
//
// It is here rather than beside the decoder because it is a statement about
// what a caller can do to themselves, not about what the decoder does: the
// encoder given a version and a payload produces exactly what a caller writing
// those bytes by hand produces, so no decoder over the stored value can tell
// them apart. Keeping it beside the store test is what ties the format's
// property to the sentence the drivers publish about it.
func TestAnEnvelopeAndALookalikeAreTheSameBytes(t *testing.T) {
	const payload = "somebody-elses"
	const version = 5
	encoded := string(rediswire.EncodeEnvelope(version, []byte(payload)))
	if written := envelopeLookalike(version, payload); written != encoded {
		t.Fatalf("a caller writing %q and the encoder writing %q no longer produce the same bytes; the collision the published boundary describes has changed shape and the boundary has to be restated",
			written, encoded)
	}
}
