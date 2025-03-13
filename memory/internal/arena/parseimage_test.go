package arena

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/iqhive/iqkvs"
)

// ParseImage refuses exactly what ReadImage refuses, which is what its
// documentation promises: a file loaded through a memory map and the same file
// loaded through a reader must be the same answer, or which of the two a
// platform has decides whether a damaged file loads.
func TestParseImageRefusesWhatReadImageRefuses(t *testing.T) {
	valid, _, _ := buildImage(t)
	for name, breakIt := range imageDamage() {
		t.Run(name, func(t *testing.T) {
			a, _, err := ParseImage(breakIt(bytes.Clone(valid)))
			if err == nil {
				t.Fatal("ParseImage accepted an image ReadImage refuses")
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
			}
			if a != nil {
				t.Error("an arena was returned alongside an error")
			}
		})
	}
}

// What ParseImage accepts it reads as ReadImage does, over the caller's bytes
// rather than a copy of them, and it ignores what follows the payload.
func TestParseImageReadsTheImageInPlace(t *testing.T) {
	valid, original, refs := buildImage(t)
	data := append(bytes.Clone(valid), "trailing bytes the caller owns"...)

	a, h, err := ParseImage(data)
	if err != nil {
		t.Fatalf("ParseImage refused a valid image: %v", err)
	}
	if h.PayloadLen != uint64(original.Size()) || h.Entries != uint64(len(refs)) {
		t.Errorf("the header reads back as %d bytes and %d entries, want %d and %d",
			h.PayloadLen, h.Entries, original.Size(), len(refs))
	}
	for i, ref := range refs {
		got, err := a.Bytes(ref)
		if err != nil {
			t.Fatalf("resolving reference %d: %v", i, err)
		}
		want, _ := original.Bytes(ref)
		if !bytes.Equal(got, want) {
			t.Errorf("reference %d resolves to different bytes after the round trip", i)
		}
	}
	if len(a.buf) > 0 && &a.buf[0] != &data[HeaderSize] {
		t.Error("the arena does not alias the caller's bytes, so the image was copied")
	}
	if cap(a.buf) != a.Size() {
		t.Errorf("the arena has capacity %d for %d bytes of payload: an append could reach past the image",
			cap(a.buf), a.Size())
	}
}

// A reader that fails part way through the payload is the reader's failure,
// not damage to the image, as it is when it fails on the header.
func TestReadImageReportsAReaderThatFailsInsideThePayload(t *testing.T) {
	valid, _, _ := buildImage(t)
	sentinel := errors.New("the network went away")
	r := io.MultiReader(bytes.NewReader(valid[:HeaderSize+2]), failingReader{err: sentinel})

	a, _, err := ReadImage(r)
	if !errors.Is(err, sentinel) {
		t.Fatalf("error is %v, want one wrapping the reader's own error", err)
	}
	if errors.Is(err, iqkvs.ErrCorrupt) {
		t.Error("a reader failure inside the payload was reported as a corrupt image")
	}
	if a != nil {
		t.Error("an arena was returned alongside an error")
	}
}

// failingWriter accepts okWrites writes and fails every one after them.
type failingWriter struct {
	okWrites int
	err      error
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.okWrites == 0 {
		return 0, w.err
	}
	w.okWrites--
	return len(p), nil
}

// A writer that fails on either part of an image is reported as failing, with
// its own error and the part it failed on, and never as damage.
func TestWriteImageReportsAWriterThatFails(t *testing.T) {
	_, a, _ := buildImage(t)
	sentinel := errors.New("the disk is full")
	for part, okWrites := range map[string]int{"header": 0, "payload": 1} {
		t.Run(part, func(t *testing.T) {
			err := WriteImage(&failingWriter{okWrites: okWrites, err: sentinel}, a, 3, 0)
			if !errors.Is(err, sentinel) {
				t.Fatalf("error is %v, want one wrapping the writer's own error", err)
			}
			if errors.Is(err, iqkvs.ErrCorrupt) {
				t.Error("a writer failure was reported as a corrupt image")
			}
			if !bytes.Contains([]byte(err.Error()), []byte(part)) {
				t.Errorf("the error does not say it failed on the %s: %v", part, err)
			}
		})
	}
}
