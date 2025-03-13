package arena

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/iqhive/iqkvs"
)

// buildImage returns a small valid image and the references into it, so that
// the tests below can damage a known-good stream one field at a time.
func buildImage(t *testing.T) ([]byte, *Arena, []Ref) {
	t.Helper()
	b := NewBuilder(0)
	refs := make([]Ref, 0, 3)
	for _, v := range []string{"alpha", "", "omega"} {
		ref, err := b.AppendString(v)
		if err != nil {
			t.Fatalf("AppendString(%q): %v", v, err)
		}
		refs = append(refs, ref)
	}
	a := b.Build()
	var buf bytes.Buffer
	if err := WriteImage(&buf, a, uint64(len(refs)), 1); err != nil {
		t.Fatalf("WriteImage: %v", err)
	}
	return buf.Bytes(), a, refs
}

// An image written on one machine has to read on another, which is the whole
// reason the format is fixed-width and big-endian. The round trip is the
// property; the byte-for-byte comparison of the arena is what proves nothing
// was relocated on the way.
func TestImageRoundTrip(t *testing.T) {
	image, original, refs := buildImage(t)
	if len(image) != HeaderSize+original.Size() {
		t.Fatalf("the image is %d bytes for an arena of %d and a header of %d",
			len(image), original.Size(), HeaderSize)
	}

	got, h, err := ReadImage(bytes.NewReader(image))
	if err != nil {
		t.Fatalf("ReadImage: %v", err)
	}
	if h.Version != formatVersion {
		t.Errorf("version %d, want %d", h.Version, formatVersion)
	}
	if h.Entries != uint64(len(refs)) || h.Waste != 1 {
		t.Errorf("entries %d waste %d, want %d and 1", h.Entries, h.Waste, len(refs))
	}
	if h.PayloadLen != uint64(original.Size()) {
		t.Errorf("payload length %d, want %d", h.PayloadLen, original.Size())
	}
	for i, ref := range refs {
		want, err := original.Bytes(ref)
		if err != nil {
			t.Fatalf("Bytes: %v", err)
		}
		have, err := got.Bytes(ref)
		if err != nil {
			t.Fatalf("Bytes after reload: %v", err)
		}
		if !bytes.Equal(have, want) {
			t.Errorf("value %d is %q after the round trip, want %q", i, have, want)
		}
	}
}

// An image may be embedded in a larger stream, so the reader consumes exactly
// the header and the payload and leaves the rest for whoever owns the reader.
func TestReadImageLeavesTrailingBytesForTheCaller(t *testing.T) {
	image, _, _ := buildImage(t)
	r := bytes.NewReader(append(bytes.Clone(image), []byte("and then some")...))
	if _, _, err := ReadImage(r); err != nil {
		t.Fatalf("ReadImage: %v", err)
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(rest) != "and then some" {
		t.Errorf("the reader is left at %q, want %q", rest, "and then some")
	}
}

// The reader must refuse a header it does not recognise rather than interpret
// it. Each case below is a stream some other program, or a damaged disk, could
// present, and interpreting any of them means reading a length or an offset
// that was never written by this format.
func TestReadImageRefusesWhatItDidNotWrite(t *testing.T) {
	valid, _, _ := buildImage(t)

	for name, breakIt := range imageDamage() {
		t.Run(name, func(t *testing.T) {
			_, _, err := ReadImage(bytes.NewReader(breakIt(bytes.Clone(valid))))
			if err == nil {
				t.Fatal("the reader accepted a stream this package would never write")
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
			}
		})
	}
}

// imageDamage is the damage both readers are held to, each a function from
// the valid image to a damaged copy of it.
func imageDamage() map[string]func(b []byte) []byte {
	return map[string]func(b []byte) []byte{
		"empty stream":        func([]byte) []byte { return nil },
		"a truncated header":  func(b []byte) []byte { return b[:HeaderSize-1] },
		"a truncated payload": func(b []byte) []byte { return b[:len(b)-1] },
		"another program's magic": func(b []byte) []byte {
			b[0] = 'X'
			return b
		},
		"a future format version": func(b []byte) []byte {
			binary.BigEndian.PutUint16(b[offVersion:offByteOrder], formatVersion+1)
			return reseal(b)
		},
		"a little-endian byte-order mark": func(b []byte) []byte {
			binary.LittleEndian.PutUint16(b[offByteOrder:offFlags], byteOrderMark)
			return reseal(b)
		},
		"an unknown flag": func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[offFlags:offPayloadLen], 1)
			return reseal(b)
		},
		"a reserved byte set": func(b []byte) []byte {
			b[HeaderSize-1] = 1
			return reseal(b)
		},
		"an empty arena": func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[offPayloadLen:offEntries], 0)
			return reseal(b)
		},
		"a payload larger than a reference can address": func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[offPayloadLen:offEntries], maxArenaBytes+1)
			return reseal(b)
		},
		"one more entry than the payload has bytes": func(b []byte) []byte {
			payload := binary.BigEndian.Uint64(b[offPayloadLen:offEntries])
			binary.BigEndian.PutUint64(b[offEntries:offWaste], payload+1)
			return reseal(b)
		},
		// See TestReadImageRefusesAnEntryCountThePayloadCannotSupport for why.
		"an entry count of 2^64-1": func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[offEntries:offWaste], ^uint64(0))
			return reseal(b)
		},
		"more waste than payload": func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[offWaste:offPayloadCRC], 1<<20)
			return reseal(b)
		},
		"a header checksum that was not recomputed": func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[offEntries:offWaste], 999)
			return b
		},
		"a bit flipped in the payload": func(b []byte) []byte {
			b[HeaderSize+1] ^= 0x40
			return b
		},
		"a lying payload length": func(b []byte) []byte {
			binary.BigEndian.PutUint64(b[offPayloadLen:offEntries], 1<<30)
			return reseal(b)
		},
	}
}

// reseal recomputes the header checksum after a field has been changed, so
// that the test exercises the field's own rule rather than the checksum.
func reseal(b []byte) []byte {
	binary.BigEndian.PutUint32(b[offHeaderCRC:offReserved], headerChecksum(b[:HeaderSize]))
	return b
}

// A reader must accept an entry count only if the payload could hold that many
// entries, because a caller reads that number out of a sixty-four byte header
// and sizes an index from it. Every other statistic is cross-checked against
// the payload already; a count of 2^64-1 alongside a payload of eleven bytes is
// as impossible as waste beyond the payload, and accepting it hands the first
// consumer an allocation the header never had the bytes to justify.
func TestReadImageRefusesAnEntryCountThePayloadCannotSupport(t *testing.T) {
	valid, _, _ := buildImage(t)
	image := bytes.Clone(valid)
	binary.BigEndian.PutUint64(image[offEntries:offWaste], ^uint64(0))
	reseal(image)

	a, h, err := ReadImage(bytes.NewReader(image))
	if err == nil {
		t.Fatalf("the reader accepted a header claiming %d entries in %d bytes of arena",
			h.Entries, h.PayloadLen)
	}
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
	}
	if a != nil {
		t.Error("an arena was returned alongside an error")
	}
}

// An arena a reader publishes must own exactly the payload and nothing beyond
// it. The payload arrives in a growable buffer whose array runs past the bytes
// that were read, and an arena that kept that spare capacity would let an
// append anywhere in the process write into memory outside the image while its
// readers hold it as immutable.
func TestReadImagePublishesAnArenaThatOwnsOnlyItsPayload(t *testing.T) {
	image, _, _ := buildImage(t)
	a, h, err := ReadImage(bytes.NewReader(image))
	if err != nil {
		t.Fatalf("ReadImage: %v", err)
	}
	if uint64(a.Size()) != h.PayloadLen {
		t.Fatalf("the arena is %d bytes and the header claims %d", a.Size(), h.PayloadLen)
	}
	if cap(a.buf) != a.Size() {
		t.Errorf("the arena has capacity %d for %d bytes of payload: an append could reach past the image",
			cap(a.buf), a.Size())
	}
}

// A failure of the underlying reader is not damage to the image. Reporting a
// cancelled context or a dropped connection as a corrupt image would send an
// operator looking for a bad disk.
func TestReadImageDistinguishesAReaderFailureFromDamage(t *testing.T) {
	sentinel := errors.New("the network went away")
	_, _, err := ReadImage(failingReader{err: sentinel})
	if !errors.Is(err, sentinel) {
		t.Fatalf("error is %v, want one wrapping the reader's own error", err)
	}
	if errors.Is(err, iqkvs.ErrCorrupt) {
		t.Error("a reader failure was reported as a corrupt image")
	}
}

type failingReader struct{ err error }

func (f failingReader) Read([]byte) (int, error) { return 0, f.err }

// A header this package would refuse to read must also be one it refuses to
// write. A format whose writer is more permissive than its reader produces
// files that are corrupt only on the machine that has to load them.
func TestMarshalRefusesAHeaderTheReaderWouldRefuse(t *testing.T) {
	for name, h := range map[string]Header{
		"an empty arena":    {PayloadLen: 0},
		"unknown flags":     {PayloadLen: 8, Flags: 0x8000},
		"waste beyond it":   {PayloadLen: 8, Waste: 9},
		"entries beyond it": {PayloadLen: 8, Entries: 9},
		"a huge payload":    {PayloadLen: maxArenaBytes + 1},
		"a future version": {
			Version:    formatVersion + 1,
			PayloadLen: 8,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := h.MarshalBinary(); !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("MarshalBinary error is %v, want one wrapping %v", err, iqkvs.ErrCorrupt)
			}
		})
	}
}

// The header a reader parses must be the header the writer wrote, field for
// field, or the statistics a tool reports from an image are somebody else's.
func TestHeaderMarshalUnmarshalRoundTrip(t *testing.T) {
	// The entry count sits exactly on its bound, because a rule that refuses a
	// count the payload cannot support must still accept the largest one it
	// can: an arena of n bytes describing n entries is extreme but writable,
	// and a reader that refused it would refuse an image this package wrote.
	want := Header{
		Version:    formatVersion,
		PayloadLen: 4096,
		Entries:    4096,
		Waste:      17,
		PayloadCRC: 0xDEADBEEF,
	}
	buf, err := want.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if len(buf) != HeaderSize {
		t.Fatalf("a header marshalled to %d bytes, want %d", len(buf), HeaderSize)
	}
	var got Header
	if err := got.UnmarshalBinary(buf); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	if got != want {
		t.Errorf("round trip gave %+v, want %+v", got, want)
	}
}

// Every multi-byte field is big-endian, and this pins it against a reader on
// another architecture rather than against this one. The magic is checked as
// bytes for the same reason.
func TestHeaderIsBigEndianOnTheWire(t *testing.T) {
	h := Header{Version: formatVersion, PayloadLen: 0x0000000102030405, Entries: 1, PayloadCRC: 0x11223344}
	buf, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if string(buf[0:8]) != "IQKVSAR1" {
		t.Errorf("magic is %q", buf[0:8])
	}
	if !bytes.Equal(buf[offPayloadLen:offPayloadLen+8], []byte{0, 0, 0, 1, 2, 3, 4, 5}) {
		t.Errorf("the payload length is stored as %x, want it most significant byte first",
			buf[offPayloadLen:offPayloadLen+8])
	}
	if !bytes.Equal(buf[offByteOrder:offByteOrder+2], []byte{0xFE, 0xFF}) {
		t.Errorf("the byte-order mark is stored as %x", buf[offByteOrder:offByteOrder+2])
	}
}
