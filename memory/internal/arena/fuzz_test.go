package arena

import (
	"bytes"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
)

// FuzzArena drives arbitrary sequences of appends and lookups through a builder
// and the arena it publishes.
//
// The property is the one every caller depends on and no caller can check: a
// reference resolves to exactly the bytes that were appended, for every value
// including the empty one, whatever else was appended before or after it. The
// fuzzer is the right tool for it because the failure mode is an off-by-one in
// the packing or the bounds check, which shows up only for particular lengths
// and offsets and not at all for the round numbers a hand-written table uses.
//
// It also checks the two refusals: a reference beyond the arena is refused
// rather than read, and the sentinel is never handed out for a real value.
func FuzzArena(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0})
	f.Add([]byte{0, 0, 0})
	f.Add([]byte{3, 'a', 'b', 'c', 0, 5, 'h', 'e', 'l', 'l', 'o'})
	f.Add([]byte{255, 1, 2, 3})
	f.Add(bytes.Repeat([]byte{1, 'x'}, 200))
	f.Add(bytes.Repeat([]byte{9}, 1000))

	f.Fuzz(func(t *testing.T, data []byte) {
		b := NewBuilder(0)
		refs := make([]Ref, 0, 16)
		want := make([][]byte, 0, 16)

		// The input is read as a sequence of length-prefixed values, so that
		// the fuzzer controls the number of appends, the length of each and the
		// bytes in it.
		for i := 0; i < len(data); {
			n := min(int(data[i]), len(data)-i-1)
			i++
			v := data[i : i+n]
			i += n

			var (
				ref Ref
				err error
			)
			// Both doors into the arena must produce the same reference for the
			// same bytes, so the fuzzer alternates between them.
			switch len(refs) % 2 {
			case 0:
				ref, err = b.Append(v)
			default:
				ref, err = b.AppendString(string(v))
			}
			if err != nil {
				t.Fatalf("append of %d bytes at offset %d: %v", len(v), b.Len(), err)
			}
			if ref.IsZero() {
				t.Fatalf("append of %d bytes returned the sentinel", len(v))
			}
			if ref.Len() != len(v) {
				t.Fatalf("reference names %d bytes for a value of %d", ref.Len(), len(v))
			}
			refs = append(refs, ref)
			want = append(want, bytes.Clone(v))
		}

		a := b.Build()
		if a.Size() != b.Len() {
			t.Fatalf("the published arena is %d bytes and the builder holds %d", a.Size(), b.Len())
		}
		for i, ref := range refs {
			got, err := a.Bytes(ref)
			if err != nil {
				t.Fatalf("value %d: %v", i, err)
			}
			if !bytes.Equal(got, want[i]) {
				t.Fatalf("value %d resolved to %q, want %q", i, got, want[i])
			}
			s, err := a.String(ref)
			if err != nil {
				t.Fatalf("value %d as a string: %v", i, err)
			}
			if s != string(want[i]) {
				t.Fatalf("value %d resolved to the string %q, want %q", i, s, want[i])
			}
		}

		// Anything outside the arena must be refused rather than read, however
		// the caller came by it.
		size := uint64(a.Size())
		for _, bad := range []struct {
			offset uint64
			length int
		}{
			{size, 1},
			{size + 1, 0},
			{0, 0},
			{MaxOffset, MaxLen},
			{size - 1, 2},
		} {
			ref, err := NewRef(bad.offset, bad.length)
			if err != nil {
				continue
			}
			switch got, err := a.Bytes(ref); {
			case err != nil:
				if !errors.Is(err, iqkvs.ErrCorrupt) {
					t.Fatalf("out-of-range reference gave %v, want an error wrapping %v", err, iqkvs.ErrCorrupt)
				}
			default:
				t.Fatalf("a reference to [%d, %d) in an arena of %d bytes resolved to %q",
					bad.offset, bad.offset+uint64(bad.length), size, got)
			}
		}
	})
}

// FuzzArenaImage feeds arbitrary bytes to the image reader.
//
// An image is the one thing this package reads that it did not write: it comes
// off a disk, and it may have been written by another program, truncated by a
// crash or damaged in place. The reader must never panic on it and must never
// accept anything this package would not itself have written, because the
// alternative is an arena whose references point at bytes chosen by whoever
// supplied the file.
//
// Acceptance is checked by re-writing what was read: if the reader accepts a
// stream, this package must reproduce that stream's image exactly. That is a
// stronger statement than checking the error, because it catches a reader that
// accepts a header whose fields it then ignores.
func FuzzArenaImage(f *testing.F) {
	b := NewBuilder(0)
	for _, v := range []string{"alpha", "", "omega"} {
		if _, err := b.AppendString(v); err != nil {
			f.Fatalf("AppendString(%q): %v", v, err)
		}
	}
	var valid bytes.Buffer
	if err := WriteImage(&valid, b.Build(), 3, 1); err != nil {
		f.Fatalf("WriteImage: %v", err)
	}
	f.Add(valid.Bytes())
	f.Add(append(bytes.Clone(valid.Bytes()), "trailing"...))
	f.Add(valid.Bytes()[:HeaderSize])
	f.Add(valid.Bytes()[:HeaderSize-1])
	f.Add([]byte{})
	f.Add([]byte("IQKVSAR1"))
	f.Add(make([]byte, HeaderSize))
	f.Add(bytes.Repeat([]byte{0xFF}, HeaderSize+16))

	f.Fuzz(func(t *testing.T, data []byte) {
		a, h, err := ReadImage(bytes.NewReader(data))
		if err != nil {
			// Every refusal of a stream on this path is damage, never an I/O
			// failure: a bytes.Reader does not fail.
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("a rejected stream gave %v, want an error wrapping %v", err, iqkvs.ErrCorrupt)
			}
			if a != nil {
				t.Fatal("an arena was returned alongside an error")
			}
			return
		}
		if a == nil {
			t.Fatal("ReadImage returned no arena and no error")
		}
		if uint64(a.Size()) != h.PayloadLen {
			t.Fatalf("the arena is %d bytes and the header claims %d", a.Size(), h.PayloadLen)
		}

		var again bytes.Buffer
		if err := WriteImage(&again, a, h.Entries, h.Waste); err != nil {
			t.Fatalf("an image this package accepted cannot be written back: %v", err)
		}
		if again.Len() > len(data) || !bytes.Equal(again.Bytes(), data[:again.Len()]) {
			t.Fatal("the reader accepted a stream this package would not have written")
		}
	})
}
