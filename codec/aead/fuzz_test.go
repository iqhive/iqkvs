package aead_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec/aead"
)

// FuzzAEADTampering is the tampering target the validation requirements asks for, and it is
// the whole promise of this package in one property: a value that was changed
// by a single byte after it was written is refused, wherever the change landed.
// The version, the key identifier and its length are authenticated as well as
// the ciphertext, so there is no byte of an envelope that may be edited.
//
// Each value is also sealed under a limit of its own size, the tightest that
// admits it, and must open under it: Reverse once held the sealed bytes, tag
// included, to the limit, and refused a value Apply had written.
func FuzzAEADTampering(f *testing.F) {
	f.Add([]byte("a stored value"), 0, byte(1))
	f.Add([]byte(nil), 3, byte(0x80))
	f.Add(bytes.Repeat([]byte{0}, 300), 17, byte(0xff))

	ring := aead.Keyring{Primary: keyOf("k1", 1), Previous: []aead.Key{keyOf("k0", 2)}}
	f.Fuzz(func(t *testing.T, value []byte, at int, flip byte) {
		if flip == 0 {
			t.Skip("a change of no bits is not a change")
		}
		for _, c := range ciphers() {
			tr, err := c.build(ring)
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}

			sealed, err := tr.Apply(nil, value)
			if err != nil {
				t.Fatalf("%s: sealing failed: %v", c.name, err)
			}
			if got, err := tr.Reverse(nil, sealed); err != nil || !bytes.Equal(got, value) {
				t.Fatalf("%s: an untouched value did not come back: %v", c.name, err)
			}

			tight, err := c.build(ring, aead.WithMaxDecoded(max(len(value), 1)))
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			held, err := tight.Apply(nil, value)
			if err != nil {
				t.Fatalf("%s: sealing %d bytes under a limit of their size failed: %v", c.name, len(value), err)
			}
			if got, err := tight.Reverse(nil, held); err != nil || !bytes.Equal(got, value) {
				t.Fatalf("%s: %d bytes sealed under a limit of their size did not come back: %v", c.name, len(value), err)
			}

			// One byte, somewhere in the envelope, changed by somebody who
			// does not hold the key.
			tampered := append([]byte(nil), sealed...)
			tampered[((at%len(tampered))+len(tampered))%len(tampered)] ^= flip

			got, err := tr.Reverse(nil, tampered)
			if err == nil {
				t.Fatalf("%s: a tampered value was opened, giving %d bytes", c.name, len(got))
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("%s: a tampered value failed with something other than corrupt data: %v", c.name, err)
			}
		}
	})
}

// FuzzAEADReverseNeverPanics is the arbitrary-bytes target for this package. A
// value out of a store may be anything at all, including something written by
// another program with another envelope.
func FuzzAEADReverseNeverPanics(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 2, 'k', '1'})
	f.Add([]byte{1, 0xff})
	f.Add([]byte{2, 2, 'k', '1', 0, 0, 0})
	f.Add([]byte("this was never an envelope"))

	ring := aead.Keyring{Primary: keyOf("k1", 1)}
	f.Fuzz(func(t *testing.T, src []byte) {
		for _, c := range ciphers() {
			tr, err := c.build(ring)
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if _, err := tr.Reverse(nil, src); err != nil && !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Fatalf("%s: a failure that is not corrupt data: %v", c.name, err)
			}
		}
	})
}
