package aead_test

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/codec/aead"
	"github.com/iqhive/iqkvs/kvtest"
)

// keyOf returns a key whose material is filled from one byte, which is what a
// test needs and what nothing outside one should do.
func keyOf(id string, fill byte) aead.Key {
	material := make([]byte, 32)
	for i := range material {
		material[i] = fill + byte(i)
	}
	return aead.Key{ID: id, Material: material}
}

type cipherUnderTest struct {
	name  string
	build func(aead.Keyring, ...aead.Option) (codec.Transform, error)
}

func ciphers() []cipherUnderTest {
	return []cipherUnderTest{
		{"aes-gcm", aead.AESGCM},
		{"chacha20-poly1305", aead.ChaCha20Poly1305},
	}
}

func TestEveryCipherRoundTrips(t *testing.T) {
	ring := aead.Keyring{Primary: keyOf("k1", 1)}
	for _, c := range ciphers() {
		t.Run(c.name, func(t *testing.T) {
			transform, err := c.build(ring)
			if err != nil {
				t.Fatal(err)
			}
			if transform.Name() != c.name {
				t.Errorf("the transform names itself %q", transform.Name())
			}

			for _, value := range [][]byte{{}, {0}, []byte("a session record"), bytes.Repeat([]byte("x"), 4096)} {
				sealed, err := transform.Apply(nil, value)
				if err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(sealed, value) && len(value) > 8 {
					t.Error("the value is readable in what was stored")
				}
				back, err := transform.Reverse(nil, sealed)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(back, value) {
					t.Errorf("%d bytes came back as %d", len(value), len(back))
				}
			}
		})
	}
}

// Every byte of a stored value is covered by the tag, which is the whole point:
// a value somebody changed must not open, whichever byte they changed, and the
// framing's own bytes are in the associated data so that swapping the version
// or the key identifier is caught as well.
func TestTamperingIsRefused(t *testing.T) {
	ring := aead.Keyring{Primary: keyOf("k1", 1)}
	for _, c := range ciphers() {
		t.Run(c.name, func(t *testing.T) {
			transform, err := c.build(ring)
			if err != nil {
				t.Fatal(err)
			}
			sealed, err := transform.Apply(nil, []byte("the value that must not change"))
			if err != nil {
				t.Fatal(err)
			}

			for i := range sealed {
				damaged := bytes.Clone(sealed)
				damaged[i] ^= 0x01
				switch _, err := transform.Reverse(nil, damaged); {
				case err != nil:
					if !errors.Is(err, iqkvs.ErrCorrupt) {
						t.Fatalf("byte %d: %v", i, err)
					}
				default:
					t.Fatalf("a value with byte %d of %d changed was accepted", i, len(sealed))
				}
			}

			// And truncation, which changes no byte that is left.
			for cut := 1; cut < len(sealed); cut++ {
				if _, err := transform.Reverse(nil, sealed[:len(sealed)-cut]); err == nil {
					t.Fatalf("a value %d bytes short was accepted", cut)
				}
			}
		})
	}
}

// A value written under one key must not open under another, even when both are
// in the same ring: that is what makes a key-ID a fact about the value rather
// than a label on it.
func TestAValueOpensOnlyUnderTheKeyThatWroteIt(t *testing.T) {
	first, err := aead.AESGCM(aead.Keyring{Primary: keyOf("k1", 1)})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := first.Apply(nil, []byte("v"))
	if err != nil {
		t.Fatal(err)
	}

	// The same identifier, different material: the ring holds a key called k1
	// and it is not the one that wrote this.
	impostor, err := aead.AESGCM(aead.Keyring{Primary: keyOf("k1", 99)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := impostor.Reverse(nil, sealed); !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Errorf("a value opened under different material for the same identifier: %v", err)
	}

	// An identifier the ring does not hold at all is refused, and the message
	// says so without naming it: the identifier is read out of the stored
	// bytes, and TestNoRefusalQuotesTheValue holds the refusals to quoting
	// none of those.
	stranger, err := aead.AESGCM(aead.Keyring{Primary: keyOf("k2", 2)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stranger.Reverse(nil, sealed)
	if !errors.Is(err, iqkvs.ErrCorrupt) || !strings.Contains(err.Error(), "does not hold") {
		t.Errorf("a value naming an absent key: %v", err)
	}
}

// TestNoRefusalQuotesTheValue holds this package to the rule that keys and
// values never appear in error text. A stored value's envelope is bytes of the
// value, chosen by whoever wrote them: the refusal of a value naming a key the
// ring does not hold quoted the identifier it named, and the refusal of an
// envelope version quoted the version. Each refusal reachable here is fed a
// marker in the stored bytes and must not quote it.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	const marker = "Zq9MARK7Xv"
	const markerVersion = 173
	elsewhere, err := aead.AESGCM(aead.Keyring{Primary: keyOf(marker, 3)})
	if err != nil {
		t.Fatal(err)
	}
	named, err := elsewhere.Apply(nil, []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	ring := aead.Keyring{Primary: keyOf("k1", 1)}
	for _, c := range ciphers() {
		tr, err := c.build(ring)
		if err != nil {
			t.Fatal(err)
		}
		sealed, err := tr.Apply(nil, []byte(marker))
		if err != nil {
			t.Fatal(err)
		}
		versioned := append([]byte{markerVersion}, sealed[1:]...)
		tampered := bytes.Clone(sealed)
		tampered[len(tampered)-1] ^= 1
		for name, src := range map[string][]byte{
			"a key the ring does not hold": named,
			"an envelope version":          versioned,
			"a value that does not open":   tampered,
			"a value too short":            {1},
		} {
			_, err := tr.Reverse(nil, src)
			switch {
			case err == nil:
				t.Errorf("%s, %s: refused nothing", c.name, name)
			case strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), strconv.Itoa(markerVersion)):
				t.Errorf("%s, %s: the refusal quotes the value: %q", c.name, name, err.Error())
			case !errors.Is(err, iqkvs.ErrCorrupt):
				t.Errorf("%s, %s: the refusal is not corrupt data: %q", c.name, name, err.Error())
			}
		}
	}
}

// Rotation is adding a primary and keeping the old key readable. Nothing is
// rewritten by it, which is the property that makes rotation cheap and a
// rewrite a separate decision.
func TestRotationReadsTheOldKeyAndWritesTheNew(t *testing.T) {
	old := keyOf("old-key", 1)
	fresh := keyOf("rotated-key", 2)

	before, err := aead.ChaCha20Poly1305(aead.Keyring{Primary: old})
	if err != nil {
		t.Fatal(err)
	}
	sealedUnderOld, err := before.Apply(nil, []byte("written before the rotation"))
	if err != nil {
		t.Fatal(err)
	}

	after, err := aead.ChaCha20Poly1305(aead.Keyring{Primary: fresh, Previous: []aead.Key{old}})
	if err != nil {
		t.Fatal(err)
	}
	back, err := after.Reverse(nil, sealedUnderOld)
	if err != nil || string(back) != "written before the rotation" {
		t.Fatalf("a value written before the rotation: %v", err)
	}

	// New values name the new key, and the old ring cannot read them, which is
	// what retiring a key means.
	sealedUnderNew, err := after.Apply(nil, []byte("written after"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := before.Reverse(nil, sealedUnderNew); err == nil {
		t.Error("a ring without the new key read a value written under it")
	}
}

// WithMaxDecoded holds on the way in as it does on the way out. Apply sealed a
// value of any size, and Reverse held the sealed bytes, tag included, to the
// limit, so a value over the limit, and one within sixteen bytes under it, was
// stored and then refused with codec.ErrTooLarge on every read. Apply now
// refuses a value over the limit, and Reverse holds what it opens to it, so a
// value of exactly the limit is written and read.
func TestAValueOverTheLimitIsRefusedWhenItIsWritten(t *testing.T) {
	const limit = 4096
	ring := aead.Keyring{Primary: keyOf("k1", 1)}
	for _, c := range ciphers() {
		t.Run(c.name, func(t *testing.T) {
			transform, err := c.build(ring, aead.WithMaxDecoded(limit))
			if err != nil {
				t.Fatal(err)
			}

			kept := []byte("kept")
			out, err := transform.Apply(kept, make([]byte, limit+1))
			if !errors.Is(err, codec.ErrTooLarge) {
				t.Errorf("a value of %d bytes under a limit of %d was sealed with err=%v", limit+1, limit, err)
			}
			if !bytes.Equal(out, kept) {
				t.Errorf("the refused Apply returned %d bytes where it was given %d", len(out), len(kept))
			}

			for _, n := range []int{0, 1, limit - 16, limit - 1, limit} {
				value := bytes.Repeat([]byte{7}, n)
				sealed, err := transform.Apply(nil, value)
				if err != nil {
					t.Fatalf("a value of %d bytes under a limit of %d was refused: %v", n, limit, err)
				}
				back, err := transform.Reverse(nil, sealed)
				if err != nil || !bytes.Equal(back, value) {
					t.Errorf("a value of %d bytes under a limit of %d was not read back: err=%v", n, limit, err)
				}
			}
		})
	}
}

// A keyring that could not do its job is refused at construction rather than at
// the first value, because the first value is in production.
func TestAKeyringThatCannotWorkIsRefused(t *testing.T) {
	for name, ring := range map[string]aead.Keyring{
		"no identifier":  {Primary: aead.Key{Material: make([]byte, 32)}},
		"short material": {Primary: aead.Key{ID: "k", Material: make([]byte, 16)}},
		"one identifier twice": {
			Primary:  keyOf("k1", 1),
			Previous: []aead.Key{keyOf("k1", 2)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := aead.AESGCM(ring); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("the keyring was accepted: %v", err)
			}
		})
	}
}

// An encrypting codec is not an identity codec, which is what costs a typed
// store over it the operations the backend can no longer perform on what it
// holds.
func TestAnEncryptingCodecIsNotAnIdentityCodec(t *testing.T) {
	transform, err := aead.AESGCM(aead.Keyring{Primary: keyOf("k1", 1)})
	if err != nil {
		t.Fatal(err)
	}
	complaints := kvtest.CheckIdentityCodec("aes-gcm over bytes", codec.Chain(codec.Bytes(), transform))
	if len(complaints) != 1 || !strings.Contains(complaints[0], "does not declare itself") {
		t.Errorf("an encrypting codec must not declare identity: %q", complaints)
	}
}
