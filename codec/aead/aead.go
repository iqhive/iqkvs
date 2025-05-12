package aead

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"

	"golang.org/x/crypto/chacha20poly1305"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// envelopeVersion is the version of the framing below, written into every value
// and authenticated with it.
//
// It is one byte and it is in the associated data, so a value written under one
// framing cannot be read as another even by somebody holding the key: changing
// the version changes what the tag covers, and the open fails rather than
// producing bytes the next version would misread.
const envelopeVersion = 1

// maxKeyIDLen bounds the identifier so that the framing's length byte is enough
// and a value cannot name a key-ID longer than the value itself.
const maxKeyIDLen = 255

// Key is one key and the identifier written beside the values it protects.
//
// The identifier is not a secret and the material is. Nothing in this package
// prints either: the identifier is held back as well, because a key-ID names
// which secret opened a value, and an attacker who learns which of an
// organisation's keys is in use learns where to spend their time.
type Key struct {
	// ID identifies the key in the values it writes. It is what makes rotation
	// possible without a whole-store rewrite: a value says which key opens it.
	ID string
	// Material is the key itself, 32 bytes for both ciphers here.
	Material []byte
}

// Keyring is the key values are written with and the keys they may be read
// with.
//
// Rotation is adding a key as Primary and keeping the old one in Previous.
// Values already written stay readable and are not rewritten: nothing here
// rewrites a store behind a caller's back, because a rewrite is a write to
// every key in a store and that is a decision with a cost the caller owns.
// [Rewrite] is how a caller asks for one.
type Keyring struct {
	// Primary writes, and reads values that name it.
	Primary Key
	// Previous read only, for values written before the last rotation.
	Previous []Key
}

// validate reports a keyring that cannot be used.
func (r Keyring) validate(want int) error {
	seen := map[string]bool{}
	for _, k := range append([]Key{r.Primary}, r.Previous...) {
		switch {
		case k.ID == "":
			return invalid("a key has no identifier, so a value written with it could not say which key opens it")
		case len(k.ID) > maxKeyIDLen:
			return invalid(fmt.Sprintf("a key identifier is %d bytes and the framing allows %d",
				len(k.ID), maxKeyIDLen))
		case len(k.Material) != want:
			return invalid(fmt.Sprintf("the key %q is %d bytes and this cipher takes %d",
				k.ID, len(k.Material), want))
		case seen[k.ID]:
			return invalid(fmt.Sprintf("the identifier %q names two keys, so a value naming it "+
				"could be opened by either", k.ID))
		}
		seen[k.ID] = true
	}
	return nil
}

// transform encrypts with one of the two ciphers.
type transform struct {
	name  string
	ring  Keyring
	seal  cipher.AEAD
	open  map[string]cipher.AEAD
	limit int
}

// AESGCM returns a transform that encrypts with AES-GCM.
func AESGCM(ring Keyring, opts ...Option) (codec.Transform, error) {
	return build("aes-gcm", ring, opts, chacha20poly1305.KeySize, func(key []byte) (cipher.AEAD, error) {
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		return cipher.NewGCM(block)
	})
}

// ChaCha20Poly1305 returns a transform that encrypts with ChaCha20-Poly1305.
func ChaCha20Poly1305(ring Keyring, opts ...Option) (codec.Transform, error) {
	return build("chacha20-poly1305", ring, opts, chacha20poly1305.KeySize, chacha20poly1305.New)
}

// build makes a transform from a keyring and a cipher constructor.
func build(name string, ring Keyring, opts []Option, keySize int,
	newAEAD func([]byte) (cipher.AEAD, error),
) (codec.Transform, error) {
	if err := ring.validate(keySize); err != nil {
		return nil, err
	}
	o := optionsFrom(opts)

	seal, err := newAEAD(ring.Primary.Material)
	if err != nil {
		return nil, invalid("the primary key was refused by " + name)
	}
	open := map[string]cipher.AEAD{ring.Primary.ID: seal}
	for _, k := range ring.Previous {
		a, aerr := newAEAD(k.Material)
		if aerr != nil {
			// The identifier names which key was refused; the material is not
			// in the message, here or anywhere else.
			return nil, invalid("a previous key was refused by " + name)
		}
		open[k.ID] = a
	}
	return transform{name: name, ring: ring, seal: seal, open: open, limit: o.limit()}, nil
}

// Apply appends the encrypted form of src to dst.
//
// The framing is a version byte, the primary key's identifier with its length,
// a fresh nonce, and the sealed value. The version and the identifier are the
// associated data, so neither can be changed without the open failing, and the
// key itself is what the tag is computed with, which is what authenticates it:
// a value sealed under one key cannot be opened under another even when both
// are in the ring.
//
// A value larger than the limit is refused with codec.ErrTooLarge, because
// Reverse would refuse it on every read: a store would hold a value nobody can
// read back.
func (t transform) Apply(dst, src []byte) ([]byte, error) {
	if err := codec.CheckDecodedSize(len(src), t.limit); err != nil {
		return dst, err
	}
	id := t.ring.Primary.ID
	nonce := make([]byte, t.seal.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return dst, fmt.Errorf("%w: aead: no randomness for a nonce: %w", iqkvs.ErrUnavailable, err)
	}

	start := len(dst)
	dst = append(dst, envelopeVersion, byte(len(id))) //nolint:gosec // a key ID longer than maxKeyIDLen is refused when the ring is built
	dst = append(dst, id...)
	dst = append(dst, nonce...)
	return t.seal.Seal(dst, nonce, src, dst[start:start+2+len(id)]), nil
}

// Reverse appends the decrypted form of src to dst.
//
// A value that names a key this ring does not hold is refused rather than
// guessed at, which is what makes rotation a decision rather than an accident:
// dropping a key from the ring is what stops the values it wrote being read,
// and no value is rewritten until [Rewrite] is asked for one.
//
// What is held to the limit is the value the sealed bytes would open to,
// which is those bytes less the cipher's tag. Holding the sealed bytes to it,
// tag and all, refused on every read a value within sixteen bytes of the limit
// that Apply had written.
func (t transform) Reverse(dst, src []byte) ([]byte, error) {
	if len(src) < 2 {
		return dst, corrupt("the value is too short to carry an envelope", nil)
	}
	version, idLen := src[0], int(src[1])
	if version != envelopeVersion {
		// The version is not in the message: it is a byte of the stored value.
		return dst, corrupt(fmt.Sprintf("the envelope version is not %d, the one this build writes",
			envelopeVersion), nil)
	}

	head := 2 + idLen
	if len(src) < head+t.seal.NonceSize() {
		return dst, corrupt("the value is too short to carry its key identifier and nonce", nil)
	}
	opener, known := t.open[string(src[2:head])]
	if !known {
		// The identifier is not in the message. It is not a secret, but it
		// is read out of the stored bytes, which whoever can write to the
		// backend chose, and keys and values never appear in error text. An
		// operator who needs to know which key to put back in the ring finds
		// it in the clear in the stored value, after the version byte and its
		// own length.
		return dst, fmt.Errorf("%w: aead: the value names a key this keyring does not hold", iqkvs.ErrCorrupt)
	}

	nonce := src[head : head+opener.NonceSize()]
	sealed := src[head+opener.NonceSize():]
	if err := codec.CheckDecodedSize(max(len(sealed)-opener.Overhead(), 0), t.limit); err != nil {
		return dst, err
	}

	out, err := opener.Open(dst, nonce, sealed, src[:head])
	if err != nil {
		return dst, corrupt("the value did not authenticate, so it was damaged, "+
			"written with another key, or tampered with", errors.New(t.name))
	}
	return out, nil
}

// Name identifies the transform.
func (t transform) Name() string { return t.name }
