package memcached

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestARefusedKeyOrValueSendsNothing decides validation by counting what
// reached the server rather than by reading the error.
//
// Reading the error would decide that this driver produced the right sentence.
// What section 32 asks for is that the key never left: a key with a space in
// it would be read at the server as more than one token, so a driver that let
// one through would be issuing a command it did not write. The only way to know
// is to ask the other end of the socket what it received.
func TestARefusedKeyOrValueSendsNothing(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value []byte
		want  error
	}{
		{name: "AKeyOfTwoHundredAndFiftyOneBytes", key: strings.Repeat("k", 251), want: iqkvs.ErrKeyTooLarge},
		{name: "AKeyWithASpace", key: "with a space", want: errKeyWhitespace},
		{name: "AKeyWithANewline", key: "with\r\nset evil 0 0 4", want: errKeyWhitespace},
		{name: "AKeyWithAControlByte", key: "with\x01control", want: errKeyControl},
		{name: "AnEmptyKey", key: "", want: iqkvs.ErrInvalidKey},
		{name: "AValueOneByteOverTheLimit", key: "k", value: make([]byte, 1), want: iqkvs.ErrValueTooLarge},
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					h := newHarness(t, protocol)
					// A limit of one byte makes the oversized value one byte
					// rather than a megabyte, which is what keeps this test
					// from allocating the limit it is testing.
					h.server.SetItemSizeMax(1)
					store := h.open(t)

					value := tc.value
					if value == nil {
						value = []byte("v")
					}
					if len(tc.value) > 0 {
						value = make([]byte, store.Descriptor().Limits.MaxValueBytes+1)
					}

					before := len(h.server.Commands())
					err := store.Set(t.Context(), tc.key, value)
					if err == nil {
						t.Fatal("the write was accepted")
					}
					if !errors.Is(err, tc.want) {
						t.Errorf("the refusal is %v, which does not wrap the expected reason", err)
					}
					if after := len(h.server.Commands()); after != before {
						t.Errorf("the server received %d commands after a refused write, and it should have received none: %v",
							after-before, h.server.Commands()[before:])
					}
				})
			}
		})
	}
}

// TestAKeyTheEncoderProducesIsAlwaysLegal decides that an encoder makes any key
// acceptable rather than only the ones a test happened to try.
func TestAKeyTheEncoderProducesIsAlwaysLegal(t *testing.T) {
	keys := []string{
		"plain",
		"with a space",
		"with\r\nnewlines",
		"with\x00nul",
		strings.Repeat("k", 10_000),
		"\xff\xfe\xfd",
	}
	for _, encoding := range []KeyEncoding{KeyEncodingBase64URL, KeyEncodingSHA256} {
		t.Run(string(encoding), func(t *testing.T) {
			cfg := Config{KeyEncoding: encoding}
			encoder := cfg.encoder()
			for _, key := range keys {
				if len(key) > cfg.maxKeyBytes() {
					// A key past the published limit is refused before it is
					// encoded, which is what keeps a limit a caller can act on.
					continue
				}
				if err := checkKeyBytes(encoder.Encode(key)); err != nil {
					t.Errorf("%s turned a key of %d bytes into one the server would refuse: %v",
						encoding, len(key), err)
				}
			}
		})
	}
}

// TestTheEmptyKeyIsRefusedUnderEveryEncoding decides that no configuration of
// this driver accepts the empty key.
//
// It needs saying because the encoders disagree about it. Base64 leaves the
// empty key empty, which the protocol cannot express at all, and the hash turns
// it into sixty-four perfectly legal characters. A driver that validated after
// encoding would therefore accept an empty key under one encoding and refuse it
// under another, and the descriptor would be right about neither. Validation is
// of the caller's key, before the encoder sees it, so the answer is the same
// under all three and the empty-key capability is never claimed.
func TestTheEmptyKeyIsRefusedUnderEveryEncoding(t *testing.T) {
	for _, encoding := range []KeyEncoding{KeyEncodingNone, KeyEncodingBase64URL, KeyEncodingSHA256} {
		t.Run(string(encoding), func(t *testing.T) {
			h := newHarness(t, ProtocolMeta)
			store := h.open(t, WithKeyEncoding(encoding))

			if store.Descriptor().Capabilities.Has(iqkvs.CapEmptyKey) {
				t.Error("the descriptor claims the empty key")
			}
			before := len(h.server.Commands())
			if err := store.Set(t.Context(), "", []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
				t.Errorf("writing the empty key gave %v", err)
			}
			if after := len(h.server.Commands()); after != before {
				t.Errorf("the empty key reached the server as %v", h.server.Commands()[before:])
			}
		})
	}
}

// TestTheEncodedKeyLimitIsTheOneACallerCanUse decides that the published key
// limit is expressed in the caller's keys rather than in the encoded ones.
//
// A limit a caller cannot measure their own keys against is not a limit. The
// number published is therefore the largest key whose encoding still fits, and
// the test is that one byte more does not fit.
func TestTheEncodedKeyLimitIsTheOneACallerCanUse(t *testing.T) {
	cfg := Config{KeyEncoding: KeyEncodingBase64URL}
	encoder := cfg.encoder()
	limit := cfg.maxKeyBytes()

	if got := len(encoder.Encode(strings.Repeat("k", limit))); got > MaxKeyBytes {
		t.Errorf("a key at the published limit encodes to %d bytes, which the server refuses", got)
	}
	if got := len(encoder.Encode(strings.Repeat("k", limit+1))); got <= MaxKeyBytes {
		t.Errorf("a key one byte past the published limit encodes to %d bytes, which the server would accept, so the limit is lower than it needs to be", got)
	}
}

// TestThePublishedKeyLimitIsTheOneEnforced holds the number in the descriptor
// to the number the validation applies.
//
// A caller acts on the published limit and on nothing else: they size their
// keys by it, and the driver report's seventh item asks only that a key beyond it is
// refused. Both of those are satisfied by a store that publishes no limit at
// all, because a zero in iqkvs.Limits means "no known limit" and refusing a key
// beyond nothing is refusing nothing. So the published number is checked here
// against the two keys either side of it, in each encoding, which is the check
// that fails if the descriptor stops stating what this driver enforces.
func TestThePublishedKeyLimitIsTheOneEnforced(t *testing.T) {
	for _, encoding := range []KeyEncoding{KeyEncodingNone, KeyEncodingBase64URL, KeyEncodingSHA256} {
		t.Run(string(encoding), func(t *testing.T) {
			h := newHarness(t, ProtocolMeta)
			store := h.open(t, WithKeyEncoding(encoding))
			ctx := t.Context()

			limit := store.Descriptor().Limits.MaxKeyBytes
			if limit <= 0 {
				t.Fatalf("the store publishes a key limit of %d, which a caller reads as no limit at all while this driver enforces one", limit)
			}

			atTheLimit := strings.Repeat("k", limit)
			if err := store.Set(ctx, atTheLimit, []byte("v")); err != nil {
				t.Errorf("a key of exactly the published limit was refused: %v", err)
			}
			pastTheLimit := strings.Repeat("k", limit+1)
			err := store.Set(ctx, pastTheLimit, []byte("v"))
			if !errors.Is(err, iqkvs.ErrKeyTooLarge) {
				t.Errorf("a key one byte past the published limit was answered with %v", err)
			}
		})
	}
}
