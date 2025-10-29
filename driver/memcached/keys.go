package memcached

import (
	"errors"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The reasons a key is refused, as sentinels rather than as text, so that a
// caller can tell them apart with errors.Is and a test can assert which rule
// fired without matching a sentence.
var (
	// errKeyWhitespace reports a key carrying a space, a tab or a newline.
	//
	// It is not a server rule this driver mirrors: a space is the protocol's
	// own separator and a newline ends a command, so a key carrying either
	// would be read by the server as a different command from the one this
	// driver meant to send. That is the reason it is refused here rather than
	// discovered there.
	errKeyWhitespace = errors.New("memcached: the key carries whitespace, which separates the tokens of a command")
	// errKeyControl reports a key carrying a control byte, which the protocol
	// does not define a meaning for and which servers refuse.
	errKeyControl = errors.New("memcached: the key carries a control byte")
)

// validateKey applies memcached's key rules before anything is sent.
//
// Before, not after. A key the server would refuse costs a round trip to
// discover, and a key carrying a space or a newline is worse than a refusal: it
// would be parsed as more than one token, so a command built from it is a
// different command from the one this driver meant to issue. That is the
// injection this rule prevents, and it is why the rule is in the driver rather
// than in each of the four protocol implementations.
//
// The caller's key is what is measured. An encoder makes a key longer or
// shorter on the way out, and the published limit already accounts for that,
// because a caller cannot act on a limit expressed in a form they never see.
func (s *store) validateKey(op iqkvs.Operation, key string) error {
	if err := driverutil.ValidateKey(op, driverName, key, s.desc.Limits, false); err != nil {
		return err
	}
	if s.encoder != nil {
		// The encoder's output is legal by construction: base64url uses no
		// character the protocol treats specially, and a hash is hexadecimal.
		// What the caller's key contains is then their business.
		return nil
	}
	if err := checkKeyBytes(key); err != nil {
		return driverutil.Invalid(op, driverName, err)
	}
	return nil
}

// checkKeyBytes reports whether a key is one memcached will accept, without
// reference to a configuration.
//
// It is separate from [store.validateKey] so that the rule can be fuzzed and
// asserted without a store, and so that the encoders can be checked to produce
// keys that pass it.
func checkKeyBytes(key string) error {
	if key == "" {
		return iqkvs.ErrInvalidKey
	}
	if len(key) > MaxKeyBytes {
		return iqkvs.ErrKeyTooLarge
	}
	for i := range len(key) {
		switch c := key[i]; {
		case c == ' ', c == '\t', c == '\r', c == '\n':
			return errKeyWhitespace
		case c < 0x20, c == 0x7f:
			return errKeyControl
		}
	}
	return nil
}

// encodeKey returns the key as it goes on the wire.
func (s *store) encodeKey(key string) string {
	if s.encoder == nil {
		return key
	}
	return s.encoder.Encode(key)
}

// validateValue applies the published item size limit before anything is sent.
func (s *store) validateValue(op iqkvs.Operation, value []byte) error {
	return driverutil.ValidateValue(op, driverName, value, s.desc.Limits)
}
