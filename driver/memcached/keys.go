package memcached

import (
	"errors"

	"github.com/iqhive/iqkvs"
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
