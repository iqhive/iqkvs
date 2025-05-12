package aead

import (
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// Options configure a transform.
type Options struct {
	// MaxDecoded is the largest value a reversal will produce. Zero means
	// [codec.MaxDecodedSize].
	//
	// It holds on the way in as well: Apply refuses a larger value with
	// [codec.ErrTooLarge], since a reversal would refuse it on every read.
	MaxDecoded int
}

// Option sets one field of [Options].
type Option func(*Options)

// WithMaxDecoded bounds what a reversal will produce. Apply refuses a larger
// value, so that nothing is written that could not be read back.
func WithMaxDecoded(n int) Option { return func(o *Options) { o.MaxDecoded = n } }

// optionsFrom applies a caller's options to the defaults.
func optionsFrom(opts []Option) Options {
	var o Options
	for _, apply := range opts {
		apply(&o)
	}
	return o
}

// limit returns the size a reversal is held to.
func (o Options) limit() int {
	if o.MaxDecoded <= 0 {
		return codec.MaxDecodedSize
	}
	return o.MaxDecoded
}

// invalid reports a configuration this package cannot honour.
//
// No caller of this ever passes key material: a message about a key names its
// identifier, which is not a secret, and never what it protects.
func invalid(what string) error {
	return fmt.Errorf("%w: aead: %s", iqkvs.ErrInvalidArgument, what)
}

// corrupt reports bytes this package could not open.
//
// Damaged, written with a key this ring does not hold, or tampered with are the
// same answer to a caller: the bytes are not something this transform can read.
// Which of the three it was is deliberately not distinguished in the message,
// because that distinction is what an attacker probing a store is measuring.
func corrupt(what string, err error) error {
	if err == nil {
		return fmt.Errorf("%w: aead: %s", iqkvs.ErrCorrupt, what)
	}
	// %v and not %w: the cause is named for a person reading the message and
	// not wrapped, so that errors.As cannot tell a caller which of the three
	// it was either.
	return fmt.Errorf("%w: aead: %s (%v)", iqkvs.ErrCorrupt, what, err) //nolint:errorlint // deliberately not wrapped; see above
}
