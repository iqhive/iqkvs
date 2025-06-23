package compress

import (
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
)

// Options configure a transform.
//
// The zero value is the default every constructor takes: the library's own
// compression level, and [codec.MaxDecodedSize] as the most a value may expand
// to.
type Options struct {
	// MaxDecoded is the largest value a reversal will produce. Zero means
	// [codec.MaxDecodedSize].
	//
	// It is a caller's number rather than a library's, because the only thing
	// that knows how large a value should be is the program that wrote it. A
	// store holding session records of a few kilobytes says so, and a value
	// claiming to expand to a gigabyte is then refused rather than allocated.
	//
	// It holds on the way in as well: Apply refuses a value larger than this
	// with [codec.ErrTooLarge], since a reversal would refuse it on every read.
	MaxDecoded int

	// Level is the compression level, in the units of whichever library the
	// transform is built on. Zero means that library's default.
	Level int
}

// Option sets one field of [Options].
type Option func(*Options)

// WithMaxDecoded bounds what a reversal will produce. Apply refuses a larger
// value, so that nothing is written that could not be read back.
func WithMaxDecoded(n int) Option { return func(o *Options) { o.MaxDecoded = n } }

// WithLevel sets the compression level.
func WithLevel(n int) Option { return func(o *Options) { o.Level = n } }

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
func invalid(what string) error {
	return fmt.Errorf("%w: compress: %s", iqkvs.ErrInvalidArgument, what)
}

// corrupt reports bytes a transform could not reverse.
//
// It wraps [iqkvs.ErrCorrupt] because that is what the bytes are from the
// caller's side, whether they were damaged, written by another program, or
// written by an earlier version of this one with a different transform.
//
// err, where there is one, is the library's, and it is wrapped without being
// quoted: keys and values never appear in error text, and the libraries quote
// what they read, LZ4 the checksum a frame stores beside the one its content
// hashes to and zstd the symbols it decoded. errors.Is and errors.As see it as
// they did.
func corrupt(what string, err error) error {
	if err == nil {
		return fmt.Errorf("%w: compress: %s", iqkvs.ErrCorrupt, what)
	}
	return &quiet{text: iqkvs.ErrCorrupt.Error() + ": compress: " + what, wraps: [2]error{iqkvs.ErrCorrupt, err}}
}

// quiet is a failure whose text names its kind and quotes nothing of the value,
// and which unwraps to that kind and to the library's error it stands for.
type quiet struct {
	text  string
	wraps [2]error
}

func (e *quiet) Error() string   { return e.text }
func (e *quiet) Unwrap() []error { return e.wraps[:] }
