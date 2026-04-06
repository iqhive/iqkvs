package pebble

import (
	"fmt"
	"log/slog"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
)

// The format's limits as this driver publishes them. Pebble itself accepts
// larger keys and values than these; a store that published Pebble's own
// limits would be promising that a value of hundreds of megabytes is an
// ordinary thing to write into an LSM tree, which it is not.
const (
	defaultMaxKeyBytes   = 64 << 10
	defaultMaxValueBytes = 64 << 20
	maxValueBytes        = 1 << 30
)

// Config describes a Pebble-backed store.
//
//dsn:generate scheme=pebble
type Config struct {
	// Dir is the Pebble directory. It is created if absent, unless ReadOnly
	// is set.
	Dir string `dsn:"@path"`

	// NoSync skips the fsync of the write-ahead log after each write.
	//
	// It changes what a crash costs, and the descriptor says so: with it off,
	// a write that returned has reached the disk; with it on, it has reached
	// the operating system, and a power loss can lose the most recent writes.
	// Unlike bbolt's setting of the same name it never corrupts the store:
	// Pebble replays its log to the last complete record either way.
	NoSync bool `dsn:"nosync"`

	// ReadOnly opens the directory without writing and refuses every write.
	ReadOnly bool `dsn:"readonly"`

	// MaxKeyBytes and MaxValueBytes are the published limits. Zero selects
	// sixty-four kibibytes and sixty-four mebibytes.
	MaxKeyBytes   int   `dsn:"maxkey"`
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// Logger receives lifecycle events, and Pebble's own warnings as their
	// format strings without their arguments, because an argument is the one
	// place a key could reach a log line. It never receives a key or a value.
	Logger *slog.Logger `dsn:"-"`

	// Clock supplies the current time, so that expiry can be tested without
	// waiting.
	Clock clock.Clock `dsn:"-"`
}

// Validate reports a configuration that cannot be used.
func (c Config) Validate() error {
	if c.Dir == "" {
		return fmt.Errorf("%w: pebble: Dir is required", iqkvs.ErrInvalidArgument)
	}
	if c.MaxKeyBytes < 0 || c.MaxKeyBytes > defaultMaxKeyBytes {
		return fmt.Errorf("%w: pebble: MaxKeyBytes is %d; this driver accepts at most %d",
			iqkvs.ErrInvalidArgument, c.MaxKeyBytes, defaultMaxKeyBytes)
	}
	if c.MaxValueBytes < 0 || c.MaxValueBytes > maxValueBytes {
		return fmt.Errorf("%w: pebble: MaxValueBytes is %d; this driver accepts at most %d",
			iqkvs.ErrInvalidArgument, c.MaxValueBytes, maxValueBytes)
	}
	if c.ReadOnly && c.NoSync {
		return fmt.Errorf("%w: pebble: NoSync has no meaning with ReadOnly, which writes nothing",
			iqkvs.ErrInvalidArgument)
	}
	return nil
}

func (c Config) normalise() Config {
	if c.MaxKeyBytes == 0 {
		c.MaxKeyBytes = defaultMaxKeyBytes
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = defaultMaxValueBytes
	}
	if c.Clock == nil {
		c.Clock = clock.System{}
	}
	return c
}
