package bbolt

import (
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
)

// The defaults, chosen so that the zero Config plus a path is safe.
const (
	// DefaultBucket is the bucket a store keeps its keys in when Config.Bucket
	// is empty.
	DefaultBucket = "iqkvs"
	// DefaultLockTimeout is how long Open waits for another process to release
	// the file before refusing. It is short on purpose: a second process
	// holding the file is a configuration mistake, and waiting for it hides the
	// mistake rather than reporting it.
	DefaultLockTimeout = time.Second
	// DefaultFileMode keeps the data readable only by its owner, because a
	// key-value store's contents are the caller's data and nothing here knows
	// whether it is a secret.
	DefaultFileMode fs.FileMode = 0o600
)

// The format's own limits. bbolt refuses a key longer than 32 KiB and an empty
// key outright; a value's limit is its own, far above anything this driver
// should be handed, and the default below is what the descriptor publishes.
const (
	maxKeyBytes          = 32768
	defaultMaxValueBytes = 64 << 20
	maxValueBytes        = (1 << 31) - 2 - 25
)

// Config describes a bbolt-backed store.
//
//dsn:generate scheme=bbolt
type Config struct {
	// Path is the database file. It is created if absent, and its directory
	// must exist.
	Path string `dsn:"@path"`

	// Bucket names the bucket the store's keys live in. Empty selects
	// DefaultBucket.
	//
	// A bbolt file can hold many buckets, and a store owns exactly one of
	// them: Clear empties that bucket and nothing else, and a key written by
	// another program into another bucket is invisible here.
	Bucket string `dsn:"bucket"`

	// CreateBucket creates the bucket when it does not exist. Without it, Open
	// refuses a file that does not already hold the bucket.
	//
	// It is off by default because the read-only diagnostics rule says construction opens what
	// exists and provisions nothing a caller did not ask for. A new file has
	// no bucket, so a program creating its own store sets this once.
	CreateBucket bool `dsn:"create"`

	// NoSync skips the fsync after each commit.
	//
	// It changes what a crash costs, and the descriptor says so: with it off,
	// a write that returned has reached the disk; with it on, it has reached
	// the operating system and a power loss can lose it. bbolt's own
	// documentation adds that a crash with NoSync on can corrupt the file,
	// which is the stronger reason it is off by default.
	NoSync bool `dsn:"nosync"`

	// ReadOnly opens the file with a shared lock and refuses every write.
	ReadOnly bool `dsn:"readonly"`

	// LockTimeout bounds the wait for another process to release the file.
	// Zero selects DefaultLockTimeout.
	LockTimeout time.Duration `dsn:"locktimeout"`

	// MaxValueBytes is the largest value accepted. Zero selects a default of
	// sixty-four mebibytes, which is what the descriptor publishes.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// FileMode is the permission for a created file.
	FileMode fs.FileMode `dsn:"-"`

	// Logger receives lifecycle events: opening and closing. It never receives
	// a key or a value.
	Logger *slog.Logger `dsn:"-"`

	// Clock supplies the current time, so that expiry can be tested without
	// waiting.
	Clock clock.Clock `dsn:"-"`
}

// Validate reports a configuration that cannot be used.
func (c Config) Validate() error {
	if c.Path == "" {
		return fmt.Errorf("%w: bbolt: Path is required", iqkvs.ErrInvalidArgument)
	}
	if len(c.Bucket) > maxKeyBytes {
		return fmt.Errorf("%w: bbolt: a bucket name is at most %d bytes", iqkvs.ErrInvalidArgument, maxKeyBytes)
	}
	if c.LockTimeout < 0 {
		return fmt.Errorf("%w: bbolt: LockTimeout is %v", iqkvs.ErrInvalidArgument, c.LockTimeout)
	}
	if c.MaxValueBytes < 0 || c.MaxValueBytes > maxValueBytes {
		return fmt.Errorf("%w: bbolt: MaxValueBytes is %d; bbolt holds at most %d",
			iqkvs.ErrInvalidArgument, c.MaxValueBytes, maxValueBytes)
	}
	if c.ReadOnly && c.CreateBucket {
		return fmt.Errorf("%w: bbolt: CreateBucket has no meaning with ReadOnly, which writes nothing",
			iqkvs.ErrInvalidArgument)
	}
	if c.ReadOnly && c.NoSync {
		return fmt.Errorf("%w: bbolt: NoSync has no meaning with ReadOnly, which writes nothing",
			iqkvs.ErrInvalidArgument)
	}
	return nil
}

// normalise fills in the defaults. It is applied to a copy, so a caller's
// Config is never modified.
func (c Config) normalise() Config {
	if c.Bucket == "" {
		c.Bucket = DefaultBucket
	}
	if c.LockTimeout == 0 {
		c.LockTimeout = DefaultLockTimeout
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = defaultMaxValueBytes
	}
	if c.FileMode == 0 {
		c.FileMode = DefaultFileMode
	}
	if c.Clock == nil {
		c.Clock = clock.System{}
	}
	return c
}
