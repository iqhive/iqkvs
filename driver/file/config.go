package file

import (
	"context"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/clock"
	"io/fs"
	"log/slog"
)

// The defaults, chosen so that the zero Config plus a directory is safe.
const (
	// DefaultFanout spreads a million keys over 65 536 directories, which
	// keeps every directory small enough that listing one is cheap on every
	// filesystem this runs on.
	DefaultFanout = 2
	// MaxFanout is three levels, or sixteen million directories. Beyond that
	// the directories cost more than they save.
	MaxFanout = 3
	// DefaultDirMode and DefaultFileMode keep the data readable only by its
	// owner, because a key-value store's contents are the caller's data and
	// nothing here knows whether it is a secret.
	DefaultDirMode  fs.FileMode = 0o700
	DefaultFileMode fs.FileMode = 0o600
)

// Config describes a file-backed store.
//
//dsn:generate scheme=file
type Config struct {
	// Dir is the directory holding the data. It is created if absent.
	Dir string `dsn:"@path"`

	// Fanout is how many levels of two-character subdirectories the digests
	// are spread over, from 0 to 3.
	Fanout int `dsn:"fanout"`

	// Sync fsyncs each write and its directory before returning.
	//
	// It defaults to true, and turning it off changes what a crash costs: with
	// it, a write that returned has reached the disk; without it, a write that
	// returned has reached the operating system, and a power loss can lose it.
	// It never leaves a half-written value either way, because the rename is
	// atomic regardless. The descriptor reports which of the two you have.
	Sync *bool `dsn:"sync"`

	// Ordered makes enumeration order deterministic by sorting each directory
	// listing. It is digest order, not key order.
	Ordered bool `dsn:"ordered"`

	// BreakStaleLock removes a lock file left behind by a process that died.
	//
	// On systems with advisory file locking this is unnecessary and ignored:
	// the lock is released by the kernel when the process ends. Elsewhere the
	// lock is a file whose existence is the lock, and a crash leaves it
	// behind. Setting this makes the store take it anyway, which is right for
	// a single-process tool and wrong wherever two processes might race.
	BreakStaleLock bool `dsn:"breakstalelock"`

	// ReadOnly opens an existing directory without taking the write lock and
	// refuses every write.
	ReadOnly bool `dsn:"readonly"`

	// MaxKeyBytes is the longest key accepted. Zero leaves the format's limit.
	MaxKeyBytes int `dsn:"maxkey"`
	// MaxValueBytes is the largest value accepted. Zero leaves the format's
	// limit.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// DirMode and FileMode are the permissions for created directories and
	// files.
	DirMode  fs.FileMode `dsn:"-"`
	FileMode fs.FileMode `dsn:"-"`

	// Logger receives lifecycle events: opening, the lock, and closing. It
	// never receives a key or a value.
	Logger *slog.Logger `dsn:"-"`

	// Clock supplies the current time, so that expiry can be tested without
	// waiting.
	Clock clock.Clock `dsn:"-"`
}

// syncing reports the configured durability, defaulting to fsync.
func (c Config) syncing() bool { return c.Sync == nil || *c.Sync }

// Validate reports a configuration that cannot be used.
//
// It is exported because a caller assembling a Config from its own settings
// deserves the error before the store is opened, rather than a failure on the
// first write.
func (c Config) Validate() error {
	if c.Dir == "" {
		return fmt.Errorf("%w: file: Dir is required", iqkvs.ErrInvalidArgument)
	}
	if c.Fanout < FlatFanout || c.Fanout > MaxFanout {
		return fmt.Errorf("%w: file: Fanout is %d; it must be between %d (flat) and %d",
			iqkvs.ErrInvalidArgument, c.Fanout, FlatFanout, MaxFanout)
	}
	if c.MaxKeyBytes < 0 || c.MaxKeyBytes > maxKeyBytes {
		return fmt.Errorf("%w: file: MaxKeyBytes is %d; the format holds at most %d",
			iqkvs.ErrInvalidArgument, c.MaxKeyBytes, maxKeyBytes)
	}
	if c.MaxValueBytes < 0 || c.MaxValueBytes > maxValueBytes {
		return fmt.Errorf("%w: file: MaxValueBytes is %d; the format holds at most %d",
			iqkvs.ErrInvalidArgument, c.MaxValueBytes, maxValueBytes)
	}
	if c.ReadOnly && c.BreakStaleLock {
		return fmt.Errorf("%w: file: BreakStaleLock has no meaning with ReadOnly, which takes no lock",
			iqkvs.ErrInvalidArgument)
	}
	return nil
}

// normalise fills in the defaults and converts FlatFanout to its level count.
// It is applied to a copy, so a caller's Config is never modified.
func (c Config) normalise() Config {
	switch c.Fanout {
	case 0:
		c.Fanout = DefaultFanout
	case FlatFanout:
		c.Fanout = 0
	}
	if c.DirMode == 0 {
		c.DirMode = DefaultDirMode
	}
	if c.FileMode == 0 {
		c.FileMode = DefaultFileMode
	}
	if c.MaxKeyBytes == 0 {
		c.MaxKeyBytes = maxKeyBytes
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = maxValueBytes
	}
	if c.Clock == nil {
		c.Clock = clock.System{}
	}
	return c
}

// FlatFanout puts every file directly in the directory, with no
// subdirectories.
//
// It is spelled out rather than written as zero because a zero field is
// indistinguishable from one nobody set, and defaulting a deliberate "no
// fan-out" to two levels would silently change where the data goes.
const FlatFanout = -1

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "file"

// OpenDSN creates a store from a connection string.
//
// The path is taken as written, so file:///var/lib/kv is absolute and
// file://./data is relative to the working directory.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	return Open(ctx, cfg)
}

// ConfigFromDSN builds a configuration from a connection string.
//
// It is exported so that a caller can read a string, adjust the result, and
// then open the store, without the parsing and the opening being one step they
// cannot get between.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	// A host in a file connection string is either a relative path's first
	// segment, as in file://./data, or a mistake. Joining it to the path is
	// what the caller meant in the first case and wrong in the second, so the
	// first is accepted by name and the rest is refused.
	if len(u.Hosts) > 0 {
		switch u.Hosts[0] {
		case ".", "..":
			cfg.Dir = u.Hosts[0] + cfg.Dir
		case "":
		default:
			return Config{}, fmt.Errorf(
				"%w: file: %q names a host; a file store is a local directory, so write file:///%s for an absolute path or file://./%s for a relative one",
				iqkvs.ErrInvalidArgument, u.Hosts[0], u.Hosts[0], u.Hosts[0])
		}
	}
	if cfg.Dir == "" {
		return Config{}, fmt.Errorf("%w: file: the connection string names no directory",
			iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry.
//
// Drivers do not register themselves at initialisation: a program that imports
// a driver has not thereby asked for it to be reachable by string, and a
// package whose import has an effect is a package that cannot be removed
// safely. The register subpackage exists for callers who do want that.
func Register(r *dsn.Registry) error { return r.Register(Scheme, OpenDSN) }
