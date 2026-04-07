package sqlite

import (
	"io/fs"
	"log/slog"
	"math"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// The defaults, chosen so that the zero Config plus a path is safe.
const (
	// DefaultTable is the table a store keeps its keys in when Config.Table
	// is empty. Its meta table is DefaultTable + "_meta".
	DefaultTable = "iqkvs"
	// DefaultLockTimeout is how long Open waits for another process to
	// release the file, bbolt's default and for bbolt's reason: a second
	// process on the file is a configuration mistake, and waiting hides it.
	DefaultLockTimeout = time.Second
	// DefaultBusyTimeout is how long a statement waits for SQLite's own
	// write lock before reporting a lock timeout.
	DefaultBusyTimeout = 5 * time.Second
	// DefaultMaxReaders bounds the reader connections.
	DefaultMaxReaders = 4
	// DefaultMaxMemory is each connection's memory, SQLite's whole heap:
	// ncruces runs every connection in a WebAssembly instance of its own
	// whose linear memory is capped here.
	DefaultMaxMemory int64 = 256 << 20
	// DefaultRecycleBytes is the largest value a connection may have handled
	// and still be pooled. WebAssembly memory grows and never shrinks, so a
	// connection that held a large value keeps that much resident until it
	// is closed.
	DefaultRecycleBytes int64 = 16 << 20
	// DefaultScanPage is the rows per scan page.
	DefaultScanPage = 256
	// DefaultScanPageBytes bounds a scan page's value bytes.
	DefaultScanPageBytes int64 = 16 << 20
	// DefaultMaxBatchOps bounds a batch's items.
	DefaultMaxBatchOps = 1000
	// DefaultMaxBatchBytes bounds a batch's bytes.
	DefaultMaxBatchBytes int64 = 64 << 20
	// DefaultTxnAttempts is Txn's attempt bound.
	DefaultTxnAttempts = 8
	// DefaultSweepBatch is how many lapsed rows one sweep statement removes.
	DefaultSweepBatch = 1000
	// DefaultFileMode keeps a created database readable only by its owner:
	// a key-value store's contents are the caller's data, and nothing here
	// knows whether they are a secret.
	DefaultFileMode fs.FileMode = 0o600
)

// The limits of the configuration.
const (
	// maxKeyBytes is the key limit this driver publishes. SQLite's own is a
	// gigabyte; a key is a B-tree key, and one this long is already a
	// mistake.
	maxKeyBytes = 65536
	// minMaxMemory is the smallest per-connection memory accepted: SQLite's
	// page cache and schema need room before any value does.
	minMaxMemory int64 = 16 << 20
	// maxMaxMemory is the largest ncruces accepts, 4 GiB of WebAssembly
	// pages.
	maxMaxMemory int64 = 4 << 30
	// valueShare is the share of a connection's memory one value may take:
	// a write holds the value bound and the record built from it, and the
	// page cache wants the rest. A value of 124 MiB was measured to panic a
	// connection with 256 MiB.
	valueShare = 8
	// pageShare is the share of a connection's memory one scan page may take.
	pageShare = 4
	// maxBusyTimeout is the longest busy timeout SQLite takes, in
	// milliseconds held in a 32-bit integer.
	maxBusyTimeout = time.Duration(math.MaxInt32) * time.Millisecond
	// maxReaders bounds MaxReaders: each reader is a WebAssembly instance
	// with its own memory.
	maxReaders = 64
)

// Config describes a SQLite store.
//
// A store is one table, and its meta table, in one database file that one
// process owns: Open takes an exclusive lock beside the file, as driver/bbolt
// does, and a second Open of the same file fails after LockTimeout.
//
//dsn:generate scheme=sqlite,sqlite+memory
type Config struct {
	// Path is the database file. Its directory must exist. Empty, with
	// Memory set, for an in-memory database.
	Path string `dsn:"@path"`

	// Memory opens an in-memory database private to this store, instead of
	// a file. The sqlite+memory scheme sets it.
	Memory bool `dsn:"-"`

	// Table names the table the store's keys live in. Empty selects
	// DefaultTable. The scope of a store is the file and this table, as a
	// bbolt store's is the file and its bucket.
	Table string `dsn:"table"`

	// Create creates the file, the table, its index and the meta row when
	// they are absent, and puts the file in WAL mode. Without it Open
	// refuses a file or a table that does not exist: the read-only diagnostics rule says
	// construction opens what exists and provisions nothing a caller did not
	// ask for.
	Create bool `dsn:"create"`

	// LockTimeout bounds the wait for another process to release the file.
	// Zero selects DefaultLockTimeout.
	LockTimeout time.Duration `dsn:"locktimeout"`

	// BusyTimeout bounds a statement's wait for SQLite's write lock. Zero
	// selects DefaultBusyTimeout.
	BusyTimeout time.Duration `dsn:"busytimeout"`

	// MaxReaders bounds the reader connections. Zero selects
	// DefaultMaxReaders. Resident memory can reach about MaxReaders times two
	// times the largest value served, below RecycleBytes.
	MaxReaders int `dsn:"readers"`

	// MaxMemory is each connection's memory in bytes. Zero selects
	// DefaultMaxMemory.
	MaxMemory int64 `dsn:"maxmemory,size"`

	// MaxValueBytes is the largest value accepted, enforced before any
	// input or output. Zero selects MaxMemory/8, which is also the most it
	// may be.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// RecycleBytes closes, rather than pools, a connection that handled a
	// value larger than this. Zero selects DefaultRecycleBytes.
	RecycleBytes int64 `dsn:"recycle,size"`

	// ScanPage is the rows per scan page when the caller sets no BatchSize.
	// Zero selects DefaultScanPage.
	ScanPage int `dsn:"scanpage"`

	// ScanPageBytes bounds a scan page's value bytes; a page always holds at
	// least one row. Zero selects DefaultScanPageBytes, and it may be at
	// most MaxMemory/4.
	ScanPageBytes int64 `dsn:"scanpagebytes,size"`

	// MaxBatchOps bounds a batch's items. Zero selects DefaultMaxBatchOps.
	MaxBatchOps int `dsn:"maxbatchops"`

	// MaxBatchBytes bounds a batch's bytes. Zero selects
	// DefaultMaxBatchBytes, and it may not be below MaxValueBytes.
	MaxBatchBytes int64 `dsn:"maxbatchbytes,size"`

	// TxnAttempts bounds Txn's attempts when the caller gives none. Zero
	// selects DefaultTxnAttempts.
	TxnAttempts int `dsn:"txnattempts"`

	// ConsistentScanTimeout bounds how long a consistent scan (ScanOptions
	// Consistent) holds its snapshot transaction and its connection; a page
	// asked for after it fails with ErrTimeout. Zero selects 30 seconds.
	ConsistentScanTimeout time.Duration `dsn:"scantimeout"`

	// SweepInterval starts a goroutine that removes lapsed rows at this
	// interval, until Close. Zero, the default, starts none: a lapsed row is
	// never served, but it stays in the file until a write reclaims its key
	// or Store.Sweep removes it, so a store that writes expiring keys and
	// never sweeps grows without bound.
	SweepInterval time.Duration `dsn:"sweepinterval"`

	// SweepBatch is how many lapsed rows one sweep statement removes; a
	// sweep runs as many as it needs, each a short write of its own. Zero
	// selects DefaultSweepBatch.
	SweepBatch int `dsn:"sweepbatch"`

	// SweepGrace is how long past its deadline a row is kept before a sweep
	// may remove it. Zero, the default, is right for one clock in one
	// process.
	SweepGrace time.Duration `dsn:"sweepgrace"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// FileMode is the permission of a database file Create makes. Zero
	// selects DefaultFileMode. The WAL file takes the database's mode; the
	// shared-memory file takes the process's umask, which ncruces does not
	// let a caller change.
	FileMode fs.FileMode `dsn:"-"`

	// Logger receives lifecycle events: opening and closing. It never
	// receives a key or a value.
	Logger *slog.Logger `dsn:"-"`

	// Clock supplies the current time, so that expiry can be tested without
	// waiting.
	Clock clock.Clock `dsn:"-"`
}

// Validate reports a configuration that cannot be used, before any input or
// output. Every refusal is ErrInvalidArgument and names the field.
func (c Config) Validate() error {
	switch {
	case c.Memory && c.Path != "":
		return invalidConfig("Path", "is set beside Memory; an in-memory database has no file")
	case !c.Memory && c.Path == "":
		return invalidConfig("Path", "is required; set Memory for an in-memory database")
	}
	if c.Table != "" {
		if err := (sqlkv.Names{Table: c.Table}).Validate(); err != nil {
			return invalidConfig("Table", "must match ^[A-Za-z_][A-Za-z0-9_]{0,46}$")
		}
	}
	switch {
	case c.LockTimeout < 0:
		return invalidConfig("LockTimeout", "is negative")
	case c.BusyTimeout < 0 || c.BusyTimeout > maxBusyTimeout:
		return invalidConfig("BusyTimeout", "is negative or longer than SQLite can wait")
	case c.MaxReaders < 0 || c.MaxReaders > maxReaders:
		return invalidConfig("MaxReaders", "must be between 0 and "+strconv.Itoa(maxReaders))
	case c.MaxMemory != 0 && (c.MaxMemory < minMaxMemory || c.MaxMemory > maxMaxMemory):
		return invalidConfig("MaxMemory", "must be between 16 MiB and 4 GiB")
	case c.MaxValueBytes < 0:
		return invalidConfig("MaxValueBytes", "is negative")
	case c.RecycleBytes < 0:
		return invalidConfig("RecycleBytes", "is negative")
	case c.ScanPage < 0:
		return invalidConfig("ScanPage", "is negative")
	case c.ScanPageBytes < 0:
		return invalidConfig("ScanPageBytes", "is negative")
	case c.MaxBatchOps < 0:
		return invalidConfig("MaxBatchOps", "is negative")
	case c.MaxBatchBytes < 0:
		return invalidConfig("MaxBatchBytes", "is negative")
	case c.TxnAttempts < 0:
		return invalidConfig("TxnAttempts", "is negative")
	case c.ConsistentScanTimeout < 0:
		return invalidConfig("ConsistentScanTimeout", "is negative")
	case c.SweepInterval < 0:
		return invalidConfig("SweepInterval", "is negative")
	case c.SweepBatch < 0:
		return invalidConfig("SweepBatch", "is negative")
	case c.SweepGrace < 0:
		return invalidConfig("SweepGrace", "is negative")
	case c.FileMode&^fs.ModePerm != 0:
		return invalidConfig("FileMode", "carries bits other than permissions")
	case c.FileMode != 0 && c.FileMode&0o600 != 0o600:
		return invalidConfig("FileMode", "does not let the owner read and write the file")
	}

	// The limits that depend on each other are checked as they will be in
	// effect, after the defaults.
	n := c.normalise()
	switch {
	case n.MaxValueBytes > n.MaxMemory/valueShare:
		return invalidConfig("MaxValueBytes", "is more than MaxMemory/8, which a connection can hold without running out of memory")
	case n.ScanPageBytes > n.MaxMemory/pageShare:
		return invalidConfig("ScanPageBytes", "is more than MaxMemory/4")
	case n.MaxBatchBytes < n.MaxValueBytes:
		return invalidConfig("MaxBatchBytes", "is below MaxValueBytes, so a batch could not carry one value")
	}
	return nil
}

// invalidConfig is a refusal of a field.
func invalidConfig(field, reason string) error {
	return driverutil.InvalidConfig(driverName, field, reason)
}

// normalise fills in the defaults. It is applied to a copy, so a caller's
// Config is never modified.
func (c Config) normalise() Config {
	if c.Table == "" {
		c.Table = DefaultTable
	}
	if c.LockTimeout == 0 {
		c.LockTimeout = DefaultLockTimeout
	}
	if c.BusyTimeout == 0 {
		c.BusyTimeout = DefaultBusyTimeout
	}
	if c.MaxReaders == 0 {
		c.MaxReaders = DefaultMaxReaders
	}
	if c.MaxMemory == 0 {
		c.MaxMemory = DefaultMaxMemory
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = c.MaxMemory / valueShare
	}
	if c.RecycleBytes == 0 {
		c.RecycleBytes = DefaultRecycleBytes
	}
	if c.ScanPage == 0 {
		c.ScanPage = DefaultScanPage
	}
	if c.ScanPageBytes == 0 {
		c.ScanPageBytes = min(DefaultScanPageBytes, c.MaxMemory/pageShare)
	}
	if c.MaxBatchOps == 0 {
		c.MaxBatchOps = DefaultMaxBatchOps
	}
	if c.MaxBatchBytes == 0 {
		c.MaxBatchBytes = max(DefaultMaxBatchBytes, c.MaxValueBytes)
	}
	if c.TxnAttempts == 0 {
		c.TxnAttempts = DefaultTxnAttempts
	}
	if c.SweepBatch == 0 {
		c.SweepBatch = DefaultSweepBatch
	}
	if c.FileMode == 0 {
		c.FileMode = DefaultFileMode
	}
	if c.Clock == nil {
		c.Clock = clock.System{}
	}
	return c
}

// String renders the configuration for a startup log. Nothing in it is a
// credential, and it is rendered field by field all the same, as every
// driver's is.
func (c Config) String() string { return driverutil.Render(c) }
