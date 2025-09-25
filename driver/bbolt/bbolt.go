package bbolt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	"path/filepath"
	"sync"
	"time"
)

// driverName is what appears in errors, descriptors and version tokens.
const driverName = "bbolt"

// Store is a bbolt-backed key-value store.
//
// Every operation is one bbolt transaction. bbolt allows one read-write
// transaction at a time, so every read-modify-write here — a conditional write,
// a compare-and-swap, an increment — is atomic without a lock of this package's
// own: the check and the write happen inside the same serialised transaction.
type Store struct {
	cfg    Config
	desc   iqkvs.Descriptor
	db     *bolt.DB
	bucket []byte
	path   string

	closed sync.Once
	done   chan struct{}
}

// Open creates or opens a store over a bbolt file.
//
// It takes bbolt's lock on the file, so a second Open of the same file from
// another process returns [iqkvs.ErrConflict] after Config.LockTimeout rather
// than a store that will corrupt it.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}

	path, err := filepath.Abs(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("%w: bbolt: cannot resolve the path: %w", iqkvs.ErrInvalidArgument, err)
	}

	db, err := bolt.Open(path, cfg.FileMode, &bolt.Options{
		Timeout:  cfg.LockTimeout,
		ReadOnly: cfg.ReadOnly,
		NoSync:   cfg.NoSync,
	})
	if err != nil {
		if errors.Is(err, berrors.ErrTimeout) {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName,
				fmt.Errorf("%w: bbolt: another process holds the file: %w", iqkvs.ErrConflict, err),
				driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryNever})
		}
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}

	s := &Store{cfg: cfg, db: db, bucket: []byte(cfg.Bucket), path: path, done: make(chan struct{})}

	if err := s.ensureBucket(); err != nil {
		_ = db.Close()
		return nil, err
	}
	s.desc = s.descriptor()

	if err := driverutil.HealthCheck(ctx, driverName, driverutil.HealthConfig{}, s.probe); err != nil {
		_ = db.Close()
		return nil, err
	}

	if cfg.Logger != nil {
		cfg.Logger.Info("opened a bbolt store",
			"driver", driverName, "path", path, "bucket_bytes", len(s.bucket),
			"nosync", cfg.NoSync, "read_only", cfg.ReadOnly)
	}
	return s, nil
}

// New opens a store and returns it as an [iqkvs.ManagedStore].
func New(ctx context.Context, cfg Config) (iqkvs.ManagedStore, error) {
	store, err := Open(ctx, cfg)
	if err != nil {
		// A nil *Store inside the interface would not be a nil interface.
		return nil, err
	}
	return store, nil
}

// ensureBucket finds the store's bucket, creating it only when asked to.
func (s *Store) ensureBucket() error {
	if s.cfg.CreateBucket {
		err := s.db.Update(func(tx *bolt.Tx) error {
			_, err := tx.CreateBucketIfNotExists(s.bucket)
			return err
		})
		if err != nil {
			return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
		}
		return nil
	}
	return s.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(s.bucket) == nil {
			return driverutil.Invalid(iqkvs.OpOpen, driverName,
				fmt.Errorf("%w: bbolt: the file holds no bucket of that name; set CreateBucket to create it",
					iqkvs.ErrInvalidArgument))
		}
		return nil
	})
}

// probe reads the bucket, which is the cheapest thing that fails for every
// reason a later read would.
func (s *Store) probe(context.Context) error {
	return s.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(s.bucket) == nil {
			return errors.New("bbolt: the bucket has gone")
		}
		return nil
	})
}

// Close releases the file.
func (s *Store) Close() error {
	var err error
	s.closed.Do(func() {
		close(s.done)
		err = s.db.Close()
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a bbolt store", "driver", driverName, "path", s.path)
		}
	})
	return err
}

func (s *Store) isClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Descriptor returns the store's description of itself.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Ping reports whether the file is still readable.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if err := s.probe(ctx); err != nil {
		return driverutil.Wrap(iqkvs.OpPing, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff})
	}
	return nil
}

// DB returns the bbolt database this store reads and writes. It is the native
// escape hatch: a caller who writes through it bypasses the envelope every
// value here is stored in, and this store will refuse such a value as corrupt.
func (s *Store) DB() *bolt.DB { return s.db }

// Unwrap returns the same database as DB, typed as any for callers reaching for
// the escape hatch through an interface.
func (s *Store) Unwrap() any { return s.db }

// check is the guard every operation runs first.
func (s *Store) check(ctx context.Context, op iqkvs.Operation) error {
	if s.isClosed() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

// checkWrite additionally refuses a store opened read-only.
func (s *Store) checkWrite(ctx context.Context, op iqkvs.Operation) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	if s.cfg.ReadOnly {
		return fmt.Errorf("%w: bbolt: the store was opened read-only", driverutil.Unsupported(op, driverName))
	}
	return nil
}

// validateKey applies the store's limits. bbolt has no empty key, so the empty
// string is refused here rather than by bbolt after the transaction has begun.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.limits(), false)
}

func (s *Store) limits() iqkvs.Limits {
	return iqkvs.Limits{MaxKeyBytes: maxKeyBytes, MaxValueBytes: int(s.cfg.MaxValueBytes)}
}

func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	if err := driverutil.ValidateValue(op, driverName, value, s.limits()); err != nil {
		return err
	}
	if ttl < 0 {
		return driverutil.Invalid(op, driverName,
			fmt.Errorf("%w: bbolt: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return nil
}

func (s *Store) now() time.Time { return s.cfg.Clock.Now() }

// view runs fn in a read transaction and classifies what bbolt returns.
func (s *Store) view(op iqkvs.Operation, fn func(b *bolt.Bucket) error) error {
	err := s.db.View(func(tx *bolt.Tx) error { return fn(tx.Bucket(s.bucket)) })
	return s.classify(op, err)
}

// update runs fn in the one read-write transaction.
func (s *Store) update(op iqkvs.Operation, fn func(b *bolt.Bucket) error) error {
	err := s.db.Update(func(tx *bolt.Tx) error { return fn(tx.Bucket(s.bucket)) })
	return s.classify(op, err)
}

// classify turns what a transaction returned into a portable error. An error
// this package already built passes through, and bbolt's own are wrapped with
// their cause preserved for errors.As.
func (s *Store) classify(op iqkvs.Operation, err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		return err
	}
	if errors.Is(err, iqkvs.ErrCorrupt) {
		return driverutil.Wrap(op, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}
	if errors.Is(err, berrors.ErrDatabaseNotOpen) {
		return driverutil.Closed(op, driverName)
	}
	// A failed commit is a write whose outcome bbolt reports as rolled back,
	// so it is not ambiguous: bbolt either wrote the meta page or it did not.
	return driverutil.Wrap(op, driverName, err,
		driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: false})
}

// load reads a live record. An expired record is a miss, and a value that is
// not an envelope is corruption rather than a value, because serving bytes this
// driver did not write would hand the caller something nobody meant.
//
// The record's value aliases bbolt's page and is valid only inside the
// transaction; a caller copies it before returning.
func (s *Store) load(b *bolt.Bucket, key []byte, now time.Time) (envelope.Record, bool, error) {
	raw := b.Get(key)
	if raw == nil {
		return envelope.Record{}, false, nil
	}
	rec, err := envelope.Decode(raw)
	if err != nil {
		return envelope.Record{}, false, err
	}
	if !rec.Live(now) {
		return envelope.Record{}, false, nil
	}
	return rec, true, nil
}

// store writes a record.
func (s *Store) store(b *bolt.Bucket, key []byte, rec envelope.Record) error {
	return b.Put(key, envelope.Encode(rec))
}

// next builds the record a write produces. A key being created takes its birth
// from the bucket's sequence, which bbolt persists in the same transaction, so
// a birth is never issued twice even across a crash.
func (s *Store) next(b *bolt.Bucket, prev envelope.Record, found bool, value []byte,
	o iqkvs.WriteOptions, now time.Time,
) (envelope.Record, error) {
	var expires bool
	var expiresAt int64
	switch {
	case o.TTL > 0:
		expires, expiresAt = true, envelope.ExpiryFor(now, o.TTL)
	case o.PreserveTTL && found:
		expires, expiresAt = prev.Expires, prev.ExpiresAt
	}
	return envelope.Next(prev, found, value, expires, expiresAt, b.NextSequence)
}

// clone copies bytes out of a transaction. An empty value comes back as an
// empty non-nil slice, because nil is how a miss looks.
func clone(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return bytes.Clone(b)
}

// versionOf builds the opaque token for a record.
func versionOf(rec envelope.Record) iqkvs.Version {
	return iqkvs.Version{Driver: driverName, Token: rec.Token()}
}

// checkVersion rejects a token from another driver.
func (s *Store) checkVersion(op iqkvs.Operation, v iqkvs.Version) error {
	if v.IsZero() {
		return nil
	}
	if v.Driver != driverName || len(v.Token) != envelope.TokenSize {
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: bbolt: the version was produced by %q", iqkvs.ErrInvalidVersion, v.Driver),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return nil
}

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "bbolt"

// OpenDSN creates a store from a connection string such as
// bbolt:///var/lib/app/data.db?bucket=cache&create=true.
//
// On Windows an absolute path is written with its drive after the third
// slash, as in bbolt:///C:/data/app.db; see [ConfigFromDSN].
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	store, err := Open(ctx, cfg)
	if err != nil {
		// Open returns a *Store, and returning its nil one as it stands would
		// put a nil pointer inside an iqkvs.Store that is not itself nil,
		// which a caller's `if store != nil` on a failure path reads as a
		// store to close.
		return nil, err
	}
	return store, nil
}

// ConfigFromDSN builds a configuration from a connection string, so that a
// caller can read one, adjust the result and then open the store.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	// A host in a bbolt connection string is either a relative path's first
	// segment, as in bbolt://./data.db, or a mistake, for the reason
	// driver/file gives for the same shape.
	if len(u.Hosts) > 0 {
		switch u.Hosts[0] {
		case ".", "..":
			cfg.Path = u.Hosts[0] + cfg.Path
		case "":
		default:
			return Config{}, fmt.Errorf(
				"%w: bbolt: the connection string names a host; a bbolt store is a local file, so write bbolt:///path for an absolute path or bbolt://./path for a relative one",
				iqkvs.ErrInvalidArgument)
		}
	}
	// A path that begins with a drive, which is what an absolute path is on
	// Windows, can only follow the slash that ends a URL's authority, so
	// bbolt:///C:/data/app.db arrives as /C:/data/app.db. That slash is
	// dropped where the rest begins with a volume name, for the reason
	// driver/file gives for the same shape: kept, it names a directory called
	// "C:" under the root of the current drive, which Windows cannot create.
	// Only Windows paths have a volume name, so everywhere else
	// /C:/data/app.db is still the file it names.
	if len(cfg.Path) > 1 && cfg.Path[0] == '/' && filepath.VolumeName(cfg.Path[1:]) != "" {
		cfg.Path = cfg.Path[1:]
	}
	if cfg.Path == "" {
		return Config{}, fmt.Errorf("%w: bbolt: the connection string names no file", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
