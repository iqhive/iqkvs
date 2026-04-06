package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	pdb "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/envelope"
	"hash/maphash"
	"io"
	"log/slog"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"time"
)

// driverName is what appears in errors, descriptors and version tokens.
const driverName = "pebble"

// The key layout. Every key a caller writes is stored under dataPrefix, and the
// driver's own records under metaPrefix, so that the caller's keyspace can be
// any bytes at all — including bytes that look like the driver's — and a scan,
// a Clear or a DeletePrefix over it can never reach a record that is not the
// caller's.
const (
	dataPrefix byte = 'd'
	metaPrefix byte = 'm'
)

// birthKey is the one record the driver keeps for itself: the high-water mark
// of the births it has reserved.
func birthKey() []byte { return []byte{metaPrefix, 'b', 'i', 'r', 't', 'h'} }

// birthBlock is how many births one reservation covers.
//
// A birth has to be unique for the life of the directory, across restarts and
// across crashes, or a version token from a deleted key could match the key
// written again. Writing the counter with every creation would put a synced
// write of one hot key on every Create; reserving a block and writing only its
// end means one such write per thousand creations, and a crash wastes at most
// what was left of a block rather than reissuing any of it.
const birthBlock = 1024

// stripes is how many locks guard read-modify-write sequences.
//
// Pebble has no transaction, so a compare-and-swap is a read and a batch
// commit, and two of those on one key must not interleave. A lock is honest
// here and would not be over a remote store, because Pebble takes a lock on its
// directory: no other process can write while this one holds it, so a lock in
// this process is a lock on every writer there is.
const stripes = 256

// Store is a Pebble-backed key-value store.
type Store struct {
	cfg  Config
	desc iqkvs.Descriptor
	db   *pdb.DB
	// fsCloser stops the disk-health checker of the filesystem db runs on,
	// which db's own Close does not.
	fsCloser io.Closer
	dir      string
	wo       *pdb.WriteOptions

	mu   [stripes]sync.Mutex
	seed maphash.Seed

	birthMu   sync.Mutex
	birthNext uint64
	birthEnd  uint64

	// life orders every call into Pebble against Close. Pebble requires that
	// nothing else is running when its database closes and panics on a call
	// after, so an operation holds the read side for as long as it is inside
	// Pebble and Close takes the write side. No operation holds it while the
	// caller's code runs, except View's callback, which is documented.
	life sync.RWMutex

	// snaps holds the Pebble snapshots scans and Snapshot have open, so that
	// Close can release those nobody else will.
	snapsMu sync.Mutex
	snaps   map[*pdb.Snapshot]struct{}

	closed sync.Once
	done   chan struct{}
}

// Open creates or opens a store in a directory. Pebble locks the directory, so
// a second Open from another process fails rather than corrupting it.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("%w: pebble: cannot resolve the directory: %w", iqkvs.ErrInvalidArgument, err)
	}

	// Given no filesystem, Pebble wraps the default one in a disk-health
	// checker that only a database's Close stops. An Open that is not
	// read-only starts the checker's goroutine when it creates the directory,
	// its first change to the filesystem, so one that failed there or later
	// would leave the goroutine running. The store builds the same
	// filesystem itself, with the same threshold and a slow-disk report that
	// does nothing, as Pebble's default listener's does, and stops the
	// checker itself: wherever Open fails after this point, and in Close.
	fs, fsCloser := vfs.WithDiskHealthChecks(vfs.Default, 5*time.Second, nil, func(vfs.DiskSlowInfo) {})
	db, err := pdb.Open(dir, &pdb.Options{
		FS:               fs,
		ReadOnly:         cfg.ReadOnly,
		ErrorIfNotExists: cfg.ReadOnly,
		Logger:           quietLogger{log: cfg.Logger},
	})
	if err != nil {
		_ = fsCloser.Close()
		if isLocked(err) {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName,
				fmt.Errorf("%w: pebble: another process holds the directory", iqkvs.ErrConflict),
				driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryNever})
		}
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}

	s := &Store{
		cfg: cfg, db: db, fsCloser: fsCloser, dir: dir, done: make(chan struct{}), seed: maphash.MakeSeed(), wo: pdb.Sync,
		snaps: map[*pdb.Snapshot]struct{}{},
	}
	if cfg.NoSync {
		s.wo = pdb.NoSync
	}
	if !cfg.ReadOnly {
		if err := s.reserveBirths(); err != nil {
			_ = db.Close()
			_ = fsCloser.Close()
			return nil, err
		}
	}
	s.desc = s.descriptor()

	if err := driverutil.HealthCheck(ctx, driverName, driverutil.HealthConfig{}, s.probe); err != nil {
		_ = db.Close()
		_ = fsCloser.Close()
		return nil, err
	}
	if cfg.Logger != nil {
		cfg.Logger.Info("opened a pebble store", "driver", driverName, "dir", dir,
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

// errorSharingViolation is Windows' ERROR_SHARING_VIOLATION, written out
// because package syscall does not name it. Pebble takes the directory's lock
// on Windows by creating its LOCK file with no sharing, so a directory another
// handle holds fails with this, whose text is "The process cannot access the
// file because it is being used by another process." and mentions no lock.
const errorSharingViolation = syscall.Errno(32)

// samePlaceRefusal is the text of Pebble's refusal of a second lock taken
// from inside the process that holds the first, before it asks the system.
const samePlaceRefusal = "lock held by current process"

// isLocked reports whether Open failed because the directory is held.
func isLocked(err error) bool { return lockedOn(runtime.GOOS, err) }

// lockedOn is [isLocked] for a named platform, so that what Windows reports
// can be read on a machine that is not running it.
//
// The error itself is read, not the chain under it. Pebble's Open returns its
// lock's failure as it is and wraps its other failures, so a bare system error
// here is the lock's: a creation of the LOCK file that failed comes wrapped in
// an *fs.PathError and is not a held directory, and a sharing violation from
// an antivirus scanner holding some other file, later in Open, comes wrapped
// too and is not taken for one either. Elsewhere than Windows the lock is
// fcntl's F_SETLK, which refuses a lock another process holds with EAGAIN or
// EACCES. Reading the text, as this did, matched only the same-process
// refusal, so a second process was told unavailable rather than conflict on
// every platform, and Windows' sharing violation, which says no word about a
// lock, the same.
func lockedOn(goos string, err error) bool {
	if err.Error() == samePlaceRefusal {
		return true
	}
	errno, ok := err.(syscall.Errno) //nolint:errorlint // deliberate: only the lock's own failure, which Pebble returns unwrapped, is a held directory
	if !ok {
		return false
	}
	if goos == "windows" {
		return errno == errorSharingViolation
	}
	return errno == syscall.EAGAIN || errno == syscall.EACCES
}

// reserveBirths writes the end of the next block of births and starts handing
// them out from where the last reservation ended. It is a synced write whatever
// NoSync says, because a reservation that did not survive a crash would let the
// next open reissue births that were already used.
func (s *Store) reserveBirths() error {
	start := uint64(1)
	value, closer, err := s.db.Get(birthKey())
	switch {
	case err == nil:
		if len(value) != 8 {
			_ = closer.Close()
			return driverutil.Wrap(iqkvs.OpOpen, driverName,
				fmt.Errorf("%w: pebble: the birth record is %d bytes", iqkvs.ErrCorrupt, len(value)),
				driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
		}
		start = binary.BigEndian.Uint64(value)
		_ = closer.Close()
	case errors.Is(err, pdb.ErrNotFound):
	default:
		return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	end := start + birthBlock
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], end)
	if err := s.db.Set(birthKey(), buf[:], pdb.Sync); err != nil {
		return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	s.birthNext, s.birthEnd = start, end
	return nil
}

// nextBirth hands out one birth, reserving another block when this one is used.
func (s *Store) nextBirth() (uint64, error) {
	s.birthMu.Lock()
	defer s.birthMu.Unlock()
	if s.birthNext >= s.birthEnd {
		if err := s.reserveBirths(); err != nil {
			return 0, err
		}
	}
	b := s.birthNext
	s.birthNext++
	return b, nil
}

func (s *Store) probe(context.Context) error {
	_, closer, err := s.db.Get(birthKey())
	if err == nil {
		return closer.Close()
	}
	if errors.Is(err, pdb.ErrNotFound) {
		return nil
	}
	return err
}

// Close releases the directory. It waits for every operation that is inside
// Pebble to leave, releases the snapshots that open scans and Snapshots hold,
// and closes the database; a scan still being iterated returns ErrClosed at
// its next page, and a Snapshot returns it from every call. Close must not be
// called from inside a View callback, which holds the store open.
func (s *Store) Close() error {
	var err error
	s.closed.Do(func() {
		close(s.done)
		s.life.Lock()
		defer s.life.Unlock()
		s.snapsMu.Lock()
		for snap := range s.snaps {
			err = errors.Join(err, snap.Close())
		}
		clear(s.snaps)
		s.snapsMu.Unlock()
		if cerr := s.db.Close(); cerr != nil {
			err = errors.Join(err, cerr)
		}
		_ = s.fsCloser.Close()
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a pebble store", "driver", driverName, "dir", s.dir)
		}
	})
	if err != nil {
		return driverutil.Wrap(iqkvs.OpClose, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}

// snapshot opens a Pebble snapshot the store will release on Close if its
// holder has not.
func (s *Store) snapshot(op iqkvs.Operation) (*pdb.Snapshot, error) {
	if err := s.enter(context.Background(), op); err != nil {
		return nil, err
	}
	defer s.leave()
	snap := s.db.NewSnapshot()
	s.snapsMu.Lock()
	s.snaps[snap] = struct{}{}
	s.snapsMu.Unlock()
	return snap, nil
}

// release closes a snapshot from snapshot, unless Close already has.
func (s *Store) release(snap *pdb.Snapshot) {
	s.life.RLock()
	defer s.life.RUnlock()
	s.snapsMu.Lock()
	_, open := s.snaps[snap]
	delete(s.snaps, snap)
	s.snapsMu.Unlock()
	if open {
		_ = snap.Close()
	}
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

// Ping reports whether the store can still be read.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.enter(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	defer s.leave()
	if err := s.probe(ctx); err != nil {
		return driverutil.Wrap(iqkvs.OpPing, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff})
	}
	return nil
}

// DB returns the Pebble database. It is the native escape hatch: every key
// this store writes is prefixed and every value is in an envelope, so a caller
// reading through it sees neither the caller's keys nor the caller's values as
// written, and one writing through it writes something this store refuses.
func (s *Store) DB() *pdb.DB { return s.db }

// Unwrap returns the same database as DB, typed as any.
func (s *Store) Unwrap() any { return s.db }

// precheck refuses an operation on a closed store or a finished context,
// without entering the store. It is for operations that enter it later, a page
// at a time.
func (s *Store) precheck(ctx context.Context, op iqkvs.Operation) error {
	if s.isClosed() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

// enter admits an operation into Pebble, which it must leave with leave. It
// returns an error, and leaves nothing to release, on a closed store or a
// finished context.
func (s *Store) enter(ctx context.Context, op iqkvs.Operation) error {
	s.life.RLock()
	if err := s.precheck(ctx, op); err != nil {
		s.life.RUnlock()
		return err
	}
	return nil
}

// leave ends what enter began.
func (s *Store) leave() { s.life.RUnlock() }

// enterWrite is enter for an operation that writes.
func (s *Store) enterWrite(ctx context.Context, op iqkvs.Operation) error {
	if s.cfg.ReadOnly {
		if err := s.precheck(ctx, op); err != nil {
			return err
		}
		return fmt.Errorf("%w: pebble: the store was opened read-only", driverutil.Unsupported(op, driverName))
	}
	return s.enter(ctx, op)
}

func (s *Store) limits() iqkvs.Limits {
	return iqkvs.Limits{MaxKeyBytes: s.cfg.MaxKeyBytes, MaxValueBytes: int(s.cfg.MaxValueBytes)}
}

// validateKey applies the limits. The empty key is allowed: every stored key
// carries the data prefix, so the empty caller key is a one-byte Pebble key.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.limits(), true)
}

func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte, ttl time.Duration) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	if err := driverutil.ValidateValue(op, driverName, value, s.limits()); err != nil {
		return err
	}
	if ttl < 0 {
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: pebble: the expiry is %v", iqkvs.ErrInvalidTTL, ttl))
	}
	return nil
}

func (s *Store) now() time.Time { return s.cfg.Clock.Now() }

// stripeFor returns the lock guarding a key's read-modify-write sequences.
func (s *Store) stripeFor(key string) *sync.Mutex { return &s.mu[s.stripeOf(key)] }

// stripeOf returns the index of a key's stripe.
func (s *Store) stripeOf(key string) uint64 { return maphash.String(s.seed, key) % stripes }

// dataKey is the Pebble key a caller's key is stored under.
func dataKey(key string) []byte {
	out := make([]byte, 1+len(key))
	out[0] = dataPrefix
	copy(out[1:], key)
	return out
}

// load reads a live record and copies its value out of Pebble's buffer, which
// is valid only until the closer is closed.
func (s *Store) load(op iqkvs.Operation, key string, now time.Time) (envelope.Record, bool, error) {
	raw, closer, err := s.db.Get(dataKey(key))
	if errors.Is(err, pdb.ErrNotFound) {
		return envelope.Record{}, false, nil
	}
	if err != nil {
		return envelope.Record{}, false, s.classify(op, err)
	}
	defer closer.Close()
	rec, err := envelope.Decode(raw)
	if err != nil {
		return envelope.Record{}, false, s.classify(op, err)
	}
	if !rec.Live(now) {
		return envelope.Record{}, false, nil
	}
	rec.Value = clone(rec.Value)
	return rec, true, nil
}

// withRaw calls fn with a live record's value in Pebble's own buffer, closing
// it afterwards. It is what View is built on.
func (s *Store) withRaw(op iqkvs.Operation, key string, now time.Time, fn func(envelope.Record) error) (bool, error) {
	raw, closer, err := s.db.Get(dataKey(key))
	if errors.Is(err, pdb.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, s.classify(op, err)
	}
	defer closer.Close()
	rec, err := envelope.Decode(raw)
	if err != nil {
		return false, s.classify(op, err)
	}
	if !rec.Live(now) {
		return false, nil
	}
	return true, fn(rec)
}

// next builds the record a write produces.
func (s *Store) next(prev envelope.Record, found bool, value []byte, o iqkvs.WriteOptions, now time.Time) (envelope.Record, error) {
	var expires bool
	var expiresAt int64
	switch {
	case o.TTL > 0:
		expires, expiresAt = true, envelope.ExpiryFor(now, o.TTL)
	case o.PreserveTTL && found:
		expires, expiresAt = prev.Expires, prev.ExpiresAt
	}
	return envelope.Next(prev, found, value, expires, expiresAt, s.nextBirth)
}

// commit writes a batch with this store's durability.
func (s *Store) commit(op iqkvs.Operation, b *pdb.Batch) error {
	defer b.Close()
	if err := b.Commit(s.wo); err != nil {
		return s.classify(op, err)
	}
	return nil
}

// put writes one record.
func (s *Store) put(op iqkvs.Operation, key string, rec envelope.Record) error {
	if err := s.db.Set(dataKey(key), envelope.Encode(rec), s.wo); err != nil {
		return s.classify(op, err)
	}
	return nil
}

// remove deletes one key.
func (s *Store) remove(op iqkvs.Operation, key string) error {
	if err := s.db.Delete(dataKey(key), s.wo); err != nil {
		return s.classify(op, err)
	}
	return nil
}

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
	if errors.Is(err, pdb.ErrClosed) {
		return driverutil.Closed(op, driverName)
	}
	// Pebble either applied a batch to its log or returned an error before
	// doing so; a write it reports as failed was not applied.
	return driverutil.Wrap(op, driverName, err,
		driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever})
}

// clone copies bytes out of Pebble's buffer. An empty value comes back as an
// empty non-nil slice, because nil is how a miss looks.
func clone(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return bytes.Clone(b)
}

func versionOf(rec envelope.Record) iqkvs.Version {
	return iqkvs.Version{Driver: driverName, Token: rec.Token()}
}

func (s *Store) checkVersion(op iqkvs.Operation, v iqkvs.Version) error {
	if v.IsZero() {
		return nil
	}
	if v.Driver != driverName || len(v.Token) != envelope.TokenSize {
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: pebble: the version was produced by %q", iqkvs.ErrInvalidVersion, v.Driver),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return nil
}

// quietLogger is what Pebble logs through. Informational lines are dropped, and
// warnings go to the configured logger as their format strings alone: an
// argument is where a key could reach a log line, and a format string is text
// Pebble wrote rather than data it was handed.
type quietLogger struct{ log *slog.Logger }

// Infof drops Pebble's informational messages.
func (quietLogger) Infof(string, ...any) {}

// Errorf reports that Pebble logged an error, without its arguments, which may carry keys.
func (l quietLogger) Errorf(format string, _ ...any) {
	if l.log != nil {
		l.log.Warn("pebble reported an error", "driver", driverName, "format", format)
	}
}

// Fatalf is called by Pebble when it cannot continue, and Pebble does not
// expect it to return.
func (l quietLogger) Fatalf(format string, _ ...any) {
	panic("pebble: fatal: " + format)
}

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "pebble"

// OpenDSN creates a store from a connection string such as
// pebble:///var/lib/app/data.
//
// On Windows an absolute path is written with its drive after the third
// slash, as in pebble:///C:/data; see [ConfigFromDSN].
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
	// A host in a pebble connection string is either a relative path's first
	// segment, as in pebble://./data, or a mistake, for the reason
	// driver/file gives for the same shape.
	if len(u.Hosts) > 0 {
		switch u.Hosts[0] {
		case ".", "..":
			cfg.Dir = u.Hosts[0] + cfg.Dir
		case "":
		default:
			return Config{}, fmt.Errorf(
				"%w: pebble: the connection string names a host; a pebble store is a local directory, so write pebble:///path for an absolute path or pebble://./path for a relative one",
				iqkvs.ErrInvalidArgument)
		}
	}
	// A path that begins with a drive, which is what an absolute path is on
	// Windows, can only follow the slash that ends a URL's authority, so
	// pebble:///C:/data arrives as /C:/data. That slash is dropped where the
	// rest begins with a volume name, for the reason driver/file gives for the
	// same shape: kept, it names a directory called "C:" under the root of the
	// current drive, which Windows cannot create. Only Windows paths have a
	// volume name, so everywhere else /C:/data is still the directory it names.
	if len(cfg.Dir) > 1 && cfg.Dir[0] == '/' && filepath.VolumeName(cfg.Dir[1:]) != "" {
		cfg.Dir = cfg.Dir[1:]
	}
	if cfg.Dir == "" {
		return Config{}, fmt.Errorf("%w: pebble: the connection string names no directory", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
