package file

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// driverName is what appears in errors, descriptors and version tokens.
const driverName = "file"

// stripes is how many mutexes guard read-modify-write sequences.
//
// A counter increment, a compare-and-swap and a conditional write each read a
// file and write it back, and two of those on one key must not interleave. The
// lock is per-key by hash rather than one lock for the store, so unrelated keys
// do not wait for each other, and 256 is enough that they rarely collide while
// costing four kilobytes.
const stripes = 256

// Store is a file-backed key-value store.
type Store struct {
	cfg  Config
	desc iqkvs.Descriptor

	// dir is the absolute path, resolved once, so that a caller changing the
	// working directory cannot move the store.
	dir string

	lock *dirLock

	mu     [stripes]sync.Mutex
	closed sync.Once
	done   chan struct{}

	// birth seeds the version tokens of keys created by this store. Combined
	// with the per-key counter it makes a token that a delete and rewrite
	// cannot reproduce.
	birthSeq  sync.Mutex
	birthNext uint64

	// flushDir is syncDir, held as a field because nothing a test can read back
	// from a filesystem says whether a directory was flushed.
	flushDir func(string) error
}

// Open creates or opens a store in a directory.
//
// It takes the directory's lock, so a second Open on the same directory returns
// [iqkvs.ErrConflict] rather than a store that will corrupt it.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("%w: file: cannot resolve %q: %w", iqkvs.ErrInvalidArgument, cfg.Dir, err)
	}

	switch {
	case cfg.ReadOnly:
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			return nil, fmt.Errorf("%w: file: %s is not a directory this store can read",
				iqkvs.ErrInvalidArgument, dir)
		}
	default:
		if err := makeDir(dir, cfg.DirMode, flushFor(cfg, syncDir)); err != nil {
			return nil, fmt.Errorf("file: cannot create %s: %w", dir, err)
		}
	}

	var lock *dirLock
	if !cfg.ReadOnly {
		lock, err = acquireLock(dir, cfg.FileMode, cfg.BreakStaleLock)
		if err != nil {
			return nil, err
		}
	}

	if _, err := readOrCreateManifest(dir,
		manifest{format: formatVersion, fanout: cfg.Fanout}, cfg.FileMode, cfg.ReadOnly); err != nil {
		_ = lock.release()
		return nil, err
	}

	s := &Store{cfg: cfg, dir: dir, lock: lock, done: make(chan struct{}), flushDir: syncDir}
	s.birthNext = randomSeed()
	s.desc = s.descriptor()

	// A store that cannot be read from is not a store, so the check happens
	// before Open returns rather than on the caller's first Get.
	if err := driverutil.HealthCheck(ctx, driverName, driverutil.HealthConfig{}, s.probe); err != nil {
		_ = lock.release()
		return nil, err
	}

	if cfg.Logger != nil {
		cfg.Logger.Info("opened a file store",
			"driver", driverName, "dir", dir,
			"fanout", cfg.Fanout, "sync", cfg.syncing(), "read_only", cfg.ReadOnly)
	}
	return s, nil
}

// New opens a store and returns it as an [iqkvs.ManagedStore], for callers that
// want the interface rather than the concrete type.
func New(ctx context.Context, cfg Config) (iqkvs.ManagedStore, error) {
	store, err := Open(ctx, cfg)
	if err != nil {
		// A nil *Store inside the interface would not be a nil interface.
		return nil, err
	}
	return store, nil
}

// probe confirms the directory can be listed, which is the cheapest operation
// that fails for every reason opening will later fail for: a bad path, a
// permission problem, a filesystem that has gone away.
func (s *Store) probe(context.Context) error {
	f, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer f.Close()

	// An empty directory reports io.EOF, which is the expected answer for a
	// store nobody has written to yet.
	if _, err := f.Readdirnames(1); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// randomSeed draws the starting point for this store's version tokens.
//
// Two stores opened on one directory in sequence must not issue the same
// tokens, or a compare-and-swap holding a token from the first would succeed
// against a value written by the second.
func randomSeed() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail on any supported platform; if it ever
		// does, the time is a poor seed but a better outcome than a panic in
		// a storage library.
		return uint64(time.Now().UnixNano())
	}
	return binary.BigEndian.Uint64(b[:])
}

// nextBirth draws the birth stamp for a newly created key.
func (s *Store) nextBirth() uint64 {
	s.birthSeq.Lock()
	defer s.birthSeq.Unlock()
	s.birthNext++
	return s.birthNext
}

// Close releases the directory's lock.
func (s *Store) Close() error {
	var err error
	s.closed.Do(func() {
		close(s.done)
		err = s.lock.release()
		if s.cfg.Logger != nil {
			s.cfg.Logger.Info("closed a file store", "driver", driverName, "dir", s.dir)
		}
	})
	return err
}

// isClosed reports whether Close has run.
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

// Ping reports whether the directory is still usable.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if err := s.probe(ctx); err != nil {
		return driverutil.Wrap(iqkvs.OpPing, driverName, err,
			driverutil.Classify(err, false, true))
	}
	return nil
}

// check is the guard every operation runs first: a cancelled context and a
// closed store are both refusals, and neither should reach the filesystem.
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
		return fmt.Errorf("%w: file: the store was opened read-only",
			driverutil.Unsupported(op, driverName))
	}
	return nil
}

// pathFor returns the file a key lives in, and the directory holding it.
//
// The name is the hexadecimal SHA-256 digest of the key, spread over the
// configured number of two-character directories. The digest is used rather
// than the key because a key may be any string, including one with a path
// separator, a name too long for the filesystem, or one that differs from
// another only in case on a filesystem that does not.
func (s *Store) pathFor(key string) (file, dir string) {
	sum := sha256.Sum256([]byte(key))
	name := hex.EncodeToString(sum[:])

	dir = s.dir
	for i := range s.cfg.Fanout {
		dir = filepath.Join(dir, name[i*2:i*2+2])
	}
	return filepath.Join(dir, name), dir
}

// stripeFor returns the mutex guarding a key's read-modify-write sequences.
func (s *Store) stripeFor(key string) *sync.Mutex {
	sum := sha256.Sum256([]byte(key))
	return &s.mu[sum[0]]
}

// validateKey applies the store's limits.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.limits(), true)
}

func (s *Store) limits() iqkvs.Limits {
	return iqkvs.Limits{
		MaxKeyBytes:   s.cfg.MaxKeyBytes,
		MaxValueBytes: int(min(s.cfg.MaxValueBytes, int64(maxValueBytes))),
	}
}

// readFile reads and decodes one key's file.
//
// A missing file is a miss, not an error: the two are different states and the
// difference is the whole reason Get returns a found flag.
func (s *Store) readFile(op iqkvs.Operation, key string) (record, bool, error) {
	path, _ := s.pathFor(key)

	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return record{}, false, nil
		}
		return record{}, false, driverutil.Wrap(op, driverName, err,
			driverutil.Classify(err, false, true))
	}

	rec, err := decode(raw)
	if err != nil {
		return record{}, false, driverutil.Wrap(op, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}
	// A digest collision would be a different key in this file. SHA-256 makes
	// that not worth worrying about; a truncated or swapped file makes it
	// worth checking, because the alternative is returning one key's value
	// under another key's name.
	if rec.key != key {
		return record{}, false, driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: file: %s holds a different key than the one it is named for",
				iqkvs.ErrCorrupt, path),
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
	}

	if s.expired(rec) {
		return record{}, false, nil
	}
	return rec, true, nil
}

// expired reports whether a record's expiry has passed.
func (s *Store) expired(rec record) bool {
	return rec.expiresAt != 0 && s.now().Unix() >= rec.expiresAt
}

func (s *Store) now() time.Time {
	if s.cfg.Clock == nil {
		return time.Now()
	}
	return s.cfg.Clock.Now()
}

// writeFile replaces a key's file atomically.
//
// The value is written to a temporary file in the same directory, flushed if
// the configuration asks for it, and renamed over the target. Rename within a
// directory is atomic on every filesystem this supports, so a reader sees
// either the old file or the new one and never a partial write. That is the
// property the crash test checks, and it is why this driver is slow.
func (s *Store) writeFile(op iqkvs.Operation, rec record) error {
	path, dir := s.pathFor(rec.key)

	if err := makeDir(dir, s.cfg.DirMode, flushFor(s.cfg, s.flushDir)); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, false))
	}

	buf, err := encode(rec)
	if err != nil {
		return driverutil.Wrap(op, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}

	tmp, err := os.CreateTemp(dir, tempPrefix)
	if err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, false))
	}
	tmpName := tmp.Name()
	// Every path below this point removes the temporary file, so a failure
	// leaves the directory as it was rather than accumulating debris.
	defer os.Remove(tmpName)

	if err := tmp.Chmod(s.cfg.FileMode); err != nil {
		_ = tmp.Close()
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, false))
	}
	if _, err := tmp.Write(buf); err != nil {
		_ = tmp.Close()
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, true))
	}
	if s.cfg.syncing() {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, true))
		}
	}
	if err := tmp.Close(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, true))
	}

	if err := os.Rename(tmpName, path); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, true))
	}
	if s.cfg.syncing() {
		// The rename is durable only once the directory entry is. Without
		// this, a crash can leave the old file, the new file, or neither.
		if err := s.flushDir(dir); err != nil {
			return unflushed(op, err)
		}
	}
	return nil
}

// unflushed reports a change that was made and whose directory was not flushed.
// It is ambiguous whatever the filesystem's reason: the change is visible now,
// and a crash may undo it.
func unflushed(op iqkvs.Operation, err error) error {
	return driverutil.Wrap(op, driverName, err,
		driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryUnsafe, Ambiguous: true})
}

// flushFor is how the configuration flushes a directory, which with Sync off is
// not at all.
func flushFor(cfg Config, flush func(string) error) func(string) error {
	if cfg.syncing() {
		return flush
	}
	return func(string) error { return nil }
}

// makeDir creates dir and whatever is missing above it, and flushes the parent
// of each directory it created. A directory's entry is in its parent, so a file
// flushed into a new directory is still lost to a power cut that loses the
// directory itself.
//
// A failure removes the new directories again: a later write that found them
// there would take their entries to be durable.
func makeDir(dir string, mode fs.FileMode, flush func(string) error) (err error) {
	var created []string
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Stat(d); !errors.Is(err, fs.ErrNotExist) || d == filepath.Dir(d) {
			break
		}
		created = append(created, d)
	}
	defer func() {
		if err == nil {
			return
		}
		for _, d := range created {
			_ = os.Remove(d)
		}
	}()
	if err := os.MkdirAll(dir, mode); err != nil {
		return err
	}
	for _, d := range created {
		if err := flush(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

// tempPrefix names the partial files, so that an enumeration can tell them
// from finished ones and a crash leaves nothing a scan will try to read.
const tempPrefix = ".tmp-"

// syncDir flushes a directory entry.
func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = f.Sync()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	// Some filesystems refuse to fsync a directory. That is not a failure of
	// the write, which is already on disk; it means the entry's durability is
	// the filesystem's business rather than ours.
	if errors.Is(err, fs.ErrInvalid) || errors.Is(err, os.ErrPermission) {
		return nil
	}
	return err
}

// removeFile deletes a key's file and flushes its directory, reporting whether
// the file was there. Without the flush a power cut can bring back a key whose
// deletion had returned.
func (s *Store) removeFile(op iqkvs.Operation, key string) (bool, error) {
	removed, err := s.unlinkFile(op, key)
	if err != nil || !removed || !s.cfg.syncing() {
		return removed, err
	}
	_, dir := s.pathFor(key)
	if err := s.flushDir(dir); err != nil {
		return false, unflushed(op, err)
	}
	return true, nil
}

// unlinkFile deletes a key's file and leaves the flush to the caller.
func (s *Store) unlinkFile(op iqkvs.Operation, key string) (bool, error) {
	path, _ := s.pathFor(key)

	err := os.Remove(path)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	default:
		return false, driverutil.Wrap(op, driverName, err, driverutil.Classify(err, true, true))
	}
}

// isDataFile reports whether a directory entry is one of this store's value
// files, rather than a temporary file, the manifest, the lock, or something a
// person put there.
func isDataFile(name string) bool {
	if len(name) != 2*sha256.Size {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// isReservedName reports whether a name belongs to the store's own bookkeeping.
func isReservedName(name string) bool {
	return name == manifestName || name == lockName || strings.HasPrefix(name, tempPrefix)
}
