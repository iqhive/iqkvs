package sqlite

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/ncruces/go-sqlite3"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// target is where a store's database is: the URI every connection opens,
// the file it names, and what releases the lock or the in-memory database
// once the last connection has closed.
type target struct {
	uri     string
	path    string
	memory  bool
	release func()
}

// Open opens a store over a SQLite database file, or an in-memory database
// with Config.Memory.
//
// It takes the file's lock first, so that a second process is refused
// before it touches the file. Without Config.Create it refuses a file, a
// table or a meta row that does not exist. With it, it creates the file at
// FileMode, the tables, the index and the meta row, and puts the file in WAL
// mode. It then opens the writer and a reader with their pragmas set and
// read back, checks the tables' layout, reads the meta row for the store's
// identity, and performs one bounded health check. A failure at any step
// releases everything the steps before it took.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if ctx == nil {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName,
			fmt.Errorf("%w: sqlite: the context is nil", iqkvs.ErrInvalidArgument))
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	if err := ctx.Err(); err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err, driverutil.Classify(err, false, false))
	}

	var (
		tgt target
		err error
	)
	switch {
	case cfg.Memory:
		tgt = openMemory()
	default:
		tgt, err = openFile(cfg)
	}
	if err != nil {
		return nil, err
	}
	// Released once whichever path gets there first: Open's failure, or the
	// core's OnClosed after the last connection.
	tgt.release = sync.OnceFunc(tgt.release)
	s, err := open(ctx, cfg, tgt, spec(cfg))
	if err != nil {
		tgt.release()
		return nil, err
	}
	if cfg.Logger != nil {
		cfg.Logger.Info("opened a sqlite store",
			"driver", driverName, "path", s.path, "table", cfg.Table,
			"sqlite", s.layout.version, "page_size", s.layout.pageSize, "readers", cfg.MaxReaders)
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

// openFile resolves the file, takes its lock and, under Create, makes it.
func openFile(cfg Config) (target, error) {
	path, err := resolve(cfg.Path)
	if err != nil {
		return target{}, err
	}
	release, err := acquireLock(path, cfg.LockTimeout)
	if err != nil {
		return target{}, err
	}
	switch _, err := os.Stat(path); {
	case err == nil:
	case errors.Is(err, fs.ErrNotExist):
		if !cfg.Create {
			release()
			return target{}, invalidConfig("Path", "names a file that does not exist; set Create to create it")
		}
		if err := precreate(path, cfg.FileMode); err != nil {
			release()
			return target{}, err
		}
	default:
		release()
		return target{}, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return target{uri: fileURI(path), path: path, release: release}, nil
}

// resolve makes a path absolute and follows its symbolic links, those of
// its directory when the file does not exist yet, so that two names for one
// file are one file to the lock.
func resolve(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", invalidConfig("Path", "cannot be made absolute")
	}
	real, err := filepath.EvalSymlinks(abs)
	if err == nil {
		return real, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", invalidConfig("Path", "cannot be resolved")
	}
	dir, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return "", invalidConfig("Path", "is in a directory that does not exist")
	}
	return filepath.Join(dir, filepath.Base(abs)), nil
}

// precreate makes the database file at mode, exclusively, so that it never
// has the umask's mode even for a moment, and so that a file another process
// made in the meantime is not adopted. The mode is set again after the
// create because the umask applies to it.
func precreate(path string, mode fs.FileMode) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, mode) //nolint:gosec // G304: the caller's own database path
	if err != nil {
		return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	err = f.Chmod(mode)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
	}
	return nil
}

// fileURI is the URI every connection opens the file with: mode=rw, so that
// SQLite never creates a missing file behind the driver, and modeof, so that
// the WAL file ncruces creates takes the database's mode rather than 0666
// less the umask.
func fileURI(path string) string {
	return "file:" + uriEscape(filepath.ToSlash(path)) + "?mode=rw&modeof=" + uriEscape(path)
}

// uriEscape escapes every byte SQLite's URI parser would read as syntax or
// decode, keeping letters, digits, and -. _ ~ / and the colon of a drive.
func uriEscape(s string) string {
	const hex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '.', c == '_', c == '~', c == '/', c == ':':
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hex[c>>4])
			b.WriteByte(hex[c&0x0f])
		}
	}
	return b.String()
}

// open builds the store over a target whose lock is held, from the engine's
// spec. The spec is a parameter so that a test can run a statement of its
// own through the whole path.
func open(ctx context.Context, cfg Config, tgt target, sp sqlkv.Spec) (*Store, error) {
	if cfg.Create || tgt.memory {
		if err := provision(ctx, cfg, tgt); err != nil {
			return nil, err
		}
	}

	x := newNativeExec(nativeConfig{
		uri:          tgt.uri,
		memory:       tgt.memory,
		maxMemory:    cfg.MaxMemory,
		busyTimeout:  cfg.BusyTimeout,
		maxReaders:   cfg.MaxReaders,
		recycleBytes: cfg.RecycleBytes,
	})

	lay, err := prepareConnections(ctx, x, cfg.Table)
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	meta, err := sqlkv.ReadMeta(ctx, sp, x)
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	tag, err := checkMeta(meta, cfg.Table)
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	if !tgt.memory {
		if err := syncDir(tgt.path); err != nil {
			_ = x.Close()
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
		}
	}

	logger := cfg.Logger
	core, err := sqlkv.New(sqlkv.Options{
		Spec: sp, Exec: x, StoreTag: tag, Clock: cfg.Clock, Logger: logger, Name: cfg.Name,
		Tuning: sqlkv.Tuning{
			ScanPage: cfg.ScanPage, ScanPageBytes: cfg.ScanPageBytes,
			MaxBatchOps: cfg.MaxBatchOps, MaxBatchBytes: cfg.MaxBatchBytes,
			TxnAttempts: cfg.TxnAttempts, SweepBatch: cfg.SweepBatch,
			SweepGrace: cfg.SweepGrace, SweepInterval: cfg.SweepInterval,
			// A consistent walk holds one reader for its whole length, so it
			// needs another for the caller's own reads, and a memdb
			// database's readers share no WAL snapshot to hold.
			ConsistentScan:        !cfg.Memory && cfg.MaxReaders >= 2,
			ConsistentScanTimeout: cfg.ConsistentScanTimeout,
		},
		OnClosed: tgt.release,
	})
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	s := &Store{core: core, native: x, cfg: driverutil.KeepConfig(cfg), path: tgt.path, layout: lay}
	s.desc = s.descriptor()
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)

	if err := driverutil.HealthCheck(ctx, driverName, driverutil.HealthConfig{}, core.Ping); err != nil {
		// The core owns the executor now and releases the target through
		// OnClosed, after its last connection; the release is idempotent, so
		// Open's own release of it on this path does nothing more.
		_ = core.Close()
		return nil, err
	}
	return s, nil
}

// spec is this engine's description for the core.
func spec(cfg Config) sqlkv.Spec {
	sp := sqlkv.Spec{
		Engine:     sqlkv.EngineSQLite,
		Driver:     driverName,
		BindStyle:  sqlkv.BindQuestion,
		Quote:      sqlkv.QuoteDouble,
		Names:      sqlkv.Names{Table: cfg.Table},
		Write:      sqlkv.WriteImmediate,
		Clock:      sqlkv.ClockBoundNow,
		Arrays:     sqlkv.ArrayNone,
		RowBuckets: rowBuckets(),
		Classify:   classify,
		Code:       code,
		SQL:        statements(),
		Limits: iqkvs.Limits{
			MaxKeyBytes:   maxKeyBytes,
			MaxValueBytes: int(cfg.MaxValueBytes),
		},
	}
	strategies(&sp)
	return sp
}

// provision runs the DDL and sets WAL mode on a connection of its own,
// before any of the store's connections exists, so that each of those can
// require WAL when it reads its pragmas back.
func provision(ctx context.Context, cfg Config, tgt target) (err error) {
	stmts, err := DDL(cfg)
	if err != nil {
		return err
	}
	defer func() {
		if r := recover(); r != nil {
			err = driverutil.Wrap(iqkvs.OpOpen, driverName, oom(r),
				driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryNever})
		}
	}()
	conn, err := sqlite3.OpenContext(sqlite3.WithMaxMemory(ctx, cfg.MaxMemory), tgt.uri)
	if err != nil {
		return openError(ctx, err)
	}
	defer conn.Close()
	if err := conn.BusyTimeout(cfg.BusyTimeout); err != nil {
		return openError(ctx, err)
	}
	if err := execDDL(conn, stmts); err != nil {
		return openError(ctx, err)
	}
	if tgt.memory {
		return nil
	}
	mode, err := sqlSetJournalWALID.text(conn)
	if err != nil {
		return openError(ctx, err)
	}
	if !strings.EqualFold(mode, "wal") {
		return driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: the database would not enter WAL mode; it is in %q", iqkvs.ErrInvalidArgument, mode))
	}
	return nil
}

// prepareConnections opens the writer and a reader, which sets and reads
// back every pragma on each, and runs the layout guard on the reader.
func prepareConnections(ctx context.Context, x *nativeExec, table string) (layout, error) {
	w, err := x.Acquire(ctx, sqlkv.RoleWrite)
	if err != nil {
		return layout{}, openError(ctx, err)
	}
	w.Release(nil)
	r, err := x.Acquire(ctx, sqlkv.RoleRead)
	if err != nil {
		return layout{}, openError(ctx, err)
	}
	c, _ := r.(*nconn)
	lay, err := guard(c.conn, table)
	r.Release(err)
	if err != nil {
		if errors.As(err, new(*iqkvs.OpError)) {
			return layout{}, err
		}
		return layout{}, openError(ctx, err)
	}
	return lay, nil
}

// checkMeta holds the meta row to the layout this driver reads and returns
// the store's tag.
func checkMeta(m sqlkv.Meta, table string) (sqlkv.StoreTag, error) {
	switch {
	case m.SchemaVersion != 1:
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: %s_meta says schema_version %d, and this driver reads 1; migrate it with the script in examples/sql-provision",
			iqkvs.ErrInvalidArgument, table, m.SchemaVersion))
	case m.Layout != "row-per-key":
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: %s_meta names a layout other than row-per-key", iqkvs.ErrInvalidArgument, table))
	}
	tag, err := sqlkv.TagOf(m.StoreID)
	if err != nil {
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, err)
	}
	return tag, nil
}

// openError is an engine failure while opening, classified as every
// operation's is.
func openError(ctx context.Context, err error) error {
	sp := sqlkv.Spec{Engine: sqlkv.EngineSQLite, Driver: driverName, Write: sqlkv.WriteImmediate, Classify: classify, Code: code}
	return sqlkv.OpenError(ctx, &sp, err)
}

// The pragmas every connection sets and then reads back. Each is a constant:
// the values are this driver's, not the caller's.
const (
	// synchronous=FULL makes every commit an fsync, which is what the
	// descriptor's Fsynced says. ncruces compiles SQLite with WAL
	// synchronous defaulting to NORMAL, so a connection that did not set it
	// would read back 1.
	sqlSetSynchronous = "PRAGMA synchronous = FULL"
	sqlGetSynchronous = "PRAGMA synchronous"
	wantSynchronous   = "2"

	// journal_size_limit truncates the WAL back to 64 MiB after a
	// checkpoint, so that one burst of writes does not leave the file at
	// its largest for the life of the process.
	sqlSetJournalSizeLimit = "PRAGMA journal_size_limit = 67108864"
	sqlGetJournalSizeLimit = "PRAGMA journal_size_limit"
	wantJournalSizeLimit   = "67108864"

	// trusted_schema=OFF stops a schema somebody else wrote from running
	// functions with side effects through a view or a trigger.
	sqlSetTrustedSchema = "PRAGMA trusted_schema = OFF"
	sqlGetTrustedSchema = "PRAGMA trusted_schema"
	wantTrustedSchema   = "0"

	// query_only=ON makes a reader refuse to write, so a defect that sends a
	// write to a reader fails rather than taking a second writer's lock.
	sqlSetQueryOnly = "PRAGMA query_only = ON"
	sqlGetQueryOnly = "PRAGMA query_only"
	wantQueryOnly   = "1"

	sqlGetBusyTimeout = "PRAGMA busy_timeout"
	sqlGetJournalMode = "PRAGMA journal_mode"
	sqlSetJournalWAL  = "PRAGMA journal_mode = WAL"
)

// configure sets a connection's pragmas and reads each back. A pragma that
// does not read back as set refuses Open, naming it: the descriptor promises
// what these say, and a connection that does not deliver it is not one to
// hand out.
func configure(conn *sqlite3.Conn, role sqlkv.Role, cfg nativeConfig) error {
	if err := conn.BusyTimeout(cfg.busyTimeout); err != nil {
		return err
	}
	if err := conn.Exec(sqlSetSynchronous); err != nil {
		return err
	}
	if err := readBack(conn, sqlGetSynchronousID, sqlGetSynchronous, wantSynchronous); err != nil {
		return err
	}
	if err := conn.Exec(sqlSetJournalSizeLimit); err != nil {
		return err
	}
	if err := readBack(conn, sqlGetJournalSizeLimitID, sqlGetJournalSizeLimit, wantJournalSizeLimit); err != nil {
		return err
	}
	if err := conn.Exec(sqlSetTrustedSchema); err != nil {
		return err
	}
	if err := readBack(conn, sqlGetTrustedSchemaID, sqlGetTrustedSchema, wantTrustedSchema); err != nil {
		return err
	}
	if role == sqlkv.RoleRead {
		if err := conn.Exec(sqlSetQueryOnly); err != nil {
			return err
		}
		if err := readBack(conn, sqlGetQueryOnlyID, sqlGetQueryOnly, wantQueryOnly); err != nil {
			return err
		}
	}
	busy := strconv.FormatInt(int64((cfg.busyTimeout+time.Millisecond-1)/time.Millisecond), 10)
	if err := readBack(conn, sqlGetBusyTimeoutID, sqlGetBusyTimeout, busy); err != nil {
		return err
	}

	mode, err := sqlGetJournalModeID.text(conn)
	if err != nil {
		return err
	}
	want := "wal"
	if cfg.memory {
		want = "memory"
	}
	if !strings.EqualFold(mode, want) {
		return driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: the database's journal mode is %q, not %q; open it once with Create, which sets WAL, or run %s as its administrator",
			iqkvs.ErrInvalidArgument, mode, want, sqlSetJournalWAL))
	}
	return nil
}

// readBack reads a pragma and refuses a value other than want, naming the
// pragma.
func readBack(conn *sqlite3.Conn, id internalSQL, name, want string) error {
	got, err := id.text(conn)
	if err != nil {
		return err
	}
	if got != want {
		return driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: sqlite: %s reads back %q, not %q", iqkvs.ErrInvalidArgument, name, got, want))
	}
	return nil
}
