package sqlite_test

import (
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/vfs"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
)

// commitFaultVFSName is the name commitFaultVFS is registered under.
const commitFaultVFSName = "iqkvs-commit-fault"

// commitFaultVFS is the operating system's VFS with one fault it can be
// armed with: the next write to a database's write-ahead log fails in I/O.
// A transaction's pages reach the log when it commits, so the fault strikes
// a COMMIT after SQLite began it, which is the one failure under
// WriteImmediate that may or may not have left the transaction applied, and
// which only a VFS can produce. Unarmed, it is the operating system's VFS:
// every file but the log is the default VFS's own, and the log's wrapper
// passes every call through.
type commitFaultVFS struct {
	mu sync.Mutex
	// armed are the databases, by path, whose log's next write fails.
	armed map[string]bool
	// struck are the databases whose log a write failed on since they were
	// armed.
	struck map[string]bool
}

// faultVFS registers commitFaultVFS once a process and returns it.
var faultVFS = sync.OnceValue(func() *commitFaultVFS {
	v := &commitFaultVFS{armed: map[string]bool{}, struck: map[string]bool{}}
	vfs.Register(commitFaultVFSName, v)
	return v
})

// arm makes the next write to db's log fail.
func (v *commitFaultVFS) arm(db string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.armed[db], v.struck[db] = true, false
}

// disarm takes the fault off db and reports whether it struck.
func (v *commitFaultVFS) disarm(db string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	struck := v.struck[db]
	delete(v.armed, db)
	delete(v.struck, db)
	return struck
}

// strike reports whether a write to db's log is to fail, once.
func (v *commitFaultVFS) strike(db string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.armed[db] {
		return false
	}
	delete(v.armed, db)
	v.struck[db] = true
	return true
}

// wrap returns the file SQLite is given: the log wrapped, everything else
// as the default VFS opened it.
func (v *commitFaultVFS) wrap(db string, flags vfs.OpenFlag, f vfs.File) vfs.File {
	if f == nil || flags&vfs.OPEN_WAL == 0 {
		return f
	}
	return &faultWAL{File: f, v: v, db: db}
}

// Open opens a file through the default VFS.
func (v *commitFaultVFS) Open(name string, flags vfs.OpenFlag) (vfs.File, vfs.OpenFlag, error) {
	f, out, err := vfs.Find("").Open(name, flags)
	return v.wrap(strings.TrimSuffix(name, "-wal"), flags, f), out, err
}

// OpenFilename opens a file through the default VFS, with its URI
// parameters (modeof among them).
func (v *commitFaultVFS) OpenFilename(name *vfs.Filename, flags vfs.OpenFlag) (vfs.File, vfs.OpenFlag, error) {
	inner := vfs.Find("")
	fn, ok := inner.(vfs.VFSFilename)
	if !ok {
		return v.Open(name.String(), flags)
	}
	f, out, err := fn.OpenFilename(name, flags)
	return v.wrap(name.Database(), flags, f), out, err
}

// Delete deletes a file through the default VFS.
func (v *commitFaultVFS) Delete(name string, syncDir bool) error {
	return vfs.Find("").Delete(name, syncDir)
}

// Access asks the default VFS.
func (v *commitFaultVFS) Access(name string, flags vfs.AccessFlag) (bool, error) {
	return vfs.Find("").Access(name, flags)
}

// FullPathname asks the default VFS.
func (v *commitFaultVFS) FullPathname(name string) (string, error) {
	return vfs.Find("").FullPathname(name)
}

// faultWAL is a database's write-ahead log, whose writes fail when the VFS
// is armed for the database.
type faultWAL struct {
	vfs.File
	v  *commitFaultVFS
	db string
}

// WriteAt fails with SQLITE_IOERR_WRITE when the fault is armed, and writes
// otherwise.
func (f *faultWAL) WriteAt(p []byte, off int64) (int, error) {
	if f.v.strike(f.db) {
		return 0, sqlite3.IOERR_WRITE
	}
	return f.File.WriteAt(p, off)
}

// Unwrap returns the default VFS's file.
func (f *faultWAL) Unwrap() vfs.File { return f.File }

// commitFault is the shared suite's CommitFault hook: a file store whose
// connections open the file through commitFaultVFS, and what runs a write
// with the log's next write failing, which is its COMMIT's.
func commitFault(tb testing.TB) (iqkvs.Store, func(write func() error) (bool, error)) {
	tb.Helper()
	v := faultVFS()
	path := filepath.Join(tb.TempDir(), "kv.db")
	st, err := sqlite.OpenWithVFS(tb.Context(), sqlite.Config{Path: path, Create: true}, commitFaultVFSName)
	if err != nil {
		tb.Fatalf("opening a store through the fault VFS: %v", err)
	}
	tb.Cleanup(func() { _ = st.Close() })
	db, err := filepath.EvalSymlinks(path)
	if err != nil {
		tb.Fatal(err)
	}
	return st, func(write func() error) (bool, error) {
		v.arm(db)
		err := write()
		return v.disarm(db), err
	}
}
