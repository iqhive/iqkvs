//go:build !unix

package file

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/iqhive/iqkvs"
)

// lockName is the file whose existence is the lock.
const lockName = "LOCK"

// dirLock is a lock file on the store's directory.
type dirLock struct{ path string }

// acquireLock creates the lock file exclusively.
//
// Without advisory locking the file's existence is the lock, which means a
// process that dies leaves it behind and the next open is refused. That is the
// safe failure: refusing to open is recoverable, and two writers are not. A
// caller who knows no other process is running sets BreakStaleLock.
func acquireLock(dir string, mode fs.FileMode, breakStale bool) (*dirLock, error) {
	path := dir + string(os.PathSeparator) + lockName

	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err == nil {
		f.Close()
		return &dirLock{path: path}, nil
	}
	if !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("file: cannot create the lock file: %w", err)
	}
	if !breakStale {
		return nil, fmt.Errorf("%w: file: %s holds a lock file; another store has it open, "+
			"or one exited without releasing it. Set BreakStaleLock if you are certain nothing else is running",
			iqkvs.ErrConflict, dir)
	}
	if err := os.Remove(path); err != nil {
		return nil, fmt.Errorf("file: cannot remove the stale lock file: %w", err)
	}
	f, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return nil, fmt.Errorf("%w: file: %s was locked again while the stale lock was being broken",
			iqkvs.ErrConflict, dir)
	}
	f.Close()
	return &dirLock{path: path}, nil
}

// release removes the lock file.
func (l *dirLock) release() error {
	if l == nil || l.path == "" {
		return nil
	}
	err := os.Remove(l.path)
	l.path = ""
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
