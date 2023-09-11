//go:build unix

package file

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"github.com/iqhive/iqkvs"
)

// lockName is the file whose lock is held for the store's lifetime.
const lockName = "LOCK"

// dirLock is an advisory lock on the store's directory.
type dirLock struct{ f *os.File }

// acquireLock takes an exclusive advisory lock on the directory.
//
// The kernel releases it when the process ends, however it ends, so a crash
// leaves nothing to clean up and BreakStaleLock has nothing to do here. Two
// stores open on one directory would each cache versions the other invalidates
// and each write files the other is halfway through reading, so the second is
// refused.
func acquireLock(dir string, mode os.FileMode, breakStale bool) (*dirLock, error) {
	_ = breakStale // the kernel releases the lock; there is no stale lock to break

	path := dir + string(os.PathSeparator) + lockName
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, mode)
	if err != nil {
		return nil, fmt.Errorf("file: cannot open the lock file: %w", err)
	}

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: file: %s is already open in another store or process",
				iqkvs.ErrConflict, dir)
		}
		return nil, fmt.Errorf("file: cannot lock %s: %w", dir, err)
	}
	return &dirLock{f: f}, nil
}

// release drops the lock. Closing the descriptor releases it; the explicit
// unlock is here so that the intent is visible and so that a descriptor held
// elsewhere cannot keep it.
func (l *dirLock) release() error {
	if l == nil || l.f == nil {
		return nil
	}
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	err := l.f.Close()
	l.f = nil
	return err
}
