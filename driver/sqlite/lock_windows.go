//go:build windows

package sqlite

import (
	"errors"
	"syscall"
)

// errSharingViolation is ERROR_SHARING_VIOLATION: another handle has the
// file open with a share mode that excludes this one.
const errSharingViolation syscall.Errno = 32

// tryLock opens the lock file with no sharing at all, creating it if it is
// absent, without waiting. held reports that another handle has it, in
// this process or another. Windows releases the handle, and the lock with
// it, when the process ends, however it ends.
func tryLock(name string) (release func(), held bool, err error) {
	p, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return nil, false, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		if errors.Is(err, errSharingViolation) {
			return nil, true, nil
		}
		return nil, false, err
	}
	return func() { _ = syscall.CloseHandle(h) }, false, nil
}
