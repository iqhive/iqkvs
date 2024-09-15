//go:build unix

package file_test

// theKernelReleasesTheLock says whether the lock on a store's directory is one
// the kernel drops when the process holding it ends, however it ends. On these
// systems it is an advisory lock; see lock_unix.go.
const theKernelReleasesTheLock = true
