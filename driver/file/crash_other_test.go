//go:build !unix

package file_test

// theKernelReleasesTheLock says whether the lock on a store's directory is one
// the kernel drops when the process holding it ends, however it ends. Here it
// is not: the lock is a file whose existence is the lock, a process that dies
// leaves it behind, and Config.BreakStaleLock is how a caller takes it back;
// see lock_other.go.
const theKernelReleasesTheLock = false
