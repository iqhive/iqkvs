//go:build linux

package kvtest

import "os"

// openDescriptors counts the file descriptors this process holds.
//
// Item 3 asks for a leak test that counts descriptors, and on Linux the kernel
// publishes them as a directory. Where no such directory exists the count is
// reported as absent rather than guessed, because a leak check that silently
// counts nothing passes every leak.
func openDescriptors() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0
	}
	// The directory handle opened to read the directory is itself one of the
	// entries, and it is gone by the time the caller compares two readings, so
	// counting it would make every reading one too many.
	return len(entries) - 1
}

// descriptorsCounted reports whether the descriptor count means anything here.
//
// The leak check compares two readings, and where the kernel publishes no such
// directory both readings are zero and the comparison holds however many
// descriptors were leaked. The report prints that rather than counting it as a
// check that passed.
func descriptorsCounted() bool { return openDescriptors() > 0 }
