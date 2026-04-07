package pebble

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"
)

// TestAHeldDirectoryIsRecognisedOnEveryPlatform holds isLocked to what each
// platform's Pebble returns for a directory something else holds, and to what
// it returns for the failures that are not that. The errors are the ones
// Pebble's vfs lock returns, which its Open passes up unwrapped:
// TestASecondProcessIsRefused is the end-to-end check on whichever platform
// runs it, and this is the part one platform can hold for all of them.
func TestAHeldDirectoryIsRecognisedOnEveryPlatform(t *testing.T) {
	// What os.Create returns when the LOCK file cannot be made, which is no
	// sign that anything holds it.
	created := &fs.PathError{Op: "open", Path: "LOCK", Err: syscall.EACCES}

	for _, tc := range []struct {
		name string
		goos string
		err  error
		want bool
	}{
		{"fcntl's refusal on Linux", "linux", syscall.EAGAIN, true},
		{"fcntl's other refusal on macOS", "darwin", syscall.EACCES, true},
		{"the same process asking twice", "linux", errors.New(samePlaceRefusal), true},
		{"the same process asking twice on Windows", "windows", errors.New(samePlaceRefusal), true},
		{"a sharing violation on Windows", "windows", errorSharingViolation, true},
		{"the same number on Linux, where it is EPIPE", "linux", errorSharingViolation, false},
		{"access denied on Windows, which is not a lock", "windows", syscall.Errno(5), false},
		{"a LOCK file that could not be created", "linux", created, false},
		{"a sharing violation later in Open, wrapped", "windows", fmt.Errorf("removing: %w", errorSharingViolation), false},
		{"fcntl's refusal wrapped by something else", "linux", fmt.Errorf("opening: %w", syscall.EAGAIN), false},
		{"another failure", "linux", errors.New("pebble: corrupt manifest"), false},
	} {
		if got := lockedOn(tc.goos, tc.err); got != tc.want {
			t.Errorf("%s: lockedOn = %v, want %v", tc.name, got, tc.want)
		}
	}
}
