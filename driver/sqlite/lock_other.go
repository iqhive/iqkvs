//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly || windows)

package sqlite

import (
	"fmt"

	"github.com/iqhive/iqkvs"
)

// tryLock refuses: this platform has no file lock the driver takes (wasm,
// plan9 and the rest), and one process per file is a promise the store
// keeps or refuses to make. An in-memory database needs no lock.
func tryLock(string) (release func(), held bool, err error) {
	return nil, false, fmt.Errorf("%w: sqlite: this platform has no file locking, so a file database cannot be held to one process; use an in-memory database",
		iqkvs.ErrUnsupported)
}
