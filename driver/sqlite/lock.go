package sqlite

import (
	"errors"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// One process owns a database file. The operating-system lock is released
// even after a crash, so ownership never depends on breaking a stale file.

// lockSuffix names the lock file beside the database.
const lockSuffix = "-iqkvs.lck"

// lockPoll is how often a wait for the lock tries again.
const lockPoll = 10 * time.Millisecond

// acquireLock takes the store's lock on the database at path, the path
// already resolved, waiting up to timeout for another holder to let it go,
// and returns what releases it. A lock still held at the timeout is
// ErrConflict, definite: nothing was opened.
func acquireLock(path string, timeout time.Duration) (release func(), err error) {
	name := path + lockSuffix
	deadline := time.Now().Add(timeout)
	for {
		release, held, err := tryLock(name)
		switch {
		case errors.Is(err, iqkvs.ErrUnsupported):
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
		case err != nil:
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryNever})
		case !held:
			return release, nil
		case !time.Now().Before(deadline):
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, fmt.Errorf(
				"%w: sqlite: the database is open in another store, in this process or another, which holds its lock file; a second Open waited %v for it",
				iqkvs.ErrConflict, timeout),
				driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
		}
		time.Sleep(min(lockPoll, time.Until(deadline)))
	}
}
