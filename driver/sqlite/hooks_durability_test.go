package sqlite_test

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/kvtest"
)

// suiteLockTimeout is the lock timeout the suite's second Open waits: long
// enough that a refusal before it shows, short enough to keep the item quick.
const suiteLockTimeout = 300 * time.Millisecond

// durabilityHooks sets the sqlite-durability group's hooks on the suite's
// subject: the WAL's size, every connection's pragmas, reopening a file, a
// second Open of a file a store holds, and an in-memory store.
func durabilityHooks(h *sqlkvtest.Hooks) {
	h.WALBytes = func(tb testing.TB, st iqkvs.Store) int64 {
		tb.Helper()
		fi, err := os.Stat(st.(*sqlite.Store).Path() + "-wal")
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		if err != nil {
			tb.Fatal(err)
		}
		return fi.Size()
	}
	h.Pragmas = func(tb testing.TB, st iqkvs.Store) map[string]string {
		tb.Helper()
		got, err := sqlite.ConnectionPragmas(tb.Context(), st.(*sqlite.Store))
		if err != nil {
			tb.Fatalf("reading every connection's pragmas: %v", err)
		}
		return got
	}
	h.Reopen = func(tb testing.TB, st iqkvs.Store) iqkvs.Store {
		tb.Helper()
		path := st.(*sqlite.Store).Path()
		if err := iqkvs.Close(st); err != nil {
			tb.Fatal(err)
		}
		return open(tb, func(c *sqlite.Config) { c.Path, c.Create = path, false })
	}
	h.LockTimeout = suiteLockTimeout
	h.SecondOpen = func(tb testing.TB, st iqkvs.Store) error {
		tb.Helper()
		second, err := sqlite.Open(tb.Context(), sqlite.Config{Path: st.(*sqlite.Store).Path(), LockTimeout: suiteLockTimeout})
		if err == nil {
			_ = second.Close()
		}
		return err
	}
	h.OpenMemory = func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		tb.Helper()
		return openMemory(tb, clock)
	}
}

// openMemory opens an in-memory store at the default configuration on the
// clock, closed when the test ends.
func openMemory(tb testing.TB, clock kvtest.ClockControl) *sqlite.Store {
	tb.Helper()
	s, err := sqlite.Open(tb.Context(), sqlite.Config{Memory: true, Clock: clock})
	if err != nil {
		tb.Fatalf("opening an in-memory store: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}
