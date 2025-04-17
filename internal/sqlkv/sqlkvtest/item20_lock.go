package sqlkvtest

import (
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// item20Lock is item 20: a second process on the same file fails within
// LockTimeout (the SQL driver design decision 12).
//
// One process owns a SQLite file: two would each run a writer whose clock
// and statement cache the other knows nothing of, and on the BSDs ncruces'
// WAL-index locks do not reach across processes at all. So a second Open of
// a file a store holds waits LockTimeout and is refused with ErrConflict,
// definitely, having touched nothing: the first store's data is intact and it
// keeps working. Once the first store is closed and its last connection has
// gone, the file opens again at once. The hook opens in this process; a lock
// that belongs to the open file rather than to the process refuses a second
// store here as it refuses another process, and the engine module's own test
// runs the second Open in a child process.
func item20Lock(t *testing.T, s Subject) {
	if s.Engine != sqlkv.EngineSQLite {
		t.Skip("item 20: SQLite's one-process-per-file lock; a networked engine serves many clients")
	}
	if s.Hooks.SecondOpen == nil || s.Hooks.Reopen == nil {
		t.Skip("item 20: the subject supplies no SecondOpen or Reopen hook")
	}
	timeout := s.Hooks.LockTimeout
	st, _ := s.open(t)
	ctx := t.Context()
	if err := st.Set(ctx, "item20", []byte("first")); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	err := s.Hooks.SecondOpen(t, st)
	waited := time.Since(began)
	switch {
	case err == nil:
		t.Fatal("item 20: a second Open of a file a store holds succeeded")
	case !errors.Is(err, iqkvs.ErrConflict):
		t.Errorf("item 20: a second Open was refused with %v, not ErrConflict", err)
	case iqkvs.IsAmbiguous(err):
		t.Error("item 20: a second Open's refusal is ambiguous; it opened nothing")
	}
	if waited < timeout || waited > timeout+5*time.Second {
		t.Errorf("item 20: a second Open with a lock timeout of %v was refused after %v", timeout, waited)
	}
	if v, found, err := st.Get(ctx, "item20"); err != nil || !found || string(v) != "first" {
		t.Errorf("item 20: the first store after a second Open was refused: found=%v err=%v", found, err)
	}
	if err := st.Set(ctx, "item20", []byte("still")); err != nil {
		t.Errorf("item 20: the first store cannot write after a second Open was refused: %v", err)
	}

	// Closed, the file opens again, and promptly.
	began = time.Now()
	again := s.Hooks.Reopen(t, st)
	if waited := time.Since(began); waited >= max(timeout, time.Second) {
		t.Errorf("item 20: opening the file after its store closed took %v, as if the lock were still held", waited)
	}
	if v, found, err := again.Get(ctx, "item20"); err != nil || !found || string(v) != "still" {
		t.Errorf("item 20: the file opened again: found=%v err=%v", found, err)
	}
	if err := s.Hooks.SecondOpen(t, again); !errors.Is(err, iqkvs.ErrConflict) {
		t.Errorf("item 20: the store opened again does not hold the lock: a second Open says %v", err)
	}
}
