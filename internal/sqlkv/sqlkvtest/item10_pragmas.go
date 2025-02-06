package sqlkvtest

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item10Pragmas is item 10: every connection's pragmas read back, file and
// memory.
//
// The descriptor's durability rests on pragmas set per connection, and a
// connection opened later than Open, a reader opened on demand or a writer
// opened again after one was discarded, is one Open never saw. So the hook
// opens the writer and every reader the store may hold and reads each back
// (Hooks.Pragmas, keyed "<connection>.<pragma>"): synchronous FULL on every
// connection, the WAL size bound, trusted_schema off, the busy timeout,
// query_only on every reader and off on the writer, and the journal in WAL
// for a file and in memory for an in-memory database.
func item10Pragmas(t *testing.T, s Subject) {
	if s.Engine != sqlkv.EngineSQLite {
		t.Skip("item 10: SQLite's per-connection pragmas")
	}
	if s.Hooks.Pragmas == nil {
		t.Skip("item 10: the subject supplies no Pragmas hook")
	}
	t.Run("Subject", func(t *testing.T) {
		st, _ := s.open(t)
		journal := "wal"
		if iqkvs.Inspect(st).Durability == iqkvs.ProcessLocal {
			journal = "memory"
		}
		checkPragmas(t, s, st, journal)
	})
	t.Run("Memory", func(t *testing.T) {
		if s.Hooks.OpenMemory == nil {
			t.Skip("item 10: the subject supplies no OpenMemory hook")
		}
		st := s.Hooks.OpenMemory(t, s.NewClock())
		if d := iqkvs.Inspect(st); d.Durability != iqkvs.ProcessLocal {
			t.Errorf("item 10: an in-memory store publishes durability %v", d.Durability)
		}
		checkPragmas(t, s, st, "memory")
	})
}

// checkPragmas reads every connection's pragmas back and holds each to the
// value the driver sets.
func checkPragmas(t *testing.T, s Subject, st iqkvs.Store, journal string) {
	t.Helper()
	// Writes first, so that the store has used its connections before the
	// hook opens the rest.
	for _, k := range []string{"a", "b", "c"} {
		if err := st.Set(testutil.CleanupContext(t), k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	got := s.Hooks.Pragmas(t, st)
	conns := map[string]bool{}
	for k := range got {
		conn, _, _ := strings.Cut(k, ".")
		conns[conn] = true
	}
	readers := 0
	for conn := range conns {
		if strings.HasPrefix(conn, "reader") {
			readers++
		}
	}
	if !conns["writer"] || readers < 2 {
		t.Fatalf("item 10: the hook read %d connections (writer %v, %d readers); want the writer and every reader", len(conns), conns["writer"], readers)
	}
	for conn := range conns {
		want := map[string]string{
			"synchronous":        "2",
			"journal_size_limit": "67108864",
			"trusted_schema":     "0",
			"busy_timeout":       "5000",
			"journal_mode":       journal,
			"query_only":         "1",
		}
		if conn == "writer" {
			want["query_only"] = "0"
		}
		for name, value := range want {
			if v, ok := got[conn+"."+name]; !ok || !strings.EqualFold(v, value) {
				t.Errorf("item 10: %s reads %s = %q; want %q", conn, name, v, value)
			}
		}
	}
}
