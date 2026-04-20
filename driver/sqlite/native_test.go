package sqlite

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// assembled is a store built through the same path Open takes, with a spec a
// test may change and a release it can watch.
type assembled struct {
	*Store
	released *atomic.Int64
}

// assemble opens a store over a new file at the default configuration, with
// mod applied to the configuration and edit to the spec, and counts the
// target's releases.
func assemble(t *testing.T, mod func(*Config), edit func(*sqlkv.Spec)) assembled {
	t.Helper()
	cfg := Config{Path: filepath.Join(t.TempDir(), "kv.db"), Create: true}
	if mod != nil {
		mod(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg = cfg.normalise()
	tgt, err := openFile(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var released atomic.Int64
	inner := tgt.release
	tgt.release = func() { inner(); released.Add(1) }
	sp := spec(cfg)
	if edit != nil {
		edit(&sp)
	}
	s, err := open(t.Context(), cfg, tgt, sp)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return assembled{Store: s, released: &released}
}

// replaceText swaps one statement's text in a spec, for a statement a test
// needs and the catalogue has no entry for.
func replaceText(sp *sqlkv.Spec, id sqlkv.StmtID, text string) {
	for i := range sp.SQL {
		if sp.SQL[i].ID == id {
			sp.SQL[i].SQL = text
			return
		}
	}
	sp.SQL = append(sp.SQL, sqlkv.Statement{ID: id, SQL: text})
}

// longGet is a read that runs for seconds unless something interrupts it.
const longGet = `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200000000) ` +
	`SELECT count(*) FROM n WHERE @k IS NOT NULL AND @now IS NOT NULL`

// Resetting pooled read statements releases their snapshot, preventing
// stale reads and allowing WAL recycling.
func TestAReaderHoldsNoTransactionAfterAGet(t *testing.T) {
	s := assemble(t, nil, nil)
	ctx := t.Context()
	if err := s.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, found, err := s.Get(ctx, "k"); err != nil || !found {
			t.Fatalf("found=%v err=%v", found, err)
		}
	}
	x := s.native
	x.mu.Lock()
	idle := append([]*nconn(nil), x.idle...)
	x.mu.Unlock()
	if len(idle) != 1 {
		t.Fatalf("%d readers are pooled after three reads in turn, want the one that served them", len(idle))
	}
	for _, c := range idle {
		if state := c.conn.TxnState(""); state != sqlite3.TXN_NONE {
			t.Errorf("a pooled reader's transaction state is %v after a Get", state)
		}
	}
}

// TestACommitOnTheWriterIsSeenByEveryReader holds every pooled reader to
// read-your-write across connections: once a write has returned, a read on
// any reader sees it.
func TestACommitOnTheWriterIsSeenByEveryReader(t *testing.T) {
	s := assemble(t, nil, nil)
	ctx := t.Context()
	x := s.native
	get := s.core.Table().Lookup(sqlkv.StmtGet)
	readAll := func(want string) {
		t.Helper()
		held := make([]sqlkv.Conn, 0, DefaultMaxReaders)
		for range DefaultMaxReaders {
			c, err := x.Acquire(ctx, sqlkv.RoleRead)
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, c)
		}
		for i, c := range held {
			c.SetContext(ctx)
			st, err := c.Stmt(get)
			if err != nil {
				t.Fatal(err)
			}
			st.BindBlob(sqlkv.ParamKey, []byte("k"))
			st.BindInt64(sqlkv.ParamNow, time.Now().UnixMilli())
			_ = st.Query()
			var got string
			if st.Next() {
				got = string(st.ColumnBlob(0, nil))
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("reader %d read %q, want %q", i, got, want)
			}
		}
		for _, c := range held {
			c.Release(nil)
		}
	}
	if err := s.Set(ctx, "k", []byte("one")); err != nil {
		t.Fatal(err)
	}
	readAll("one")
	if err := s.Set(ctx, "k", []byte("two")); err != nil {
		t.Fatal(err)
	}
	readAll("two")
}

// TestACancelledContextStopsALongStatement runs a statement that takes
// seconds through the store's read path and cancels its context: the
// statement stops within 100 ms, the error wraps the context's, and the
// connection serves the next read.
func TestACancelledContextStopsALongStatement(t *testing.T) {
	s := assemble(t, nil, func(sp *sqlkv.Spec) { replaceText(sp, sqlkv.StmtGet, longGet) })
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := s.Get(ctx, "k")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the interrupted statement returned %v", err)
	}
	if elapsed > 120*time.Millisecond {
		t.Errorf("the statement stopped %v after it started, with a 20 ms deadline", elapsed)
	}
	if err := s.Ping(t.Context()); err != nil {
		t.Errorf("the connection did not serve the next statement: %v", err)
	}
	if n := s.OpenConnections(); n != 2 {
		t.Errorf("%d connections are open; the interrupted reader should have been pooled", n)
	}
}

// TestCloseDuringAStatementReturnsAtOnce closes the store while a long
// statement runs on a reader: Close returns at once, the statement ends with
// ErrClosed, and the target is released once, after it.
func TestCloseDuringAStatementReturnsAtOnce(t *testing.T) {
	s := assemble(t, nil, func(sp *sqlkv.Spec) { replaceText(sp, sqlkv.StmtGet, longGet) })
	done := make(chan error, 1)
	go func() {
		_, _, err := s.Get(context.Background(), "k")
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("Close took %v with a statement running", took)
	}
	select {
	case err := <-done:
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("the statement running at Close ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the statement running at Close did not end")
	}
	if n := s.released.Load(); n != 1 {
		t.Errorf("the target was released %d times", n)
	}
	if n := s.OpenConnections(); n != 0 {
		t.Errorf("%d connections are open after Close and the last statement", n)
	}
}

// A connection that panicked on memory exhaustion cannot safely return to
// the pool. Recovery must leave the next write usable and the error definite.
func TestAnOutOfMemoryPanicIsCapacity(t *testing.T) {
	s := assemble(t, func(c *Config) {
		c.MaxMemory = minMaxMemory
		c.RecycleBytes = 1 << 30
	}, func(sp *sqlkv.Spec) {
		sp.Limits.MaxValueBytes = 64 << 20
	})
	ctx := t.Context()
	x := s.native
	before := x.opened.Load()
	err := s.Set(ctx, "k", bytes.Repeat([]byte{1}, 24<<20))
	if !errors.Is(err, iqkvs.ErrCapacity) || iqkvs.IsAmbiguous(err) {
		t.Fatalf("a value past the connection's memory: %v", err)
	}
	if err := s.Set(ctx, "k", []byte("small")); err != nil {
		t.Fatalf("the write after the panic: %v", err)
	}
	if x.opened.Load() <= before {
		t.Error("the writer was not re-created after it panicked")
	}
	if v, found, err := s.Get(ctx, "k"); err != nil || !found || string(v) != "small" {
		t.Errorf("read back %q found=%v err=%v", v, found, err)
	}
}

// WebAssembly memory cannot shrink after a large value, so pooling the
// same connection would retain its peak allocation.
func TestALargeValueRetiresItsConnection(t *testing.T) {
	s := assemble(t, nil, nil)
	ctx := t.Context()
	x := s.native
	if n := x.open.Load(); n != 2 {
		t.Fatalf("%d connections after Open, want the writer and one reader", n)
	}
	big := bytes.Repeat([]byte{7}, int(DefaultRecycleBytes)+1)
	if err := s.Set(ctx, "big", big); err != nil {
		t.Fatal(err)
	}
	if n := x.open.Load(); n != 1 {
		t.Errorf("%d connections after the writer handled %d bytes; it should have been closed", n, len(big))
	}
	if v, _, err := s.Get(ctx, "big"); err != nil || len(v) != len(big) {
		t.Fatalf("reading the large value: %v", err)
	}
	if n := x.open.Load(); n != 0 {
		t.Errorf("%d connections after a reader handled %d bytes; it should have been closed", n, len(big))
	}
	if err := s.Set(ctx, "small", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Get(ctx, "small"); err != nil {
		t.Fatal(err)
	}
	if n := x.open.Load(); n != 2 {
		t.Errorf("%d connections after small values; the writer and a reader should be pooled again", n)
	}
}

// TestTheNativeExecutorsTraits: it lends SQLite's own memory, which is what
// View rests on, prepares each statement once per connection, and has no
// pipeline; and it refuses the transaction modes of the networked engines
// before anything reaches SQLite.
func TestTheNativeExecutorsTraits(t *testing.T) {
	s := assemble(t, nil, nil)
	if got, want := s.native.Traits(), (sqlkv.Traits{LendsBuffers: true, Prepares: true}); got != want {
		t.Errorf("Traits() = %+v, want %+v", got, want)
	}
	c, err := s.native.Acquire(t.Context(), sqlkv.RoleWrite)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(nil)
	if _, ok := c.(sqlkv.Pipeliner); ok {
		t.Error("a native connection offers a pipeline its traits do not declare")
	}
	for _, mode := range []sqlkv.TxMode{sqlkv.TxReadWrite, sqlkv.TxSerializable, sqlkv.TxRepeatableRead} {
		err := c.Begin(mode)
		var xe *sqlkv.ExecError
		ok := errors.As(err, &xe)
		if !errors.Is(err, iqkvs.ErrUnsupported) || !ok || !xe.NotSent {
			t.Errorf("Begin(%v) on SQLite: %v", mode, err)
		}
		if c.InTxn() {
			t.Fatalf("Begin(%v) left a transaction open", mode)
		}
	}
}

// TestPerRowBindsBindOneRow: for a statement without a row group, row 0 is
// the whole statement and any other row has no placeholders, so a value
// bound to row 1 reaches nothing and the placeholder stays NULL.
func TestPerRowBindsBindOneRow(t *testing.T) {
	s := assemble(t, nil, func(sp *sqlkv.Spec) { replaceText(sp, sqlkv.StmtPing, "SELECT @k, @v, @life, @ver, @k") })
	c, err := s.native.Acquire(t.Context(), sqlkv.RoleRead)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(nil)
	c.SetContext(t.Context())
	st, err := c.Stmt(s.core.Table().Lookup(sqlkv.StmtPing))
	if err != nil {
		t.Fatal(err)
	}
	st.BindBlobAt(sqlkv.ParamKey, 0, []byte("a"))
	st.BindBlobAt(sqlkv.ParamValue, 1, []byte("b"))
	st.BindInt64At(sqlkv.ParamLife, 0, 7)
	st.BindInt64(sqlkv.ParamVer, 9)
	st.BindNullAt(sqlkv.ParamVer, 0)
	if err := st.Query(); err != nil {
		t.Fatal(err)
	}
	if !st.Next() {
		t.Fatalf("no row: %v", st.Err())
	}
	if got := string(st.ColumnBlob(0, nil)); got != "a" || string(st.ColumnBlob(4, nil)) != "a" {
		t.Errorf("row 0's key read %q", got)
	}
	if !st.ColumnNull(1) {
		t.Error("a value bound to row 1 of a statement with no row group reached it")
	}
	if st.ColumnInt64(2) != 7 || !st.ColumnNull(3) {
		t.Errorf("life read %d and ver null %v", st.ColumnInt64(2), st.ColumnNull(3))
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAParameterLeftUnboundIsNull: SQLite keeps a statement's bindings across
// a reset, and the native executor keeps each statement for its
// connection's life, so a parameter a run left unbound would hold the
// previous run's value. Here a set that binds no value, after a set of
// another key, would have written that key's value under the new key; an
// unbound parameter is NULL, as on every executor, and the NOT NULL column
// refuses it.
func TestAParameterLeftUnboundIsNull(t *testing.T) {
	s := assemble(t, nil, nil)
	ctx := t.Context()
	if err := s.Set(ctx, "k1", []byte("value-of-k1")); err != nil {
		t.Fatal(err)
	}
	c, err := s.native.Acquire(ctx, sqlkv.RoleWrite)
	if err != nil {
		t.Fatal(err)
	}
	c.SetContext(ctx)
	if err := c.Begin(sqlkv.TxImmediate); err != nil {
		t.Fatal(err)
	}
	st, err := c.Stmt(s.core.Table().Lookup(sqlkv.StmtSet))
	if err != nil {
		t.Fatal(err)
	}
	st.BindBlob(sqlkv.ParamKey, []byte("k2"))
	st.BindInt64(sqlkv.ParamLife, 7)
	st.BindInt64(sqlkv.ParamNow, 1)
	_, err = st.Exec()
	_ = st.Close()
	if err == nil {
		err = c.Commit()
	}
	c.Release(err)
	var se *sqlite3.Error
	if !errors.As(err, &se) || se.ExtendedCode() != sqlite3.CONSTRAINT_NOTNULL {
		t.Errorf("a set that bound no value: %v, want the NOT NULL constraint's refusal", err)
	}
	if v, found, err := s.Get(ctx, "k2"); err != nil || found {
		t.Errorf("a set that bound no value wrote %q (found %v, %v)", v, found, err)
	}
	if v, found, err := s.Get(ctx, "k1"); err != nil || !found || string(v) != "value-of-k1" {
		t.Errorf("k1 after the refused set: %q found %v %v", v, found, err)
	}
	// The statement binds in full again on its next use.
	if err := s.Set(ctx, "k2", []byte("value-of-k2")); err != nil {
		t.Fatal(err)
	}
	if v, _, err := s.Get(ctx, "k2"); err != nil || string(v) != "value-of-k2" {
		t.Errorf("k2 after a full set: %q %v", v, err)
	}
}

// TestEachRenderingOfAStatementRunsItsOwnText: two renderings of one
// catalogue identifier, as the row buckets of a row-group statement are,
// run on one connection each with its own prepared text. A cache keyed by
// identifier ran the first rendering's text for the second, which for a
// larger bucket binds none of its rows past the first and reports success.
func TestEachRenderingOfAStatementRunsItsOwnText(t *testing.T) {
	s := assemble(t, nil, nil)
	ctx := t.Context()
	sp := s.core.Spec()
	other, err := sqlkv.Render(sp.Dialect(), sp.Names, []sqlkv.Statement{{ID: sqlkv.StmtPing, SQL: `SELECT 2`}})
	if err != nil {
		t.Fatal(err)
	}
	renderings := map[int64]*sqlkv.Rendered{1: s.core.Table().Lookup(sqlkv.StmtPing), 2: other.Lookup(sqlkv.StmtPing)}
	c, err := s.native.Acquire(ctx, sqlkv.RoleRead)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(nil)
	c.SetContext(ctx)
	for range 2 {
		for want, r := range renderings {
			st, err := c.Stmt(r)
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Query(); err != nil || !st.Next() {
				t.Fatalf("%q: %v %v", r.Text, err, st.Err())
			}
			if got := st.ColumnInt64(0); got != want {
				t.Errorf("%q returned %d: it ran another rendering's prepared text", r.Text, got)
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
