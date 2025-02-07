package sqlkv_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// pgTable renders the PostgreSQL fake spec's statements.
func pgTable(t *testing.T) sqlkv.Table {
	t.Helper()
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	table, err := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	if err != nil {
		t.Fatal(err)
	}
	return table
}

// TestColumnBlobCopiesAndColumnRawLends: the fake lends every row's bytes
// from one buffer and overwrites them at the next row and at Close, as
// go-sql-driver does. A value read with ColumnBlob is the reader's own and
// survives both; a value read with ColumnRaw is the driver's and does not.
func TestColumnBlobCopiesAndColumnRawLends(t *testing.T) {
	fake := fakedb.New(fakedb.Options{Script: func(*fakedb.Call) fakedb.Result {
		return fakedb.Result{Rows: [][]driver.Value{{[]byte("first")}, {[]byte("second")}}}
	}})
	x := newExecutor(t, fake, true)
	c, err := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleRead)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(nil)
	st, _ := c.Stmt(pgTable(t).Lookup(sqlkv.StmtGet))
	if err := st.Query(); err != nil || !st.Next() {
		t.Fatalf("no first row: %v %v", err, st.Err())
	}
	copied := st.ColumnBlob(0, nil)
	lent := st.ColumnRaw(0)
	if string(copied) != "first" || string(lent) != "first" {
		t.Fatalf("the first row read %q and lent %q", copied, lent)
	}
	if !st.Next() {
		t.Fatalf("no second row: %v", st.Err())
	}
	if string(copied) != "first" {
		t.Errorf("the next row changed a copied value to %q", copied)
	}
	if bytes.Equal(lent, []byte("first")) {
		t.Error("a lent value was untouched by the next row: ColumnRaw returned a copy")
	}
	lent = st.ColumnRaw(0)
	if string(lent) != "second" {
		t.Fatalf("the second row lent %q", lent)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if string(lent) == "second" {
		t.Error("a value lent by the last row was untouched by Close")
	}
}

// TestTraitsFollowTheOptions: the executor declares a lent buffer only when
// told the driver's bytes are its own buffer, and preparation only with a
// hot set.
func TestTraitsFollowTheOptions(t *testing.T) {
	fake := fakedb.New(fakedb.Options{})
	for _, c := range []struct {
		o    sqlkv.SQLDBOptions
		want sqlkv.Traits
	}{
		{sqlkv.SQLDBOptions{DB: fake.DB()}, sqlkv.Traits{}},
		{sqlkv.SQLDBOptions{DB: fake.DB(), Lends: true}, sqlkv.Traits{LendsBuffers: true}},
		{sqlkv.SQLDBOptions{DB: fake.DB(), Prepare: func(*sqlkv.Rendered) bool { return true }}, sqlkv.Traits{Prepares: true}},
	} {
		x, err := sqlkv.NewSQLDB(c.o)
		if err != nil {
			t.Fatal(err)
		}
		if got := x.Traits(); got != c.want {
			t.Errorf("Traits() = %+v, want %+v", got, c.want)
		}
	}
}

// TestPositionalAndPerRowBinding runs MySQL-shaped statements through the
// executor: a parameter written three times fills three placeholders, and a
// row-group statement takes a value per row while a parameter bound without
// a row fills every row.
func TestPositionalAndPerRowBinding(t *testing.T) {
	d := sqlkv.Dialect{Bind: sqlkv.BindQuestionPositional, Quote: sqlkv.QuoteBacktick, MaxParams: 65535, RowBuckets: []int{1, 4}}
	names := sqlkv.Names{Schema: "app", Table: "kv"}
	catalog := []sqlkv.CatalogEntry{
		{ID: sqlkv.StmtSet, Name: "set", Write: true},
		{ID: sqlkv.StmtGet, Name: "get_many", Rows: true, RowGroup: true},
	}
	table, err := sqlkv.RenderCatalogForTest(d, names, []sqlkv.Statement{
		{ID: sqlkv.StmtSet, SQL: "fake:set @k @off @v @off @off"},
		{ID: sqlkv.StmtGet, SQL: "fake:get_many {rows}(@k, @off){/rows}"},
	}, catalog)
	if err != nil {
		t.Fatal(err)
	}
	fake := fakedb.New(fakedb.Options{ReplaySafe: true})
	x := newExecutor(t, fake, true)
	c, err := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleWrite)
	if err != nil {
		t.Fatal(err)
	}
	set, _ := c.Stmt(table.Lookup(sqlkv.StmtSet))
	set.BindBlob(sqlkv.ParamKey, []byte("k"))
	set.BindBlob(sqlkv.ParamValue, nil)
	set.BindInt64(sqlkv.ParamOff, 12345)
	if _, err := set.Exec(); err != nil {
		t.Fatal(err)
	}
	_ = set.Close()
	get, _ := c.Stmt(table.LookupRows(sqlkv.StmtGet, 4))
	get.BindInt64(sqlkv.ParamOff, 777)
	for row, k := range []string{"a", "b", "c", "d"} {
		get.BindBlobAt(sqlkv.ParamKey, row, []byte(k))
	}
	get.BindNullAt(sqlkv.ParamOff, 3)
	get.BindInt64At(sqlkv.ParamOff, 2, 9)
	if err := get.Query(); err != nil {
		t.Fatal(err)
	}
	_ = get.Close()
	c.Release(nil)

	calls := statementCalls(fake)
	if len(calls) != 2 {
		t.Fatalf("%d statement calls", len(calls))
	}
	args := func(call fakedb.Call) []any {
		out := make([]any, len(call.Args))
		for i, a := range call.Args {
			out[i] = a.Value
		}
		return out
	}
	got := args(calls[0])
	if len(got) != 5 || string(got[0].([]byte)) != "k" || got[1] != int64(12345) || got[3] != int64(12345) || got[4] != int64(12345) {
		t.Errorf("the set bound %#v", got)
	}
	if v, ok := got[2].([]byte); !ok || v == nil || len(v) != 0 {
		t.Errorf("a nil value bound as %#v", got[2])
	}
	got = args(calls[1])
	want := []any{[]byte("a"), int64(777), []byte("b"), int64(777), []byte("c"), int64(9), []byte("d"), nil}
	if len(got) != len(want) {
		t.Fatalf("the 4-row get bound %d arguments: %#v", len(got), got)
	}
	for i := range want {
		if b, ok := want[i].([]byte); ok {
			if g, _ := got[i].([]byte); !bytes.Equal(g, b) {
				t.Errorf("argument %d is %#v, want %q", i+1, got[i], b)
			}
			continue
		}
		if got[i] != want[i] {
			t.Errorf("argument %d is %#v, want %#v", i+1, got[i], want[i])
		}
	}
}

// hotGet is a hot set of the get and set statements, as a MySQL engine's
// would hold them.
func hotGetSet(r *sqlkv.Rendered) bool { return r.ID == sqlkv.StmtGet || r.ID == sqlkv.StmtSet }

// refused1461 recognises the fake's MySQL refusal to prepare.
func refused1461(err error) bool {
	var ce *fakedb.CodeError
	ok := errors.As(err, &ce)
	return ok && ce.Code == "1461"
}

// newHotExecutor is an executor with the get and set statements hot.
func newHotExecutor(t *testing.T, fake *fakedb.Fake, replaySafe, owned bool) sqlkv.Executor {
	t.Helper()
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{
		DB: fake.DB(), Owned: owned, ReplaySafe: replaySafe, Arrays: sqlkv.ArrayNative,
		Prepare: hotGetSet, PrepareRefused: refused1461,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = x.Close() })
	return x
}

// runOnce acquires a connection for the role, runs the statement once with a
// key bound, and releases it.
func runOnce(t *testing.T, ctx context.Context, x sqlkv.Executor, r *sqlkv.Rendered, role sqlkv.Role, inTx bool) error {
	t.Helper()
	c, err := x.Acquire(ctx, role)
	if err != nil {
		return err
	}
	c.SetContext(ctx)
	if inTx {
		if err := c.Begin(sqlkv.TxRepeatableRead); err != nil {
			c.Release(err)
			return err
		}
	}
	st, err := c.Stmt(r)
	if err == nil {
		st.BindBlob(sqlkv.ParamKey, []byte("k"))
		switch {
		case r.Write:
			_, err = st.Exec()
		default:
			if err = st.Query(); err == nil {
				for st.Next() {
				}
				err = st.Err()
			}
		}
		if cerr := st.Close(); err == nil {
			err = cerr
		}
	}
	if inTx {
		switch {
		case err != nil:
			_ = c.Rollback()
		default:
			err = c.Commit()
		}
	}
	c.Release(err)
	return err
}

// callsOf returns the calls of one kind.
func callsOf(f *fakedb.Fake, kind fakedb.CallKind) []fakedb.Call {
	var out []fakedb.Call
	for _, c := range f.Calls() {
		if c.Kind == kind {
			out = append(out, c)
		}
	}
	return out
}

// TestAHotStatementIsPreparedOnceAndReused: on the pool a hot statement is
// prepared at its first run and reused after; a statement outside the hot
// set is never prepared.
func TestAHotStatementIsPreparedOnceAndReused(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true})
	x := newHotExecutor(t, fake, true, true)
	table := pgTable(t)
	for range 3 {
		if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(sqlkv.StmtGet), sqlkv.RoleRead, false); err != nil {
			t.Fatal(err)
		}
		if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(sqlkv.StmtSet), sqlkv.RoleWrite, false); err != nil {
			t.Fatal(err)
		}
		if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(sqlkv.StmtDelete), sqlkv.RoleWrite, false); err != nil {
			t.Fatal(err)
		}
	}
	prepares := callsOf(fake, fakedb.KindPrepare)
	if len(prepares) != 2 {
		t.Errorf("%d preparations, want one each for get and set: %+v", len(prepares), prepares)
	}
	for _, c := range statementCalls(fake) {
		if hot := c.Name == "get" || c.Name == "set"; c.Prepared != hot {
			t.Errorf("%s ran prepared %v", c.Name, c.Prepared)
		}
	}
	if fake.Applied("set") != 3 {
		t.Errorf("set applied %d times", fake.Applied("set"))
	}
}

// TestAHotStatementRunsPreparedInsideATransaction: once a run on the pool
// has prepared a hot statement, a transaction runs it through
// Tx.StmtContext, on the transaction's connection, and its effect waits for
// COMMIT. The statement is the get: on a pool that is not replay-safe a write
// never runs on the pool, so only a read is ever prepared there.
func TestAHotStatementRunsPreparedInsideATransaction(t *testing.T) {
	for _, replaySafe := range []bool{true, false} {
		fake := fakedb.New(fakedb.Options{ReplaySafe: replaySafe})
		x := newHotExecutor(t, fake, replaySafe, true)
		get := pgTable(t).Lookup(sqlkv.StmtGet)
		if err := runOnce(t, testutil.CleanupContext(t), x, get, sqlkv.RoleRead, false); err != nil {
			t.Fatal(err)
		}
		if err := runOnce(t, testutil.CleanupContext(t), x, get, sqlkv.RoleWrite, true); err != nil {
			t.Fatal(err)
		}
		begins, queries := callsOf(fake, fakedb.KindBegin), callsOf(fake, fakedb.KindQuery)
		if len(begins) != 1 || len(queries) != 2 {
			t.Fatalf("replay-safe %v: %d begins and %d queries", replaySafe, len(begins), len(queries))
		}
		if q := queries[1]; !q.Prepared || !q.InTx || q.Conn != begins[0].Conn {
			t.Errorf("replay-safe %v: the get ran prepared %v, in a transaction %v, on connection %d of the transaction's %d",
				replaySafe, q.Prepared, q.InTx, q.Conn, begins[0].Conn)
		}
		if fake.Applied("get") != 2 {
			t.Errorf("replay-safe %v: get applied %d times", replaySafe, fake.Applied("get"))
		}
	}
}

// TestAHotWriteRunsUnpreparedOnAPinnedConnection: on a pool that is not
// replay-safe a write outside a transaction runs on a pinned connection,
// where a prepared statement of the pool would bring database/sql's replay
// back; it runs with its text. Reads still run prepared on the pool.
func TestAHotWriteRunsUnpreparedOnAPinnedConnection(t *testing.T) {
	fake := fakedb.New(fakedb.Options{})
	x := newHotExecutor(t, fake, false, true)
	table := pgTable(t)
	if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(sqlkv.StmtSet), sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(sqlkv.StmtGet), sqlkv.RoleRead, false); err != nil {
		t.Fatal(err)
	}
	for _, c := range statementCalls(fake) {
		if want := c.Name == "get"; c.Prepared != want {
			t.Errorf("%s ran prepared %v, want %v", c.Name, c.Prepared, want)
		}
	}
	if p := callsOf(fake, fakedb.KindPrepare); len(p) != 1 || p[0].Name != "get" {
		t.Errorf("preparations: %+v", p)
	}
}

// TestARefusedPreparationRunsTheStatementOnce: MySQL refuses a PREPARE past
// max_prepared_stmt_count (1461). The statement never ran, so on a pool
// whose text runs unprepared the executor runs it with its text, once, and
// never tries to prepare it again.
func TestARefusedPreparationRunsTheStatementOnce(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		if c.Kind == fakedb.KindPrepare {
			return fakedb.Result{Err: &fakedb.CodeError{Code: "1461"}}
		}
		return fakedb.Result{Affected: 1}
	}})
	x := newHotExecutor(t, fake, true, true)
	set := pgTable(t).Lookup(sqlkv.StmtSet)
	for i := range 3 {
		if err := runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, i == 2); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
	}
	if n := len(callsOf(fake, fakedb.KindPrepare)); n != 1 {
		t.Errorf("%d preparations; a refused statement is not prepared again", n)
	}
	execs := callsOf(fake, fakedb.KindExec)
	if len(execs) != 3 || fake.Applied("set") != 3 {
		t.Fatalf("%d executions and %d applied for three runs", len(execs), fake.Applied("set"))
	}
	for _, c := range execs {
		if c.Prepared {
			t.Error("a refused statement ran prepared")
		}
	}
}

// TestARefusalOnAnotherConnectionIsNotARetry: database/sql prepares a pool
// statement again on each connection that runs it, inside the run. When the
// server refuses that preparation the statement has not run, so on a pool
// whose text runs unprepared running it with its text is its first and only
// execution.
func TestARefusalOnAnotherConnectionIsNotARetry(t *testing.T) {
	var mu sync.Mutex
	prepared := 0
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		if c.Kind == fakedb.KindPrepare {
			mu.Lock()
			defer mu.Unlock()
			prepared++
			if prepared > 1 {
				return fakedb.Result{Err: &fakedb.CodeError{Code: "1461"}}
			}
		}
		return fakedb.Result{Affected: 1}
	}})
	x := newHotExecutor(t, fake, true, true)
	set := pgTable(t).Lookup(sqlkv.StmtSet)
	if err := runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	// Hold the connection the statement was prepared on, so that the next
	// run needs a second one, where the preparation is refused.
	held, err := fake.DB().Conn(testutil.CleanupContext(t))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	execs := callsOf(fake, fakedb.KindExec)
	if len(execs) != 2 || fake.Applied("set") != 2 {
		t.Fatalf("%d executions and %d applied for two runs: %+v", len(execs), fake.Applied("set"), execs)
	}
	if !execs[0].Prepared || execs[1].Prepared || execs[1].Conn == execs[0].Conn {
		t.Errorf("first ran prepared %v on %d, second prepared %v on %d",
			execs[0].Prepared, execs[0].Conn, execs[1].Prepared, execs[1].Conn)
	}
}

// TestAFailedPreparationIsTheStatementsDefiniteFailure: a PREPARE the server
// rejects for any other reason ran nothing.
func TestAFailedPreparationIsTheStatementsDefiniteFailure(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		if c.Kind == fakedb.KindPrepare {
			return fakedb.Result{Err: &fakedb.CodeError{Code: "42P01"}}
		}
		return fakedb.Result{Affected: 1}
	}})
	x := newHotExecutor(t, fake, true, true)
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	err := runOnce(t, testutil.CleanupContext(t), x, pgTable(t).Lookup(sqlkv.StmtSet), sqlkv.RoleWrite, false)
	var xe *sqlkv.ExecError
	ok := errors.As(err, &xe)
	if !ok || !xe.NotSent {
		t.Fatalf("a failed preparation: %v", err)
	}
	werr := sqlkv.WrapErrorForTest(&spec, testutil.CleanupContext(t), iqkvs.OpSet, true, err)
	if iqkvs.IsAmbiguous(werr) || len(callsOf(fake, fakedb.KindExec)) != 0 {
		t.Errorf("a write whose preparation failed: %v, %d executions", werr, len(callsOf(fake, fakedb.KindExec)))
	}
}

// TestCloseClosesEveryPreparedStatementWithoutWaiting: the executor closes
// what it prepared even on a pool it does not own, which stays usable, and
// a statement running when Close is called is closed by its run's end
// rather than waited for.
func TestCloseClosesEveryPreparedStatementWithoutWaiting(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		if c.Kind == fakedb.KindQuery && c.Name == "get" && c.Prepared {
			select {
			case entered <- struct{}{}:
				<-release
			default:
			}
		}
		return fakedb.Result{Affected: 1}
	}})
	x := newHotExecutor(t, fake, true, false)
	table := pgTable(t)
	if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(sqlkv.StmtSet), sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- runOnce(t, context.Background(), x, table.Lookup(sqlkv.StmtGet), sqlkv.RoleRead, false)
	}()
	<-entered
	if n := fake.OpenStatements(); n != 2 {
		t.Fatalf("%d statements open before Close, want 2", n)
	}
	closed := make(chan error, 1)
	go func() { closed <- x.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for a statement in use")
	}
	if n := fake.OpenStatements(); n != 2 {
		t.Errorf("%d statements open after Close with a connection in use, want 2 until it is released", n)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := fake.OpenStatements(); n != 0 {
		t.Errorf("%d statements open after the last run, want 0", n)
	}
	if err := fake.DB().PingContext(testutil.CleanupContext(t)); err != nil {
		t.Errorf("Close closed a pool it does not own: %v", err)
	}
}

// bytesPerOp is the bytes the heap allocated per call of fn, over n calls.
func bytesPerOp(n int, fn func()) float64 {
	fn()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range n {
		fn()
	}
	runtime.ReadMemStats(&after)
	return float64(after.TotalAlloc-before.TotalAlloc) / float64(n)
}

// TestAGetCopiesItsValueOnceAndALentReadNotAtAll counts bytes, not
// allocations: a Get of a 64 KiB value allocates the value once and a little
// more, where scanning into an interface and copying again would allocate it
// twice; a read that only borrows the value allocates a small fraction of it.
// The fake reuses one receive buffer per connection, as a real driver does,
// so what is counted is the executor's.
func TestAGetCopiesItsValueOnceAndALentReadNotAtAll(t *testing.T) {
	value := bytes.Repeat([]byte("v"), 64<<10)
	s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		return fakedb.Result{Rows: [][]driver.Value{{value}}}
	}}, nil)
	get := func() {
		v, ok, err := s.Get(testutil.CleanupContext(t), "k")
		if err != nil || !ok || len(v) != len(value) {
			t.Fatalf("Get: %d bytes, %v, %v", len(v), ok, err)
		}
	}
	perGet := bytesPerOp(50, get)
	t.Logf("a Get of %d bytes allocates %.0f bytes", len(value), perGet)
	if perGet < float64(len(value)) || perGet > float64(len(value))+16<<10 {
		t.Errorf("a Get of %d bytes allocated %.0f bytes", len(value), perGet)
	}

	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: s.fake.DB(), ReplaySafe: true, Lends: true})
	if err != nil {
		t.Fatal(err)
	}
	r := s.table.Lookup(sqlkv.StmtGet)
	view := func() {
		c, err := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleRead)
		if err != nil {
			t.Fatal(err)
		}
		st, _ := c.Stmt(r)
		st.BindBlob(sqlkv.ParamKey, []byte("k"))
		if err := st.Query(); err != nil || !st.Next() || len(st.ColumnRaw(0)) != len(value) {
			t.Fatalf("the lent read failed: %v %v", err, st.Err())
		}
		_ = st.Close()
		c.Release(nil)
	}
	perView := bytesPerOp(50, view)
	t.Logf("a lent read of %d bytes allocates %.0f bytes", len(value), perView)
	if perView > 16<<10 {
		t.Errorf("a lent read of %d bytes allocated %.0f bytes", len(value), perView)
	}
}

// TestCloseClosesTheHotSetOfABorrowedPool: with nothing in flight, Close
// closes every statement it prepared at once, on a pool the caller lent and
// keeps.
func TestCloseClosesTheHotSetOfABorrowedPool(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true})
	x := newHotExecutor(t, fake, true, false)
	table := pgTable(t)
	for _, id := range []sqlkv.StmtID{sqlkv.StmtGet, sqlkv.StmtSet} {
		role := sqlkv.RoleRead
		if id == sqlkv.StmtSet {
			role = sqlkv.RoleWrite
		}
		if err := runOnce(t, testutil.CleanupContext(t), x, table.Lookup(id), role, false); err != nil {
			t.Fatal(err)
		}
	}
	if n := fake.OpenStatements(); n != 2 {
		t.Fatalf("%d statements prepared, want 2", n)
	}
	if err := x.Close(); err != nil {
		t.Fatal(err)
	}
	if n := fake.OpenStatements(); n != 0 {
		t.Errorf("%d statements open after Close", n)
	}
	if err := fake.DB().PingContext(testutil.CleanupContext(t)); err != nil {
		t.Errorf("Close closed a pool it does not own: %v", err)
	}
}

// TestAHotStatementFirstUsedInATransactionTakesNoSecondConnection: a
// transaction holds its connection, and preparing through the pool takes
// another, so on a pool of one a transaction that prepared a hot statement
// would wait for its own connection until its deadline. It runs the
// statement with its text instead; once a run on the pool has prepared it, a
// transaction runs it prepared, on its own connection.
func TestAHotStatementFirstUsedInATransactionTakesNoSecondConnection(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true})
	fake.DB().SetMaxOpenConns(1)
	x := newHotExecutor(t, fake, true, true)
	set := pgTable(t).Lookup(sqlkv.StmtSet)
	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 5*time.Second)
	defer cancel()
	if err := runOnce(t, ctx, x, set, sqlkv.RoleWrite, true); err != nil {
		t.Fatalf("the first use inside a transaction on a pool of one: %v", err)
	}
	if err := runOnce(t, ctx, x, set, sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	if err := runOnce(t, ctx, x, set, sqlkv.RoleWrite, true); err != nil {
		t.Fatal(err)
	}
	execs := callsOf(fake, fakedb.KindExec)
	if len(execs) != 3 || fake.Applied("set") != 3 {
		t.Fatalf("%d executions and %d applied for three runs", len(execs), fake.Applied("set"))
	}
	if execs[0].Prepared || !execs[0].InTx {
		t.Errorf("the first use, in a transaction: prepared %v, in the transaction %v", execs[0].Prepared, execs[0].InTx)
	}
	if !execs[1].Prepared || !execs[2].Prepared || !execs[2].InTx {
		t.Errorf("after a run on the pool prepared it: on the pool prepared %v, in a transaction prepared %v (in it %v)",
			execs[1].Prepared, execs[2].Prepared, execs[2].InTx)
	}
}

// TestTransactionsHoldingEveryConnectionAllFinishTheirFirstUse: as many
// transactions as the pool has connections, each holding one, use a hot
// statement for the first time at once, under contexts that never end. A
// transaction that prepared through the pool would wait for a connection
// another holds, and every one would wait forever.
func TestTransactionsHoldingEveryConnectionAllFinishTheirFirstUse(t *testing.T) {
	const n = 4
	fake := fakedb.New(fakedb.Options{ReplaySafe: true})
	fake.DB().SetMaxOpenConns(n)
	x := newHotExecutor(t, fake, true, true)
	set := pgTable(t).Lookup(sqlkv.StmtSet)
	var begun sync.WaitGroup
	begun.Add(n)
	proceed := make(chan struct{})
	var (
		finished sync.WaitGroup
		returned atomic.Int64
	)
	errs := make([]error, n)
	for i := range n {
		finished.Add(1)
		go func() {
			defer finished.Done()
			defer returned.Add(1)
			ctx := context.Background()
			c, err := x.Acquire(ctx, sqlkv.RoleWrite)
			if err != nil {
				begun.Done()
				errs[i] = err
				return
			}
			c.SetContext(ctx)
			err = c.Begin(sqlkv.TxRepeatableRead)
			begun.Done()
			if err == nil {
				<-proceed
				st, _ := c.Stmt(set)
				st.BindBlob(sqlkv.ParamKey, []byte("k"))
				_, err = st.Exec()
				if cerr := st.Close(); err == nil {
					err = cerr
				}
				if err == nil {
					err = c.Commit()
				}
			}
			c.Release(err)
			errs[i] = err
		}()
	}
	begun.Wait()
	close(proceed)
	all := make(chan struct{})
	go func() {
		finished.Wait()
		close(all)
	}()
	select {
	case <-all:
	case <-time.After(10 * time.Second):
		t.Fatalf("%d of %d transactions returned within 10s: the pool is deadlocked", returned.Load(), n)
	}
	for i, err := range errs {
		if err != nil {
			t.Errorf("transaction %d: %v", i, err)
		}
	}
	if fake.Applied("set") != n {
		t.Errorf("set applied %d times for %d transactions", fake.Applied("set"), n)
	}
}

// TestARunWaitingForAPreparationHonoursItsContext: while one run prepares a
// hot statement, another run of it waits for that preparation or for its own
// context, whichever ends first, and does not prepare a second time.
func TestARunWaitingForAPreparationHonoursItsContext(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		if c.Kind == fakedb.KindPrepare {
			select {
			case entered <- struct{}{}:
				<-release
			default:
			}
		}
		return fakedb.Result{Affected: 1}
	}})
	x := newHotExecutor(t, fake, true, true)
	set := pgTable(t).Lookup(sqlkv.StmtSet)
	first := make(chan error, 1)
	go func() { first <- runOnce(t, context.Background(), x, set, sqlkv.RoleWrite, false) }()
	<-entered

	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 200*time.Millisecond)
	defer cancel()
	second := make(chan error, 1)
	go func() { second <- runOnce(t, ctx, x, set, sqlkv.RoleWrite, false) }()
	select {
	case err := <-second:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("a run waiting for another's preparation returned %v", err)
		}
		var xe *sqlkv.ExecError
		if !errors.As(err, &xe) || !xe.NotSent {
			t.Errorf("the waiting run's error says it may have been sent: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("a run whose context ended 200ms in was still waiting for another's preparation after 5s")
	}

	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	if p := callsOf(fake, fakedb.KindPrepare); len(p) != 1 {
		t.Errorf("%d preparations, want the first run's alone", len(p))
	}
	if fake.Applied("set") != 2 {
		t.Errorf("set applied %d times, want the two runs that were not cut short", fake.Applied("set"))
	}
}

// TestAWriteRefusedAtItsPreparationIsNotAmbiguous: go-sql-driver with
// interpolateParams off runs no statement with arguments from its text; it
// returns driver.ErrSkip and database/sql prepares the statement, runs it
// and closes it. A server out of room for prepared statements (MySQL 1461)
// refuses that preparation, and the write never ran: it is a definite
// capacity failure, worth retrying later, and never reported as one that
// may have been applied.
func TestAWriteRefusedAtItsPreparationIsNotAmbiguous(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, PrepareArgs: true, Script: func(c *fakedb.Call) fakedb.Result {
		if c.Kind == fakedb.KindPrepare {
			return fakedb.Result{Err: &fakedb.CodeError{Code: "1461"}}
		}
		return fakedb.Result{Affected: 1}
	}})
	spec := fakedb.FakeSpec(sqlkv.EngineMySQL)
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{
		DB: fake.DB(), Owned: true, ReplaySafe: true, Arrays: spec.Arrays, PrepareRefused: refused1461,
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := sqlkv.New(sqlkv.Options{Spec: spec, Exec: x, StoreTag: sqlkv.StoreTag{1}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	err = s.Set(testutil.CleanupContext(t), "k", []byte("v"))
	var oe *iqkvs.OpError
	ok := errors.As(err, &oe)
	if !ok || oe.Kind != iqkvs.KindCapacity || oe.Retry != iqkvs.RetryBackoff || oe.Ambiguous || !errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("a write refused at its preparation reached the caller as %v", err)
	}
	if n := len(statementCalls(fake)); n != 0 || fake.Applied("set") != 0 {
		t.Errorf("%d executions and %d applied for a statement the server refused to prepare", n, fake.Applied("set"))
	}
}

// TestARefusedPreparationIsNotSentAgainWhereTheTextPrepares: under
// go-sql-driver with interpolateParams off the text of a statement with
// arguments is prepared too, so running the text after a refused preparation
// would only send a second PREPARE to a server that has no room for the
// first. Under TextPrepares a refusal, through the pool, on another
// connection or inside a transaction, is the run's definite failure after
// one preparation, and the statement stays in the hot set: once the server
// has room again it is prepared and runs prepared.
func TestARefusedPreparationIsNotSentAgainWhereTheTextPrepares(t *testing.T) {
	var (
		mu     sync.Mutex
		refuse func(conn int) bool
	)
	fake := fakedb.New(fakedb.Options{ReplaySafe: true, PrepareArgs: true, Script: func(c *fakedb.Call) fakedb.Result {
		mu.Lock()
		defer mu.Unlock()
		if c.Kind == fakedb.KindPrepare && refuse(c.Conn) {
			return fakedb.Result{Err: &fakedb.CodeError{Code: "1461"}}
		}
		return fakedb.Result{Affected: 1}
	}})
	setRefuse := func(f func(conn int) bool) {
		mu.Lock()
		refuse = f
		mu.Unlock()
	}
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{
		DB: fake.DB(), Owned: true, ReplaySafe: true, Arrays: sqlkv.ArrayNative,
		Prepare: hotGetSet, PrepareRefused: refused1461, TextPrepares: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = x.Close() })
	set := pgTable(t).Lookup(sqlkv.StmtSet)
	spec := fakedb.FakeSpec(sqlkv.EngineMySQL)
	prepares := func() int { return len(callsOf(fake, fakedb.KindPrepare)) }
	definite := func(what string, err error, wantPrepares int) {
		t.Helper()
		werr := sqlkv.WrapErrorForTest(&spec, testutil.CleanupContext(t), iqkvs.OpSet, true, err)
		if !errors.Is(werr, iqkvs.ErrCapacity) || iqkvs.IsAmbiguous(werr) {
			t.Errorf("%s: %v", what, werr)
		}
		if n := prepares(); n != wantPrepares {
			t.Errorf("%s: %d preparations so far, want %d: the refusal was followed by another", what, n, wantPrepares)
		}
	}

	// Through the pool: refused once, and nothing after it.
	setRefuse(func(int) bool { return true })
	definite("refused through the pool", runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false), 1)

	// The server has room again: the statement is prepared, not given up.
	setRefuse(func(int) bool { return false })
	if err := runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	execs := callsOf(fake, fakedb.KindExec)
	if len(execs) != 1 || !execs[0].Prepared || fake.OpenStatements() != 1 {
		t.Fatalf("after the server had room: %d executions, prepared %v, %d statements open",
			len(execs), len(execs) == 1 && execs[0].Prepared, fake.OpenStatements())
	}
	home := execs[0].Conn

	// Hold the connection it is prepared on, so the next runs take another,
	// where database/sql prepares it again and the server refuses.
	held, err := fake.DB().Conn(testutil.CleanupContext(t))
	if err != nil {
		t.Fatal(err)
	}
	setRefuse(func(conn int) bool { return conn != home })
	definite("refused on another connection", runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false), 3)
	definite("refused inside a transaction", runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, true), 4)
	_ = held.Close()

	if err := runOnce(t, testutil.CleanupContext(t), x, set, sqlkv.RoleWrite, false); err != nil {
		t.Fatal(err)
	}
	if fake.Applied("set") != 2 || len(callsOf(fake, fakedb.KindExec)) != 2 {
		t.Errorf("%d applied and %d executions, want the two runs the server let prepare",
			fake.Applied("set"), len(callsOf(fake, fakedb.KindExec)))
	}
}

// TestAStoreOverABorrowedPoolClosesItsHotSetAndNotThePool: a store's Close
// closes its executor whoever owns the pool, so the statements the store
// prepared on a pool the caller lent are closed with it, and the pool, which
// the executor does not own, stays open. Left open, each New and Close over
// one pool would leave the hot set prepared on every connection, counted
// against MySQL's server-wide max_prepared_stmt_count.
func TestAStoreOverABorrowedPoolClosesItsHotSetAndNotThePool(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: true})
	spec := fakedb.FakeSpec(sqlkv.EngineMySQL)
	for round := range 3 {
		x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{
			DB: fake.DB(), Owned: false, ReplaySafe: true, Arrays: spec.Arrays, Prepare: hotGetSet,
		})
		if err != nil {
			t.Fatal(err)
		}
		s, err := sqlkv.New(sqlkv.Options{Spec: spec, Exec: x, StoreTag: sqlkv.StoreTag{1}})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Get(testutil.CleanupContext(t), "k"); err != nil {
			t.Fatal(err)
		}
		if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if n := fake.OpenStatements(); n != 2 {
			t.Fatalf("round %d: %d statements prepared, want the get and the set", round, n)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if n := fake.OpenStatements(); n != 0 {
			t.Errorf("round %d: %d prepared statements left open on the borrowed pool after Close", round, n)
		}
		if err := fake.DB().PingContext(testutil.CleanupContext(t)); err != nil {
			t.Fatalf("round %d: the store closed a pool it was lent: %v", round, err)
		}
	}
}
