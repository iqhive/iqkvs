package sqlkv_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// fakeSet runs one autocommit write of the set statement the way the core's
// write path does for WriteAutocommit: acquire, bind, run, release, and turn
// the outcome into the caller's error.
func fakeSet(t *testing.T, ctx context.Context, x sqlkv.Executor, spec sqlkv.Spec, value []byte) error {
	t.Helper()
	table, err := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	if err != nil {
		t.Fatal(err)
	}
	run := func() error {
		c, err := x.Acquire(ctx, sqlkv.RoleWrite)
		if err != nil {
			return err
		}
		c.SetContext(ctx)
		st, err := c.Stmt(table.Lookup(sqlkv.StmtSet))
		if err == nil {
			st.BindBlob(sqlkv.ParamKey, []byte("k"))
			st.BindBlob(sqlkv.ParamValue, value)
			st.BindInt64(sqlkv.ParamLife, 7)
			_, err = st.Exec()
			if cerr := st.Close(); err == nil {
				err = cerr
			}
		}
		c.Release(err)
		return err
	}
	return sqlkv.WrapErrorForTest(&spec, ctx, iqkvs.OpSet, true, run())
}

// faultOnce answers the first execution of a statement with a fault and
// every later one normally.
func faultOnce(name string, fault fakedb.Fault) func(c *fakedb.Call) fakedb.Result {
	var mu sync.Mutex
	done := false
	return func(c *fakedb.Call) fakedb.Result {
		mu.Lock()
		defer mu.Unlock()
		if c.Name == name && !done {
			done = true
			return fakedb.Result{Fault: fault, Affected: 1}
		}
		return fakedb.Result{Affected: 1}
	}
}

func newExecutor(t *testing.T, fake *fakedb.Fake, replaySafe bool) sqlkv.Executor {
	t.Helper()
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: fake.DB(), Owned: true, ReplaySafe: replaySafe, Arrays: sqlkv.ArrayNative})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = x.Close() })
	return x
}

// database/sql can retry ErrBadConn, so sent writes need connection pinning
// when a pool cannot guarantee replay safety. An uncertain outcome must not
// cause the write to be applied twice.
func TestAWriteCutAfterItWasAppliedIsAppliedOnceAndAmbiguous(t *testing.T) {
	for _, replaySafe := range []bool{false, true} {
		t.Run(map[bool]string{false: "pinned", true: "replay-safe"}[replaySafe], func(t *testing.T) {
			fake := fakedb.New(fakedb.Options{ReplaySafe: replaySafe, Script: faultOnce("set", fakedb.FaultBadConnAfterApply)})
			x := newExecutor(t, fake, replaySafe)
			err := fakeSet(t, testutil.CleanupContext(t), x, fakedb.FakeSpec(sqlkv.EnginePostgres), []byte("v"))
			if err == nil {
				t.Fatal("the cut write reported success")
			}
			if n := fake.Applied("set"); n != 1 {
				t.Errorf("the write was applied %d times", n)
			}
			if !iqkvs.IsAmbiguous(err) {
				t.Errorf("a write cut after it was applied is not ambiguous: %v", err)
			}
			if iqkvs.IsRetryable(err) {
				t.Errorf("an ambiguous write is retryable: %v", err)
			}
		})
	}
}

// TestReplaySafeIsAPromiseAboutTheDriver shows what pinning prevents: an
// executor told a pool is replay-safe when its driver returns ErrBadConn
// after a write has database/sql send the write a second time. It is the
// reason ReplaySafe is set only for pgx's driver, and it fails if
// database/sql ever stops replaying, which would make the pinning test above
// prove nothing.
func TestReplaySafeIsAPromiseAboutTheDriver(t *testing.T) {
	fake := fakedb.New(fakedb.Options{ReplaySafe: false, Script: faultOnce("set", fakedb.FaultBadConnAfterApply)})
	x := newExecutor(t, fake, true)
	err := fakeSet(t, testutil.CleanupContext(t), x, fakedb.FakeSpec(sqlkv.EnginePostgres), []byte("v"))
	if err != nil {
		t.Fatalf("database/sql did not replay the write: %v", err)
	}
	if n := fake.Applied("set"); n != 2 {
		t.Errorf("the write was applied %d times; database/sql's replay should have applied it twice", n)
	}
}

func TestAFailureBeforeSendingIsDefinite(t *testing.T) {
	for _, replaySafe := range []bool{false, true} {
		fake := fakedb.New(fakedb.Options{ReplaySafe: replaySafe, Script: func(c *fakedb.Call) fakedb.Result {
			if c.Name == "set" {
				return fakedb.Result{Fault: fakedb.FaultBeforeSend}
			}
			return fakedb.Result{Affected: 1}
		}})
		x := newExecutor(t, fake, replaySafe)
		err := fakeSet(t, testutil.CleanupContext(t), x, fakedb.FakeSpec(sqlkv.EnginePostgres), []byte("v"))
		if err == nil {
			t.Fatal("a write that failed before sending succeeded")
		}
		if iqkvs.IsAmbiguous(err) || !iqkvs.IsRetryable(err) {
			t.Errorf("replay-safe %v: a write never sent is ambiguous or not retryable: %v", replaySafe, err)
		}
		if fake.Applied("set") != 0 {
			t.Errorf("replay-safe %v: a write never sent was applied", replaySafe)
		}
	}
}

func TestAnAcquireErrorIsDefinite(t *testing.T) {
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	cancel()
	fake := fakedb.New(fakedb.Options{})
	x := newExecutor(t, fake, false)
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)

	err := fakeSet(t, ctx, x, spec, []byte("v"))
	if !errors.Is(err, context.Canceled) || iqkvs.IsAmbiguous(err) {
		t.Errorf("an acquire under a cancelled context: %v", err)
	}

	// A pool that cannot give a connection: nothing was sent.
	closed := fakedb.New(fakedb.Options{})
	_ = closed.DB().Close()
	err = fakeSet(t, testutil.CleanupContext(t), newExecutor(t, closed, false), spec, []byte("v"))
	if err == nil || iqkvs.IsAmbiguous(err) {
		t.Errorf("an acquire from a closed pool: %v", err)
	}

	// A closed executor refuses at once.
	_ = x.Close()
	err = fakeSet(t, testutil.CleanupContext(t), x, spec, []byte("v"))
	if !errors.Is(err, iqkvs.ErrClosed) || iqkvs.IsAmbiguous(err) {
		t.Errorf("an acquire from a closed executor: %v", err)
	}
	if len(fake.Calls()) != 0 {
		t.Errorf("a refused acquire sent %d calls", len(fake.Calls()))
	}
}

// A nil byte slice still denotes an empty value. Binding it as SQL NULL
// would violate both the key-value contract and the NOT NULL schema.
func TestNilBindsEmptyNotNull(t *testing.T) {
	var got []fakedb.Call
	fake := fakedb.New(fakedb.Options{})
	x := newExecutor(t, fake, false)
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	if err := fakeSet(t, testutil.CleanupContext(t), x, spec, nil); err != nil {
		t.Fatal(err)
	}
	got = fake.Calls()
	table, _ := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	set := table.Lookup(sqlkv.StmtSet)
	if len(got) != 1 {
		t.Fatalf("%d calls", len(got))
	}
	v, ok := got[0].Arg(set.Pos(sqlkv.ParamValue)).([]byte)
	if !ok || v == nil || len(v) != 0 {
		t.Errorf("a nil value was bound as %#v", got[0].Arg(set.Pos(sqlkv.ParamValue)))
	}
	if k, _ := got[0].Arg(set.Pos(sqlkv.ParamKey)).([]byte); string(k) != "k" {
		t.Errorf("the key was bound as %q", k)
	}
	if got[0].Arg(set.Pos(sqlkv.ParamTTL)) != nil {
		t.Error("a parameter the write did not bind was sent as something")
	}
}

// TestATransactionPinsAConnectionAndAppliesAtCommit drives Begin, a
// statement, and Commit or Rollback through database/sql, and the failure of
// a statement inside the transaction, which leaves nothing applied.
func TestATransactionPinsAConnectionAndAppliesAtCommit(t *testing.T) {
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	table, err := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	if err != nil {
		t.Fatal(err)
	}
	for _, replaySafe := range []bool{false, true} {
		fake := fakedb.New(fakedb.Options{ReplaySafe: replaySafe, Script: faultOnce("delete", fakedb.FaultAfterApply)})
		x := newExecutor(t, fake, replaySafe)
		ctx := testutil.CleanupContext(t)

		c, err := x.Acquire(ctx, sqlkv.RoleWrite)
		if err != nil {
			t.Fatal(err)
		}
		c.SetContext(ctx)
		if err := c.Begin(sqlkv.TxSerializable); err != nil {
			t.Fatal(err)
		}
		if !c.InTxn() {
			t.Fatal("no transaction after Begin")
		}
		st, _ := c.Stmt(table.Lookup(sqlkv.StmtSet))
		st.BindBlob(sqlkv.ParamKey, []byte("k"))
		if _, err := st.Exec(); err != nil {
			t.Fatal(err)
		}
		_ = st.Close()
		if fake.Applied("set") != 0 {
			t.Error("a statement inside an open transaction was applied before COMMIT")
		}
		if err := c.Commit(); err != nil {
			t.Fatal(err)
		}
		c.Release(nil)
		if fake.Applied("set") != 1 {
			t.Errorf("the committed statement was applied %d times", fake.Applied("set"))
		}

		// A statement that fails inside a transaction is definite, however
		// it failed: the transaction cannot commit after it.
		c, err = x.Acquire(ctx, sqlkv.RoleWrite)
		if err != nil {
			t.Fatal(err)
		}
		c.SetContext(ctx)
		if err := c.Begin(sqlkv.TxReadWrite); err != nil {
			t.Fatal(err)
		}
		st, _ = c.Stmt(table.Lookup(sqlkv.StmtDelete))
		st.BindBlob(sqlkv.ParamKey, []byte("k"))
		_, execErr := st.Exec()
		if execErr == nil {
			t.Fatal("the faulted statement succeeded")
		}
		if c.InTxn() {
			_ = c.Rollback()
		}
		c.Release(execErr)
		if err := sqlkv.WrapErrorForTest(&spec, ctx, iqkvs.OpDelete, true, execErr); iqkvs.IsAmbiguous(err) {
			t.Errorf("a statement that failed inside a transaction is ambiguous: %v", err)
		}
		if fake.Applied("delete") != 0 {
			t.Errorf("a rolled-back statement was applied %d times", fake.Applied("delete"))
		}

		var isolations []sql.IsolationLevel
		for _, call := range fake.Calls() {
			if call.Kind == fakedb.KindBegin {
				isolations = append(isolations, sql.IsolationLevel(call.TxOptions.Isolation))
			}
		}
		if len(isolations) != 2 || isolations[0] != sql.LevelSerializable || isolations[1] != sql.LevelReadCommitted {
			t.Errorf("BeginTx was asked for %v", isolations)
		}
	}
}

// TestRowsAreCopiedAndAnEmptyValueIsFound reads through Query and Next, the
// path every read takes on this executor.
func TestRowsAreCopiedAndAnEmptyValueIsFound(t *testing.T) {
	fake := fakedb.New(fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
		return fakedb.Result{Columns: []string{"v", "n", "z"}, Rows: [][]driver.Value{
			{[]byte("abc"), int64(-7), nil},
			{[]byte{}, "42", nil},
		}}
	}})
	x := newExecutor(t, fake, true)
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	table, _ := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	c, err := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleRead)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(nil)
	st, _ := c.Stmt(table.Lookup(sqlkv.StmtGet))
	if err := st.Query(); err != nil {
		t.Fatal(err)
	}
	if !st.Next() {
		t.Fatalf("no first row: %v", st.Err())
	}
	first := st.ColumnBlob(0, nil)
	if string(first) != "abc" || st.ColumnInt64(1) != -7 || !st.ColumnNull(2) || st.ColumnNull(0) {
		t.Errorf("the first row read %q %d %v", first, st.ColumnInt64(1), st.ColumnNull(2))
	}
	if got := st.ColumnBlob(0, []byte("x")); string(got) != "xabc" {
		t.Errorf("ColumnBlob did not append: %q", got)
	}
	if !st.Next() {
		t.Fatalf("no second row: %v", st.Err())
	}
	// An empty value is told from NULL by ColumnNull; ColumnBlob appends its
	// no bytes to dst, as append does.
	if v := st.ColumnBlob(0, nil); len(v) != 0 || st.ColumnNull(0) {
		t.Errorf("an empty value read as %#v, null %v", v, st.ColumnNull(0))
	}
	if st.ColumnInt64(1) != 42 {
		t.Errorf("an integer delivered as text read as %d", st.ColumnInt64(1))
	}
	if string(first) != "abc" {
		t.Errorf("the next row overwrote the first one's bytes: %q", first)
	}
	if st.Next() || st.Err() != nil {
		t.Errorf("past the last row: %v", st.Err())
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArraysFollowTheExecutorsBinding(t *testing.T) {
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	table, _ := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	get := table.Lookup(sqlkv.StmtGet)
	for _, arrays := range []sqlkv.ArrayBind{sqlkv.ArrayNative, sqlkv.ArrayTextLiteral, sqlkv.ArrayNone} {
		fake := fakedb.New(fakedb.Options{})
		x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: fake.DB(), Owned: true, Arrays: arrays})
		if err != nil {
			t.Fatal(err)
		}
		c, _ := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleRead)
		st, _ := c.Stmt(get)
		st.BindBlobs(sqlkv.ParamKeys, [][]byte{[]byte("a"), nil})
		st.BindInt64s(sqlkv.ParamTTLs, []int64{0, 5})
		err = st.Query()
		_ = st.Close()
		c.Release(err)
		_ = x.Close()
		if arrays == sqlkv.ArrayNone {
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("an executor with no arrays bound one: %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("arrays %d: %v", arrays, err)
		}
		call := fake.Calls()[0]
		keys, ttls := call.Arg(get.Pos(sqlkv.ParamKeys)), call.Arg(get.Pos(sqlkv.ParamTTLs))
		switch arrays {
		case sqlkv.ArrayNative:
			bs, _ := keys.([][]byte)
			if len(bs) != 2 || bs[1] == nil {
				t.Errorf("native keys bound as %#v", keys)
			}
			if vs, _ := ttls.([]int64); len(vs) != 2 || vs[1] != 5 {
				t.Errorf("native ttls bound as %#v", ttls)
			}
		case sqlkv.ArrayTextLiteral:
			if keys != `{"\\x61","\\x"}` || ttls != "{0,5}" {
				t.Errorf("text literals bound as %v and %v", keys, ttls)
			}
		case sqlkv.ArrayNone:
		}
	}
	if _, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an executor with no pool: %v", err)
	}
}

// TestAMalformedIntegerFailsTheRow: a text protocol delivers every integer as
// text, and an integer column that comes back as something that is not one
// fails the read as corrupt. Reading it as 0 would hand the core a write
// counter, a life or a deadline nobody wrote.
func TestAMalformedIntegerFailsTheRow(t *testing.T) {
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	table, err := sqlkv.Render(spec.Dialect(), spec.Names, spec.SQL)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []driver.Value{
		[]byte("12a"), []byte(""), []byte(" 1"), []byte("1 "), []byte("0x10"), []byte("1_000"),
		[]byte("1.5"), []byte("-"), []byte("9223372036854775808"), []byte("-9223372036854775809"),
		"seven", 1.5, true,
	} {
		fake := fakedb.New(fakedb.Options{Script: func(*fakedb.Call) fakedb.Result {
			return fakedb.Result{Columns: []string{"n"}, Rows: [][]driver.Value{{bad}, {int64(1)}}}
		}})
		x := newExecutor(t, fake, true)
		c, err := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleRead)
		if err != nil {
			t.Fatal(err)
		}
		st, _ := c.Stmt(table.Lookup(sqlkv.StmtGet))
		if err := st.Query(); err != nil {
			t.Fatal(err)
		}
		if !st.Next() {
			t.Fatalf("%#v: no row: %v", bad, st.Err())
		}
		if n := st.ColumnInt64(0); n != 0 {
			t.Errorf("%#v read as %d", bad, n)
		}
		if st.Next() {
			t.Errorf("%#v: the rows went on after a column failed", bad)
		}
		rerr := st.Err()
		_ = st.Close()
		c.Release(rerr)
		var xe *sqlkv.ExecError
		if !errors.As(rerr, &xe) || !errors.Is(rerr, iqkvs.ErrCorrupt) {
			t.Fatalf("%#v: the row failed with %v, not a corrupt ExecError", bad, rerr)
		}
		if xe.Phase != sqlkv.PhaseStatement || xe.NotSent {
			t.Errorf("%#v: the failure says phase %v, not sent %v", bad, xe.Phase, xe.NotSent)
		}
		if s, ok := bad.([]byte); ok && len(s) > 1 && strings.Contains(rerr.Error(), string(s)) {
			t.Errorf("the failure prints the column's content: %v", rerr)
		}
		werr := sqlkv.WrapErrorForTest(&spec, testutil.CleanupContext(t), iqkvs.OpGet, false, rerr)
		var oe *iqkvs.OpError
		if !errors.As(werr, &oe) || oe.Kind != iqkvs.KindCorrupt || !errors.Is(werr, iqkvs.ErrCorrupt) {
			t.Errorf("%#v: the caller is told %v", bad, werr)
		}
	}

	// What does parse, in every form a driver delivers an integer in.
	fake := fakedb.New(fakedb.Options{Script: func(*fakedb.Call) fakedb.Result {
		return fakedb.Result{Rows: [][]driver.Value{{
			[]byte("-9223372036854775808"), []byte("+7"), []byte("007"), "9223372036854775807", int64(-3), nil,
		}}}
	}})
	x := newExecutor(t, fake, true)
	c, _ := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleRead)
	defer c.Release(nil)
	st, _ := c.Stmt(table.Lookup(sqlkv.StmtGet))
	if err := st.Query(); err != nil || !st.Next() {
		t.Fatalf("no row: %v %v", err, st.Err())
	}
	want := []int64{math.MinInt64, 7, 7, math.MaxInt64, -3, 0}
	for i, w := range want {
		if got := st.ColumnInt64(i); got != w {
			t.Errorf("column %d read as %d, want %d", i, got, w)
		}
	}
	if st.Next() || st.Err() != nil {
		t.Errorf("a well-formed row failed: %v", st.Err())
	}
	_ = st.Close()
}

// TestReadMetaRefusesAMalformedSchemaVersion: the meta row's version is the
// first integer every store reads, at Open.
func TestReadMetaRefusesAMalformedSchemaVersion(t *testing.T) {
	fake := fakedb.New(fakedb.Options{Script: func(*fakedb.Call) fakedb.Result {
		return fakedb.Result{Rows: [][]driver.Value{{[]byte("1x"), make([]byte, 16), []byte("row-per-key")}}}
	}})
	x := newExecutor(t, fake, true)
	_, err := sqlkv.ReadMeta(testutil.CleanupContext(t), fakedb.FakeSpec(sqlkv.EnginePostgres), x)
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Fatalf("a schema_version of 1x was read: %v", err)
	}
}

// TestTheTransactionModesMapToIsolationLevels: the default mapping, which the
// MySQL driver uses as it is; TxRepeatableRead is MySQL's Txn.
func TestTheTransactionModesMapToIsolationLevels(t *testing.T) {
	want := map[sqlkv.TxMode]driver.TxOptions{
		sqlkv.TxReadSnapshot:   {Isolation: driver.IsolationLevel(sql.LevelRepeatableRead), ReadOnly: true},
		sqlkv.TxReadWrite:      {Isolation: driver.IsolationLevel(sql.LevelReadCommitted)},
		sqlkv.TxSerializable:   {Isolation: driver.IsolationLevel(sql.LevelSerializable)},
		sqlkv.TxRepeatableRead: {Isolation: driver.IsolationLevel(sql.LevelRepeatableRead)},
		sqlkv.TxImmediate:      {},
	}
	for mode, opts := range want {
		fake := fakedb.New(fakedb.Options{})
		x := newExecutor(t, fake, true)
		if x.Traits() != (sqlkv.Traits{}) {
			t.Errorf("the database/sql executor declares %+v", x.Traits())
		}
		c, err := x.Acquire(testutil.CleanupContext(t), sqlkv.RoleWrite)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Begin(mode); err != nil {
			t.Fatalf("%v: %v", mode, err)
		}
		_ = c.Rollback()
		c.Release(nil)
		calls := fake.Calls()
		if len(calls) == 0 || calls[0].Kind != fakedb.KindBegin || calls[0].TxOptions != opts {
			t.Errorf("%v began with %+v, want %+v", mode, calls, opts)
		}
		if mode.String() == "" || strings.HasPrefix(mode.String(), "txmode(") {
			t.Errorf("%d has no name", mode)
		}
	}
}
