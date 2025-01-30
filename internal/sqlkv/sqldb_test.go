package sqlkv_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"database/sql/driver"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
	"math"
	"math/big"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// pki is a test certificate authority and the server certificates the
// ladder meets: one for the host, one for another name, a self-signed one,
// an expired one, and a second authority that signed none of them.
type pki struct {
	ca, other                            *x509.CertPool
	good, wrongHost, selfSigned, expired tls.Certificate
}

func newPKI(t *testing.T) pki {
	t.Helper()
	caKey, caCert := makeCert(t, "test CA", nil, nil, true, time.Now().Add(time.Hour))
	_, otherCert := makeCert(t, "other CA", nil, nil, true, time.Now().Add(time.Hour))
	p := pki{ca: x509.NewCertPool(), other: x509.NewCertPool()}
	p.ca.AddCert(caCert)
	p.other.AddCert(otherCert)
	leaf := func(host string, signer *ecdsa.PrivateKey, parent *x509.Certificate, notAfter time.Time) tls.Certificate {
		key, cert := makeCertFor(t, host, signer, parent, notAfter)
		return tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key, Leaf: cert}
	}
	p.good = leaf("localhost", caKey, caCert, time.Now().Add(time.Hour))
	p.wrongHost = leaf("db.invalid", caKey, caCert, time.Now().Add(time.Hour))
	p.selfSigned = leaf("localhost", nil, nil, time.Now().Add(time.Hour))
	p.expired = leaf("localhost", caKey, caCert, time.Now().Add(-time.Hour))
	return p
}

// makeCert makes a CA certificate.
func makeCert(t *testing.T, cn string, signer *ecdsa.PrivateKey, parent *x509.Certificate, isCA bool, notAfter time.Time) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter,
		IsCA: isCA, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	if parent == nil {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

// makeCertFor makes a server certificate for a host, signed by the signer,
// or by itself when there is none.
func makeCertFor(t *testing.T, host string, signer *ecdsa.PrivateKey, parent *x509.Certificate, notAfter time.Time) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: host},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter,
		DNSNames:    []string{host},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if host == "localhost" {
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	if parent == nil {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

// testHost is the host every handshake here dials, as a driver names it.
const testHost = "localhost:5432"

// dialTLS runs one TLS handshake over loopback, the client with cfg and the
// server presenting cert, and returns the client's error.
func dialTLS(t *testing.T, cfg *tls.Config, server tls.Certificate) error {
	t.Helper()
	// A loopback socket rather than net.Pipe: a client that fails the
	// handshake writes an alert while the server is still writing its
	// flight, which an unbuffered pipe deadlocks on.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		srv, err := ln.Accept()
		if err != nil {
			return
		}
		defer srv.Close()
		s := tls.Server(srv, &tls.Config{Certificates: []tls.Certificate{server}, MinVersion: tls.VersionTLS12})
		_ = s.Handshake()
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 5*time.Second)
	defer cancel()
	return tls.Client(client, cfg).HandshakeContext(ctx)
}

// baseTLS is the configuration a driver starts from: the roots of
// Config.TLS.
func baseTLS(roots *x509.CertPool) *tls.Config {
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
}

// handshake runs one TLS handshake, the client as both drivers dial at
// Open: the library's verification off, the Verifier's on the handshake's
// state, recording under prefer and require and failing under the verify
// modes. It returns the outcome and the recorded verification.
func handshake(t *testing.T, mode sqlkv.SSLMode, roots *x509.CertPool, server tls.Certificate) (sqlkv.Outcome, bool, string) {
	t.Helper()
	base := baseTLS(roots)
	v := sqlkv.NewVerifier(base, testHost, mode)
	var (
		verified bool
		reason   string
	)
	cfg := base.Clone()
	cfg.ServerName = "localhost"
	cfg.InsecureSkipVerify = true
	cfg.VerifyConnection = v.VerifyConnection(func(ok bool, why string) { verified, reason = ok, why })
	if err := dialTLS(t, cfg, server); err != nil {
		return sqlkv.OutcomeFailed, false, reason
	}
	return sqlkv.OutcomeTLS, verified, reason
}

// TestTheLadder covers every sslmode and every way a
// dial can end, with real handshakes against certificates made here. The
// only plaintext outcomes are prefer against a server that offers no TLS,
// and disable.
func TestTheLadder(t *testing.T) {
	p := newPKI(t)
	type cell struct {
		mode     sqlkv.TransportMode // 0: refused
		reason   string
		retry    bool
		verified bool
	}
	type scenario struct {
		name string
		run  func(mode sqlkv.SSLMode) (sqlkv.Outcome, bool, string)
		// pool dials the same server again as a pool's later connection
		// at the floor Open reached; nil where nothing answers TLS.
		pool func(floor sqlkv.Transport) error
	}
	tlsTo := func(name string, roots *x509.CertPool, cert tls.Certificate) scenario {
		return scenario{
			name: name,
			run:  func(m sqlkv.SSLMode) (sqlkv.Outcome, bool, string) { return handshake(t, m, roots, cert) },
			pool: func(floor sqlkv.Transport) error {
				return dialTLS(t, sqlkv.FloorTLS(baseTLS(roots), testHost, floor), cert)
			},
		}
	}
	failed := func(name, why string) scenario {
		return scenario{name: name, run: func(sqlkv.SSLMode) (sqlkv.Outcome, bool, string) { return sqlkv.OutcomeFailed, false, why }}
	}
	scenarios := []scenario{
		tlsTo("verifiable", p.ca, p.good),
		tlsTo("unknown authority", p.other, p.good),
		tlsTo("self-signed", p.ca, p.selfSigned),
		tlsTo("host mismatch", p.ca, p.wrongHost),
		tlsTo("expired", p.ca, p.expired),
		{name: "no TLS offered", run: func(sqlkv.SSLMode) (sqlkv.Outcome, bool, string) { return sqlkv.OutcomeNoTLSOffered, false, "" }},
		failed("handshake error", "the TLS handshake failed"),
		failed("network error", "connection refused"),
		failed("timeout", "i/o timeout"),
	}
	const (
		verified   = sqlkv.TransportTLSVerified
		unverified = sqlkv.TransportTLSUnverified
		plain      = sqlkv.TransportPlaintext
	)
	unknown := "certificate signed by an unknown authority"
	expired := "certificate expired or not yet valid"
	mismatch := "certificate not valid for host localhost"
	want := map[sqlkv.SSLMode]map[string]cell{
		sqlkv.SSLPrefer: {
			"verifiable": {mode: verified, verified: true}, "unknown authority": {mode: unverified, reason: unknown},
			"self-signed": {mode: unverified, reason: unknown}, "host mismatch": {mode: unverified, reason: mismatch},
			"expired": {mode: unverified, reason: expired}, "no TLS offered": {mode: plain, reason: "server offers no TLS", retry: true},
		},
		sqlkv.SSLRequire: {
			"verifiable": {mode: verified, verified: true}, "unknown authority": {mode: unverified, reason: unknown},
			"self-signed": {mode: unverified, reason: unknown}, "host mismatch": {mode: unverified, reason: mismatch},
			"expired": {mode: unverified, reason: expired},
		},
		sqlkv.SSLVerifyCA: {
			"verifiable":    {mode: verified, reason: "host name not checked (verify-ca)", verified: true},
			"host mismatch": {mode: verified, reason: "host name not checked (verify-ca)", verified: true},
		},
		sqlkv.SSLVerifyFull: {
			"verifiable": {mode: verified, verified: true},
		},
	}
	modes := []sqlkv.SSLMode{sqlkv.SSLPrefer, sqlkv.SSLRequire, sqlkv.SSLVerifyCA, sqlkv.SSLVerifyFull, sqlkv.SSLDisable}
	for _, mode := range modes {
		for _, sc := range scenarios {
			t.Run(mode.String()+"/"+sc.name, func(t *testing.T) {
				o, ok, why := sc.run(mode)
				tr, retry, err := sqlkv.Decide(mode, o, ok, why)
				w, listed := want[mode][sc.name]
				if mode == sqlkv.SSLDisable {
					w, listed = cell{mode: plain, reason: "sslmode=disable"}, true
				}
				if !listed {
					var te *sqlkv.TransportError
					if err == nil || !errors.As(err, &te) || tr.Mode != 0 || retry {
						t.Fatalf("not refused: %+v retry %v err %v", tr, retry, err)
					}
					if !strings.Contains(err.Error(), "sslmode="+mode.String()) {
						t.Errorf("the refusal does not name the sslmode: %v", err)
					}
					// Refused is an authentication failure: invalid, never
					// retried. The client library hands it over inside its
					// own connect error, which an engine's classifier may
					// class as unavailable; the refusal keeps its class.
					// The caller's error says which sslmode refused, why and
					// what would connect.
					spec := connectSpec()
					for _, refusal := range []error{err, &connectError{err}} {
						werr := sqlkv.OpenError(testutil.CleanupContext(t), &spec, refusal)
						var oe *iqkvs.OpError
						isOp := errors.As(werr, &oe)
						if !isOp || oe.Kind != iqkvs.KindInvalid || oe.Retry != iqkvs.RetryNever {
							t.Errorf("the refusal reaches the caller as %v", werr)
						}
						for _, want := range []string{"sslmode=" + mode.String(), te.Reason, te.Hint} {
							if !strings.Contains(werr.Error(), want) {
								t.Errorf("the caller's error does not say %q: %v", want, werr)
							}
						}
					}
					return
				}
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				if tr.Mode != w.mode || retry != w.retry || tr.SSLMode != mode {
					t.Errorf("reached %v (retry %v), want %v (retry %v)", tr.Mode, retry, w.mode, w.retry)
				}
				if w.reason != "" && tr.Reason != w.reason {
					t.Errorf("reason %q, want %q", tr.Reason, w.reason)
				}
				if mode != sqlkv.SSLDisable && o == sqlkv.OutcomeTLS && ok != w.verified {
					t.Errorf("the handshake recorded verified %v, want %v", ok, w.verified)
				}
				// The pool's later connections dial the same server at the
				// floor Open reached, and reach it: a store Open accepted
				// can open a second connection.
				if sc.pool != nil && (tr.Mode == verified || tr.Mode == unverified) {
					if err := sc.pool(tr); err != nil {
						t.Errorf("a later connection at the %v floor failed: %v", tr.Mode, err)
					}
				}
				if tr.Mode == plain && mode != sqlkv.SSLDisable && (mode != sqlkv.SSLPrefer || sc.name != "no TLS offered") {
					t.Errorf("plaintext reached under %v after %s", mode, sc.name)
				}
				if !strings.Contains(tr.Note(), tr.Mode.String()) {
					t.Errorf("the note does not name the mode: %s", tr.Note())
				}
				if tr.Mode != verified && tr.Mode != sqlkv.TransportBorrowed && mode != sqlkv.SSLDisable &&
					!strings.Contains(tr.Note(), "sslmode=verify-full") {
					t.Errorf("the note on a step down does not recommend verify-full: %s", tr.Note())
				}
			})
		}
	}
}

// TestCheckTellsVerifiedFromUnverified: with the authority that signed the
// certificate configured the handshake is verified, and with another it is
// not; under a verify mode the second fails the handshake.
func TestCheckTellsVerifiedFromUnverified(t *testing.T) {
	p := newPKI(t)
	if o, ok, why := handshake(t, sqlkv.SSLPrefer, p.ca, p.good); o != sqlkv.OutcomeTLS || !ok {
		t.Errorf("the right authority: %v verified %v (%s)", o, ok, why)
	}
	if o, ok, why := handshake(t, sqlkv.SSLPrefer, p.other, p.good); o != sqlkv.OutcomeTLS || ok || why != "certificate signed by an unknown authority" {
		t.Errorf("another authority: %v verified %v (%s)", o, ok, why)
	}
	if o, _, _ := handshake(t, sqlkv.SSLVerifyFull, p.other, p.good); o != sqlkv.OutcomeFailed {
		t.Errorf("another authority under verify-full: %v", o)
	}
	v := sqlkv.NewVerifier(nil, "localhost", sqlkv.SSLRequire)
	if ok, why, err := v.Check(tls.ConnectionState{}); ok || err != nil || why == "" {
		t.Errorf("no certificate under require: %v %q %v", ok, why, err)
	}
	if ok, _, err := sqlkv.NewVerifier(nil, "localhost", sqlkv.SSLVerifyCA).Check(tls.ConnectionState{}); ok || err == nil {
		t.Errorf("no certificate under verify-ca: %v %v", ok, err)
	}
}

func TestParseSSLMode(t *testing.T) {
	for s, want := range map[string]sqlkv.SSLMode{
		"": sqlkv.SSLPrefer, "prefer": sqlkv.SSLPrefer, "require": sqlkv.SSLRequire,
		"verify-ca": sqlkv.SSLVerifyCA, "verify-full": sqlkv.SSLVerifyFull, "disable": sqlkv.SSLDisable,
	} {
		got, err := sqlkv.ParseSSLMode(s)
		if err != nil || got != want {
			t.Errorf("%q: %v %v", s, got, err)
		}
		if s != "" && got.String() != s {
			t.Errorf("%v prints as %q", got, got.String())
		}
	}
	_, err := sqlkv.ParseSSLMode("allow")
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "sslmode=prefer") {
		t.Errorf("allow: %v", err)
	}
	for _, bad := range []string{"Prefer", "verify_full", "true", "on", " prefer"} {
		if _, err := sqlkv.ParseSSLMode(bad); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%q accepted: %v", bad, err)
		}
	}
}

func TestTheFloor(t *testing.T) {
	modes := []sqlkv.TransportMode{0, sqlkv.TransportTLSVerified, sqlkv.TransportTLSUnverified, sqlkv.TransportPlaintext, sqlkv.TransportBorrowed}
	allowed := map[[2]sqlkv.TransportMode]bool{
		{sqlkv.TransportTLSVerified, sqlkv.TransportTLSVerified}:     true,
		{sqlkv.TransportTLSUnverified, sqlkv.TransportTLSVerified}:   true,
		{sqlkv.TransportTLSUnverified, sqlkv.TransportTLSUnverified}: true,
		{sqlkv.TransportPlaintext, sqlkv.TransportTLSVerified}:       true,
		{sqlkv.TransportPlaintext, sqlkv.TransportTLSUnverified}:     true,
		{sqlkv.TransportPlaintext, sqlkv.TransportPlaintext}:         true,
	}
	for _, floor := range modes {
		for _, got := range modes {
			want := allowed[[2]sqlkv.TransportMode{floor, got}] || floor == sqlkv.TransportBorrowed
			if sqlkv.FloorAllows(floor, got) != want {
				t.Errorf("FloorAllows(%v, %v) = %v", floor, got, !want)
			}
		}
	}
}

func TestStepDownsAreTheTransportsBelowTheMode(t *testing.T) {
	for _, c := range []struct {
		t    sqlkv.Transport
		want bool
	}{
		{sqlkv.Transport{Mode: sqlkv.TransportTLSVerified}, false},
		{sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLRequire}, true},
		{sqlkv.Transport{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLPrefer}, true},
		{sqlkv.Transport{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLDisable}, false},
		{sqlkv.Transport{Mode: sqlkv.TransportBorrowed}, false},
		{sqlkv.SocketTransport(sqlkv.SSLPrefer), false},
		{sqlkv.SocketTransport(sqlkv.SSLDisable), false},
	} {
		if c.t.SteppedDown() != c.want {
			t.Errorf("%+v stepped down %v", c.t, !c.want)
		}
	}
	// A socket cannot take the advice a network transport's note gives:
	// both drivers refuse verify-full for a socket host.
	if note := sqlkv.SocketTransport(sqlkv.SSLPrefer).Note(); strings.Contains(note, "verify-full") ||
		!strings.Contains(note, "unix socket") {
		t.Errorf("the socket note: %s", note)
	}
	if note := (sqlkv.Transport{Mode: sqlkv.TransportBorrowed}).Note(); !strings.Contains(note, "borrowed") {
		t.Errorf("the borrowed note: %s", note)
	}
}

// TestAVerifyModeNeverAcceptsAnUnverifiedHandshake: a driver whose hook
// recorded a failed verification instead of failing the handshake still gets
// a refusal under the verify modes, never unverified TLS.
func TestAVerifyModeNeverAcceptsAnUnverifiedHandshake(t *testing.T) {
	for _, mode := range []sqlkv.SSLMode{sqlkv.SSLVerifyCA, sqlkv.SSLVerifyFull} {
		tr, retry, err := sqlkv.Decide(mode, sqlkv.OutcomeTLS, false, "certificate signed by an unknown authority")
		if err == nil || retry || tr.Mode != 0 {
			t.Errorf("%v accepted an unverified handshake: %+v retry %v", mode, tr, retry)
		}
	}
}

// TestThePoolNeverFallsBelowItsFloor: a later connection dials at the floor
// Open reached and verifies what Open's handshake verified, the chain, and
// the host name unless Open's sslmode was verify-ca, failing rather than
// reaching less; its refusal names the floor and the sslmode. A
// tls-unverified floor demands TLS and nothing more; a plaintext or a
// borrowed one dials no TLS.
func TestThePoolNeverFallsBelowItsFloor(t *testing.T) {
	p := newPKI(t)
	verifiedUnder := func(m sqlkv.SSLMode) sqlkv.Transport {
		return sqlkv.Transport{Mode: sqlkv.TransportTLSVerified, SSLMode: m}
	}
	cases := []struct {
		name   string
		floor  sqlkv.Transport
		roots  *x509.CertPool
		server tls.Certificate
		reason string // empty: the connection is made
	}{
		{"verified under prefer, the same server", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.good, ""},
		{"verified under prefer, now self-signed", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.selfSigned, "certificate signed by an unknown authority"},
		{"verified under prefer, now for another name", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.wrongHost, "certificate not valid for host localhost"},
		{"verified under prefer, now expired", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.expired, "certificate expired or not yet valid"},
		{"verified under require, now another authority", verifiedUnder(sqlkv.SSLRequire), p.other, p.good, "certificate signed by an unknown authority"},
		{"verified under verify-full, now for another name", verifiedUnder(sqlkv.SSLVerifyFull), p.ca, p.wrongHost, "certificate not valid for host localhost"},
		{"verified under verify-ca, for another name", verifiedUnder(sqlkv.SSLVerifyCA), p.ca, p.wrongHost, ""},
		{"verified under verify-ca, now self-signed", verifiedUnder(sqlkv.SSLVerifyCA), p.ca, p.selfSigned, "certificate signed by an unknown authority"},
		{"unverified, self-signed", sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLPrefer}, p.ca, p.selfSigned, ""},
		{"unverified, expired", sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLRequire}, p.other, p.expired, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			base := baseTLS(c.roots)
			cfg := sqlkv.FloorTLS(base, testHost, c.floor)
			if cfg == nil || cfg.ServerName != "localhost" || base.InsecureSkipVerify || base.VerifyConnection != nil {
				t.Fatalf("the floor's configuration: %+v, from a base it changed to %+v", cfg, base)
			}
			err := dialTLS(t, cfg, c.server)
			if c.reason == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			var te *sqlkv.TransportError
			ok := errors.As(err, &te)
			if !ok || te.Floor != c.floor.Mode || te.SSLMode != c.floor.SSLMode || te.Reason != c.reason {
				t.Fatalf("a connection below the floor: %v", err)
			}
			for _, want := range []string{"tls-verified floor", "sslmode=" + c.floor.SSLMode.String(), c.reason} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			spec := connectSpec()
			for _, refusal := range []error{err, &connectError{err}} {
				werr := sqlkv.WrapErrorForTest(&spec, testutil.CleanupContext(t), iqkvs.OpSet, true, refusal)
				var oe *iqkvs.OpError
				ok := errors.As(werr, &oe)
				if !ok || oe.Kind != iqkvs.KindInvalid || oe.Retry != iqkvs.RetryNever || oe.Ambiguous {
					t.Errorf("a later connection below the floor reaches the caller as %v", oe)
				}
				if !strings.Contains(werr.Error(), "tls-verified floor") || !strings.Contains(werr.Error(), c.reason) {
					t.Errorf("the caller's error does not name the floor and why: %v", werr)
				}
			}
		})
	}
	for _, floor := range []sqlkv.Transport{
		{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLPrefer},
		{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLDisable},
		{Mode: sqlkv.TransportBorrowed},
		{},
	} {
		if cfg := sqlkv.FloorTLS(baseTLS(p.ca), testHost, floor); cfg != nil {
			t.Errorf("a %v floor dials TLS", floor.Mode)
		}
	}
}

// connectError stands for a client library's connect error, as
// pgconn.ConnectError wraps every failure to connect, a refused TLS
// verification included.
type connectError struct{ err error }

func (e *connectError) Error() string { return "failed to connect: " + e.err.Error() }
func (e *connectError) Unwrap() error { return e.err }

// connectSpec is the PostgreSQL fake spec with a classifier that classes a
// connect error as unavailable, as an engine may.
func connectSpec() sqlkv.Spec {
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	spec.Classify = func(err error) sqlkv.Class {
		if errors.As(err, new(*connectError)) {
			return sqlkv.ClassUnavailable
		}
		return sqlkv.ClassUnknown
	}
	return spec
}

// TestARefusalsTextHoldsNothingButTheCores: the caller's error carries the
// refusal's own text and never the error it wraps, which a client library
// may have written with the server's words in it.
func TestARefusalsTextHoldsNothingButTheCores(t *testing.T) {
	refusal := &sqlkv.TransportError{
		SSLMode: sqlkv.SSLRequire, Reason: "the server offers no TLS", Hint: "enable TLS on the server",
		Err: errors.New("server said: password=hunter2"),
	}
	spec := connectSpec()
	werr := sqlkv.OpenError(testutil.CleanupContext(t), &spec, &connectError{refusal})
	if strings.Contains(werr.Error(), "hunter2") || !strings.Contains(werr.Error(), refusal.Error()) {
		t.Errorf("the caller's error: %v", werr)
	}
	if !errors.Is(werr, refusal.Err) {
		t.Error("the wrapped error is no longer reachable through Unwrap")
	}
}
