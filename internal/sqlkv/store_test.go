package sqlkv_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// fixedClock is a clock that reports one instant, and counts its reads.
type fixedClock struct {
	t     time.Time
	reads atomic.Int64
	on    func()
}

func (c *fixedClock) Now() time.Time {
	c.reads.Add(1)
	if c.on != nil {
		c.on()
	}
	return c.t
}

type fakeStore struct {
	*sqlkv.Store
	fake  *fakedb.Fake
	table sqlkv.Table
}

func newFakeStore(t *testing.T, e sqlkv.Engine, o fakedb.Options, mod func(*sqlkv.Options)) fakeStore {
	t.Helper()
	fake := fakedb.New(o)
	spec := fakedb.FakeSpec(e)
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: fake.DB(), Owned: true, ReplaySafe: o.ReplaySafe, Arrays: spec.Arrays})
	if err != nil {
		t.Fatal(err)
	}
	opts := sqlkv.Options{Spec: spec, Exec: x, StoreTag: sqlkv.StoreTag{1, 2, 3, 4, 5, 6, 7, 8}}
	if mod != nil {
		mod(&opts)
	}
	s, err := sqlkv.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return fakeStore{Store: s, fake: fake, table: s.Table()}
}

// statementCalls returns the calls that ran statements, in order.
func statementCalls(f *fakedb.Fake) []fakedb.Call {
	var out []fakedb.Call
	for _, c := range f.Calls() {
		if c.Kind == fakedb.KindExec || c.Kind == fakedb.KindQuery {
			out = append(out, c)
		}
	}
	return out
}

func kinds(f *fakedb.Fake) []fakedb.CallKind {
	calls := f.Calls()
	out := make([]fakedb.CallKind, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.Kind)
	}
	return out
}

// TestThePointOperationsBindWhatTheEngineExpects runs Get, Set and Delete on
// both engines' specs and reads back every argument by its parameter: the
// key and value as bytes, a fresh non-zero life, the clock in the form the
// engine's strategy names, and nothing else.
func TestThePointOperationsBindWhatTheEngineExpects(t *testing.T) {
	when := time.Date(2000, 10, 5, 12, 0, 0, 123_456_789, time.UTC)
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		t.Run(e.String(), func(t *testing.T) {
			clk := &fixedClock{t: when}
			s := newFakeStore(t, e, fakedb.Options{}, func(o *sqlkv.Options) { o.Clock = clk })
			ctx := testutil.CleanupContext(t)
			if err := s.Set(ctx, "key\x00k", []byte("value")); err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.Get(ctx, "key\x00k"); err != nil {
				t.Fatal(err)
			}
			if err := s.Delete(ctx, "key\x00k"); err != nil {
				t.Fatal(err)
			}

			calls := statementCalls(s.fake)
			if len(calls) != 3 || calls[0].Name != "set" || calls[1].Name != "get" || calls[2].Name != "delete" {
				t.Fatalf("the statements run were %+v", calls)
			}
			for i, id := range []sqlkv.StmtID{sqlkv.StmtSet, sqlkv.StmtGet, sqlkv.StmtDelete} {
				r := s.table.Lookup(id)
				call := calls[i]
				arg := func(p sqlkv.Param) any { return call.Arg(r.Pos(p)) }
				if k, _ := arg(sqlkv.ParamKey).([]byte); string(k) != "key\x00k" {
					t.Errorf("%s: the key was bound as %#v", r.Name, arg(sqlkv.ParamKey))
				}
				// Every engine binds an injected clock as @now, exactly: the
				// networked engines read COALESCE(@now, the server's clock).
				if arg(sqlkv.ParamNow) != when.UnixMilli() {
					t.Errorf("%s: @now was %v, want %d", r.Name, arg(sqlkv.ParamNow), when.UnixMilli())
				}
				if off, _ := arg(sqlkv.ParamOff).(int64); off != 0 {
					t.Errorf("%s: @off was %d, want 0", r.Name, off)
				}
				wantBound := map[sqlkv.Param]bool{sqlkv.ParamKey: true, sqlkv.ParamNow: true, sqlkv.ParamOff: true}
				if id == sqlkv.StmtSet {
					wantBound[sqlkv.ParamValue], wantBound[sqlkv.ParamLife] = true, true
					if v, _ := arg(sqlkv.ParamValue).([]byte); string(v) != "value" {
						t.Errorf("set: the value was bound as %#v", arg(sqlkv.ParamValue))
					}
					if life, _ := arg(sqlkv.ParamLife).(int64); life == 0 {
						t.Errorf("set: the life was bound as %#v", arg(sqlkv.ParamLife))
					}
				}
				for _, p := range sqlkv.Params() {
					if bound := arg(p) != nil; bound != wantBound[p] {
						t.Errorf("%s: parameter %s bound %v, want %v", r.Name, p, bound, wantBound[p])
					}
				}
			}

			want := []fakedb.CallKind{fakedb.KindExec, fakedb.KindQuery, fakedb.KindExec}
			if e == sqlkv.EngineSQLite {
				want = []fakedb.CallKind{
					fakedb.KindBegin, fakedb.KindExec, fakedb.KindCommit,
					fakedb.KindQuery,
					fakedb.KindBegin, fakedb.KindExec, fakedb.KindCommit,
				}
			}
			if got := kinds(s.fake); !equalKinds(got, want) {
				t.Errorf("the calls were %v, want %v", got, want)
			}
		})
	}
}

func equalKinds(a, b []fakedb.CallKind) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestTheClockIsReadAfterTheWriteLock is the reason WriteImmediate exists:
// a deadline is computed from a clock read after BEGIN IMMEDIATE returned,
// so a wait for the lock never makes it early.
func TestTheClockIsReadAfterTheWriteLock(t *testing.T) {
	var s fakeStore
	var beginsAtRead []int
	clk := &fixedClock{t: time.Now()}
	clk.on = func() {
		n := 0
		for _, c := range s.fake.Calls() {
			if c.Kind == fakedb.KindBegin {
				n++
			}
		}
		beginsAtRead = append(beginsAtRead, n)
	}
	s = newFakeStore(t, sqlkv.EngineSQLite, fakedb.Options{}, func(o *sqlkv.Options) { o.Clock = clk })
	if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if len(beginsAtRead) != 1 || beginsAtRead[0] != 1 {
		t.Errorf("the clock was read with %v BEGINs already sent; want one read, after the BEGIN", beginsAtRead)
	}
}

func TestAFoundEmptyValueIsEmptyNotNil(t *testing.T) {
	for _, stored := range []driver.Value{[]byte{}, nil} {
		s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
			return fakedb.Result{Columns: []string{"v"}, Rows: [][]driver.Value{{stored}}}
		}}, nil)
		v, found, err := s.Get(testutil.CleanupContext(t), "k")
		if err != nil || !found {
			t.Fatalf("found=%v err=%v", found, err)
		}
		if v == nil || len(v) != 0 {
			t.Errorf("a found empty value (%#v from the driver) was returned as %#v", stored, v)
		}
	}
	s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{}, nil)
	v, found, err := s.Get(testutil.CleanupContext(t), "absent")
	if err != nil || found || v != nil {
		t.Errorf("a miss returned %#v, %v, %v", v, found, err)
	}
}

// TestNotFoundIsDecidedAfterTheRowsSayTheyEnded: a query refused by the
// server, or whose rows fail before the first row, is an error, never a miss.
func TestNotFoundIsDecidedAfterTheRowsSayTheyEnded(t *testing.T) {
	for _, answer := range []fakedb.Result{
		{Err: &fakedb.CodeError{Code: "57P01"}},
		{Fault: fakedb.FaultMidRows},
	} {
		s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
			if c.Name == "get" {
				return answer
			}
			return fakedb.Result{}
		}}, nil)
		_, found, err := s.Get(testutil.CleanupContext(t), "k")
		if err == nil || found || !errors.Is(err, iqkvs.ErrUnavailable) || iqkvs.IsAmbiguous(err) {
			t.Errorf("%+v: a failed read returned found=%v err=%v", answer, found, err)
		}
	}
}

func TestTheGuardRefusesBeforeAnythingIsSent(t *testing.T) {
	s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{}, nil)
	cancelled, cancel := context.WithCancel(testutil.CleanupContext(t))
	cancel()
	big := bytes.Repeat([]byte("v"), (1<<20)+1)
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"nil context", s.Set(nil, "k", nil), iqkvs.ErrInvalidArgument}, //nolint:staticcheck // a nil context is the point
		{"cancelled context, write", s.Set(cancelled, "k", nil), context.Canceled},
		{"cancelled context, read", func() error { _, _, err := s.Get(cancelled, "k"); return err }(), context.Canceled},
		{"key too large", s.Delete(testutil.CleanupContext(t), string(make([]byte, 1025))), iqkvs.ErrKeyTooLarge},
		{"value too large", s.Set(testutil.CleanupContext(t), "k", big), iqkvs.ErrValueTooLarge},
	}
	for _, c := range cases {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, c.err, c.want)
		}
		if iqkvs.IsAmbiguous(c.err) {
			t.Errorf("%s: a refusal before sending is ambiguous", c.name)
		}
	}
	if n := len(s.fake.Calls()); n != 0 {
		t.Errorf("refused operations sent %d calls", n)
	}
	if err := s.Set(testutil.CleanupContext(t), "", []byte("empty key")); err != nil {
		t.Errorf("the empty key was refused: %v", err)
	}
}

func TestAClosedStoreRefusesEverything(t *testing.T) {
	s := newFakeStore(t, sqlkv.EngineSQLite, fakedb.Options{}, nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := testutil.CleanupContext(t)
	_, _, getErr := s.Get(ctx, "k")
	for name, err := range map[string]error{
		"get": getErr, "set": s.Set(ctx, "k", nil), "delete": s.Delete(ctx, "k"), "ping": s.Ping(ctx),
	} {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close: %v", name, err)
		}
	}
	if len(s.fake.Calls()) != 0 {
		t.Error("a closed store sent calls")
	}
	if !s.IsClosed() {
		t.Error("IsClosed is false after Close")
	}
}

func TestCloseIsIdempotentAndConcurrent(t *testing.T) {
	var ran atomic.Int64
	s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{}, func(o *sqlkv.Options) {
		o.OnClosed = func() { ran.Add(1) }
	})
	var wg sync.WaitGroup
	errs := make([]error, 32)
	for i := range errs {
		wg.Add(1)
		go func() { defer wg.Done(); errs[i] = s.Close() }()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Errorf("a concurrent Close returned %v", err)
		}
	}
	if ran.Load() != 1 {
		t.Errorf("OnClosed ran %d times", ran.Load())
	}
}

// countingExec wraps an executor and counts the connections it has handed
// out and not yet had back.
type countingExec struct {
	sqlkv.Executor
	held atomic.Int64
}

func (x *countingExec) Acquire(ctx context.Context, role sqlkv.Role) (sqlkv.Conn, error) {
	c, err := x.Executor.Acquire(ctx, role)
	if err != nil {
		return nil, err
	}
	x.held.Add(1)
	return &countingConn{Conn: c, x: x}, nil
}

type countingConn struct {
	sqlkv.Conn
	x *countingExec
}

func (c *countingConn) Release(err error) {
	c.Conn.Release(err)
	c.x.held.Add(-1)
}

// TestOnClosedWaitsForTheLastOperation closes the store while a read is in
// the middle of its statement: Close returns at once, the read finishes,
// and OnClosed runs exactly once, after the read released its connection.
func TestOnClosedWaitsForTheLastOperation(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var ran atomic.Int64
	var counting *countingExec
	s := newFakeStore(t, sqlkv.EnginePostgres, fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
		if c.Name == "get" {
			close(entered)
			<-release
		}
		return fakedb.Result{}
	}}, func(o *sqlkv.Options) {
		counting = &countingExec{Executor: o.Exec}
		o.Exec = counting
		o.OnClosed = func() {
			if n := counting.held.Load(); n != 0 {
				t.Errorf("OnClosed ran while %d connections were held", n)
			}
			ran.Add(1)
		}
	})
	done := make(chan error, 1)
	go func() {
		_, _, err := s.Get(context.Background(), "k")
		done <- err
	}()
	<-entered
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for an operation in progress")
	}
	if ran.Load() != 0 {
		t.Fatal("OnClosed ran before the operation in progress released its connection")
	}
	close(release)
	if err := <-done; err != nil {
		t.Errorf("the read in progress at Close failed: %v", err)
	}
	if ran.Load() != 1 {
		t.Errorf("OnClosed ran %d times after the last operation", ran.Load())
	}
}

func TestPingAndAccessors(t *testing.T) {
	s := newFakeStore(t, sqlkv.EngineSQLite, fakedb.Options{}, nil)
	if err := s.Ping(testutil.CleanupContext(t)); err != nil {
		t.Fatal(err)
	}
	if calls := statementCalls(s.fake); len(calls) != 1 || calls[0].Name != "ping" {
		t.Errorf("Ping ran %+v", calls)
	}
	if s.Tag() != (sqlkv.StoreTag{1, 2, 3, 4, 5, 6, 7, 8}) || s.Spec().Driver != "fake" || s.OpenConnections() < 0 {
		t.Error("an accessor disagrees with what the store was built with")
	}
}

func TestNewRefusesASpecItCannotRun(t *testing.T) {
	fake := fakedb.New(fakedb.Options{})
	x, _ := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: fake.DB(), Owned: true})
	defer x.Close()
	good := fakedb.FakeSpec(sqlkv.EngineSQLite)
	cases := map[string]func(*sqlkv.Spec){
		"no engine":           func(s *sqlkv.Spec) { s.Engine = 0 },
		"no driver":           func(s *sqlkv.Spec) { s.Driver = "" },
		"no bind style":       func(s *sqlkv.Spec) { s.BindStyle = 0 },
		"no quote style":      func(s *sqlkv.Spec) { s.Quote = 0 },
		"backticks off MySQL": func(s *sqlkv.Spec) { s.Quote = sqlkv.QuoteBacktick },
		"MySQL with double quotes": func(s *sqlkv.Spec) {
			s.Engine, s.BindStyle = sqlkv.EngineMySQL, sqlkv.BindQuestionPositional
		},
		"MySQL with numbered placeholders": func(s *sqlkv.Spec) {
			s.Engine, s.Quote = sqlkv.EngineMySQL, sqlkv.QuoteBacktick
		},
		"PostgreSQL with question marks": func(s *sqlkv.Spec) { s.Engine = sqlkv.EnginePostgres },
		"a descending bucket":            func(s *sqlkv.Spec) { s.RowBuckets = []int{4, 1} },
		"a negative MaxParams":           func(s *sqlkv.Spec) { s.MaxParams = -1 },
		"no write":                       func(s *sqlkv.Spec) { s.Write = 0 },
		"no clock":                       func(s *sqlkv.Spec) { s.Clock = 0 },
		"no classifier":                  func(s *sqlkv.Spec) { s.Classify = nil },
		"no code reader":                 func(s *sqlkv.Spec) { s.Code = nil },
		"a bad table":                    func(s *sqlkv.Spec) { s.Names.Table = "a;b" },
		"no get": func(s *sqlkv.Spec) {
			var keep []sqlkv.Statement
			for _, st := range s.SQL {
				if st.ID != sqlkv.StmtGet {
					keep = append(keep, st)
				}
			}
			s.SQL = keep
		},
		"bad text": func(s *sqlkv.Spec) { s.SQL = append([]sqlkv.Statement{}, s.SQL...); s.SQL[0].SQL = "SELECT 1; --" },
	}
	for name, mod := range cases {
		spec := good
		mod(&spec)
		if _, err := sqlkv.New(sqlkv.Options{Spec: spec, Exec: x}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := sqlkv.New(sqlkv.Options{Spec: good}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("no executor: %v", err)
	}
}

func TestReadMeta(t *testing.T) {
	id := []byte("0123456789abcdef")
	fake := fakedb.New(fakedb.Options{Script: func(c *fakedb.Call) fakedb.Result {
		return fakedb.Result{
			Columns: []string{"schema_version", "store_id", "layout"},
			Rows:    [][]driver.Value{{int64(1), id, []byte("row-per-key")}},
		}
	}})
	x, _ := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: fake.DB(), Owned: true})
	defer x.Close()
	m, err := sqlkv.ReadMeta(testutil.CleanupContext(t), fakedb.FakeSpec(sqlkv.EnginePostgres), x)
	if err != nil {
		t.Fatal(err)
	}
	if m.SchemaVersion != 1 || !bytes.Equal(m.StoreID, id) || m.Layout != "row-per-key" {
		t.Errorf("read %+v", m)
	}
	if calls := statementCalls(fake); len(calls) != 1 || calls[0].Name != "meta" {
		t.Errorf("ReadMeta ran %+v", calls)
	}

	empty := fakedb.New(fakedb.Options{})
	xe, _ := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: empty.DB(), Owned: true})
	defer xe.Close()
	if _, err := sqlkv.ReadMeta(testutil.CleanupContext(t), fakedb.FakeSpec(sqlkv.EnginePostgres), xe); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a meta table with no row: %v", err)
	}
}

// TestOnTheSystemClockTheServerJudges binds @now NULL on the networked
// engines when the store runs on the system clock, so that COALESCE reads the
// server's clock, and the system's time on SQLite.
func TestOnTheSystemClockTheServerJudges(t *testing.T) {
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		t.Run(e.String(), func(t *testing.T) {
			s := newFakeStore(t, e, fakedb.Options{}, nil)
			if _, _, err := s.Get(testutil.CleanupContext(t), "k"); err != nil {
				t.Fatal(err)
			}
			calls := statementCalls(s.fake)
			if len(calls) != 1 {
				t.Fatalf("the statements run were %+v", calls)
			}
			now := calls[0].Arg(s.table.Lookup(sqlkv.StmtGet).Pos(sqlkv.ParamNow))
			switch e {
			case sqlkv.EngineSQLite:
				if ms, _ := now.(int64); ms <= 0 {
					t.Errorf("SQLite bound @now as %#v", now)
				}
			default:
				if now != nil {
					t.Errorf("%v bound @now as %#v on the system clock, want NULL", e, now)
				}
			}
		})
	}
}
