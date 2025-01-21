package sqlkv

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// stubExec is the smallest executor: it records what the core asks of it,
// for the paths the fake driver's tests do not reach from outside the
// package.
type stubExec struct {
	log      []string
	inTxn    bool
	beginErr error
}

func (x *stubExec) Acquire(context.Context, Role) (Conn, error) { return &stubConn{x: x}, nil }
func (x *stubExec) OpenConnections() int                        { return 0 }
func (x *stubExec) Traits() Traits                              { return Traits{} }
func (x *stubExec) Close() error                                { return nil }

type stubConn struct{ x *stubExec }

func (c *stubConn) SetContext(context.Context) {}
func (c *stubConn) Begin(TxMode) error {
	c.x.log = append(c.x.log, "begin")
	if c.x.beginErr != nil {
		return c.x.beginErr
	}
	c.x.inTxn = true
	return nil
}

func (c *stubConn) Commit() error {
	c.x.log = append(c.x.log, "commit")
	c.x.inTxn = false
	return nil
}

func (c *stubConn) Rollback() error {
	c.x.log = append(c.x.log, "rollback")
	c.x.inTxn = false
	return nil
}
func (c *stubConn) InTxn() bool                  { return c.x.inTxn }
func (c *stubConn) Stmt(*Rendered) (Stmt, error) { return nil, errors.New("stub: no statements") }
func (c *stubConn) Release(error)                { c.x.log = append(c.x.log, "release") }

func stubStore(t *testing.T, x *stubExec) *Store {
	t.Helper()
	spec := Spec{
		Engine: EngineSQLite, Driver: "stub", BindStyle: BindQuestion, Quote: QuoteDouble, Names: Names{Table: "kv"},
		Write: WriteImmediate, Clock: ClockBoundNow,
		Classify: func(error) Class { return ClassUnknown }, Code: func(error) string { return "" },
		SQL: []Statement{
			{ID: StmtPing, SQL: "SELECT 1"},
			{ID: StmtGet, SQL: "SELECT v FROM {t} WHERE k = @k"},
			{ID: StmtSet, SQL: "SELECT @k"},
			{ID: StmtDelete, SQL: "SELECT @k"},
		},
	}
	s, err := New(Options{Spec: spec, Exec: x, StoreTag: StoreTag{9}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReadTxRunsInsideASnapshotAndRollsBack(t *testing.T) {
	x := &stubExec{}
	s := stubStore(t, x)
	ran := false
	err := s.readTx(testutil.CleanupContext(t), iqkvs.OpGetMany, func(c Conn, at Instant) error {
		ran = c.InTxn() && at.NowMS != 0
		return nil
	})
	if err != nil || !ran {
		t.Fatalf("err=%v ran inside a transaction=%v", err, ran)
	}
	if got := x.log; len(got) != 3 || got[0] != "begin" || got[1] != "rollback" || got[2] != "release" {
		t.Errorf("readTx asked for %v", got)
	}

	x = &stubExec{beginErr: errors.New("no snapshot")}
	s = stubStore(t, x)
	err = s.readTx(testutil.CleanupContext(t), iqkvs.OpGetMany, func(Conn, Instant) error {
		t.Error("fn ran without a transaction")
		return nil
	})
	if err == nil || len(x.log) != 2 || x.log[1] != "release" {
		t.Errorf("a failed BEGIN: err=%v log=%v", err, x.log)
	}
}

func TestAFailedWriteRollsBackAndReportsItsOwnError(t *testing.T) {
	x := &stubExec{}
	s := stubStore(t, x)
	own := &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindInvalid, Err: iqkvs.ErrNotAnInteger}
	err := s.write(testutil.CleanupContext(t), iqkvs.OpSet, func(Conn, Instant) error { return own })
	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("the write's own error became %v", err)
	}
	if got := x.log; len(got) != 3 || got[0] != "begin" || got[1] != "rollback" || got[2] != "release" {
		t.Errorf("a failed write asked for %v", got)
	}

	// A context that ends before COMMIT: definite, rolled back, not committed.
	x = &stubExec{}
	s = stubStore(t, x)
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	err = s.write(ctx, iqkvs.OpSet, func(Conn, Instant) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) || iqkvs.IsAmbiguous(err) {
		t.Errorf("a cancellation before COMMIT: %v", err)
	}
	for _, step := range x.log {
		if step == "commit" {
			t.Error("COMMIT was sent after the caller's context ended")
		}
	}
}

func TestAVersionCarriesTheStoresTag(t *testing.T) {
	s := stubStore(t, &stubExec{})
	v := s.version(42, 7)
	life, ver, err := ParseToken(StoreTag{9}, v, "stub")
	if err != nil || life != 42 || ver != 7 {
		t.Errorf("version(42, 7) parsed as %d %d %v", life, ver, err)
	}
	if s.newLife() == 0 {
		t.Error("a life of zero was drawn")
	}
	if s.Name() != "" || s.Tuning() != (Tuning{}) {
		t.Error("an accessor reports what was not configured")
	}
}
