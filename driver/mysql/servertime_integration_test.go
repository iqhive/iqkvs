package mysql_test

import (
	"bytes"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// openThrough opens a store at the default configuration, on the server's
// own clock, over a fresh table, dialling addr (a proxy in front of the
// server at direct).
func openThrough(t *testing.T, direct, addr, flavour string) *mysql.Store {
	t.Helper()
	return openTable(t, addr, flavour, provision(t, direct, flavour), "")
}

// openTable opens a store at the default configuration, on the server's own
// clock, over table, dialling addr, at sslmode when it is not empty.
func openTable(t *testing.T, addr, flavour, table, sslmode string) *mysql.Store {
	t.Helper()
	cfg := config(addr, flavour, table)
	cfg.SSLMode = sslmode
	s, err := mysql.Open(testutil.CleanupContext(t), cfg)
	if err != nil {
		t.Fatalf("opening a store: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestGetAndTouchFindsTheKeyItTouchedOverASlowLink runs GetAndTouch with a
// deadline shorter than one round trip, over a link that delays every chunk
// the client sends. The composed form touches the row, then reads it in a
// second statement whose NOW(6) is a round trip later: judged live again by
// that clock, the key it had just touched read as a miss although the touch
// committed.
func TestGetAndTouchFindsTheKeyItTouchedOverASlowLink(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		p := sqlkvtest.NewHookProxy(t, addr, func([]byte) { time.Sleep(10 * time.Millisecond) }, nil)
		s := openThrough(t, addr, p.Addr(), sv.flavour)
		ctx := testutil.CleanupContext(t)
		for i := range 5 {
			if err := s.SetTTL(ctx, "k", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			v, found, err := s.GetAndTouch(ctx, "k", 2*time.Millisecond)
			if err != nil || !found || string(v) != "v" {
				t.Fatalf("call %d: GetAndTouch(k, 2ms) on a live key = %q, found %v, %v; want v, found", i, v, found, err)
			}
		}
	})
}

// TestAConsistentWalkJudgesLivenessAtItsSnapshot holds the reply to a
// consistent walk's clock statement while a new key is written and a key
// with a deadline lapses, then lets the walk read its first page. The walk
// must return the set as it was at its clock: the key that was live then,
// and not the key written after. The clock statement read no table, so
// InnoDB took the snapshot only at the first page, after the write, while
// liveness was still judged at the earlier clock: the walk returned both
// keys, a set that never existed at any one instant.
func TestAConsistentWalkJudgesLivenessAtItsSnapshot(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		table := provision(t, addr, sv.flavour)
		w := openTable(t, addr, sv.flavour, table, "")
		var (
			mu                    sync.Mutex
			armed, prepared, done bool
			held, release         = make(chan struct{}), make(chan struct{})
		)
		// The clock statement is prepared on the walk's connection, and the
		// prepare's reply names its column by the clock expression. The
		// first result set after it (a payload that begins with a column
		// count of one; MariaDB sends no column names with it) is the
		// clock's answer: held, the server has read its clock and the walk
		// has not yet asked for its first page.
		p := sqlkvtest.NewHookProxy(t, addr, nil, func(chunk []byte) {
			mu.Lock()
			if armed && bytes.Contains(chunk, []byte("UNIX_TIMESTAMP(NOW(6))")) {
				prepared = true
			}
			hold := prepared && !done && len(chunk) > 4 && chunk[4] == 1
			if hold {
				done = true
			}
			mu.Unlock()
			if hold {
				close(held)
				<-release
			}
		})
		s := openTable(t, p.Addr(), sv.flavour, table, "disable")
		ctx := testutil.CleanupContext(t)
		if err := w.SetTTL(ctx, "a", []byte("1"), time.Second); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		armed = true
		mu.Unlock()
		type result struct {
			keys []string
			err  error
		}
		walked := make(chan result, 1)
		go func() {
			var r result
			for e, err := range s.Scan(ctx, iqkvs.ScanOptions{Consistent: true, Limit: 10}) {
				if err != nil {
					r.err = err
					break
				}
				r.keys = append(r.keys, e.Key)
			}
			walked <- r
		}()
		select {
		case <-held:
		case <-time.After(30 * time.Second):
			t.Fatal("the walk's clock statement never answered through the proxy")
		}
		if err := w.Set(ctx, "b", []byte("2")); err != nil {
			close(release)
			t.Fatal(err)
		}
		time.Sleep(1200 * time.Millisecond) // a's deadline passes
		close(release)
		r := <-walked
		if r.err != nil {
			t.Fatal(r.err)
		}
		if want := []string{"a"}; !slices.Equal(r.keys, want) {
			t.Fatalf("the consistent walk returned %q, want %q: the set as of its clock", r.keys, want)
		}
	})
}
