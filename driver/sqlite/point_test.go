package sqlite_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestThePointStatementsJudgeLapseByTheDeadline pins the lapse arms of the
// get and set statements by what they do rather than by their text, which
// the golden file pins and a regenerated golden file would accept: a key is
// live strictly before its deadline and lapsed at it; Get reads only a live
// key; Set over a live key keeps its life, counts the write and clears the
// deadline; Set over a lapsed key reclaims it as a new key, with a fresh
// life and a write counter of one.
//
// The deadlines are written through a connection of the test's own, since
// the foundation's statements cannot write one. The store runs at the
// default configuration but for its clock, a fixed one, so that "now" is
// an instant the test can name to the millisecond.
func TestThePointStatementsJudgeLapseByTheDeadline(t *testing.T) {
	clk := kvtest.NewClock()
	s := open(t, func(c *sqlite.Config) { c.Clock = clk })
	ctx := t.Context()
	r := rawFor(t, s)
	now := clk.Now().UnixMilli()

	type row struct {
		life, ver int64
		exp       *int64
		value     string
	}
	read := func() row {
		t.Helper()
		rows, err := r.Rows(ctx)
		if err != nil || len(rows) != 1 {
			t.Fatalf("the table holds %d rows (%v), want one", len(rows), err)
		}
		return row{life: rows[0].Life, ver: rows[0].Ver, exp: rows[0].Exp, value: string(rows[0].Value)}
	}
	setExp := func(exp *int64) {
		t.Helper()
		sess, err := r.Session(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		var arg any
		if exp != nil {
			arg = *exp
		}
		if n, err := sess.Exec(ctx, `UPDATE "`+sqlite.DefaultTable+`" SET exp = ? WHERE k = ?`, arg, []byte("k")); err != nil || n != 1 {
			t.Fatalf("writing the deadline: %d rows, %v", n, err)
		}
	}
	at := func(ms int64) *int64 { return &ms }
	set := func(v string) {
		t.Helper()
		if err := s.Set(ctx, "k", []byte(v)); err != nil {
			t.Fatal(err)
		}
	}

	set("first")
	first := read()
	if first.ver != 1 || first.exp != nil {
		t.Fatalf("a new key: ver %d, deadline %s", first.ver, describe(first.exp, now))
	}

	// Get: live with no deadline and before it; lapsed at it and after it.
	for _, c := range []struct {
		exp  *int64
		live bool
	}{{nil, true}, {at(now + 1), true}, {at(now + time.Hour.Milliseconds()), true}, {at(now), false}, {at(now - 1), false}} {
		setExp(c.exp)
		v, found, err := s.Get(ctx, "k")
		if err != nil || found != c.live || (found && string(v) != "first") {
			t.Errorf("Get with the deadline %s: found %v, %q, %v; want found %v", describe(c.exp, now), found, v, err, c.live)
		}
	}

	// Set over a live key, one millisecond before its deadline: the same
	// key, written once more, its deadline gone.
	setExp(at(now + 1))
	set("second")
	if got := read(); got.life != first.life || got.ver != 2 || got.exp != nil || got.value != "second" {
		t.Errorf("Set over a live key: life kept %v, ver %d, deadline %s, value %q; want kept, 2, none, second",
			got.life == first.life, got.ver, describe(got.exp, now), got.value)
	}

	// Set over a key with no deadline: the same.
	set("third")
	if got := read(); got.life != first.life || got.ver != 3 || got.exp != nil {
		t.Errorf("Set over a key with no deadline: life kept %v, ver %d, deadline %s", got.life == first.life, got.ver, describe(got.exp, now))
	}

	// Set over a key at its deadline: lapsed, so reclaimed as a new key.
	setExp(at(now))
	set("fourth")
	reclaimed := read()
	if reclaimed.life == first.life || reclaimed.ver != 1 || reclaimed.exp != nil || reclaimed.value != "fourth" {
		t.Errorf("Set over a key at its deadline: life kept %v, ver %d, deadline %s, value %q; want a new life, 1, none, fourth",
			reclaimed.life == first.life, reclaimed.ver, describe(reclaimed.exp, now), reclaimed.value)
	}

	// And past it.
	setExp(at(now - time.Hour.Milliseconds()))
	set("fifth")
	if got := read(); got.life == reclaimed.life || got.ver != 1 || got.exp != nil {
		t.Errorf("Set over a key past its deadline: life kept %v, ver %d, deadline %s", got.life == reclaimed.life, got.ver, describe(got.exp, now))
	}
}

// describe names a deadline relative to now, for a failure message.
func describe(exp *int64, now int64) string {
	if exp == nil {
		return "none"
	}
	return (time.Duration(*exp-now) * time.Millisecond).String() + " from now"
}
