package sqlkvtest

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// item22Holders is item 22: rolled-back and lock-only holders: the
// deadline is stamped and liveness judged after the row lock, and nothing
// is resurrected.
//
// A holder, a transaction of the test's own (Hooks.Lock), takes a key's row
// lock and keeps it while a store's write waits for it, then lets it go with
// the table unchanged: one holder only locks an existing row (SELECT ... FOR
// UPDATE), one rewrites it and rolls back, and one inserts an absent key and
// rolls back. A fourth deletes an existing key's row and commits, so that a
// write that waited for it finds no row, and creates the key as it would an
// absent one. The row the write finds after the wait is the row it found
// before, or none, which is what makes these holders the hard case: PostgreSQL
// rechecks a plain UPDATE's condition, and recomputes what it assigns, after
// a lock wait only when the row changed; an INSERT's values, on either
// engine, are computed before it meets the row it waits for; and MySQL's
// NOW() is the statement's start however long the statement waited.
//
//   - Deadline: a write that sets a deadline on a key the holder keeps for
//     longer than the ttl counts the ttl from after the wait, so the key is
//     live when the write returns, with about the ttl left.
//   - Lapse: a write that acts only on a live key, over a key that lapses
//     while the holder keeps it, judges it after the wait, finds it lapsed,
//     and does not bring it back; and a write that stores the key whatever
//     it held reclaims it with a fresh life, rather than carry on the life
//     it had before it lapsed.
//   - Committed: a write that acts only on a live key, over a key another
//     transaction rewrites and commits while it waits, acts on the row that
//     transaction left: it finds the key live, with the value now there, and
//     a version read before the rewrite no longer matches. The row has
//     changed under the statement's snapshot, so a write that looks for the
//     locked version in that snapshot finds nothing, and reports a key that
//     was live throughout as absent.
//   - Fallback: Increment over a value that is no counter, which lapses
//     while a key-share holder keeps it, starts the counter again at the
//     delta: its locked fallback judges the row after the wait.
//
// the SQL driver design decision 15 lets an engine leave either window open instead, if
// its descriptor names it: a note that begins with the window's label and
// names the operation. The label says which holder the window opens for, so
// that a window an engine leaves for one holder excuses nothing for the
// other: NoteLapseWindow and NoteDeadlineWindow a holder of an existing row
// that leaves it as it was (the lock-only and rolled-back holders), and
// NoteInsertDeadlineWindow another transaction's insert of an absent key
// (the rolled-back insert). A window a note names for an operation turns
// that operation's half of the item, for that holder, into a measurement,
// logged; one it does not name fails. The committed delete is held to
// NoteInsertDeadlineWindow too: the write that waited for it creates the
// key, as one that waited for a rolled-back insert does. Both halves run on
// the server's
// clock, because an injected clock is read when the statement is sent and so
// is always the statement's start.
func item22Holders(t *testing.T, s Subject) {
	if s.Engine == sqlkv.EngineSQLite {
		t.Skip("item 22: SQLite has one writer, so no write waits for another's row lock")
	}
	if s.Hooks.Lock == nil {
		t.Skip("item 22: the subject supplies no Lock hook")
	}
	for _, h := range []struct {
		name string
		how  Holder
	}{{"LockOnly", HoldLock}, {"RolledBack", HoldRewrite}, {"RolledBackInsert", HoldInsert}, {"CommittedDelete", HoldDelete}} {
		t.Run(h.name, func(t *testing.T) {
			t.Run("Deadline", func(t *testing.T) { holdersDeadline(t, s, h.how) })
			if h.how != HoldInsert && h.how != HoldDelete {
				// A key that is absent, or deleted under the write, has
				// nothing to lapse.
				t.Run("Lapse", func(t *testing.T) { holdersLapse(t, s, h.how) })
			}
		})
	}
	t.Run("CommittedRewrite", func(t *testing.T) { holdersCommitted(t, s) })
	t.Run("KeyShare", func(t *testing.T) {
		t.Run("IncrementFallback", func(t *testing.T) { holdersFallback(t, s) })
	})
}

// The labels an engine's descriptor notes begin with to name a window it
// leaves open around a row lock, which the SQL driver design decision 15 lets it leave
// if its descriptor names it; the note goes on to name the operations it
// opens for. Each label is one holder's: an operation a note names under
// one label is not excused under another.
const (
	// NoteLapseWindow begins the note of an engine whose writes judge
	// whether an existing key is live before a row lock they wait for,
	// when its holder leaves the row as it was: a key that lapses while
	// such a write waits can be rewritten, or given a new deadline, as if
	// it were still live.
	NoteLapseWindow = "lapse window:"
	// NoteDeadlineWindow begins the note of an engine whose writes over an
	// existing key count a new deadline from before a row lock they wait
	// for, when its holder leaves the row as it was, so that the deadline
	// is early by as long as they waited.
	NoteDeadlineWindow = "deadline window:"
	// NoteInsertDeadlineWindow begins the note of an engine whose writes
	// that create a key count its deadline from before they wait on
	// another transaction's insert of the same key, or its delete of the
	// key's row, so that the deadline is early by as long as they waited.
	NoteInsertDeadlineWindow = "insert deadline window:"
)

// holdTimes are how long a holder keeps a key and the ttls the halves use.
const (
	// holdFor is how long a holder keeps the row lock.
	holdFor = 1500 * time.Millisecond
	// holdTTL is the deadline half's ttl, shorter than holdFor, so that a
	// deadline counted from before the wait has passed when the write
	// returns.
	holdTTL = time.Second
	// holdLapse is the lapse half's key's ttl, which ends while the holder
	// keeps the key.
	holdLapse = 600 * time.Millisecond
	// holdSlack absorbs the difference between the test's clock and the
	// server's, both on one host.
	holdSlack = 250 * time.Millisecond
)

// heldWrite is one write that waits for a holder.
type heldWrite struct {
	name string
	// run performs the write on key. It reports what it saw: found, or
	// done, or the value it returned.
	run func(ctx context.Context, key string) (string, error)
	// live says what run reports when it found the key live.
	live string
}

// holdersDeadline is item 22's deadline half: over an existing key, every
// write that sets a deadline on it, and over a key that is absent once the
// holder lets go, which a holder is inserting or deleting, every write that
// creates it with one. The first is held to the descriptor's
// NoteDeadlineWindow and the second to its NoteInsertDeadlineWindow.
func holdersDeadline(t *testing.T, s Subject, how Holder) {
	st := s.Open(t, nil)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	ttl := holdTTL
	value := []byte("rewritten")
	absent := how == HoldInsert || how == HoldDelete
	label := NoteDeadlineWindow
	if absent {
		label = NoteInsertDeadlineWindow
	}
	window := windowNote(st, label)
	var writes []heldWrite
	add := func(name string, ok, creates bool, run func(ctx context.Context, key string) (string, error)) {
		if ok && (creates || !absent) {
			writes = append(writes, heldWrite{name: name, run: run})
		}
	}
	ttlw, ok := f.TTLWriter()
	add("SetTTL", ok, true, func(ctx context.Context, k string) (string, error) { return "done", ttlw.SetTTL(ctx, k, value, ttl) })
	tc, ok := f.Toucher()
	add("Touch", ok, false, func(ctx context.Context, k string) (string, error) {
		found, err := tc.Touch(ctx, k, ttl)
		return strconv.FormatBool(found), err
	})
	gt, ok := f.GetToucher()
	add("GetAndTouch", ok, false, func(ctx context.Context, k string) (string, error) {
		_, found, err := gt.GetAndTouch(ctx, k, ttl)
		return strconv.FormatBool(found), err
	})
	cw, ok := f.ConditionalWriter()
	add("Replace", ok, false, func(ctx context.Context, k string) (string, error) {
		done, err := cw.Replace(ctx, k, value, iqkvs.WriteOptions{TTL: ttl})
		return strconv.FormatBool(done), err
	})
	vcas, ok := f.ValueCompareAndSwapper()
	add("CompareAndSwapValue", ok, false, func(ctx context.Context, k string) (string, error) {
		done, err := vcas.CompareAndSwapValue(ctx, k, []byte("before"), value, iqkvs.WriteOptions{TTL: ttl})
		return strconv.FormatBool(done), err
	})
	sw, ok := f.Swapper()
	add("Swap", ok, true, func(ctx context.Context, k string) (string, error) {
		_, found, err := sw.Swap(ctx, k, value, iqkvs.WriteOptions{TTL: ttl})
		return strconv.FormatBool(found), err
	})
	cas, okCAS := f.CompareAndSwapper()
	vr, okVR := f.VersionedReader()
	versions := map[string]iqkvs.Version{}
	add("CompareAndSwap", okCAS && okVR, false, func(ctx context.Context, k string) (string, error) {
		done, _, err := cas.CompareAndSwap(ctx, k, versions[k], value, iqkvs.WriteOptions{TTL: ttl})
		return strconv.FormatBool(done), err
	})
	bw, ok := f.BatchWriter()
	add("SetMany", ok, true, func(ctx context.Context, k string) (string, error) {
		return "done", bw.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: value, TTL: ttl}})
	})
	ab, ok := f.AtomicBatcher()
	add("AtomicSetMany", ok, true, func(ctx context.Context, k string) (string, error) {
		return "done", ab.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: k, Value: value, TTL: ttl}})
	})
	tx, ok := f.Transactor()
	add("Txn", ok, true, func(ctx context.Context, k string) (string, error) {
		return "done", tx.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(k, value, iqkvs.WriteOptions{TTL: ttl}) })
	})
	cw2, ok := f.ConditionalWriter()
	if absent {
		add("Create", ok, true, func(ctx context.Context, k string) (string, error) {
			done, err := cw2.Create(ctx, k, value, iqkvs.WriteOptions{TTL: ttl})
			return strconv.FormatBool(done), err
		})
		co, ok := f.Counter()
		add("Increment", ok, true, func(ctx context.Context, k string) (string, error) {
			n, err := co.Increment(ctx, k, 1, ttl)
			return strconv.FormatInt(n, 10), err
		})
	}
	er, ok := f.ExpirationReader()
	if !ok || len(writes) == 0 {
		t.Skip("item 22: the store sets no deadline on an existing key, or cannot report one")
	}
	keys := make([]string, len(writes))
	for i, w := range writes {
		keys[i] = "item22-deadline-" + w.name
		if how == HoldInsert {
			continue
		}
		if err := st.Set(ctx, keys[i], []byte("before")); err != nil {
			t.Fatal(err)
		}
		if okVR {
			vv, _, err := vr.GetVersioned(ctx, keys[i])
			if err != nil {
				t.Fatal(err)
			}
			versions[keys[i]] = vv.Version
		}
	}
	results := runHeld(t, keys, writes, s.lockAs(t, st, how))
	var windows, deadlocked []string
	for i, w := range writes {
		r := results[i]
		if r.err != nil && innoDBGapDeadlock(s, how, r.err) {
			deadlocked = append(deadlocked, w.name)
			continue
		}
		if r.err != nil {
			t.Errorf("item 22: %s over a held key: %v", w.name, r.err)
			continue
		}
		if r.got == "false" && !absent {
			t.Errorf("item 22: %s found a live key absent after waiting for its holder", w.name)
			continue
		}
		if absent && (r.got == "false" && w.name != "Swap" || r.got == "true" && w.name == "Swap") {
			t.Errorf("item 22: %s found a key its holder left absent (%s)", w.name, r.got)
			continue
		}
		info, err := er.Expiration(ctx, keys[i])
		if err != nil {
			t.Fatal(err)
		}
		early := info.State != iqkvs.ExpirationScheduled || info.ExpiresAt.Before(r.released.Add(ttl-holdSlack))
		switch {
		case !early:
		case window(w.name):
			windows = append(windows, w.name)
		default:
			t.Errorf("item 22: %s waited for its holder until %v and set a deadline of %v (%v): it counted the ttl of %v from before the wait",
				w.name, r.released.Format(time.StampMilli), info.ExpiresAt.Format(time.StampMilli), info.State, ttl)
		}
	}
	if len(windows) > 0 {
		t.Logf("item 22: within the window its %q note names, these counted the ttl from before the wait: %s", label, strings.Join(windows, ", "))
	}
	if len(deadlocked) > 0 {
		t.Logf("item 22: InnoDB ended these in a deadlock that applied nothing, so they say nothing of the deadline: %s",
			strings.Join(deadlocked, ", "))
	}
}

// innoDBGapDeadlock reports a deadlock InnoDB may end a write over a rolled-back
// insert in, which the write reports as a definite conflict worth retrying.
//
// Each write waits for its holder's uncommitted insert of an absent key, and
// the holders' keys sit next to each other in the index. When a holder rolls
// back, its row goes, and the lock its waiting write asked for on that row
// passes to the next row as a lock on the gap before it. Once two holders
// have rolled back, two writes can hold locks on one gap, each waiting to
// insert into it, which neither's gap lock lets the other do: InnoDB ends one
// with a deadlock (1213), which rolls its statement back. Its report names
// both transactions holding "X locks gap before rec" and waiting for "insert
// intention" on that gap, and it happens with plain upserts of adjacent keys
// and no store at all, on MySQL 8.4 and MariaDB 12, in a few of every hundred
// such waits; holders that delete the keys and commit leave no such gaps.
// the SQL driver design decision 9 returns an autocommit deadlock as a definite
// ErrConflict for the caller to retry, which is what is accepted, and only
// that: a deadlock reported as ambiguous, or as anything else, still fails.
func innoDBGapDeadlock(s Subject, how Holder, err error) bool {
	return s.Engine == sqlkv.EngineMySQL && how == HoldInsert &&
		errors.Is(err, iqkvs.ErrConflict) && !iqkvs.IsAmbiguous(err) && iqkvs.IsRetryable(err)
}

// holdersLapse is item 22's lapse half.
func holdersLapse(t *testing.T, s Subject, how Holder) {
	st := s.Open(t, nil)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	window := windowNote(st, NoteLapseWindow)
	value := []byte("rewritten")
	var writes []heldWrite
	add := func(name string, ok bool, live string, run func(ctx context.Context, key string) (string, error)) {
		if ok {
			writes = append(writes, heldWrite{name: name, run: run, live: live})
		}
	}
	tc, ok := f.Toucher()
	add("Touch", ok, "true", func(ctx context.Context, k string) (string, error) {
		found, err := tc.Touch(ctx, k, time.Hour)
		return strconv.FormatBool(found), err
	})
	pe, ok := f.Persister()
	add("Persist", ok, "true", func(ctx context.Context, k string) (string, error) {
		found, err := pe.Persist(ctx, k)
		return strconv.FormatBool(found), err
	})
	gt, ok := f.GetToucher()
	add("GetAndTouch", ok, "true", func(ctx context.Context, k string) (string, error) {
		_, found, err := gt.GetAndTouch(ctx, k, time.Hour)
		return strconv.FormatBool(found), err
	})
	cw, ok := f.ConditionalWriter()
	add("Replace", ok, "true", func(ctx context.Context, k string) (string, error) {
		done, err := cw.Replace(ctx, k, value, iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	add("Create", ok, "false", func(ctx context.Context, k string) (string, error) {
		done, err := cw.Create(ctx, k, value, iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	vcas, ok := f.ValueCompareAndSwapper()
	add("CompareAndSwapValue", ok, "true", func(ctx context.Context, k string) (string, error) {
		done, err := vcas.CompareAndSwapValue(ctx, k, []byte("10"), value, iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	sw, ok := f.Swapper()
	add("Swap", ok, "true", func(ctx context.Context, k string) (string, error) {
		_, found, err := sw.Swap(ctx, k, value, iqkvs.WriteOptions{})
		return strconv.FormatBool(found), err
	})
	co, ok := f.Counter()
	add("Increment", ok, "15", func(ctx context.Context, k string) (string, error) {
		n, err := co.Increment(ctx, k, 5, 0)
		return strconv.FormatInt(n, 10), err
	})
	cas, okCAS := f.CompareAndSwapper()
	vr, okVR := f.VersionedReader()
	versions := map[string]iqkvs.Version{}
	add("CompareAndSwap", okCAS && okVR, "true", func(ctx context.Context, k string) (string, error) {
		done, _, err := cas.CompareAndSwap(ctx, k, versions[k], value, iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	add("CompareAndDelete", okCAS && okVR, "true", func(ctx context.Context, k string) (string, error) {
		done, err := cas.CompareAndDelete(ctx, k, versions[k])
		return strconv.FormatBool(done), err
	})
	// A write that stores a key whatever it held reclaims one that lapsed
	// while it waited, with a fresh life, and one that carries the old life
	// on took the key as live. Its life is read once the holders have let
	// go (overwritten).
	overwrites := map[string]bool{}
	overwrite := func(name string, ok bool, write func(ctx context.Context, k string) error) {
		if ok && okVR {
			overwrites[name] = true
			add(name, true, "kept", func(ctx context.Context, k string) (string, error) { return "written", write(ctx, k) })
		}
	}
	overwrite("Set", true, func(ctx context.Context, k string) error { return st.Set(ctx, k, value) })
	ttlw, ok := f.TTLWriter()
	overwrite("SetTTL", ok, func(ctx context.Context, k string) error { return ttlw.SetTTL(ctx, k, value, time.Hour) })
	bw, okBW := f.BatchWriter()
	overwrite("SetMany", okBW, func(ctx context.Context, k string) error {
		return bw.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: value}})
	})
	ab, okAB := f.AtomicBatcher()
	overwrite("AtomicSetMany", okAB, func(ctx context.Context, k string) error {
		return ab.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: k, Value: value}})
	})
	tx, okTx := f.Transactor()
	overwrite("Txn", okTx, func(ctx context.Context, k string) error {
		return tx.Txn(ctx, func(tx iqkvs.Tx) error { return tx.Set(k, value, iqkvs.WriteOptions{}) })
	})
	if !ok || len(writes) == 0 {
		t.Skip("item 22: the store writes no deadline, or no write that acts only on a live key")
	}
	keys := make([]string, len(writes))
	for i, w := range writes {
		keys[i] = "item22-lapse-" + w.name
		if err := ttlw.SetTTL(ctx, keys[i], []byte("10"), holdLapse); err != nil {
			t.Fatal(err)
		}
		if okVR {
			vv, _, err := vr.GetVersioned(ctx, keys[i])
			if err != nil {
				t.Fatal(err)
			}
			versions[keys[i]] = vv.Version
		}
	}
	results := runHeld(t, keys, writes, s.lockAs(t, st, how))
	overwritten(t, vr, keys, versions, writes, results, overwrites)
	var windows []string
	for i, w := range writes {
		r := results[i]
		if r.err != nil {
			t.Errorf("item 22: %s over a held key that lapsed meanwhile: %v", w.name, r.err)
			continue
		}
		if r.got != w.live {
			continue
		}
		if window(w.name) {
			windows = append(windows, w.name)
			continue
		}
		t.Errorf("item 22: %s waited for its holder until %v, after the key's deadline, and acted on it as live (%s)",
			w.name, r.released.Format(time.StampMilli), r.got)
	}
	// Nothing written before the wait outlives it, whatever the writes
	// made of the key: a key no write rewrote is still lapsed.
	for i, w := range writes {
		if results[i].got == w.live || w.name == "Create" || w.name == "Swap" || w.name == "Increment" || overwrites[w.name] {
			continue
		}
		v, found, err := st.Get(ctx, keys[i])
		if err != nil {
			t.Fatal(err)
		}
		if found {
			t.Errorf("item 22: after %s found the key lapsed, it reads %q: the lapsed key was brought back", w.name, v)
		}
	}
	if len(windows) > 0 {
		t.Logf("item 22: within the lapse window the descriptor names, these took a key that lapsed while they waited as live: %s",
			strings.Join(windows, ", "))
	}
}

// holdersFallback is item 22's case for Increment's locked fallback, the
// read under SELECT ... FOR UPDATE that the core runs when the guarded
// statement refuses a live value that is not a counter. Its key holds such a
// value with a deadline that ends while a key-share holder keeps the row. On
// PostgreSQL the guarded upsert does not wait for that holder, refuses the
// value while it is live, and the fallback's FOR UPDATE is what waits; the
// fallback then judges the row after the wait, finds it lapsed, and starts
// the counter again at the delta, where a judgement from before the wait
// would find a live value that is no counter and refuse it. On MySQL the
// guarded statement itself waits, and judges the row after the wait. Either
// way the Increment returns the delta.
func holdersFallback(t *testing.T, s Subject) {
	st := s.Open(t, nil)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	co, okC := f.Counter()
	ttlw, okT := f.TTLWriter()
	if !okC || !okT {
		t.Skip("item 22: the store offers no Increment or SetTTL")
	}
	const key = "item22-fallback-Increment"
	if err := ttlw.SetTTL(ctx, key, []byte("not a counter"), holdLapse); err != nil {
		t.Fatal(err)
	}
	var before int64
	if s.Hooks.CounterFallbacks != nil {
		before = s.Hooks.CounterFallbacks(st)
	}
	results := runHeld(t, []string{key}, []heldWrite{{name: "Increment", run: func(ctx context.Context, k string) (string, error) {
		n, err := co.Increment(ctx, k, 5, 0)
		return strconv.FormatInt(n, 10), err
	}}}, s.lockAs(t, st, HoldKeyShare))
	r := results[0]
	switch {
	case r.err != nil:
		t.Errorf("item 22: Increment over a key whose value is no counter, which lapsed while it waited until %v, failed: %v",
			r.released.Format(time.StampMilli), r.err)
	case r.got != "5":
		t.Errorf("item 22: Increment by 5 over a key that lapsed while it waited returned %s", r.got)
	}
	if s.Hooks.CounterFallbacks == nil {
		return
	}
	ran := s.Hooks.CounterFallbacks(st) - before
	t.Logf("item 22: the guarded statement refused the value %d times", ran)
	if s.Engine == sqlkv.EnginePostgres && ran == 0 {
		t.Error("item 22: on PostgreSQL the guarded statement did not refuse the value while it was live, so the fallback did not wait and this decides nothing")
	}
}

// holdersCommitted is item 22's committed half: each write that acts only on
// a live key waits for a transaction that rewrites the key and commits.
func holdersCommitted(t *testing.T, s Subject) {
	if s.Hooks.Hold == nil {
		t.Skip("item 22: the subject supplies no Hold hook")
	}
	st := s.Open(t, nil)
	ctx := t.Context()
	f := iqkvs.FeaturesOf(st)
	const before, held, value = "before", "held", "rewritten"
	type committed struct {
		heldWrite
		// after is the value the key holds once the write has returned.
		after string
	}
	var cases []committed
	add := func(name string, ok bool, want, after string, run func(ctx context.Context, key string) (string, error)) {
		if ok {
			cases = append(cases, committed{heldWrite{name: name, run: run, live: want}, after})
		}
	}
	tc, ok := f.Toucher()
	add("Touch", ok, "true", held, func(ctx context.Context, k string) (string, error) {
		found, err := tc.Touch(ctx, k, time.Hour)
		return strconv.FormatBool(found), err
	})
	pe, ok := f.Persister()
	add("Persist", ok, "true", held, func(ctx context.Context, k string) (string, error) {
		found, err := pe.Persist(ctx, k)
		return strconv.FormatBool(found), err
	})
	gt, ok := f.GetToucher()
	add("GetAndTouch", ok, held, held, func(ctx context.Context, k string) (string, error) {
		v, _, err := gt.GetAndTouch(ctx, k, time.Hour)
		return string(v), err
	})
	cw, ok := f.ConditionalWriter()
	add("Replace", ok, "true", value, func(ctx context.Context, k string) (string, error) {
		done, err := cw.Replace(ctx, k, []byte(value), iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	vcas, ok := f.ValueCompareAndSwapper()
	add("CompareAndSwapValue", ok, "true", value, func(ctx context.Context, k string) (string, error) {
		done, err := vcas.CompareAndSwapValue(ctx, k, []byte(held), []byte(value), iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	cas, okCAS := f.CompareAndSwapper()
	vr, okVR := f.VersionedReader()
	versions := map[string]iqkvs.Version{}
	add("CompareAndSwap", okCAS && okVR, "false", held, func(ctx context.Context, k string) (string, error) {
		done, _, err := cas.CompareAndSwap(ctx, k, versions[k], []byte(value), iqkvs.WriteOptions{})
		return strconv.FormatBool(done), err
	})
	add("CompareAndDelete", okCAS && okVR, "false", held, func(ctx context.Context, k string) (string, error) {
		done, err := cas.CompareAndDelete(ctx, k, versions[k])
		return strconv.FormatBool(done), err
	})
	keys := make([]string, len(cases))
	writes := make([]heldWrite, len(cases))
	for i, c := range cases {
		keys[i], writes[i] = "item22-committed-"+c.name, c.heldWrite
		if err := st.Set(ctx, keys[i], []byte(before)); err != nil {
			t.Fatal(err)
		}
		if okVR {
			vv, _, err := vr.GetVersioned(ctx, keys[i])
			if err != nil {
				t.Fatal(err)
			}
			versions[keys[i]] = vv.Version
		}
	}
	results := runHeld(t, keys, writes, func(key string) func() {
		commit := s.Hooks.Hold(t, st, key, []byte(held))
		return func() {
			if err := commit(); err != nil {
				t.Errorf("item 22: committing the rewrite of %q: %v", key, err)
			}
		}
	})
	for i, c := range cases {
		if r := results[i]; r.err != nil || r.got != c.live {
			t.Errorf("item 22: %s over a live key rewritten while it waited = %q, %v; want %q", c.name, r.got, r.err, c.live)
		}
		if v, found, err := st.Get(ctx, keys[i]); err != nil || !found || string(v) != c.after {
			t.Errorf("item 22: after %s the key reads %q, %v, %v; want %q", c.name, v, found, err, c.after)
		}
	}
}

// overwritten reads back the life of each key a write in overwrites stored,
// and says "kept" for one that carried on the life the key had before its
// holder took it, and "reclaimed" for one with a fresh life.
func overwritten(t *testing.T, vr iqkvs.VersionedReader, keys []string, versions map[string]iqkvs.Version,
	writes []heldWrite, results []heldResult, overwrites map[string]bool,
) {
	t.Helper()
	for i, w := range writes {
		if !overwrites[w.name] || results[i].err != nil {
			continue
		}
		vv, found, err := vr.GetVersioned(t.Context(), keys[i])
		if err != nil || !found {
			t.Fatalf("item 22: reading back the key %s stored: found %v, %v", w.name, found, err)
		}
		before, _ := lifeVer(t, versions[keys[i]])
		after, _ := lifeVer(t, vv.Version)
		results[i].got = "reclaimed"
		if after == before {
			results[i].got = "kept"
		}
	}
}

// windowNote returns whether the store's note that begins label names an
// operation, as a word of its own. A note under another label, which is
// another holder's window, names nothing here.
func windowNote(st iqkvs.Store, label string) func(op string) bool {
	var words []string
	for _, n := range iqkvs.Inspect(st).Notes {
		if rest, ok := strings.CutPrefix(n, label); ok {
			words = append(words, strings.FieldsFunc(rest, func(r rune) bool {
				return !unicode.IsLetter(r) && !unicode.IsDigit(r)
			})...)
		}
	}
	return func(op string) bool { return slices.Contains(words, op) }
}

// heldResult is what one held write returned, and when its holder let go.
type heldResult struct {
	got      string
	err      error
	released time.Time
}

// lockAs takes a key's row lock through the subject's Lock hook, as how says.
func (s Subject) lockAs(t *testing.T, st iqkvs.Store, how Holder) func(key string) (release func()) {
	return func(key string) func() { return s.Hooks.Lock(t, st, key, how) }
}

// runHeld takes a holder on each key, runs each write over its key while
// the holders keep them, checks that every write is waiting, lets the
// holders go after holdFor and returns what each write returned.
func runHeld(t *testing.T, keys []string, writes []heldWrite, hold func(key string) (release func())) []heldResult {
	t.Helper()
	ctx := t.Context()
	releases := make([]func(), len(keys))
	for i, k := range keys {
		releases[i] = hold(k)
	}
	began := time.Now()
	results := make([]heldResult, len(writes))
	returned := make([]chan struct{}, len(writes))
	var wg sync.WaitGroup
	for i, w := range writes {
		returned[i] = make(chan struct{})
		wg.Go(func() {
			defer close(returned[i])
			results[i].got, results[i].err = w.run(ctx, keys[i])
		})
	}
	time.Sleep(holdFor / 3)
	for i, w := range writes {
		select {
		case <-returned[i]:
			t.Errorf("item 22: %s returned (%s, %v) while a holder kept its key's row lock", w.name, results[i].got, results[i].err)
		default:
		}
	}
	time.Sleep(time.Until(began.Add(holdFor)))
	for i, release := range releases {
		results[i].released = time.Now()
		release()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("item 22: a write was still waiting 30 seconds after its holder let go")
	}
	return results
}
