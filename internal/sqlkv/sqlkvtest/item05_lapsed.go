package sqlkvtest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// item05Lapsed holds every read, scan and count to the rule that a lapsed row
// is invisible, and every write to the rule that a lapsed row is absent: it
// is reclaimed with a fresh life, so a token taken before the lapse matches
// nothing after it.
func item05Lapsed(t *testing.T, s Subject) {
	st, clock := s.open(t)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	ttlw, _ := f.TTLWriter()
	vr, _ := f.VersionedReader()
	cas, _ := f.CompareAndSwapper()
	cond, _ := f.ConditionalWriter()
	ex, _ := f.Exister()
	er, _ := f.ExpirationReader()
	sc, _ := f.Scanner()
	sz, _ := f.Sizer()
	br, _ := f.BatchReader()
	ctr, _ := f.Counter()
	to, _ := f.Toucher()
	pe, _ := f.Persister()
	if ttlw == nil || vr == nil || cas == nil || cond == nil || ex == nil || er == nil ||
		sc == nil || sz == nil || br == nil || ctr == nil || to == nil || pe == nil {
		t.Fatal("the store does not offer the v1 common set")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(ttlw.SetTTL(ctx, "a", []byte("old"), time.Second))
	must(st.Set(ctx, "b", []byte("vb")))
	_, err := ctr.Increment(ctx, "c", 5, time.Second)
	must(err)
	old, ok, err := vr.GetVersioned(ctx, "a")
	if err != nil || !ok {
		t.Fatalf("GetVersioned before the lapse: %v %v", ok, err)
	}
	must(ttlw.SetTTL(ctx, "d", []byte("old"), time.Second))
	oldD, _, err := vr.GetVersioned(ctx, "d")
	must(err)
	clock.Advance(2 * time.Second)
	// A plain Set over a lapsed row reclaims it with a fresh life: the
	// statement must test the old deadline before it clears it, which on
	// MySQL means assigning exp last.
	must(st.Set(ctx, "d", []byte("new")))
	if ok, _, err := cas.CompareAndSwap(ctx, "d", oldD.Version, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a token from before the lapse matched the key Set after it: %v, %v", ok, err)
	}
	newD, _, err := vr.GetVersioned(ctx, "d")
	must(err)
	oldLife, _ := lifeVer(t, oldD.Version)
	if life, ver := lifeVer(t, newD.Version); life == oldLife || ver != 1 {
		t.Errorf("Set over a lapsed row kept its life (%v) or did not restart its counter (ver %d)", life == oldLife, ver)
	}
	must(st.Delete(ctx, "d"))

	if _, ok, err := st.Get(ctx, "a"); ok || err != nil {
		t.Errorf("Get of a lapsed key: found %v, %v", ok, err)
	}
	if ok, err := ex.Exists(ctx, "a"); ok || err != nil {
		t.Errorf("Exists of a lapsed key: %v, %v", ok, err)
	}
	if _, ok, err := vr.GetVersioned(ctx, "a"); ok || err != nil {
		t.Errorf("GetVersioned of a lapsed key: found %v, %v", ok, err)
	}
	if info, err := er.Expiration(ctx, "a"); err != nil || info.State != iqkvs.ExpirationMissing {
		t.Errorf("Expiration of a lapsed key: %v, %v", info.State, err)
	}
	var keys []string
	for k, err := range sc.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		must(err)
		keys = append(keys, k)
	}
	if len(keys) != 1 || keys[0] != "b" {
		t.Errorf("Keys after the lapse = %q, want only b", keys)
	}
	for e, err := range sc.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Values: true, Direction: iqkvs.Reverse}) {
		must(err)
		if e.Key != "b" {
			t.Errorf("Scan yielded the lapsed key %q", e.Key)
		}
	}
	if n, err := sz.Len(ctx); n != 1 || err != nil {
		t.Errorf("Len after the lapse = %d, %v; want 1", n, err)
	}
	if n, err := sz.Bytes(ctx); n != int64(len("b")+len("vb")) || err != nil {
		t.Errorf("Bytes after the lapse = %d, %v; want %d", n, err, len("b")+len("vb"))
	}
	res, err := br.GetMany(ctx, []string{"a", "b"}, nil)
	must(err)
	if res[0].Found || !res[1].Found {
		t.Errorf("GetMany after the lapse: %+v", res)
	}
	if ok, err := cond.Replace(ctx, "a", []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("Replace of a lapsed key: %v, %v", ok, err)
	}
	if ok, err := to.Touch(ctx, "a", time.Hour); ok || err != nil {
		t.Errorf("Touch of a lapsed key: %v, %v", ok, err)
	}
	if ok, err := pe.Persist(ctx, "a"); ok || err != nil {
		t.Errorf("Persist of a lapsed key: %v, %v", ok, err)
	}
	if gt, ok := f.GetToucher(); ok {
		if v, found, err := gt.GetAndTouch(ctx, "a", time.Hour); found || v != nil || err != nil {
			t.Errorf("GetAndTouch of a lapsed key: %q, found %v, %v", v, found, err)
		}
	}
	if vcas, ok := f.ValueCompareAndSwapper(); ok {
		// The lapsed row still holds "old" in the table.
		if ok, err := vcas.CompareAndSwapValue(ctx, "a", []byte("old"), []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
			t.Errorf("CompareAndSwapValue of a lapsed key with its old value: %v, %v", ok, err)
		}
	}
	if v, ok := f.Viewer(); ok {
		called := false
		if found, err := v.View(ctx, "a", func([]byte) error { called = true; return nil }); found || called || err != nil {
			t.Errorf("View of a lapsed key: found %v, called %v, %v", found, called, err)
		}
	}
	if pc, ok := f.PrefixCounter(); ok {
		if n, err := pc.LenPrefix(ctx, ""); n != 1 || err != nil {
			t.Errorf("LenPrefix(\"\") after the lapse = %d, %v; want 1", n, err)
		}
		if n, err := pc.LenPrefix(ctx, "a"); n != 0 || err != nil {
			t.Errorf("LenPrefix(\"a\") of a lapsed key = %d, %v; want 0", n, err)
		}
	}
	if ok, err := cas.CompareAndDelete(ctx, "a", old.Version); ok || err != nil {
		t.Errorf("CompareAndDelete of a lapsed key with its old token: %v, %v", ok, err)
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "a", old.Version, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("CompareAndSwap of a lapsed key with its old token: %v, %v", ok, err)
	}
	if n, err := ctr.Increment(ctx, "c", 1, 0); n != 1 || err != nil {
		t.Errorf("Increment of a lapsed counter = %d, %v; want it to start again at 1", n, err)
	}
	if ok, err := cond.Create(ctx, "a", []byte("new"), iqkvs.WriteOptions{}); !ok || err != nil {
		t.Fatalf("Create over a lapsed key: %v, %v", ok, err)
	}
	if ok, _, err := cas.CompareAndSwap(ctx, "a", old.Version, []byte("x"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("a token from before the lapse matched the key created after it: %v, %v", ok, err)
	}
	if ok, err := cond.Create(ctx, "a", []byte("again"), iqkvs.WriteOptions{}); ok || err != nil {
		t.Errorf("Create over a live key: %v, %v", ok, err)
	}
	if v, _, _ := st.Get(ctx, "a"); string(v) != "new" {
		t.Errorf("after a refused Create the value is %q", v)
	}
	if _, _, err := cas.CompareAndSwap(ctx, "a", iqkvs.Version{Driver: "other", Token: []byte("x")}, nil, iqkvs.WriteOptions{}); !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a foreign token: %v, want ErrInvalidVersion", err)
	}
}

// item05ServerClock runs the expiry path production runs: no injected clock,
// so a networked engine judges every deadline by the server's own clock and
// SQLite by the system's. It waits for real time, a few hundred
// milliseconds.
func item05ServerClock(t *testing.T, s Subject) {
	st := s.Open(t, nil)
	ctx := testutil.CleanupContext(t)
	f := iqkvs.FeaturesOf(st)
	ttlw, _ := f.TTLWriter()
	er, _ := f.ExpirationReader()
	cond, _ := f.ConditionalWriter()
	if ttlw == nil || er == nil || cond == nil {
		t.Fatal("the store does not offer the v1 common set")
	}
	const ttl = 300 * time.Millisecond
	before := time.Now()
	if err := ttlw.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
		t.Fatal(err)
	}
	info, err := er.Expiration(ctx, "k")
	if err != nil || info.State != iqkvs.ExpirationScheduled || info.Remaining <= 0 || info.Remaining > ttl+time.Millisecond {
		t.Fatalf("Expiration just after SetTTL(%v): %+v, %v", ttl, info, err)
	}
	if info.ExpiresAt.Before(before.Add(ttl - 50*time.Millisecond)) {
		t.Errorf("the deadline %v is earlier than %v after the write began at %v", info.ExpiresAt, ttl, before)
	}
	time.Sleep(time.Until(info.ExpiresAt) + 50*time.Millisecond)
	if _, ok, err := st.Get(ctx, "k"); ok || err != nil {
		t.Errorf("Get after the server's deadline: found %v, %v", ok, err)
	}
	if ok, err := cond.Create(ctx, "k", []byte("w"), iqkvs.WriteOptions{}); !ok || err != nil {
		t.Errorf("Create after the server's deadline: %v, %v", ok, err)
	}
}

// lifeVer reads the life and the write counter out of a version token,
// 0x01, the store's tag, life and ver, each eight bytes: white-box, because
// only the token shows whether a write reclaimed a row or carried it on.
func lifeVer(t *testing.T, v iqkvs.Version) (life, ver int64) {
	t.Helper()
	if len(v.Token) != 25 {
		t.Fatalf("a token of %d bytes", len(v.Token))
	}
	return int64(binary.BigEndian.Uint64(v.Token[9:17])), int64(binary.BigEndian.Uint64(v.Token[17:])) //nolint:gosec // G115: the bits
}

// sweepPast is how far the clock moves past a deadline before a sweep: past
// the networked engines' default grace of a minute.
const sweepPast = 2 * time.Minute

// item05cSweep holds Sweep to removing exactly the rows that lapsed, at most
// the limit it is given, and never a key written again: before the sweep,
// or while it runs, holding the row's lock.
func item05cSweep(t *testing.T, s Subject) {
	if s.Hooks.Sweep == nil {
		t.Skip("item 5c: the subject supplies no Sweep hook")
	}
	st, clock := s.open(t)
	ctx := testutil.CleanupContext(t)
	ttlw, ok := iqkvs.FeaturesOf(st).TTLWriter()
	if !ok {
		t.Fatal("the store offers no TTLWriter")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range []string{"a", "b", "c", "d", "e", "again"} {
		must(ttlw.SetTTL(ctx, k, []byte("lapsing"), time.Second))
	}
	must(ttlw.SetTTL(ctx, "later", []byte("live"), time.Hour))
	must(st.Set(ctx, "forever", []byte("live")))
	clock.Advance(sweepPast)
	// Written again after it lapsed and before the sweep: a live key now.
	must(st.Set(ctx, "again", []byte("live")))

	if n, err := s.Hooks.Sweep(ctx, st, 2); err != nil || n != 2 {
		t.Fatalf("Sweep(2) removed %d, %v; want 2", n, err)
	}
	if n, err := s.Hooks.Sweep(ctx, st, 0); err != nil || n != 3 {
		t.Fatalf("Sweep(0) removed %d, %v; want the 3 lapsed rows left", n, err)
	}
	if n, err := s.Hooks.Sweep(ctx, st, 0); err != nil || n != 0 {
		t.Fatalf("a second Sweep(0) removed %d, %v; want nothing", n, err)
	}
	for _, k := range []string{"later", "forever", "again"} {
		if v, ok, err := st.Get(ctx, k); err != nil || !ok || !bytes.Equal(v, []byte("live")) {
			t.Errorf("Get(%q) after the sweep: %q, %v, %v", k, v, ok, err)
		}
	}
	if s.Raw != nil {
		r := s.Raw(t, st)
		defer func() { _ = r.Close() }()
		rows, err := r.Rows(ctx)
		must(err)
		if len(rows) != 3 {
			t.Errorf("the table holds %d rows after the sweep; want the 3 live ones", len(rows))
		}
	}

	if s.Hooks.Hold == nil {
		t.Log("item 5c: the subject supplies no Hold hook; the concurrent case is skipped")
		return
	}
	// A key written again while a sweep runs: the writer holds the lapsed
	// row's lock, rewritten with no deadline, while the sweep starts. The
	// sweep either skips the row or waits for it and re-checks its deadline;
	// it must not delete the new value.
	must(ttlw.SetTTL(ctx, "held", []byte("lapsing"), time.Second))
	must(ttlw.SetTTL(ctx, "free", []byte("lapsing"), time.Second))
	clock.Advance(sweepPast)
	commit := s.Hooks.Hold(t, st, "held", []byte("new"))
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	go func() {
		n, err := s.Hooks.Sweep(sctx, st, 0)
		done <- result{n, err}
	}()
	time.Sleep(200 * time.Millisecond)
	must(commit())
	res := <-done
	if res.err != nil || res.n != 1 {
		t.Errorf("the sweep racing a re-set removed %d, %v; want only the other lapsed row", res.n, res.err)
	}
	if v, ok, err := st.Get(ctx, "held"); err != nil || !ok || !bytes.Equal(v, []byte("new")) {
		t.Errorf("the key written again during the sweep reads %q, %v, %v; want its new value", v, ok, err)
	}
	if _, ok, err := st.Get(ctx, "free"); err != nil || ok {
		t.Errorf("the lapsed key reads found=%v, %v", ok, err)
	}
}

// flushTrials is how many transactions flushOneInstant runs. Each times a
// key's deadline to fall while the flush writes, so that a flush whose
// writes read the clock each for itself judges the key two ways in about
// half of them.
const flushTrials = 20

// flushOneInstant holds Txn to being linearized at its flush (the SQL driver design
// decision 7): every write the flush applies judges liveness, and counts a
// deadline, at the one instant the flush holds the transaction's reads to,
// read once every key it writes is locked.
//
// Each transaction reads a key with a short deadline, reads and buffers
// writes of many keys that sort before it, waits until the deadline is
// close and then rewrites the key: under PreserveTTL, or as a plain Set. The
// flush writes the key last, after the others, with the deadline falling at
// about the time the flush starts. The other keys are read so that every key
// the flush writes is locked before it starts on an engine whose reads lock,
// and the flush's instant is not held back by locking them. A transaction that read the key live and committed
// found it live at the flush's instant, or the flush would have refused the
// attempt as lapsed and the function would have run again, reading it
// absent. So the rewrite must find it live too: keep its deadline under
// PreserveTTL, rather than make it persistent, and keep its life under a
// plain Set, rather than reclaim it with a fresh one. A write that read the
// clock for itself, after the writes before it, did both in about half the
// transactions that read the key live.
//
// It runs on the server's clock, as item 22 does: an injected clock is bound
// to every statement of the flush and so is one instant already.
func flushOneInstant(t *testing.T, s Subject, preserve bool) {
	st := s.Open(t, nil)
	f := iqkvs.FeaturesOf(st)
	tr, _ := f.Transactor()
	ttlw, okTTL := f.TTLWriter()
	vr, okVR := f.VersionedReader()
	er, okER := f.ExpirationReader()
	if !okTTL || !okVR || !okER {
		t.Skip("item 6: the store offers no SetTTL, GetVersioned or Expiration")
	}
	ctx := testutil.CleanupContext(t)
	fillers := make([]string, 20)
	for i := range fillers {
		fillers[i] = fmt.Sprintf("item06-flush-a%02d", i)
	}
	liveReads, violations := 0, 0
	for trial := range flushTrials {
		key := fmt.Sprintf("item06-flush-z%03d", trial)
		ttl := 100*time.Millisecond + time.Duration(trial%10)*time.Millisecond
		if err := ttlw.SetTTL(ctx, key, []byte("old"), ttl); err != nil {
			t.Fatal(err)
		}
		// The deadline is a little after now, as the server counted it.
		flushFrom := time.Now().Add(ttl - time.Duration(trial%15)*time.Millisecond)
		before, found, err := vr.GetVersioned(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			continue
		}
		var sawLive bool
		err = tr.Txn(ctx, func(tx iqkvs.Tx) error {
			_, found, err := tx.Get(key)
			if err != nil {
				return err
			}
			sawLive = found
			for _, k := range fillers {
				if _, _, err := tx.Get(k); err != nil {
					return err
				}
				if err := tx.Set(k, []byte("x"), iqkvs.WriteOptions{}); err != nil {
					return err
				}
			}
			time.Sleep(time.Until(flushFrom))
			return tx.Set(key, []byte("new"), iqkvs.WriteOptions{PreserveTTL: preserve})
		})
		if err != nil {
			t.Fatalf("item 6: trial %d: the transaction failed: %v", trial, err)
		}
		if !sawLive {
			continue
		}
		liveReads++
		switch {
		case preserve:
			info, err := er.Expiration(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if info.State == iqkvs.ExpirationPersistent {
				violations++
				t.Logf("item 6: trial %d: the committed attempt read the key live and rewrote it under PreserveTTL, "+
					"and it is persistent", trial)
			}
		default:
			after, found, err := vr.GetVersioned(ctx, key)
			if err != nil || !found {
				t.Fatalf("item 6: trial %d: reading back the key the transaction wrote: found %v, %v", trial, found, err)
			}
			lifeBefore, _ := lifeVer(t, before.Version)
			if lifeAfter, _ := lifeVer(t, after.Version); lifeAfter != lifeBefore {
				violations++
				t.Logf("item 6: trial %d: the committed attempt read the key live and rewrote it, and it has a fresh life", trial)
			}
		}
	}
	t.Logf("item 6: %d of %d transactions that read the key live and committed judged it two ways at the flush", violations, liveReads)
	if violations > 0 {
		t.Errorf("item 6: %d flushes judged a key their transaction read live as lapsed when they wrote it", violations)
	}
}

// item06Txn is item 6: Txn against concurrent writers, held to the
// isolation the store declares.
//
//   - No lost update, whatever the isolation: a counter that transactions
//     read, parse and write back, concurrently with each other, with
//     Increment and with a compare-and-swap loop, ends at the number of
//     increments that succeeded; and a value transactions append to while a
//     plain Delete or a CompareAndDelete removes it never keeps what was
//     removed (a transaction that read the
//     key, then a plain delete, then the transaction's write of what it had
//     read).
//   - No write skew under Serializable: two transactions that each read two
//     keys and clear one of them only while both are set never clear both.
//     Under SnapshotRead write skew is allowed, and the case only reports
//     whether it saw one.
//   - One instant for the flush: a key a committed transaction read live is
//     live to every write of its flush, which keeps its deadline under
//     PreserveTTL and its life under a plain Set (flushOneInstant).
//
// The parts that need an operation the store does not offer skip, naming
// it. Each part opens a store of its own, and every operation it races
// reaches that store.
func item06Txn(t *testing.T, s Subject) {
	probe, _ := s.open(t)
	if _, ok := iqkvs.FeaturesOf(probe).Transactor(); !ok {
		t.Skip("item 6: the store offers no transactions")
	}
	t.Run("LostUpdateBetweenTransactions", func(t *testing.T) { lostUpdate(t, s, nil) })
	t.Run("LostUpdateAgainstIncrement", func(t *testing.T) {
		if _, ok := iqkvs.FeaturesOf(probe).Counter(); !ok {
			t.Skip("item 6: the store offers no Increment")
		}
		lostUpdate(t, s, func(ctx context.Context, st iqkvs.Store, key string) error {
			c, _ := iqkvs.FeaturesOf(st).Counter()
			_, err := c.Increment(ctx, key, 1, 0)
			return err
		})
	})
	t.Run("LostUpdateAgainstCompareAndSwap", func(t *testing.T) {
		f := iqkvs.FeaturesOf(probe)
		_, okv := f.VersionedReader()
		_, okc := f.CompareAndSwapper()
		if !okv || !okc {
			t.Skip("item 6: the store offers no GetVersioned and CompareAndSwap")
		}
		lostUpdate(t, s, func(ctx context.Context, st iqkvs.Store, key string) error {
			f := iqkvs.FeaturesOf(st)
			vr, _ := f.VersionedReader()
			cas, _ := f.CompareAndSwapper()
			for {
				vv, found, err := vr.GetVersioned(ctx, key)
				if err != nil {
					return err
				}
				n := int64(0)
				if found {
					if n, err = strconv.ParseInt(string(vv.Value), 10, 64); err != nil {
						return err
					}
				}
				swapped, _, err := cas.CompareAndSwap(ctx, key, vv.Version, []byte(strconv.FormatInt(n+1, 10)), iqkvs.WriteOptions{})
				if err != nil || swapped {
					return err
				}
			}
		})
	})
	t.Run("LostUpdateAgainstDelete", func(t *testing.T) {
		removedNeverReturns(t, s, func(ctx context.Context, st iqkvs.Store, key string) (bool, error) {
			return true, st.Delete(ctx, key)
		})
	})
	t.Run("LostUpdateAgainstCompareAndDelete", func(t *testing.T) {
		f := iqkvs.FeaturesOf(probe)
		_, okv := f.VersionedReader()
		_, okc := f.CompareAndSwapper()
		if !okv || !okc {
			t.Skip("item 6: the store offers no GetVersioned and CompareAndDelete")
		}
		removedNeverReturns(t, s, func(ctx context.Context, st iqkvs.Store, key string) (bool, error) {
			// A compare-and-delete loses to every append that commits
			// between its read and its delete, so it reads again until it
			// deletes or finds nothing to delete.
			f := iqkvs.FeaturesOf(st)
			vr, _ := f.VersionedReader()
			cas, _ := f.CompareAndSwapper()
			for {
				vv, found, err := vr.GetVersioned(ctx, key)
				if err != nil || !found {
					return false, err
				}
				deleted, err := cas.CompareAndDelete(ctx, key, vv.Version)
				if err != nil || deleted {
					return deleted, err
				}
			}
		})
	})
	t.Run("WriteSkew", func(t *testing.T) { writeSkew(t, s) })
	t.Run("AConflictRunsTheFunctionAgain", func(t *testing.T) { conflictRunsAgain(t, s) })
	t.Run("ALapsedReadRunsTheFunctionAgain", func(t *testing.T) { lapsedReadRunsAgain(t, s) })
	t.Run("PreserveTTLKeepsTheTransactionsOwnWrite", func(t *testing.T) { preserveAfterOwnWrite(t, s) })
	t.Run("TheFlushKeepsTheDeadlineItReadLive", func(t *testing.T) { flushOneInstant(t, s, true) })
	t.Run("TheFlushKeepsTheLifeItReadLive", func(t *testing.T) { flushOneInstant(t, s, false) })
}

// conflictRunsAgain writes a key from another session while a transaction
// that read it is running, and holds the outcome to a serial order. Where
// the engine lets the other write commit under the transaction (PostgreSQL's
// snapshot), the transaction's flush must fail as a conflict and its function
// run again, reading the other write; where the transaction's lock holds the
// other write back (SQLite's writer, MySQL's locking read), it commits first
// and the other write lands after it.
func conflictRunsAgain(t *testing.T, s Subject) {
	st, _ := s.open(t)
	tr, _ := iqkvs.FeaturesOf(st).Transactor()
	ctx := testutil.CleanupContext(t)
	const key = "item06-conflict"
	if err := st.Set(ctx, key, []byte("orig")); err != nil {
		t.Fatal(err)
	}
	calls := 0
	var landedInside bool
	other := make(chan error, 1)
	err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
		calls++
		v, _, err := tx.Get(key)
		if err != nil {
			return err
		}
		if calls == 1 {
			go func() { other <- st.Set(ctx, key, []byte("other")) }()
			select {
			case err := <-other:
				if err != nil {
					t.Errorf("item 6: the other session's write failed: %v", err)
				}
				landedInside = true
			case <-time.After(2 * time.Second):
				// Held back by the transaction's own lock.
			}
		}
		return tx.Set(key, append(v, '!'), iqkvs.WriteOptions{})
	})
	if err != nil {
		t.Fatalf("item 6: the transaction failed: %v", err)
	}
	if !landedInside {
		if err := <-other; err != nil {
			t.Fatalf("item 6: the other session's write failed: %v", err)
		}
	}
	v, _, err := st.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	switch {
	case landedInside && (calls != 2 || string(v) != "other!"):
		t.Errorf("item 6: a write committed under the transaction left %q after %d runs of its function, want %q after 2",
			v, calls, "other!")
	case !landedInside && (calls != 1 || string(v) != "other"):
		t.Errorf("item 6: a write held back by the transaction left %q after %d runs of its function, want %q after 1",
			v, calls, "other")
	}
	t.Logf("item 6: the other write landed inside the transaction: %v; the function ran %d times", landedInside, calls)
}

// lapsedReadRunsAgain reads a key with a deadline inside a transaction, lets
// the deadline pass before the transaction commits, and requires the
// function to run again and read the key absent: a write decided on a read
// that is no longer true when it is published would never have happened in
// any serial order.
func lapsedReadRunsAgain(t *testing.T, s Subject) {
	st, clock := s.open(t)
	tr, _ := iqkvs.FeaturesOf(st).Transactor()
	ttl, ok := iqkvs.FeaturesOf(st).TTLWriter()
	if !ok {
		t.Skip("item 6: the store offers no SetTTL")
	}
	ctx := testutil.CleanupContext(t)
	const key, out = "item06-lapsing", "item06-decided"
	if err := ttl.SetTTL(ctx, key, []byte("live"), time.Minute); err != nil {
		t.Fatal(err)
	}
	var saw []bool
	err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
		_, found, err := tx.Get(key)
		if err != nil {
			return err
		}
		saw = append(saw, found)
		if len(saw) == 1 {
			clock.Advance(2 * time.Minute)
		}
		return tx.Set(out, []byte(strconv.FormatBool(found)), iqkvs.WriteOptions{})
	})
	if err != nil {
		t.Fatalf("item 6: the transaction failed: %v", err)
	}
	if len(saw) != 2 || !saw[0] || saw[1] {
		t.Errorf("item 6: the function's reads of a key that lapsed before the commit were %v, want [true false]", saw)
	}
	if v, _, _ := st.Get(ctx, out); string(v) != "false" {
		t.Errorf("item 6: the transaction published %q, decided on a read that had lapsed", v)
	}
}

// txnErr is an error a concurrent transaction may return without
// breaking the case: a conflict it ran out of attempts on, which applied
// nothing. Anything else, and an ambiguous outcome above all, fails it.
func txnErr(err error) bool {
	return errors.Is(err, iqkvs.ErrConflict) && !iqkvs.IsAmbiguous(err)
}

// lostUpdate runs transactional increments of one counter concurrently with
// each other and, when other is set, with as many increments by another
// operation, and requires the counter to end at the number that succeeded.
func lostUpdate(t *testing.T, s Subject, other func(ctx context.Context, st iqkvs.Store, key string) error) {
	st, _ := s.open(t)
	tr, _ := iqkvs.FeaturesOf(st).Transactor()
	ctx := testutil.CleanupContext(t)
	const workers, each, key = 8, 20, "item06-counter"
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		done int
	)
	succeeded := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case err == nil:
			done++
		case !txnErr(err):
			t.Errorf("item 6: an increment failed with %v", err)
		}
	}
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				if other != nil && w%2 == 1 {
					succeeded(other(ctx, st, key))
					continue
				}
				succeeded(tr.Txn(ctx, func(tx iqkvs.Tx) error {
					v, found, err := tx.Get(key)
					if err != nil {
						return err
					}
					n := int64(0)
					if found {
						if n, err = strconv.ParseInt(string(v), 10, 64); err != nil {
							return err
						}
					}
					return tx.Set(key, []byte(strconv.FormatInt(n+1, 10)), iqkvs.WriteOptions{})
				}))
			}
		}()
	}
	wg.Wait()
	v, _, err := st.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(v); got != strconv.Itoa(done) {
		t.Errorf("item 6: %d increments succeeded and the counter reads %s: an update was lost", done, got)
	}
	CheckInvariants(t, s, st)
}

// removedNeverReturns appends to a value in transactions while remove
// removes it, round after round, and requires that what was there before a
// removal that took effect never survives it. Serially a transaction either
// ran before the removal, whose effect the removal then removed, or after it,
// and read the key absent; the measured anomaly is a transaction that read
// the old value before the removal and wrote it back after.
func removedNeverReturns(t *testing.T, s Subject, remove func(ctx context.Context, st iqkvs.Store, key string) (bool, error)) {
	st, _ := s.open(t)
	tr, _ := iqkvs.FeaturesOf(st).Transactor()
	ctx := testutil.CleanupContext(t)
	const rounds, appenders, key = 20, 6, "item06-log"
	removals := 0
	for round := range rounds {
		seed := "seed" + strconv.Itoa(round) + ";"
		if err := st.Set(ctx, key, []byte(seed)); err != nil {
			t.Fatal(err)
		}
		var (
			wg      sync.WaitGroup
			removed bool
		)
		start := make(chan struct{})
		for _, mark := range []byte("abcdef")[:appenders] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
					v, _, err := tx.Get(key)
					if err != nil {
						return err
					}
					return tx.Set(key, append(v, mark), iqkvs.WriteOptions{})
				})
				if err != nil && !txnErr(err) {
					t.Errorf("item 6: an append failed with %v", err)
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var err error
			if removed, err = remove(ctx, st, key); err != nil {
				t.Errorf("item 6: the removal failed with %v", err)
			}
		}()
		close(start)
		wg.Wait()
		if !removed {
			continue
		}
		removals++
		v, found, err := st.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if found && strings.Contains(string(v), seed) {
			t.Errorf("item 6: round %d: the value a removal removed came back with a transaction's append", round)
		}
	}
	if removals == 0 {
		t.Errorf("item 6: no removal took effect in %d rounds, so nothing was tested", rounds)
	}
	CheckInvariants(t, s, st)
}

// writeSkew runs the classic two-key write skew: two transactions each read
// both keys and clear their own while both are set. Serially one sees the
// other's clear and keeps its own; only an isolation weaker than
// serializable clears both.
func writeSkew(t *testing.T, s Subject) {
	st, _ := s.open(t)
	tr, _ := iqkvs.FeaturesOf(st).Transactor()
	isolation := iqkvs.Inspect(st).TxnIsolation
	ctx := testutil.CleanupContext(t)
	skews := 0
	for round := range 30 {
		x, y := "item06-x"+strconv.Itoa(round), "item06-y"+strconv.Itoa(round)
		if err := st.Set(ctx, x, []byte("1")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, y, []byte("1")); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, mine := range []string{x, y} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				err := tr.Txn(ctx, func(tx iqkvs.Tx) error {
					a, _, err := tx.Get(x)
					if err != nil {
						return err
					}
					b, _, err := tx.Get(y)
					if err != nil {
						return err
					}
					if string(a) == "1" && string(b) == "1" {
						return tx.Set(mine, []byte("0"), iqkvs.WriteOptions{})
					}
					return nil
				})
				if err != nil && !txnErr(err) {
					t.Errorf("item 6: a write-skew transaction failed with %v", err)
				}
			}()
		}
		close(start)
		wg.Wait()
		a, _, _ := st.Get(ctx, x)
		b, _, _ := st.Get(ctx, y)
		if string(a) == "0" && string(b) == "0" {
			skews++
		}
	}
	switch {
	case isolation == iqkvs.Serializable && skews > 0:
		t.Errorf("item 6: the store declares Serializable and %d of 30 rounds ended in write skew", skews)
	case isolation != iqkvs.Serializable:
		t.Logf("item 6: the store declares %v, which allows write skew; %d of 30 rounds showed it", isolation, skews)
	}
}

// preserveAfterOwnWrite runs, in one Txn each, a write with a TTL then a
// write under PreserveTTL, and a delete then a write under PreserveTTL of a
// key stored with a TTL, on the store and on kvtest.Model, and requires the
// same expiry state of each: the preserving write keeps the deadline of the
// transaction's own earlier write, and after the delete there is none to
// keep, whatever the stored row's.
func preserveAfterOwnWrite(t *testing.T, s Subject) {
	st, clock := s.open(t)
	model := kvtest.NewModel(clock)
	ctx := testutil.CleanupContext(t)
	keep := iqkvs.WriteOptions{PreserveTTL: true}
	cases := []struct {
		name  string
		key   string
		setup func(st iqkvs.Store) error
		fn    func(tx iqkvs.Tx) error
	}{
		{"TTLThenPreserve", "ttl-then-preserve", nil, func(tx iqkvs.Tx) error {
			if err := tx.Set("ttl-then-preserve", []byte("1"), iqkvs.WriteOptions{TTL: time.Hour}); err != nil {
				return err
			}
			return tx.Set("ttl-then-preserve", []byte("2"), keep)
		}},
		{"DeleteThenPreserve", "delete-then-preserve", func(st iqkvs.Store) error {
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()
			return w.SetTTL(ctx, "delete-then-preserve", []byte("0"), time.Hour)
		}, func(tx iqkvs.Tx) error {
			if err := tx.Delete("delete-then-preserve"); err != nil {
				return err
			}
			return tx.Set("delete-then-preserve", []byte("1"), keep)
		}},
		{"PreserveThenPreserve", "preserve-then-preserve", func(st iqkvs.Store) error {
			w, _ := iqkvs.FeaturesOf(st).TTLWriter()
			return w.SetTTL(ctx, "preserve-then-preserve", []byte("0"), time.Hour)
		}, func(tx iqkvs.Tx) error {
			if err := tx.Set("preserve-then-preserve", []byte("1"), keep); err != nil {
				return err
			}
			return tx.Set("preserve-then-preserve", []byte("2"), keep)
		}},
	}
	state := func(st iqkvs.Store, key string) iqkvs.ExpirationState {
		t.Helper()
		er, ok := iqkvs.FeaturesOf(st).ExpirationReader()
		if !ok {
			t.Fatal("item 6: the store offers transactions but no Expiration")
		}
		info, err := er.Expiration(ctx, key)
		if err != nil {
			t.Fatalf("Expiration(%q): %v", key, err)
		}
		return info.State
	}
	for _, c := range cases {
		key := c.key
		for _, on := range []iqkvs.Store{st, model} {
			if c.setup != nil {
				if err := c.setup(on); err != nil {
					t.Fatalf("%s: setting up: %v", c.name, err)
				}
			}
			tr, _ := iqkvs.FeaturesOf(on).Transactor()
			if err := tr.Txn(ctx, c.fn); err != nil {
				t.Fatalf("%s: Txn: %v", c.name, err)
			}
		}
		if got, want := state(st, key), state(model, key); got != want {
			t.Errorf("%s: the committed key's expiry is %v, want %v as kvtest.Model has it", c.name, got, want)
		}
	}
}
