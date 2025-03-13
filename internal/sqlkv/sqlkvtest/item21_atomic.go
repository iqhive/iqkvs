package sqlkvtest

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/testutil"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// item21Atomic is item 21 (AtomicDeleteMany): an indivisible delete under
// a three-session deletion race, held to linearizability
// unless the store publishes atomic_batch as EmulatedWeak.
//
// One session deletes three families of keys in one call: m keys, absent at
// the start; y keys, present and written by nobody else; and z keys,
// present. Other sessions write each m key and then its z key, one after
// the other or both in one indivisible batch (writePairs), while the delete
// runs. Another reads the y keys in one batch, over and over, until the
// delete returns.
//
//   - The reader sees every y key or none: a delete that is indivisible is
//     never seen half done.
//   - No m key survives while its z key, written after it or with it by the
//     same session, is gone. If the delete took effect before the m write,
//     the z write came after it too and survives; if after the z write, both
//     are gone; if between, the m key is gone. The measured anomaly is the
//     other outcome: a statement that cannot see a key inserted after its
//     snapshot, and follows a key updated after it (PostgreSQL's single
//     DELETE under READ COMMITTED), and equally a delete split into pieces
//     that a writer runs between.
func item21Atomic(t *testing.T, s Subject) {
	st, _ := s.open(t)
	f := iqkvs.FeaturesOf(st)
	ab, ok := f.AtomicBatcher()
	if !ok {
		t.Skip("item 21: the store offers no indivisible batches")
	}
	br, ok := f.BatchReader()
	if !ok {
		t.Skip("item 21: the store offers no batch read to observe the delete with")
	}
	if level := iqkvs.Inspect(st).Support[iqkvs.CapAtomicBatch]; level == iqkvs.EmulatedWeak {
		t.Skip("item 21: the store publishes atomic_batch as EmulatedWeak, whose note allows these outcomes")
	}
	ctx := testutil.CleanupContext(t)
	n := 200
	if limit := iqkvs.Inspect(st).Limits.MaxBatchOps; limit > 0 && 3*n > limit {
		n = limit / 3
	}
	key := func(family string, round, i int) string {
		return fmt.Sprintf("item21-%s-%02d-%03d", family, round, i)
	}
	for round := range 15 {
		all, ys := make([]string, 0, 3*n), make([]string, 0, n)
		for i := range n {
			all = append(all, key("m", round, i), key("y", round, i), key("z", round, i))
			ys = append(ys, key("y", round, i))
			for _, k := range []string{key("y", round, i), key("z", round, i)} {
				if err := st.Set(ctx, k, []byte("before")); err != nil {
					t.Fatal(err)
				}
			}
		}
		var (
			wg      sync.WaitGroup
			deleted atomic.Bool
		)
		start := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			defer deleted.Store(true)
			if err := ab.AtomicDeleteMany(ctx, all); err != nil {
				t.Errorf("item 21: round %d: the indivisible delete failed: %v", round, err)
			}
		}()
		for _, write := range writePairs(t, st, ab, round, n, key) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				write()
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for !deleted.Load() {
				results, err := br.GetMany(ctx, ys, nil)
				if err != nil {
					t.Errorf("item 21: round %d: a read beside the delete failed: %v", round, err)
					return
				}
				for _, r := range results[1:] {
					if r.Found != results[0].Found {
						t.Errorf("item 21: round %d: a read saw %s present=%v beside %s present=%v: the delete was seen half done",
							round, results[0].Key, results[0].Found, r.Key, r.Found)
						return
					}
				}
			}
		}()
		close(start)
		wg.Wait()
		for i := range n {
			_, m, err := st.Get(ctx, key("m", round, i))
			if err != nil {
				t.Fatal(err)
			}
			_, z, err := st.Get(ctx, key("z", round, i))
			if err != nil {
				t.Fatal(err)
			}
			if m && !z {
				t.Errorf("item 21: round %d: %s, written no later than %s by one session, survived the delete while %s did not",
					round, key("m", round, i), key("z", round, i), key("z", round, i))
			}
		}
	}
	CheckInvariants(t, s, st)
}

// item21Prefix is item 21 (DeletePrefix, Clear): DeletePrefix and Clear
// under concurrent writers and readers, held to
// linearizability unless the store publishes the operation as EmulatedWeak,
// and to indivisibility against readers either way, and DeletePrefix held to
// its range exactly.
//
// The interleaving is item 21 (AtomicDeleteMany)'s, with the delete named by
// a prefix or by the whole table rather than by its keys: one session
// deletes three families of keys, m keys absent at the start, y keys present
// and written by nobody else, and z keys present; a second session writes
// each m key and then its z key while the delete runs; a third reads a
// sample of the y keys in one batch until the delete returns. The reader
// must see every y key or none, and no m key may survive while its z key,
// written after it by the same session, is gone: one statement that cannot
// see a key inserted after its snapshot and follows a key updated after it
// (a DELETE under READ COMMITTED, on PostgreSQL and on InnoDB alike) leaves
// exactly that, and so does a delete that a writer runs between the pieces
// of. The y family is wide, and sorts between the other two, so that the
// delete has passed where the m keys go and not yet reached the z keys for
// long enough that the writer lands in between.
//
// The writer is several sessions, some writing each pair in one batch
// (writePairs), so that a delete split into pieces on an engine with one
// writer is caught as well.
func item21Prefix(t *testing.T, s Subject) {
	t.Run("Range", func(t *testing.T) { prefixRange(t, s) })
	t.Run("DeletePrefix", func(t *testing.T) {
		interleave(t, s, iqkvs.CapPrefixDelete, func(st iqkvs.Store, round int) (func() error, bool) {
			pd, ok := iqkvs.FeaturesOf(st).PrefixDeleter()
			if !ok {
				return nil, false
			}
			return func() error {
				return pd.DeletePrefix(testutil.CleanupContext(t), fmt.Sprintf("item21p-%02d-", round))
			}, true
		})
	})
	t.Run("Clear", func(t *testing.T) {
		interleave(t, s, iqkvs.CapClear, func(st iqkvs.Store, _ int) (func() error, bool) {
			cl, ok := iqkvs.FeaturesOf(st).Clearer()
			if !ok {
				return nil, false
			}
			return func() error { return cl.Clear(testutil.CleanupContext(t)) }, true
		})
	})
}

// prefixRange holds DeletePrefix to [prefix, successor): the hazard keys
// under a prefix go, and their neighbours, which a text comparison or a
// successor that does not carry past 0xff would take too, stay.
func prefixRange(t *testing.T, s Subject) {
	st, _ := s.open(t)
	pd, ok := iqkvs.FeaturesOf(st).PrefixDeleter()
	if !ok {
		t.Skip("item 21: the store offers no DeletePrefix")
	}
	ctx := testutil.CleanupContext(t)
	keys := append(HazardKeys(), "\xff\xff", "\xff\x00", "a\xff", "a\xff\xff", "a\x01", "b", "`")
	for _, prefix := range []string{"a\x00", "a\xff", "\xff", "a", "A", "a ", "\\", ""} {
		for _, k := range keys {
			if err := st.Set(ctx, k, []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		if err := pd.DeletePrefix(ctx, prefix); err != nil {
			t.Fatalf("item 21: DeletePrefix(%q): %v", prefix, err)
		}
		for _, k := range keys {
			v, found, err := st.Get(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			if want := !strings.HasPrefix(k, prefix); found != want || (found && !bytes.Equal(v, []byte(k))) {
				t.Errorf("item 21: after DeletePrefix(%q), %q is present=%v; want %v", prefix, k, found, want)
			}
		}
	}
	CheckInvariants(t, s, st)
}

// interleave runs the three-session race described above against the
// deletion callback for each round.
//
// A delete the engine refuses as a conflict, definitely, is an outcome a
// linearizable delete may have: it then removed nothing, which is checked.
// A write beside it that is refused the same way is sent again by the test.
// A run in which every delete was refused proves nothing, and fails.
//
// A store that publishes the operation as EmulatedWeak, whose note says it
// is indivisible against readers but not linearizable against writers, is
// held to the reader's half alone, and the writer's anomalies it shows are
// counted and logged as what the note allows.
func interleave(t *testing.T, s Subject, c iqkvs.Capability, del func(st iqkvs.Store, round int) (func() error, bool)) {
	st, _ := s.open(t)
	if _, ok := del(st, 0); !ok {
		t.Skip("item 21: the store does not offer the operation")
	}
	br, ok := iqkvs.FeaturesOf(st).BatchReader()
	if !ok {
		t.Skip("item 21: the store offers no batch read to observe the delete with")
	}
	weak := iqkvs.Inspect(st).Support[c] == iqkvs.EmulatedWeak
	ab, ok := iqkvs.FeaturesOf(st).AtomicBatcher()
	if !ok || iqkvs.Inspect(st).Support[iqkvs.CapAtomicBatch] == iqkvs.EmulatedWeak {
		ab = nil
	}
	ctx := testutil.CleanupContext(t)
	const (
		rounds = 10
		n      = 100  // m and z keys a round
		wide   = 3000 // y keys a round
		sample = 100  // y keys the reader reads
	)
	key := func(family string, round, i int) string {
		return fmt.Sprintf("item21p-%02d-%s-%04d", round, family, i)
	}
	setAll := func(keys []string, value []byte) {
		t.Helper()
		bw, ok := iqkvs.FeaturesOf(st).BatchWriter()
		chunk := 500
		if limit := iqkvs.Inspect(st).Limits.MaxBatchOps; limit > 0 {
			chunk = min(chunk, limit)
		}
		for len(keys) > 0 {
			part := keys[:min(chunk, len(keys))]
			keys = keys[len(part):]
			if !ok {
				for _, k := range part {
					if err := st.Set(ctx, k, value); err != nil {
						t.Fatal(err)
					}
				}
				continue
			}
			items := make([]iqkvs.SetItem, len(part))
			for i, k := range part {
				items[i] = iqkvs.SetItem{Key: k, Value: value}
			}
			if err := bw.SetMany(ctx, items); err != nil {
				t.Fatal(err)
			}
		}
	}
	anomalies, refused := 0, 0
	for round := range rounds {
		before, ys := make([]string, 0, wide+n), make([]string, 0, sample)
		for i := range wide {
			before = append(before, key("y", round, i))
			if i%(wide/sample) == 0 {
				ys = append(ys, key("y", round, i))
			}
		}
		for i := range n {
			before = append(before, key("z", round, i))
		}
		setAll(before, []byte("before"))
		run, _ := del(st, round)
		var (
			wg       sync.WaitGroup
			deleted  atomic.Bool
			conflict atomic.Bool
		)
		start := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			defer deleted.Store(true)
			switch err := run(); {
			case err == nil:
			case definiteConflict(err):
				conflict.Store(true)
			default:
				t.Errorf("item 21: round %d: the delete failed: %v", round, err)
			}
		}()
		for _, write := range writePairs(t, st, ab, round, n, key) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				write()
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for !deleted.Load() {
				results, err := br.GetMany(ctx, ys, nil)
				if err != nil {
					t.Errorf("item 21: round %d: a read beside the delete failed: %v", round, err)
					return
				}
				if i := slices.IndexFunc(results, func(r iqkvs.GetResult) bool { return r.Found != results[0].Found }); i >= 0 {
					t.Errorf("item 21: round %d: a read saw %s present=%v beside %s present=%v: the delete was seen half done",
						round, results[0].Key, results[0].Found, results[i].Key, results[i].Found)
					return
				}
			}
		}()
		close(start)
		wg.Wait()
		if conflict.Load() {
			refused++
			results, err := br.GetMany(ctx, ys, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range results {
				if !r.Found {
					t.Errorf("item 21: round %d: a delete refused as a conflict removed %s", round, r.Key)
					break
				}
			}
		}
		for i := range n {
			_, m, err := st.Get(ctx, key("m", round, i))
			if err != nil {
				t.Fatal(err)
			}
			_, z, err := st.Get(ctx, key("z", round, i))
			if err != nil {
				t.Fatal(err)
			}
			if m && !z {
				if anomalies++; !weak && anomalies <= 3 {
					t.Errorf("item 21: round %d: %s, written no later than %s by one session, survived the delete while %s did not",
						round, key("m", round, i), key("z", round, i), key("z", round, i))
				}
			}
		}
	}
	switch {
	case weak:
		t.Logf("item 21: %v is published EmulatedWeak: %d keys survived the delete while the key written after them did not, as its note allows", c, anomalies)
	case anomalies > 3:
		t.Errorf("item 21: %d keys in all survived the delete while the key written after them did not", anomalies)
	}
	t.Logf("item 21: %d of %d deletes were refused as a conflict", refused, rounds)
	if refused == rounds {
		t.Errorf("item 21: every one of the %d deletes was refused as a conflict, so the interleaving was never tested", rounds)
	}
	CheckInvariants(t, s, st)
}

// pairWriters is how many sessions write item 21's m and z keys.
const pairWriters = 4

// writePairs is item 21's writer: a round's m and z keys, shared among
// pairWriters sessions, each writing its pairs in turn, returned as one
// function a session for the caller to run beside the delete. Every other
// session writes each of its pairs in one indivisible batch when ab is not
// nil, and the others write the m key and then the z key. A write refused as
// a definite conflict, which applied nothing, is sent again.
//
// The sessions are several so that one is always waiting when a piece of a
// delete lets go. The batches are there for an engine with one writer, whose
// write lock is handed to each waiter in turn (SQLite's): one session's two
// writes never both land between two pieces of a delete there, and a pair
// written at once does. A delete that takes effect at one point leaves such
// a pair gone whole or kept whole; one that lands between two pieces keeps
// its m key and loses its z key. ab must be nil for a store that publishes
// atomic_batch as EmulatedWeak, whose batch may itself be seen in part.
func writePairs(t *testing.T, st iqkvs.Store, ab iqkvs.AtomicBatcher, round, n int, key func(family string, round, i int) string) []func() {
	ctx := testutil.CleanupContext(t)
	out := make([]func(), pairWriters)
	for w := range out {
		out[w] = func() {
			for i := w; i < n; i += pairWriters {
				m, z := key("m", round, i), key("z", round, i)
				writes := []func() error{
					func() error { return st.Set(ctx, m, []byte("after")) },
					func() error { return st.Set(ctx, z, []byte("after")) },
				}
				if ab != nil && w%2 == 1 {
					writes = []func() error{func() error {
						return ab.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: m, Value: []byte("after")}, {Key: z, Value: []byte("after")}})
					}}
				}
				for _, write := range writes {
					err := write()
					for tries := 0; definiteConflict(err) && tries < 10; tries++ {
						err = write()
					}
					if err != nil {
						t.Errorf("item 21: round %d: a write beside the delete failed: %v", round, err)
						return
					}
				}
			}
		}
	}
	return out
}

// definiteConflict reports a refusal as a conflict that applied nothing.
func definiteConflict(err error) bool {
	return errors.Is(err, iqkvs.ErrConflict) && !iqkvs.IsAmbiguous(err)
}

// item20Lock is item 20: a second process on the same file fails within
// LockTimeout (the SQL driver design decision 12).
//
// One process owns a SQLite file: two would each run a writer whose clock
// and statement cache the other knows nothing of, and on the BSDs ncruces'
// WAL-index locks do not reach across processes at all. So a second Open of
// a file a store holds waits LockTimeout and is refused with ErrConflict,
// definitely, having touched nothing: the first store's data is intact and it
// keeps working. Once the first store is closed and its last connection has
// gone, the file opens again at once. The hook opens in this process; a lock
// that belongs to the open file rather than to the process refuses a second
// store here as it refuses another process, and the engine module's own test
// runs the second Open in a child process.
func item20Lock(t *testing.T, s Subject) {
	if s.Engine != sqlkv.EngineSQLite {
		t.Skip("item 20: SQLite's one-process-per-file lock; a networked engine serves many clients")
	}
	if s.Hooks.SecondOpen == nil || s.Hooks.Reopen == nil {
		t.Skip("item 20: the subject supplies no SecondOpen or Reopen hook")
	}
	timeout := s.Hooks.LockTimeout
	st, _ := s.open(t)
	ctx := testutil.CleanupContext(t)
	if err := st.Set(ctx, "item20", []byte("first")); err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	err := s.Hooks.SecondOpen(t, st)
	waited := time.Since(began)
	switch {
	case err == nil:
		t.Fatal("item 20: a second Open of a file a store holds succeeded")
	case !errors.Is(err, iqkvs.ErrConflict):
		t.Errorf("item 20: a second Open was refused with %v, not ErrConflict", err)
	case iqkvs.IsAmbiguous(err):
		t.Error("item 20: a second Open's refusal is ambiguous; it opened nothing")
	}
	if waited < timeout || waited > timeout+5*time.Second {
		t.Errorf("item 20: a second Open with a lock timeout of %v was refused after %v", timeout, waited)
	}
	if v, found, err := st.Get(ctx, "item20"); err != nil || !found || string(v) != "first" {
		t.Errorf("item 20: the first store after a second Open was refused: found=%v err=%v", found, err)
	}
	if err := st.Set(ctx, "item20", []byte("still")); err != nil {
		t.Errorf("item 20: the first store cannot write after a second Open was refused: %v", err)
	}

	// Closed, the file opens again, and promptly.
	began = time.Now()
	again := s.Hooks.Reopen(t, st)
	if waited := time.Since(began); waited >= max(timeout, time.Second) {
		t.Errorf("item 20: opening the file after its store closed took %v, as if the lock were still held", waited)
	}
	if v, found, err := again.Get(ctx, "item20"); err != nil || !found || string(v) != "still" {
		t.Errorf("item 20: the file opened again: found=%v err=%v", found, err)
	}
	if err := s.Hooks.SecondOpen(t, again); !errors.Is(err, iqkvs.ErrConflict) {
		t.Errorf("item 20: the store opened again does not hold the lock: a second Open says %v", err)
	}
}
