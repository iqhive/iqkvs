package sqlkvtest

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/kvtest"
)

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
	ctx := t.Context()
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
	ctx := t.Context()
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
	ctx := t.Context()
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
	ctx := t.Context()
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
	ctx := t.Context()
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
	ctx := t.Context()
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
