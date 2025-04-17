package sqlkvtest

import (
	"fmt"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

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
	ctx := t.Context()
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
