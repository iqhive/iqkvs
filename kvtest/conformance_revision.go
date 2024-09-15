package kvtest

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// The cases a revision buys.
//
// A store that keeps a revision of its whole keyspace can answer two questions
// no other store in this tree could: what the keyspace looked like at a moment
// that has passed, and what changed between two moments. Everything here is
// gated on the contract fields derived from that claim, so a store that does
// not make it runs none of it and a store that does cannot make the claim for
// free.
//
// Two of the four cases need something the portable interface cannot express
// and the store's own package can. A cursor is one: [iqkvs.ScanOptions] takes
// one and no portable call hands one out, so a driver that claims a resumable
// enumeration supplies the token through [WithScanCursor] or the case says it
// could not run. Discarding history is the other: only the backend can throw
// away the revisions a resuming subscriber would ask for. Both are the shape
// the driver report already uses for the connection count, and both are
// weaker than a portable check for the same reason: the driver is supplying
// part of the evidence about itself. What they are not is nothing, because the
// assertions made on what comes back are the suite's.

// testScanAtARevision runs the enumeration cases a revisioned store turns on.
func (s *suite) testScanAtARevision(t *testing.T) {
	if s.contract.ScanSnapshot {
		t.Run("AnEnumerationDoesNotSeeALaterWrite", s.scanIsASnapshot)
	}
	if s.contract.ScanResumable {
		t.Run("AResumptionNeitherDuplicatesNorMisses", s.scanResumes)
	}
}

// scanIsASnapshot decides [iqkvs.ScanDescriptor.Snapshot]: an enumeration
// that asks for one point in time ([iqkvs.ScanOptions.Consistent]) observes
// it, so a write committed after it began is not in its answer.
//
// The writes happen while the enumeration is part way through and name both a
// key beyond the point it has reached and a key it has not yet yielded, because
// those are the two ways a store that reads each page at the present rather
// than at a revision gives an answer that was never true: a key that did not
// exist when the caller asked, and a value from after the question.
func (s *suite) scanIsASnapshot(t *testing.T) {
	st := s.store(t)
	sc, ok := iqkvs.FeaturesOf(st).Scanner()
	if !ok {
		t.Skip("this store advertises enumeration and implements no scanner, which the suite's own gate reports")
	}
	ctx := ctxOf(t)

	const existing = 10
	for i := range existing {
		if err := st.Set(ctx, fmt.Sprintf("k%02d", i), []byte("before")); err != nil {
			t.Fatalf("populating: %v", err)
		}
	}

	var (
		seen    []string
		changed bool
	)
	// A small page is what makes the case reach the store more than once. A
	// store that answered the whole enumeration in one round trip cannot fail
	// this, and saying so here is better than a comment on the batch size that
	// reads as tuning.
	//
	// The walk asks for one point in time the way the API defines, with
	// Consistent, which the Descriptor case holds to agree with the snapshot
	// claim: a store whose every walk is a snapshot answers it as any other
	// walk, and one whose default walk pages at the present, so that no
	// snapshot is held across the caller's loop unasked (the SQL drivers),
	// holds one for this walk because it was asked to.
	o := iqkvs.ScanOptions{Unbounded: true, Values: true, BatchSize: 2, Consistent: true}
	for entry, err := range sc.Scan(ctx, o) {
		if err != nil {
			t.Fatalf("enumerating: %v", err)
		}
		seen = append(seen, entry.Key)
		if entry.Key == "k09" && string(entry.Value) != "before" {
			t.Errorf("the enumeration yielded %q with the value %q, which was written after it began", entry.Key, entry.Value)
		}
		if len(seen) == 2 && !changed {
			changed = true
			if err := st.Set(ctx, "k99", []byte("after")); err != nil {
				t.Fatalf("writing a key behind the enumeration: %v", err)
			}
			if err := st.Set(ctx, "k09", []byte("after")); err != nil {
				t.Fatalf("changing a key the enumeration has not reached: %v", err)
			}
		}
	}

	if !changed {
		t.Fatalf("the enumeration yielded %d entries before it ended, so nothing was written while it ran", len(seen))
	}
	if slices.Contains(seen, "k99") {
		t.Errorf("the enumeration yielded a key created after it began: %q", seen)
	}
	if len(seen) != existing {
		t.Errorf("the enumeration yielded %d entries, want the %d that existed when it began", len(seen), existing)
	}
}

// scanResumes decides [iqkvs.ScanDescriptor.Resumable]: the two halves of an
// interrupted enumeration are the whole of it, with nothing repeated and
// nothing lost.
func (s *suite) scanResumes(t *testing.T) {
	if s.opts.ScanCursor == nil {
		t.Skip("this store claims a resumable enumeration and the suite was given no way to obtain a cursor, " +
			"so nothing here decides it; see WithScanCursor")
	}
	st := s.store(t)
	sc, ok := iqkvs.FeaturesOf(st).Scanner()
	if !ok {
		t.Skip("this store advertises enumeration and implements no scanner, which the suite's own gate reports")
	}
	ctx := ctxOf(t)

	const total = 10
	want := make([]string, 0, total)
	for i := range total {
		key := fmt.Sprintf("k%02d", i)
		want = append(want, key)
		if err := st.Set(ctx, key, []byte("v")); err != nil {
			t.Fatalf("populating: %v", err)
		}
	}

	const firstPage = 4
	first, cursor, err := s.opts.ScanCursor(t, st, iqkvs.ScanOptions{Limit: firstPage})
	if err != nil {
		t.Fatalf("taking the first half of the enumeration: %v", err)
	}
	if len(first) != firstPage {
		t.Fatalf("the first half yielded %d keys, want %d", len(first), firstPage)
	}
	if cursor == "" {
		t.Fatal("the first half handed back no cursor, so the enumeration cannot be resumed at all")
	}

	// Written between the halves. A resumption of a snapshot enumeration is the
	// same enumeration and must not see it; one of a store whose scans are
	// resumable but not snapshots legitimately may, so the assertion is on the
	// claim rather than on the behaviour.
	if err := st.Set(ctx, "k05a", []byte("between")); err != nil {
		t.Fatalf("writing between the halves: %v", err)
	}

	var rest []string
	for entry, err := range sc.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, Cursor: cursor}) {
		if err != nil {
			t.Fatalf("resuming: %v", err)
		}
		rest = append(rest, entry.Key)
	}

	whole := append(slices.Clone(first), rest...)
	if s.contract.ScanSnapshot {
		if slices.Contains(rest, "k05a") {
			t.Error("a resumption of a snapshot enumeration yielded a key written after the enumeration began")
		}
		if !slices.Equal(whole, want) {
			t.Errorf("the two halves together are %q, want %q", whole, want)
		}
		return
	}

	for _, key := range want {
		if !slices.Contains(whole, key) {
			t.Errorf("the two halves together are %q, which misses %q", whole, key)
		}
	}
	for i, key := range whole {
		if slices.Index(whole, key) != i {
			t.Errorf("the two halves together are %q, which yields %q twice", whole, key)
			break
		}
	}
}

// testWatchAtARevision runs the subscription cases a revisioned store turns on.
func (s *suite) testWatchAtARevision(t *testing.T) {
	t.Run("AResumptionDeliversEverythingBetween", s.watchResumesFromAVersion)
	if s.contract.WatchSubjectToCompaction {
		t.Run("AResumptionFromDiscardedHistoryAsksForAResync", s.watchResumesIntoDiscardedHistory)
	}
}

// watchResumesFromAVersion decides what [iqkvs.WatchRevisioned] promises: a
// consumer that was away is given what happened while it was away.
//
// Nobody is watching while the changes are made, which is the whole point. A
// store at the tier below this one may deliver nothing at all in that
// situation and be correct; one at this tier that delivered nothing would be
// claiming a history it does not keep.
func (s *suite) watchResumesFromAVersion(t *testing.T) {
	st := s.store(t)
	w, ok := iqkvs.FeaturesOf(st).Watcher()
	if !ok {
		t.Skip("this store advertises watching and implements no watcher, which the suite's own gate reports")
	}
	vr, ok := iqkvs.FeaturesOf(st).VersionedReader()
	if !ok {
		t.Skip("this store's watches are revisioned and it reads no version, so there is no version to resume from")
	}
	ctx := ctxOf(t)

	if err := st.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatal(err)
	}
	vv, found, err := vr.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading the version to resume from: found=%v err=%v", found, err)
	}

	for _, value := range []string{"one", "two"} {
		if err := st.Set(ctx, "k", []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Set(ctx, "other", []byte("x")); err != nil {
		t.Fatal(err)
	}

	events := s.collectFrom(t, w, iqkvs.WatchOptions{FromVersion: vv.Version, WithValues: true}, 3)
	if len(events) < 3 {
		t.Fatalf("a resumption delivered %d events, want the three changes made while nobody was watching", len(events))
	}

	var forK []string
	for _, e := range events {
		if e.Key == "k" {
			forK = append(forK, string(e.Value))
		}
	}
	if s.contract.WatchValues && !slices.Equal(forK, []string{"one", "two"}) {
		t.Errorf("the resumption delivered %q for the key that changed twice, want the two changes in order", forK)
	}
	if len(forK) != 2 {
		t.Errorf("the resumption delivered %d events for the key that changed twice", len(forK))
	}
}

// watchResumesIntoDiscardedHistory decides the other half of the same claim: a
// resumption the backend can no longer answer says so.
//
// Silence is the failure this is about. A subscription resumed from a version
// whose history has gone, that begins delivering from the present without
// saying anything, leaves a consumer believing it has seen every change to a
// key it has not.
func (s *suite) watchResumesIntoDiscardedHistory(t *testing.T) {
	if s.opts.DiscardHistory == nil {
		t.Skip("this store's history can be discarded by its backend and the suite was given no way to discard it, " +
			"so nothing here decides what a resumption into the gap does; see WithDiscardHistory")
	}
	st := s.store(t)
	w, ok := iqkvs.FeaturesOf(st).Watcher()
	if !ok {
		t.Skip("this store advertises watching and implements no watcher, which the suite's own gate reports")
	}
	vr, ok := iqkvs.FeaturesOf(st).VersionedReader()
	if !ok {
		t.Skip("this store's watches are revisioned and it reads no version, so there is no version to resume from")
	}
	ctx := ctxOf(t)

	if err := st.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatal(err)
	}
	vv, found, err := vr.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading the version to resume from: found=%v err=%v", found, err)
	}
	if err := st.Set(ctx, "k", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := s.opts.DiscardHistory(t, st); err != nil {
		t.Skipf("the backend would not discard its history, so the gap this case is about cannot be produced: %v", err)
	}

	events := s.collectFrom(t, w, iqkvs.WatchOptions{FromVersion: vv.Version}, 1)
	if len(events) == 0 {
		t.Fatal("a resumption from history the backend has discarded delivered nothing at all, which a consumer reads as no changes")
	}
	first := events[0]
	if first.Type != iqkvs.EventResyncRequired {
		t.Errorf("a resumption from discarded history began with %v, want a resynchronisation", first.Type)
	}
	if !first.Compacted {
		t.Error("the resynchronisation does not say the history was discarded, which is what tells a consumer why")
	}
}

// collectFrom subscribes and gathers up to a number of events, or as many as
// arrive before the bound.
//
// The bound is the suite's rather than the case's, because a subscription that
// delivers nothing is the failure several of these cases are about and a case
// that blocked on one would report a timeout rather than the fact.
//
// A subscription that fails is reported as failing, whatever it delivered
// first, since the case would otherwise report the shortfall the failure
// caused as history the store did not keep.
func (s *suite) collectFrom(t testing.TB, w iqkvs.Watcher, opts iqkvs.WatchOptions, want int) []iqkvs.Event {
	t.Helper()

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	defer cancel()

	sub := subscribe(ctx, w, opts)
	var got []iqkvs.Event
	deadline := time.After(5 * time.Second)
	for len(got) < want {
		select {
		case e, ok := <-sub.events:
			if !ok {
				if sub.err != nil {
					t.Fatalf("the subscription failed after delivering %d of the %d events wanted: %v",
						len(got), want, sub.err)
				}
				return got
			}
			got = append(got, e)
		case <-deadline:
			return got
		}
	}
	return got
}
