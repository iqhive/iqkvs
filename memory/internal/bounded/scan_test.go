package bounded

import (
	"strconv"
	"testing"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// A walk that stops early writes down where it stopped, and the walk after it
// starts there.
//
// The defect, and what it cost. The walk that takes back the room an expired
// entry is holding stops as soon as it has the places the write needs, and
// because it stopped it may not write down what it saw as the shard's earliest
// deadline: a deadline gathered from part of a shard is not the shard's. So it
// wrote down nothing at all, and the next refusal began again at the beginning
// and crossed the same live entries to reach the next expired one. The far end
// of that is a shard holding one entry nothing can see among live ones, which
// is where a store with a mixture of deadlines spends its time, and there the
// walk was proportional to the shard on every write.
// BenchmarkAWriteThatTakesBackRoomNothingCanSee is both ends of that distance.
//
// What the walk had learned was a position rather than a deadline, which is why
// the deadline hint could not hold it and why there is a second hint that can;
// see [Table.scan].
//
// Nothing is planted. This test held the resume alone until recently: it put a
// position into [Table.scan] by hand and asserted which entry the walk took
// from there, so deleting the line that records the position left it passing,
// and left every other test in the repository passing too. It now makes the
// first walk and lets that walk do the recording, so the property it holds is
// the pair: the first walk stops on an entry it can use and writes down where
// that was, and the second walk begins there rather than at the beginning.
// Removing either half fails it.
//
// How the two are told apart. Three entries are past their deadlines by the
// time the second walk runs, and which of them that walk takes says where it
// began. The first walk runs while only two of them are due and takes the
// earlier of those two, which is in the middle of the shard. The third becomes
// due between the walks and sits at the very beginning, so a second walk that
// began at the beginning must take it, and one that resumed where the first
// stopped cannot even see it. Nothing else in the store can tell those two
// apart.
//
// The store is built directly rather than through a front end because the
// position is this table's own, and because the two walks have to happen at
// instants this test chooses: the deadline that falls between them is what
// separates the two answers, and only a caller that passes its own now can put
// a walk on either side of it.
func TestAWalkThatStopsEarlyResumesWhereItStopped(t *testing.T) {
	const (
		capacity = 64
		// The entry the first walk stops on, in the middle of the shard so that
		// a walk which resumes there has skipped something and a walk which
		// does not has not.
		stopsOn = capacity / 2
		// Deadlines and the two instants the walks are taken at. The one that
		// falls between the walks is what the entry at the beginning carries.
		passed          = int64(1)
		firstWalk       = int64(1) << 30
		betweenTheWalks = int64(1) << 31
		secondWalk      = int64(1) << 32
		pending         = int64(1) << 40
	)
	t.Parallel()

	tbl := New(Config{
		// One shard and a hasher with a written-down seed, because the
		// assertion is about a position inside one shard's own order: with the
		// default shard count the entries would be spread over sixty-four of
		// them and with an unseeded hasher which entry landed where would
		// change from run to run.
		Shards:     1,
		MaxEntries: capacity,
		// The policy that refuses rather than discarding, so the walk is the
		// only thing that can make room for the writes below and no assertion
		// here can be about an eviction.
		Policy: "reject",
		Hasher: ihash.NewWyHashSeeded(1),
	})
	set := func(exp int64) engine.UpdateFunc {
		return func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v", Exp: exp}, engine.ActionSet, nil
		}
	}
	write := func(key string, now, exp int64) {
		t.Helper()
		if _, err := tbl.Update(tbl.Hash(key), key, now, set(exp)); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}

	// The shard's own order is the order the entries go in, and it keeps that
	// order: the vector behind it is dense and appended to, and a rebuild lays
	// the same entries out again in the same order.
	keys := make([]string, capacity)
	for i := range keys {
		keys[i] = "k-" + strconv.Itoa(i)
		exp := pending
		switch i {
		case 0:
			// Alive while the first walk runs and dead by the second, and at
			// the beginning, which is where only a walk that lost its place
			// would go looking.
			exp = betweenTheWalks
		case stopsOn, capacity - 1:
			exp = passed
		}
		write(keys[i], firstWalk, exp)
	}

	// The first walk. It crosses the live entries at the beginning, stops on
	// the first entry it can use, and is the thing that records the position.
	write("first", firstWalk, pending)

	// Removing the entry at that position puts the last entry there, so the
	// entry now sitting where the walk stopped is the one that was at the end,
	// and it is past its deadline too.
	moved := keys[capacity-1]

	// The second walk, late enough that the entry at the beginning is past its
	// deadline as well. Both it and the moved entry are places this write could
	// have, and which one it takes is the whole assertion.
	write("second", secondWalk, pending)

	switch {
	case !held(t, tbl, keys[0]):
		t.Errorf("the walk took %q, which is the first entry it can use counting from the "+
			"beginning, so it began at the beginning rather than where the last one stopped",
			keys[0])
	case held(t, tbl, moved):
		t.Errorf("the walk left %q, which is the entry sitting where the last walk stopped, and "+
			"took something else", moved)
	}
}

// held reports whether the table still physically holds a key, deadline or no
// deadline.
//
// It walks rather than reading, because what these tests are about is which
// entry a reclamation took out, and an entry whose deadline has passed and
// which nothing has reclaimed is still there and still holding its place.
func held(t *testing.T, tbl *Table, key string) bool {
	t.Helper()

	s := &tbl.shards[0]
	found := false
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.tbl.Range(func(k string, _ entry) bool {
		if k == key {
			found = true
		}
		return !found
	})
	return found
}
