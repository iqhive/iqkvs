// Package enginetest exercises any table implementation against the behaviour
// the front end relies on.
//
// The design calls for nineteen table designs to be implemented and
// measured. That only works if each one can be checked against the same
// contract, at the level where the differences live, without going through the
// whole store. A defect found here names the table; the same defect found
// through the front end names the store.
package enginetest

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Factory creates an empty table.
type Factory func(t *testing.T) engine.Engine

// Run checks a table against the contract the front end depends on.
func Run(t *testing.T, newTable Factory) {
	t.Helper()

	t.Run("GetOnEmpty", func(t *testing.T) {
		e := newTable(t)
		if _, ok := e.Get(e.Hash("absent"), "absent", 0); ok {
			t.Error("an empty table returned a record")
		}
	})

	t.Run("SetThenGet", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 0)

		r, ok := e.Get(e.Hash("k"), "k", 0)
		if !ok {
			t.Fatal("a written record was not found")
		}
		if r.Val != "v" {
			t.Errorf("value %q", r.Val)
		}
		if r.Ver == 0 {
			t.Error("the table assigned revision zero, which cannot denote an existing entry")
		}
	})

	t.Run("RevisionsIncreasePerKey", func(t *testing.T) {
		e := newTable(t)
		var previous uint64
		for i := range 10 {
			put(t, e, "k", strconv.Itoa(i), 0)
			r, _ := e.Get(e.Hash("k"), "k", 0)
			if r.Ver <= previous {
				t.Fatalf("revision %d did not increase past %d", r.Ver, previous)
			}
			previous = r.Ver
		}
	})

	t.Run("Delete", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 0)

		res := update(t, e, "k", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})
		if !res.PrevFound || res.Prev.Val != "v" {
			t.Errorf("the deletion did not report the previous value: %+v", res)
		}
		if _, ok := e.Get(e.Hash("k"), "k", 0); ok {
			t.Error("the entry survived deletion")
		}
	})

	t.Run("UpdateSeesTheCurrentState", func(t *testing.T) {
		e := newTable(t)

		update(t, e, "k", 0, func(_ engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
			if found {
				t.Error("an absent key was reported as found")
			}
			return engine.Record{Val: "first"}, engine.ActionSet, nil
		})
		update(t, e, "k", 0, func(cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
			if !found || cur.Val != "first" {
				t.Errorf("the update saw %q found=%v", cur.Val, found)
			}
			return engine.Record{Val: "second"}, engine.ActionSet, nil
		})
	})

	t.Run("UpdateCanDeclineToChangeAnything", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 0)

		update(t, e, "k", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "ignored"}, engine.ActionNone, nil
		})
		r, _ := e.Get(e.Hash("k"), "k", 0)
		if r.Val != "v" {
			t.Errorf("a declined update changed the value to %q", r.Val)
		}
	})

	t.Run("UpdateErrorChangesNothing", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "original", 0)

		sentinel := errors.New("refused")
		_, err := e.Update(e.Hash("k"), "k", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "changed"}, engine.ActionSet, sentinel
		})
		if err == nil {
			t.Fatal("the error was swallowed")
		}
		r, _ := e.Get(e.Hash("k"), "k", 0)
		if r.Val != "original" {
			t.Errorf("a failed update changed the value to %q", r.Val)
		}
	})

	// Expiry is enforced on read and never by writing: a read that deleted
	// would put a write on the read path, which is the one thing the
	// read-dominated engine exists to avoid.
	t.Run("ExpiredEntriesAreInvisibleButNotRemovedByReading", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 1000)

		if _, ok := e.Get(e.Hash("k"), "k", 999); !ok {
			t.Error("the entry was invisible before its expiry")
		}
		if _, ok := e.Get(e.Hash("k"), "k", 1000); ok {
			t.Error("the entry was visible at its expiry")
		}
		if e.Len() != 1 {
			t.Errorf("reading removed the expired entry; Len is %d", e.Len())
		}
	})

	t.Run("ExpiredEntriesLookAbsentToAnUpdate", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 1000)

		update(t, e, "k", 2000, func(_ engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
			if found {
				t.Error("an expired entry was reported as present")
			}
			return engine.Record{Val: "new"}, engine.ActionSet, nil
		})
	})

	// A deadline is a signed instant and a table compares it as one.
	//
	// Nothing else in this suite exercises that, because every deadline in it
	// is a positive number, and two things the front end does reach past that.
	// [memory.Config.Clock] may be set to an instant before the epoch, and a
	// store whose clock reads 1900 writes deadlines that are negative integers.
	// And the front end asks a table what it is physically holding by naming an
	// instant no deadline can be at or before, which is the smallest instant
	// there is, because that is the only way to ask the question through an
	// interface that takes a time.
	//
	// A table that compared either as an unsigned number, or that took a zero
	// time as a special case meaning nothing has expired, would pass everything
	// else here and then hand a load an expired entry as a live one, or refuse
	// to remove one that is holding space. That was a front end defect first:
	// the load used the zero time as its physical view, which is the visible
	// view for every deadline that is negative.
	t.Run("DeadlinesBeforeTheEpochAreOrdinaryDeadlines", func(t *testing.T) {
		const (
			due   = -2000
			later = -1000
			now   = -1500
			// An ordinary deadline, from a clock reading an ordinary instant.
			// It is here because the smallest instant there is and a positive
			// deadline are the pair an unsigned comparison gets wrong, and two
			// negative deadlines are not: negative instants keep their order
			// under one, so a case built out of those alone would pass on a
			// table that has the whole thing backwards for every store whose
			// clock reads the present day.
			ordinary = 1000
		)
		e := newTable(t)
		put(t, e, "due", "v", due)
		put(t, e, "later", "v", later)
		put(t, e, "ordinary", "v", ordinary)

		if _, ok := e.Get(e.Hash("due"), "due", now); ok {
			t.Error("an entry whose deadline had passed was visible, and its deadline was before the epoch")
		}
		if _, ok := e.Get(e.Hash("later"), "later", now); !ok {
			t.Error("an entry whose deadline had not passed was invisible, and its deadline was before the epoch")
		}

		var visible []string
		e.Range(now, func(k string, _ engine.Record) bool {
			visible = append(visible, k)
			return true
		})
		slices.Sort(visible)
		if !slices.Equal(visible, []string{"later", "ordinary"}) {
			t.Errorf("a walk at %d visited %v, and only the entry due at %d has expired", now, visible, due)
		}

		// The physical view, which is every entry the table is really holding.
		var physical []string
		e.Range(math.MinInt64, func(k string, _ engine.Record) bool {
			physical = append(physical, k)
			return true
		})
		slices.Sort(physical)
		if !slices.Equal(physical, []string{"due", "later", "ordinary"}) {
			t.Errorf("a walk at the smallest instant there is visited %v, and the table is holding all three entries", physical)
		}
		if _, ok := e.Get(e.Hash("ordinary"), "ordinary", math.MinInt64); !ok {
			t.Error("at the smallest instant there is, an entry with an ordinary deadline was reported expired")
		}

		// The same instant through an update, which is where the front end
		// takes a slot back: the entry has to be there to be removed, and the
		// result has to say that it was, or the space and the count of it both
		// leak.
		res := update(t, e, "due", math.MinInt64, func(_ engine.Record, found, present bool) (engine.Record, engine.Action, error) {
			if !found || !present {
				t.Errorf("at the smallest instant there is, an entry the table holds was reported found=%v present=%v", found, present)
			}
			return engine.Record{}, engine.ActionDelete, nil
		})
		if !res.PrevPresent {
			t.Error("removing an entry the table was holding reported that it had removed nothing")
		}
		if e.Len() != 2 {
			t.Errorf("the table holds %d entries after one of its three was removed", e.Len())
		}
	})

	// The reclamation half of the same question, over the whole width of the
	// range a deadline can be in.
	//
	// The subtest above holds a table to comparing a deadline as a signed
	// instant when it is read; this holds it to the same thing when it is
	// reclaimed, which is the other half a front end depends on and the half
	// that was got wrong above this layer. A deadline is a clock reading plus a
	// time to live, so a store whose clock is set before the epoch files
	// nothing but negative ones, and a store asked for a long enough time to
	// live gets a deadline held at the top of the range rather than wrapped
	// through the bottom of it. Both are ordinary deadlines and a table has to
	// give the space behind them back.
	//
	// The smallest deadline here is one nanosecond above the smallest instant
	// there is, and that is the boundary rather than an arbitrary choice: the
	// front end asks what a table is physically holding by naming the smallest
	// instant, so an entry whose deadline is that instant exactly is expired
	// even to that question, and no entry in a store carries it. What a table
	// must hold and reclaim is everything above it.
	t.Run("SweepsDeadlinesFromEveryEra", func(t *testing.T) {
		const (
			// Nanoseconds since the epoch for the first instants of 1900 and of
			// 2000, which are an ordinary deadline on a store whose clock is
			// set to either.
			nineteenHundred = int64(-2_208_988_800_000_000_000)
			yearTwoThousand = int64(946_684_800_000_000_000)
		)

		e := newTable(t)
		held := map[string]int64{
			"the smallest deadline a store can hold": math.MinInt64 + 1,
			"before the epoch":                       nineteenHundred,
			"a nanosecond before the epoch":          -1,
			"a nanosecond after the epoch":           1,
			"after the epoch":                        yearTwoThousand,
			"the largest deadline there is":          math.MaxInt64,
		}
		for key, exp := range held {
			put(t, e, key, "v", exp)
		}
		put(t, e, "no deadline at all", "v", 0)

		// Everything is physically there, including the entry whose deadline is
		// the smallest one a store can hold, which is what a load enumerates
		// and what the count kept against a bound is taken from.
		physical := 0
		e.Range(math.MinInt64, func(string, engine.Record) bool { physical++; return true })
		if physical != len(held)+1 {
			t.Errorf("a walk at the smallest instant there is visited %d entries, and the table holds %d",
				physical, len(held)+1)
		}

		// Instants that climb the range, each of them taking exactly the
		// entries that are due by then.
		for _, now := range []int64{
			math.MinInt64 + 1, nineteenHundred, -1, 0, 1, yearTwoThousand, math.MaxInt64,
		} {
			var reported int64
			for shard := range e.Shards() {
				if _, next := e.SweepShard(shard, now, 1<<20, nil); next != 0 && (reported == 0 || next < reported) {
					reported = next
				}
			}
			// Over the whole table rather than shard by shard, for the reason
			// SweepReportsNoDeadlineLaterThanOneItHolds gives: how a table
			// divides its keys is its own business.
			var earliest int64
			for _, exp := range held {
				if exp > now && (earliest == 0 || exp < earliest) {
					earliest = exp
				}
			}
			switch {
			case reported == 0 && earliest != 0:
				t.Errorf("at %d the shards report no pending expiry while the table holds a deadline at %d",
					now, earliest)
			case reported > now && earliest != 0 && reported > earliest:
				t.Errorf("at %d the shards report a pending expiry of %d, later than the deadline %d the table holds",
					now, reported, earliest)
			}

			for key, exp := range held {
				_, ok := e.Get(e.Hash(key), key, now)
				if want := exp > now; ok != want {
					t.Errorf("at %d the entry whose deadline is %d reads back present=%v",
						now, exp, ok)
				}
			}
			if _, ok := e.Get(e.Hash("no deadline at all"), "no deadline at all", now); !ok {
				t.Errorf("at %d the entry with no deadline is gone, and nothing here expires it", now)
			}
			// The space behind everything due is really back: a table that
			// filtered on read and kept the entry would report the same
			// presence above and a larger length here.
			want := int64(1)
			for _, exp := range held {
				if exp > now {
					want++
				}
			}
			if got := e.Len(); got != want {
				t.Errorf("at %d the table holds %d entries and %d of them are due to be there", now, got, want)
			}
		}
	})

	t.Run("SweepReclaims", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "expiring", "v", 1000)
		put(t, e, "permanent", "v", 0)

		var reclaimed int
		var expired []string
		for i := range e.Shards() {
			n, _ := e.SweepShard(i, 2000, 100, func(k string, _ engine.Record) {
				expired = append(expired, k)
			})
			reclaimed += n
		}
		if reclaimed != 1 {
			t.Errorf("swept %d entries, want 1", reclaimed)
		}
		if !slices.Equal(expired, []string{"expiring"}) {
			t.Errorf("expired %v", expired)
		}
		if _, ok := e.Get(e.Hash("permanent"), "permanent", 2000); !ok {
			t.Error("the sweep removed an entry with no expiry")
		}
	})

	t.Run("SweepSkipsShardsWithNothingToDo", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "permanent", "v", 0)

		// A store with no expiring entries must not pay for the sweeper, which
		// is what the reported next-expiry hint is for.
		for i := range e.Shards() {
			n, next := e.SweepShard(i, 1<<62, 100, nil)
			if n != 0 {
				t.Errorf("shard %d reclaimed %d entries with nothing expiring", i, n)
			}
			if next != 0 {
				t.Errorf("shard %d reported a pending expiry of %d", i, next)
			}
		}
	})

	// The deadline a sweep reports is what a front end waits for, so a table
	// that names a moment in the future while it is still holding an entry due
	// before that moment strands the write that entry has room for.
	//
	// What the front end does with it is why. The store takes the earliest
	// deadline the shards report and will not look for room again until then,
	// so a bounded store whose room is held by entries no operation can see
	// goes on refusing writes for as long as the reported moment is away. An
	// entry whose deadline has passed is physically there and invisible: the
	// room is real and the refusal is not.
	//
	// Two answers are safe and this holds a table to either. A deadline no
	// later than the earliest the table still holds is the honest one. A moment
	// at or before the instant the sweep was taken at is the other, and it says
	// come back at once rather than saying anything about the entries: a front
	// end reading it finds it already passed and looks again immediately, which
	// is the direction the hint is documented as being free to be wrong in.
	// What is never safe is a moment in the future that is later than something
	// held, and neither is reporting nothing at all while still holding an
	// expiring entry, which tells the front end the shard is finished with.
	//
	// The budget is one per shard, because the state a hint is easiest to get
	// wrong in is the one where the sweep took some of what was due and left
	// the rest: what it leaves behind is still the table's. The instants are
	// one before every deadline and one after some of them, so the second round
	// is that state and the first is the plain one.
	//
	// The comparison is over the whole table rather than shard by shard,
	// because how a table divides its keys is its own business: SweepShard's
	// partition is a hint a table may ignore, so the only thing every table
	// here can be held to is the earliest deadline any shard reported against
	// the earliest one the table still holds.
	//
	// Played from four eras, because a deadline is a clock reading plus a time
	// to live and the store's clock is a public option that takes any instant.
	// Written from one era, every deadline in it is a small positive number,
	// which is the one shape in which reading the sign of a deadline as the
	// sentinel that means "no deadline" costs nothing.
	t.Run("SweepReportsNoDeadlineLaterThanOneItHolds", func(t *testing.T) {
		for _, base := range []int64{
			-2_208_988_800_000_000_000, // 1900, so every deadline below is negative
			-2000,                      // straddling the epoch, and none of them on it
			0,
			946_684_800_000_000_000, // an ordinary positive deadline
		} {
			reportsNoDeadlineLaterThanOneItHolds(t, newTable, base)
		}
	})

	t.Run("SweepBudgetIsRespected", func(t *testing.T) {
		e := newTable(t)
		for i := range 20 {
			put(t, e, "k"+strconv.Itoa(i), "v", 1000)
		}

		var reclaimed int
		for i := range e.Shards() {
			n, _ := e.SweepShard(i, 2000, 1, nil)
			if n > 1 {
				t.Errorf("a budget of one reclaimed %d entries", n)
			}
			reclaimed += n
		}
		if reclaimed == 0 {
			t.Error("a budgeted sweep reclaimed nothing at all")
		}
	})

	// ExpireKeys is the targeted half of reclamation, and until this was here
	// eleven of the fifteen tables that implement it had no test anywhere. It
	// is what a reclamation strategy spends its knowledge on: a strategy that
	// was told a deadline when the write happened names the keys that are due,
	// and this is what turns those names into removals. A table that ignored
	// the names and swept, or that removed a key it was given without checking
	// the deadline, would satisfy every other case in this suite.
	//
	// The shard a key is given under is the one the front end files it under,
	// which is hash.Shard of the key's hash over the shard count. A table is
	// free to ignore that and look each key up, so nothing here asserts which
	// partition did the work, only that the right entries went.
	t.Run("ExpireKeysRemovesOnlyWhatIsNamedAndDue", func(t *testing.T) {
		e := newTable(t)
		const (
			deadline = 1000
			after    = 2000
		)
		put(t, e, "due", "v", deadline)
		put(t, e, "also due", "v", deadline)
		put(t, e, "not due", "v", after+1000)
		put(t, e, "permanent", "v", 0)
		put(t, e, "not named", "v", deadline)

		var expired []string
		records := map[string]engine.Record{}
		reclaimed := expireKeys(e, after, []string{"due", "also due", "not due", "permanent", "absent"},
			func(k string, r engine.Record) {
				expired = append(expired, k)
				records[k] = r
			})

		if reclaimed != 2 {
			t.Errorf("ExpireKeys reported %d removals, and two of the keys it was given were due", reclaimed)
		}
		slices.Sort(expired)
		if !slices.Equal(expired, []string{"also due", "due"}) {
			t.Errorf("ExpireKeys announced %v", expired)
		}
		// The record is the entry as it was, from inside the section that
		// removed it, because a subscriber is told what the entry held.
		for _, k := range expired {
			if records[k].Val != "v" {
				t.Errorf("the record announced for %q held %q rather than the value it was written with",
					k, records[k].Val)
			}
		}

		for _, k := range []string{"due", "also due"} {
			if _, ok := e.Get(e.Hash(k), k, 0); ok {
				t.Errorf("%q was named and due and is still in the table", k)
			}
		}
		// Named and not due, named and permanent, and never named at all. All
		// three are entries a table must leave exactly as they are, and the
		// last of them is the one a table that swept the shard instead of
		// acting on the names would take.
		for _, k := range []string{"not due", "permanent", "not named"} {
			if _, ok := e.Get(e.Hash(k), k, 0); !ok {
				t.Errorf("%q was not a key ExpireKeys should have removed, and it is gone", k)
			}
		}
		if e.Len() != 3 {
			t.Errorf("the table holds %d entries after two of five were expired", e.Len())
		}
	})

	// A strategy names keys from a record it keeps outside the table's critical
	// section, so between the naming and the call the entry may have been
	// rewritten with a later deadline, made permanent or deleted. Every one of
	// those is ordinary. The dangerous one is the rewrite, because a table that
	// removed what it was told to would delete a value written a moment ago on
	// the strength of a deadline that value no longer has.
	t.Run("ExpireKeysLeavesAnEntryThatChangedAfterItWasNamed", func(t *testing.T) {
		e := newTable(t)
		const (
			deadline = 1000
			after    = 2000
		)
		put(t, e, "rewritten later", "old", deadline)
		put(t, e, "made permanent", "old", deadline)
		put(t, e, "deleted", "old", deadline)

		// The replacements are written after the original deadline has passed,
		// which is the moment a strategy is holding a record it believes to be
		// due.
		put(t, e, "rewritten later", "new", after+1000)
		put(t, e, "made permanent", "new", 0)
		update(t, e, "deleted", after, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})

		named := []string{"rewritten later", "made permanent", "deleted"}
		if n := expireKeys(e, after, named, nil); n != 0 {
			t.Errorf("ExpireKeys removed %d entries, and none of the three it was given was still due", n)
		}
		for _, k := range []string{"rewritten later", "made permanent"} {
			r, ok := e.Get(e.Hash(k), k, after)
			if !ok {
				t.Fatalf("%q was replaced after its old deadline passed and ExpireKeys removed it anyway", k)
			}
			if r.Val != "new" {
				t.Errorf("%q holds %q rather than the replacement", k, r.Val)
			}
		}
	})

	// The two halves of reclamation have to agree about what removing an entry
	// means, because a store runs both: the walk on a pass over everything and
	// the named removal on a scheduled one. A table that let the bytes go on
	// one path and not the other reports a size that drifts by however many
	// entries a strategy reclaimed.
	t.Run("ExpireKeysAccountsTheBytesItFrees", func(t *testing.T) {
		e := newTable(t)
		const (
			deadline = 1000
			after    = 2000
		)
		put(t, e, "permanent", "0123456789", 0)
		baseKeys, baseValues := e.Bytes()
		put(t, e, "due", "0123456789", deadline)
		if TotalBytes(e) <= baseKeys+baseValues {
			t.Fatal("writing an entry did not change the byte count, so this cannot check the removal")
		}

		if n := expireKeys(e, after, []string{"due"}, nil); n != 1 {
			t.Fatalf("ExpireKeys removed %d entries, want 1", n)
		}
		// Both halves, because a table that gave back the value's bytes and
		// kept the key's would report a total that drifts upwards by one key
		// per reclaimed entry and would have passed on the total alone.
		if gotKeys, gotValues := e.Bytes(); gotKeys != baseKeys || gotValues != baseValues {
			t.Errorf("after the entry was expired the table reports %d bytes of keys and %d of values, "+
				"rather than the %d and %d it held before it",
				gotKeys, gotValues, baseKeys, baseValues)
		}
		if e.Len() != 1 {
			t.Errorf("the table holds %d entries after the expiry, want 1", e.Len())
		}
	})

	// Nothing to do is the ordinary case. A scheduled pass asks every shard,
	// most of them have nothing due, and the front end passes no callback when
	// nobody is listening, so a table that assumed one is a table that panics
	// on an unwatched store.
	t.Run("ExpireKeysToleratesNothingToDo", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "permanent", "v", 0)

		for _, c := range []struct {
			what string
			keys []string
		}{
			{"no keys at all", nil},
			{"an empty list", []string{}},
			{"a key the table has not got", []string{"absent"}},
			{"a key with no deadline", []string{"permanent"}},
		} {
			if n := expireKeys(e, 1<<62, c.keys, nil); n != 0 {
				t.Errorf("given %s, ExpireKeys removed %d entries", c.what, n)
			}
		}
		if _, ok := e.Get(e.Hash("permanent"), "permanent", 1<<62); !ok {
			t.Error("an entry with no deadline was removed by a call that should have done nothing")
		}
	})

	// A store may reclaim a key by either half, and which one it uses is a
	// configuration choice. So the two have to leave the table in the same
	// state, and the way to find out is to do the same thing twice over.
	t.Run("ExpireKeysAgreesWithTheWalk", func(t *testing.T) {
		const (
			deadline = 1000
			after    = 2000
		)
		build := func() engine.Engine {
			e := newTable(t)
			for i := range 40 {
				key := "k" + strconv.Itoa(i)
				switch i % 2 {
				case 0:
					put(t, e, key, "value of "+key, deadline)
				default:
					put(t, e, key, "value of "+key, 0)
				}
			}
			return e
		}

		named, walked := build(), build()

		keys := make([]string, 0, 20)
		for i := range 40 {
			if i%2 == 0 {
				keys = append(keys, "k"+strconv.Itoa(i))
			}
		}
		if n := expireKeys(named, after, keys, nil); n != 20 {
			t.Fatalf("ExpireKeys removed %d of the 20 entries that were due", n)
		}
		// A budget comfortably past the twenty entries that are due, so that
		// the walk finishes in one pass, and no larger: a table is entitled to
		// size its own working memory by the budget it was given.
		const budget = 1000
		var swept int
		for i := range walked.Shards() {
			n, _ := walked.SweepShard(i, after, budget, nil)
			swept += n
		}
		if swept != 20 {
			t.Fatalf("the walk removed %d of the 20 entries that were due", swept)
		}

		if named.Len() != walked.Len() {
			t.Errorf("the table holds %d entries after the named removal and %d after the walk",
				named.Len(), walked.Len())
		}
		namedKeys, namedValues := named.Bytes()
		walkedKeys, walkedValues := walked.Bytes()
		if namedKeys != walkedKeys || namedValues != walkedValues {
			t.Errorf("the table reports %d bytes of keys and %d of values after the named removal, "+
				"and %d and %d after the walk",
				namedKeys, namedValues, walkedKeys, walkedValues)
		}
		for i := 1; i < 40; i += 2 {
			key := "k" + strconv.Itoa(i)
			if _, ok := named.Get(named.Hash(key), key, after); !ok {
				t.Fatalf("the named removal took %q, which never expired", key)
			}
		}
	})

	t.Run("RangeVisitsEveryLiveEntry", func(t *testing.T) {
		e := newTable(t)
		want := []string{"a", "b", "c"}
		for _, k := range want {
			put(t, e, k, k, 0)
		}
		put(t, e, "expired", "v", 1000)

		var got []string
		e.Range(2000, func(k string, r engine.Record) bool {
			got = append(got, k)
			if r.Val != k {
				t.Errorf("%q carried value %q", k, r.Val)
			}
			return true
		})
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("Range visited %v, want %v", got, want)
		}
	})

	t.Run("RangeStopsWhenAsked", func(t *testing.T) {
		e := newTable(t)
		for i := range 10 {
			put(t, e, "k"+strconv.Itoa(i), "v", 0)
		}
		n := 0
		e.Range(0, func(string, engine.Record) bool {
			n++
			return false
		})
		if n != 1 {
			t.Errorf("Range visited %d entries after being asked to stop", n)
		}
	})

	// The two byte totals are counted apart, and each of them is only its own
	// half.
	//
	// The front end reports them as two fields, so a table that returns the sum
	// in one of them hands a caller sizing a value cache the keys as well and
	// hands a caller reading the key field nothing; see
	// [engine.Engine.Bytes]. The key and the value here are different lengths
	// so that a table returning the total in either half is caught by the
	// number rather than by luck, and the overwrite lengthens only the value,
	// which is the write where the key's bytes must not move at all.
	t.Run("LenAndBytes", func(t *testing.T) {
		e := newTable(t)
		if keys, values := e.Bytes(); e.Len() != 0 || keys != 0 || values != 0 {
			t.Fatalf("an empty table reports Len=%d and %d bytes of keys and %d of values",
				e.Len(), keys, values)
		}

		put(t, e, "key", "value", 0)
		if e.Len() != 1 {
			t.Errorf("Len = %d", e.Len())
		}
		wantKeys, wantValues := int64(len("key")), int64(len("value"))
		if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
			t.Errorf("a table holding one entry reports %d bytes of keys and %d of values, want %d and %d",
				keys, values, wantKeys, wantValues)
		}

		// Overwriting changes the size by the difference, not by the whole
		// value: an accounting error here compounds silently over a long run.
		// The key is unchanged, so its half must be too, which is what catches
		// a table that adds the key's bytes again on every overwrite.
		put(t, e, "key", "longer value", 0)
		wantValues = int64(len("longer value"))
		if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
			t.Errorf("after overwriting, the table reports %d bytes of keys and %d of values, want %d and %d",
				keys, values, wantKeys, wantValues)
		}

		update(t, e, "key", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})
		if keys, values := e.Bytes(); e.Len() != 0 || keys != 0 || values != 0 {
			t.Errorf("after deleting everything, Len=%d and %d bytes of keys and %d of values",
				e.Len(), keys, values)
		}
	})

	// The byte totals count what is physically held, which is the view Len
	// takes and not the view a walk takes.
	//
	// An entry whose deadline has passed and which no sweep has reached is
	// invisible to every operation and its key and its value are still in
	// memory, so both totals go on counting it until something reclaims it. A
	// table that filtered them by the deadline would report a store as holding
	// nothing while it was holding everything, and the front end would publish
	// that as the size of a store it is refusing writes to for want of room.
	t.Run("BytesCountWhatIsPhysicallyHeld", func(t *testing.T) {
		const expiry = 100
		e := newTable(t)
		put(t, e, "key", "value", expiry)

		wantKeys, wantValues := int64(len("key")), int64(len("value"))
		if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
			t.Fatalf("before the deadline the table reports %d bytes of keys and %d of values, want %d and %d",
				keys, values, wantKeys, wantValues)
		}

		// Past the deadline with no sweep in between: invisible to a walk, and
		// still occupying the memory it was given.
		var seen int
		e.Range(expiry+1, func(string, engine.Record) bool { seen++; return true })
		if seen != 0 {
			t.Fatalf("a walk visited %d entries past the deadline, so this table is not in the state "+
				"this case is about", seen)
		}
		if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
			t.Errorf("with the entry past its deadline and no sweep run, the table reports %d bytes "+
				"of keys and %d of values, want %d and %d: the bytes are still held",
				keys, values, wantKeys, wantValues)
		}

		var swept int
		for i := range e.Shards() {
			n, _ := e.SweepShard(i, expiry+1, 64, nil)
			swept += n
		}
		if swept != 1 {
			t.Fatalf("the sweep reclaimed %d entries, want 1", swept)
		}
		if keys, values := e.Bytes(); keys != 0 || values != 0 {
			t.Errorf("after the sweep reclaimed the entry the table reports %d bytes of keys and "+
				"%d of values, want none of either", keys, values)
		}
	})

	t.Run("Clear", func(t *testing.T) {
		e := newTable(t)
		for i := range 50 {
			put(t, e, "k"+strconv.Itoa(i), "v", 0)
		}
		e.Clear()

		if keys, values := e.Bytes(); e.Len() != 0 || keys != 0 || values != 0 {
			t.Errorf("after Clear, Len=%d and %d bytes of keys and %d of values", e.Len(), keys, values)
		}

		// The counters are not the data. An engine whose Clear zeroed them and
		// kept the entries passed this case for as long as it only checked
		// Len and Bytes, and would then have answered Get and Range with every
		// key it had been told to drop while reporting a length of zero. That
		// mutation was applied to a candidate and the whole suite stayed
		// green, which is why the reads are here.
		for i := range 50 {
			key := "k" + strconv.Itoa(i)
			if _, ok := e.Get(e.Hash(key), key, 0); ok {
				t.Fatalf("Get(%q) found a key that Clear removed", key)
			}
		}
		seen := 0
		e.Range(0, func(string, engine.Record) bool { seen++; return true })
		if seen != 0 {
			t.Errorf("Range yielded %d entries after Clear", seen)
		}

		put(t, e, "after", "v", 0)
		if _, ok := e.Get(e.Hash("after"), "after", 0); !ok {
			t.Error("the table is unusable after Clear")
		}
	})

	// An entry whose expiry has passed but which no sweep has reached is
	// absent to every operation and still occupying space. The two facts pull
	// in opposite directions, and an engine that accounts for bytes against
	// what a caller can see rather than against what is physically there
	// counts the key a second time on every such overwrite and never gives it
	// back. A store running for a week then reports a size no operation can
	// explain.
	//
	// Deleting one has the same shape and a worse consequence: an engine that
	// skips the removal because the entry looks absent leaves it in the table
	// for the sweeper, and reports it in Len until then.
	// Both halves of the pair, on the same entry, in the same call. The table
	// has to remove and account for what is physically in the slot and report
	// to the caller what an operation could see, and an entry whose deadline
	// has passed and which no sweep has reached is the one entry where those
	// two answers differ. A table that collapses them leaks a slot on every
	// overwrite and skips every deletion, and a front end that is told only the
	// visible half keeps a count that climbs for ever; see
	// [engine.Result.PrevPresent].
	t.Run("ExpiredEntriesAreAccountedWhereTheyAre", func(t *testing.T) {
		const expiry = 100
		value := "0123456789"

		t.Run("Overwrite", func(t *testing.T) {
			e := newTable(t)
			update(t, e, "k", 1, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
			})
			wantLen := e.Len()
			wantKeys, wantValues := e.Bytes()

			// Past the expiry, with no sweep in between.
			var told, toldPresent bool
			res := update(t, e, "k", expiry+1, func(_ engine.Record, found, present bool) (engine.Record, engine.Action, error) {
				told, toldPresent = found, present
				return engine.Record{Val: value}, engine.ActionSet, nil
			})
			if told {
				t.Error("the callback was told the entry was there: found is what an operation can see")
			}
			if !toldPresent {
				t.Error("the callback was told the slot was free, so a front end deciding admission " +
					"inside the critical section would have refused a write that needs no room")
			}

			if res.PrevFound {
				t.Error("PrevFound is true for an entry whose deadline had passed: " +
					"the result reports what the operation could see")
			}
			if !res.PrevPresent {
				t.Error("PrevPresent is false for an entry that was still holding its slot: " +
					"a front end counting occupancy from this counts the key a second time " +
					"and never gives the slot back")
			}

			if got := e.Len(); got != wantLen {
				t.Errorf("Len = %d after overwriting an expired entry, want %d: "+
					"the entry was counted twice", got, wantLen)
			}
			if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
				t.Errorf("after overwriting an expired entry with a value of the same size the table "+
					"reports %d bytes of keys and %d of values, want %d and %d: the difference was "+
					"leaked, and it never comes back", keys, values, wantKeys, wantValues)
			}
		})

		t.Run("Delete", func(t *testing.T) {
			e := newTable(t)
			update(t, e, "k", 1, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
			})
			var toldPresent bool
			res := update(t, e, "k", expiry+1, func(_ engine.Record, _, present bool) (engine.Record, engine.Action, error) {
				toldPresent = present
				return engine.Record{}, engine.ActionDelete, nil
			})

			if !toldPresent {
				t.Error("the callback was told the slot was free for an entry it was about to remove")
			}
			if res.PrevFound {
				t.Error("PrevFound is true for an entry whose deadline had passed")
			}
			if !res.PrevPresent {
				t.Error("PrevPresent is false for a slot the deletion actually freed: " +
					"a front end counting occupancy from this never gives the slot back")
			}

			if got := e.Len(); got != 0 {
				t.Errorf("Len = %d after deleting an expired entry, want 0: "+
					"the deletion was skipped because the entry looked absent", got)
			}
			if keys, values := e.Bytes(); keys != 0 || values != 0 {
				t.Errorf("after deleting an expired entry the table reports %d bytes of keys and %d "+
					"of values, want none of either", keys, values)
			}
		})

		// The same two cases through a batch, because an engine that plans a
		// batch before applying it has a second copy of the lookup and can get
		// one right and the other wrong. Seven engines were fixed on the
		// single-key path while their batch paths kept the defect, and the
		// suite did not notice because it only wrote one key at a time.
		for _, atomicBatch := range []bool{false, true} {
			name := "BatchOverwrite"
			if atomicBatch {
				name = "AtomicBatchOverwrite"
			}
			t.Run(name, func(t *testing.T) {
				e := newTable(t)
				update(t, e, "k", 1, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
				})
				wantLen := e.Len()
				wantKeys, wantValues := e.Bytes()

				res, err := e.UpdateMany([]uint64{e.Hash("k")}, []string{"k"}, expiry+1,
					func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: value}, engine.ActionSet, nil
					}, atomicBatch)
				if err != nil {
					t.Fatal(err)
				}

				if res[0].PrevFound {
					t.Error("PrevFound is true for an entry whose deadline had passed")
				}
				if !res[0].PrevPresent {
					t.Error("PrevPresent is false for an entry that was still holding its slot")
				}

				if got := e.Len(); got != wantLen {
					t.Errorf("Len = %d after a batch overwrote an expired entry, want %d",
						got, wantLen)
				}
				if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
					t.Errorf("after a batch overwrote an expired entry with a value of the same "+
						"size the table reports %d bytes of keys and %d of values, want %d and %d: "+
						"the difference was leaked", keys, values, wantKeys, wantValues)
				}
			})

			deleteName := "BatchDelete"
			if atomicBatch {
				deleteName = "AtomicBatchDelete"
			}
			t.Run(deleteName, func(t *testing.T) {
				e := newTable(t)
				update(t, e, "k", 1, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
				})

				res, err := e.UpdateMany([]uint64{e.Hash("k")}, []string{"k"}, expiry+1,
					func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{}, engine.ActionDelete, nil
					}, atomicBatch)
				if err != nil {
					t.Fatal(err)
				}

				if res[0].PrevFound {
					t.Error("PrevFound is true for an entry whose deadline had passed")
				}
				if !res[0].PrevPresent {
					t.Error("PrevPresent is false for a slot the deletion actually freed")
				}

				if got := e.Len(); got != 0 {
					t.Errorf("Len = %d after a batch deleted an expired entry, want 0: "+
						"the deletion was skipped because the entry looked absent", got)
				}
				if keys, values := e.Bytes(); keys != 0 || values != 0 {
					t.Errorf("after a batch deleted an expired entry the table reports %d bytes of "+
						"keys and %d of values, want none of either", keys, values)
				}
			})
		}
	})

	// A batch that names one key twice occupies one slot, and says so.
	//
	// The seam reports occupancy one position at a time and the front end moves
	// its count by every position it is handed, so what a repeated key costs is
	// decided entirely by what the occurrences after the first report. A table
	// that plans a batch against the state it started from and replays only the
	// visible half hands every one of them the state from before the batch: two
	// sets of one key then report two fresh slots taken for the one that was
	// taken, and two deletes report two slots freed for the one entry that
	// went. Neither shows up in Len, which is why the reported stream and Len
	// are asserted against each other here rather than either on its own.
	//
	// This is the arm the suite did not have. Its accounting cases named one
	// key once in every batch form, and its repeated-key case asserted the
	// visible half alone and only in the atomic form, so a reader could break
	// the physical half in a batch plan and every table would still pass. Three
	// did, under a front end that had just been corrected: one lost a place per
	// repetition and two gave the same place back per repetition, and the two
	// then held more entries than the bound they were configured with.
	t.Run("ARepeatedKeyInABatchOccupiesOneSlot", func(t *testing.T) {
		const (
			expiry = 100
			value  = "0123456789"
			key    = "k"
		)

		// occupancy is the front end's own count, written here in its terms: it
		// moves by what each position reports about the slot and never by what
		// the caller could see. See [engine.Result.PrevPresent].
		occupancy := func(results []engine.Result) int64 {
			var n int64
			for _, r := range results {
				switch {
				case r.Action == engine.ActionSet && !r.PrevPresent:
					n++
				case r.Action == engine.ActionDelete && r.PrevPresent:
					n--
				}
			}
			return n
		}

		cases := []struct {
			name string
			// seeded says whether the key is written before the batch, and
			// seedExp is the expiry it is written with.
			seeded  bool
			seedExp int64
			// now is the instant the batch runs at, which is past seedExp in
			// the cases that are about an entry nobody can see.
			now    int64
			action engine.Action
			// present is what each position of the batch must be told about the
			// slot, and must afterwards report about it. Its length is how many
			// times the key is named.
			present []bool
			// found is what each position must be told the operation can see,
			// which is the other half of the pair and differs from present on
			// exactly the entry whose deadline has passed.
			found   []bool
			wantLen int64
		}{
			{
				name: "SetTwice", now: 1, action: engine.ActionSet,
				present: []bool{false, true}, found: []bool{false, true}, wantLen: 1,
			},
			{
				name: "SetTwiceOverAnExpiredEntry", seeded: true, seedExp: expiry,
				now: expiry + 1, action: engine.ActionSet,
				present: []bool{true, true}, found: []bool{false, true}, wantLen: 1,
			},
			{
				name: "DeleteThreeTimes", seeded: true, now: 1, action: engine.ActionDelete,
				present: []bool{true, false, false}, found: []bool{true, false, false},
			},
			{
				name: "DeleteTwiceOverAnExpiredEntry", seeded: true, seedExp: expiry,
				now: expiry + 1, action: engine.ActionDelete,
				present: []bool{true, false}, found: []bool{false, false},
			},
		}

		for _, atomicBatch := range []bool{false, true} {
			form := "Batch"
			if atomicBatch {
				form = "AtomicBatch"
			}
			for _, tc := range cases {
				t.Run(form+"/"+tc.name, func(t *testing.T) {
					e := newTable(t)
					if tc.seeded {
						put(t, e, key, value, tc.seedExp)
					}
					before := e.Len()

					keys := make([]string, len(tc.present))
					for i := range keys {
						keys[i] = key
					}
					results, err := e.UpdateMany(hashes(e, keys), keys, tc.now,
						func(i int, _ engine.Record, found, present bool) (engine.Record, engine.Action, error) {
							if i < len(tc.found) && found != tc.found[i] {
								t.Errorf("position %d was told found=%v, want %v", i, found, tc.found[i])
							}
							if i < len(tc.present) && present != tc.present[i] {
								t.Errorf("position %d was told present=%v, want %v: this is the view a "+
									"decision about space is taken on, and it has to carry the batch's "+
									"own earlier decisions about this key", i, present, tc.present[i])
							}
							return engine.Record{Val: value}, tc.action, nil
						}, atomicBatch)
					if err != nil {
						t.Fatal(err)
					}

					for i, want := range tc.present {
						if results[i].PrevPresent != want {
							t.Errorf("position %d reported PrevPresent=%v, want %v: a front end "+
								"counting occupancy from this moves its count once per occurrence "+
								"where one slot changed hands", i, results[i].PrevPresent, want)
						}
					}
					if got, want := before+occupancy(results), e.Len(); got != want {
						t.Errorf("the reported stream leaves a count of %d and Len is %d: the two "+
							"disagree, so a bound kept against the stream is kept against a number "+
							"the table does not hold", got, want)
					}
					if got := e.Len(); got != tc.wantLen {
						t.Errorf("Len = %d after the batch, want %d", got, tc.wantLen)
					}
					wantKeys, wantValues := int64(0), int64(0)
					if tc.wantLen > 0 {
						wantKeys, wantValues = int64(len(key)), int64(len(value))
					}
					if keys, values := e.Bytes(); keys != wantKeys || values != wantValues {
						t.Errorf("after the batch the table reports %d bytes of keys and %d of "+
							"values, want %d and %d: the key or its value was counted once per "+
							"occurrence rather than once", keys, values, wantKeys, wantValues)
					}
				})
			}
		}
	})

	t.Run("BatchAppliesEveryKey", func(t *testing.T) {
		e := newTable(t)
		keys := []string{"a", "b", "c"}

		results, err := e.UpdateMany(hashes(e, keys), keys, 0,
			func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: keys[i]}, engine.ActionSet, nil
			}, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(results) != len(keys) {
			t.Fatalf("got %d results for %d keys", len(results), len(keys))
		}
		for _, k := range keys {
			r, ok := e.Get(e.Hash(k), k, 0)
			if !ok || r.Val != k {
				t.Errorf("%q: %q found=%v", k, r.Val, ok)
			}
		}
	})

	t.Run("RejectedBatchChangesNothing", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "existing", "original", 0)

		keys := []string{"existing", "new"}
		_, err := e.UpdateMany(hashes(e, keys), keys, 0,
			func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
				if i == 1 {
					return engine.Record{}, engine.ActionNone, errors.New("refused")
				}
				return engine.Record{Val: "changed"}, engine.ActionSet, nil
			}, true)
		if err == nil {
			t.Fatal("the batch was accepted")
		}
		// Deciding before applying is what makes this hold; applying and
		// unwinding would be visible to a reader in between.
		r, _ := e.Get(e.Hash("existing"), "existing", 0)
		if r.Val != "original" {
			t.Errorf("a rejected batch changed a value to %q", r.Val)
		}
		if _, ok := e.Get(e.Hash("new"), "new", 0); ok {
			t.Error("a rejected batch created a key")
		}
	})

	t.Run("BatchSeesItsOwnEarlierWrites", func(t *testing.T) {
		e := newTable(t)
		keys := []string{"k", "k"}

		_, err := e.UpdateMany(hashes(e, keys), keys, 0,
			func(i int, cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
				if i == 1 && (!found || cur.Val != "first") {
					t.Errorf("the second write to the same key saw %q found=%v", cur.Val, found)
				}
				return engine.Record{Val: []string{"first", "second"}[i]}, engine.ActionSet, nil
			}, true)
		if err != nil {
			t.Fatal(err)
		}
		r, _ := e.Get(e.Hash("k"), "k", 0)
		if r.Val != "second" {
			t.Errorf("final value %q", r.Val)
		}
	})

	t.Run("ConcurrentReadsAndWrites", func(t *testing.T) {
		e := newTable(t)
		const (
			writers = 4
			readers = 8
			rounds  = 500
			// held is how many of each writer's writes are held inside the
			// table until a read has begun, as described below.
			held = 5
		)
		keys := make([]string, 64)
		hs := make([]uint64, len(keys))
		for i := range keys {
			keys[i] = "k" + strconv.Itoa(i)
			hs[i] = e.Hash(keys[i])
		}

		// Two wait groups, not one. Sharing a group here deadlocks: the readers
		// run until the writers finish, so waiting for the writers on a group
		// that also holds the readers waits for the very signal it must produce.
		var writeWG, readWG sync.WaitGroup
		stop := make(chan struct{})
		var failures atomic.Int64

		// readAll reads every key once and reports whether every value it
		// found was whole: a torn read would show a value that was never
		// written.
		readAll := func() bool {
			for i := range keys {
				if r, ok := e.Get(hs[i], keys[i], 0); ok {
					if _, err := strconv.Atoi(r.Val); err != nil {
						failures.Add(1)
						return false
					}
				}
			}
			return true
		}

		// The readers meet a write only if the scheduler happens to run one of
		// them while a write is inside the table, and nothing makes it: on a
		// busy machine a writer's thread can make every one of its writes in
		// time slices that no reader's thread is given, and the check then
		// passes a table that tears every read it lets meet a write. So some
		// writes are held inside the table, in their update function, until a
		// goroutine kept for the purpose, the probe, has begun reading. The
		// writer waits only for the read to begin, never for it to finish: a
		// table whose reads take the lock the write is holding would never let
		// it finish. Blocking in the update function is what [engine.UpdateFunc]
		// tells a front end never to do; here, as in FenceCoversEverySection,
		// it is the only way to put a read inside a write rather than wait for
		// one to land there.
		//
		// What is left to chance is small. The held writer cannot leave the
		// table until it has been woken and has run again, and the probe,
		// which is running when it wakes the writer, is inside the table's Get
		// a handful of calls later. Its read begins after the write has left
		// only if its thread loses the processor within those calls and stays
		// off it while the writer finishes. Losing it within a stretch that
		// short one time in a hundred would take a scheduler that switched the
		// thread out tens of thousands of times a second. Even at that rate,
		// the writers*held reads, each begun for a different write at an
		// unrelated moment, all miss less than once in 10^40 runs.
		//
		// The reads are kept in a goroutine of their own because a reader
		// already inside the table when a write is held may be waiting for
		// that write's lock, and could not answer. This one is given a write
		// only when it is idle, which it says by sending on idle.
		idle := make(chan struct{})
		inside := make(chan chan struct{})
		var probe sync.WaitGroup
		probe.Go(func() {
			for {
				select {
				case idle <- struct{}{}:
				case <-stop:
					return
				}
				begun := <-inside
				close(begun)
				readAll()
			}
		})
		// hold is called by a writer that has been given the probe, inside
		// the table if the table calls the update function: it hands the probe
		// the write and waits until the probe is reading.
		hold := func() {
			begun := make(chan struct{})
			inside <- begun
			<-begun
		}

		for w := range writers {
			writeWG.Go(func() {
				for i := range rounds {
					k := "k" + strconv.Itoa((w*rounds+i)%64)
					// The held writes come after the writer's first 64, by
					// which time it has written every key, so every read the
					// probe makes finds a value to check.
					probed := i%(rounds/held) == rounds/held-1
					if probed {
						<-idle
					}
					waited := false
					_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						if probed && !waited {
							waited = true
							hold()
						}
						return engine.Record{Val: strconv.Itoa(i)}, engine.ActionSet, nil
					})
					if probed && !waited {
						// The table did not call the update function, and the
						// probe is waiting for the write it was promised.
						hold()
					}
					if err != nil {
						failures.Add(1)
						return
					}
				}
			})
		}
		for range readers {
			readWG.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
					}
					if !readAll() {
						return
					}
				}
			})
		}

		writeWG.Wait()
		close(stop)
		readWG.Wait()
		probe.Wait()

		if n := failures.Load(); n != 0 {
			t.Errorf("%d concurrent operation(s) produced a value that was never written or failed", n)
		}
	})

	// Traits.Ordered is a promise about every walk, so it is checked here
	// rather than in the one table that makes it: a table added later that
	// claims the trait is held to the same words without anybody remembering
	// to copy a test.
	//
	// What is checked is the order alone. Whether a walk is one instant is
	// Traits.RangeIsConsistent and is a different promise, so a key written
	// while the walk runs may or may not appear; what it may not do is appear
	// out of order or make an earlier key appear twice.
	t.Run("OrderedRangeIsBytewise", func(t *testing.T) {
		e := newTable(t)
		if !e.Traits().Ordered {
			t.Skip("this table does not claim to order its keys")
		}

		// Keys of several widths sharing prefixes, written in an order that is
		// neither sorted nor reversed. A table that appended without ordering
		// passes a sorted insertion; one that prepended passes a reversed one;
		// one that compared lengths before bytes passes keys of one width.
		keys := make([]string, 0, 1200)
		for i := range 600 {
			n := (i * 7919) % 600
			keys = append(keys, "k"+strconv.Itoa(n), "key-"+strconv.Itoa(n)+"-long")
		}
		for _, k := range keys {
			put(t, e, k, "v", 0)
		}
		requireBytewise(t, e, "after the writes")

		// A delete and a batch, because a table maintaining an order beside its
		// index most often forgets to maintain it on the paths that are not a
		// single insertion.
		for i, k := range keys {
			if i%5 == 0 {
				update(t, e, k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{}, engine.ActionDelete, nil
				})
			}
		}
		requireBytewise(t, e, "after the deletions")

		batched := make([]string, 0, 64)
		for i := range 64 {
			batched = append(batched, "batch-"+strconv.Itoa((i*37)%64))
		}
		for _, atomicBatch := range []bool{false, true} {
			batch := slices.Clone(batched)
			if _, err := e.UpdateMany(hashes(e, batch), batch, 0,
				func(_ int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "batched"}, engine.ActionSet, nil
				}, atomicBatch); err != nil {
				t.Fatalf("batch (atomic=%v): %v", atomicBatch, err)
			}
			requireBytewise(t, e, "after a batch with atomic="+strconv.FormatBool(atomicBatch))
		}

		// A snapshot's walk is a walk, so the trait covers it too.
		if sn, ok := e.(engine.Snapshotter); ok {
			view := sn.Snapshot()
			var previous string
			first := true
			seen := 0
			view.Range(0, func(key string, _ engine.Record) bool {
				if !first && key <= previous {
					t.Errorf("the snapshot handed back %q after %q", key, previous)
					return false
				}
				previous, first = key, false
				seen++
				return true
			})
			view.Release()
			// A walk that returned nothing is in bytewise order, so the check
			// above settles nothing without this one.
			if seen == 0 {
				t.Error("the snapshot's walk was empty, so its order was not checked")
			}
		}

		// And a walk that runs while another goroutine is writing, which is
		// where an order rebuilt lazily at walk time hands back a key smaller
		// than one it has already handed back.
		var wg sync.WaitGroup
		stop := make(chan struct{})
		var failed atomic.Int64
		for w := range 4 {
			wg.Go(func() {
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					k := "live-" + strconv.Itoa((w*997+i)%512)
					action := engine.ActionSet
					if i%2 == 0 {
						action = engine.ActionDelete
					}
					if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: "v"}, action, nil
					}); err != nil {
						failed.Add(1)
						return
					}
				}
			})
		}
		// The writers above touch only the "live-" family, so every "batch-"
		// key is in the table for the whole of every walk below and a walk that
		// finished owes all of them. Counting them is what stops this loop
		// passing against a table whose ordered walk returns nothing: a walk
		// with no keys in it has no pair out of order.
		for range 100 {
			var previous string
			first := true
			untouched := 0
			out := false
			e.Range(0, func(key string, _ engine.Record) bool {
				if !first && key <= previous {
					t.Errorf("a walk under concurrent writes handed back %q after %q", key, previous)
					out = true
					return false
				}
				if strings.HasPrefix(key, "batch-") {
					untouched++
				}
				previous, first = key, false
				return true
			})
			if !out && untouched != len(batched) {
				t.Fatalf("a walk under concurrent writes finished with %d of the %d keys no writer touched, "+
					"so its order was not checked", untouched, len(batched))
			}
		}
		close(stop)
		wg.Wait()
		if n := failed.Load(); n != 0 {
			t.Errorf("%d concurrent write(s) failed", n)
		}
	})

	t.Run("Snapshot", func(t *testing.T) {
		e := newTable(t)
		sn, ok := e.(engine.Snapshotter)
		if !ok {
			t.Skip("this table has no snapshots")
		}
		put(t, e, "k", "original", 0)

		view := sn.Snapshot()
		defer view.Release()

		put(t, e, "k", "changed", 0)
		put(t, e, "added-later", "v", 0)

		// A snapshot is a moment, not a live view. If later writes showed
		// through, it would not be usable for a consistent enumeration.
		r, found := view.Get(e.Hash("k"), "k", 0)
		if !found || r.Val != "original" {
			t.Errorf("the snapshot shows %q found=%v", r.Val, found)
		}
		if _, found := view.Get(e.Hash("added-later"), "added-later", 0); found {
			t.Error("the snapshot shows a key written after it was taken")
		}
		if view.Len() != 1 {
			t.Errorf("the snapshot holds %d entries, want 1", view.Len())
		}
	})

	// Fence is what the front end's whole-store replacement leans on, and it is
	// a promise about the whole table rather than about the part some other
	// component's idea of a partition happens to name.
	//
	// The front end bars new writes, fences, walks the table to decide what to
	// remove, and then swaps. A write that entered a critical section before
	// the bar went up has already been promised a place under the bound, and
	// its entry is published inside that section: if the fence does not enter
	// that section, the walk runs past the entry, the swap does not remove it,
	// and the store finishes holding one entry more than its bound for every
	// such write. Nothing else in the front end can notice, because the entry
	// is counted and the count stays exact.
	//
	// So what is checked is the only thing that makes the walk safe: while a
	// write is inside a section and has not yet published, Fence has not
	// returned. It is asked of many keys rather than of one, because a fence
	// that covers most of a table answers for any single key and is the defect
	// this case exists for: the front end used to fence by probing one key per value
	// of the hash's shard function, which entered every section of every table
	// that locks per shard and a fraction of the sections of the one that locks
	// per bucket, whose partitions are a stride over a bucket array that the
	// hash's shard function says nothing about.
	//
	// The update function blocks, which [engine.UpdateFunc] tells a front end
	// never to do. That is what makes the window a whole millisecond wide
	// instead of a few instructions, and it is the only way to ask this
	// question without waiting for a race to land.
	t.Run("FenceCoversEverySection", func(t *testing.T) {
		e := newTable(t)

		// Filled first, so that a table which sizes its structure to its
		// contents is fenced at the size it will really be walked at rather
		// than at its smallest. A table with a structural ceiling is filled a
		// long way short of it and stops at the first refusal anyway, because
		// keys land where their hash puts them and one partition fills before
		// the sum does; what this case needs is a table with several partitions
		// in it, not a full one.
		resident, fences := 512, 64
		if m := int(e.Traits().MaxEntries); m > 0 {
			resident = min(resident, m/4)
			fences = min(fences, max(m/8, 1))
		}
		for i := range resident {
			_, err := e.Update(e.Hash("resident"+strconv.Itoa(i)), "resident"+strconv.Itoa(i), 0,
				func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "v"}, engine.ActionSet, nil
				})
			if err != nil {
				break
			}
		}

		// One key at a time, and enough of them that a fence which misses a
		// section is met by a key in it. A fence covering all but one partition
		// of sixty-four survives a single key more often than not.
		for i := range fences {
			k := "fenced" + strconv.Itoa(i)
			entered, release, written := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() {
				_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					close(entered)
					<-release
					return engine.Record{Val: "v"}, engine.ActionSet, nil
				})
				written <- err
			}()
			<-entered

			fenced := make(chan struct{})
			go func() { e.Fence(); close(fenced) }()

			// Long enough that a fence which is not waiting for this write has
			// finished the whole table many times over, and no length at all
			// makes a fence that is waiting return, so a slow machine can only
			// weaken this case and cannot make it fail on a table that is
			// right.
			time.Sleep(time.Millisecond)
			returnedEarly := false
			select {
			case <-fenced:
				returnedEarly = true
			default:
			}
			close(release)
			if err := <-written; err != nil {
				t.Fatalf("the parked write of %q failed: %v", k, err)
			}
			<-fenced
			if returnedEarly {
				t.Fatalf("Fence returned while the write of %q was still inside the table's critical section, "+
					"so it does not cover the section that key lands in; a walk that follows such a fence "+
					"runs past the entry and a bound kept against that walk is over by one place per write in flight", k)
			}

			found := false
			e.Range(0, func(key string, _ engine.Record) bool {
				if key == k {
					found = true
					return false
				}
				return true
			})
			if !found {
				t.Fatalf("after Fence returned, a walk did not show %q, which was written before it was called", k)
			}
		}
	})
}

// reportsNoDeadlineLaterThanOneItHolds is one era of
// SweepReportsNoDeadlineLaterThanOneItHolds: the same table of deadlines and
// the same instants, shifted so that they sit where a store whose clock is set
// in that era would put them.
func reportsNoDeadlineLaterThanOneItHolds(t *testing.T, newTable Factory, base int64) {
	t.Helper()

	e := newTable(t)
	for i := range 64 {
		put(t, e, "k"+strconv.Itoa(i), "v", base+int64(1000+i*10))
	}
	put(t, e, "permanent", "v", 0)

	for _, now := range []int64{base + 500, base + 1300} {

		var reported int64
		for i := range e.Shards() {
			_, next := e.SweepShard(i, now, 1, nil)
			if next != 0 && (reported == 0 || next < reported) {
				reported = next
			}
		}

		// The physical view, taken at the smallest instant there is,
		// because an entry whose deadline has passed and which the budget
		// would not let the sweep reach is still there and is still what a
		// reported deadline has to cover. The zero instant was used for it
		// and is the visible view rather than the physical one for every
		// deadline before the epoch, which is every deadline a store whose
		// clock is set before it ever writes.
		var held int64
		e.Range(math.MinInt64, func(_ string, r engine.Record) bool {
			if r.Exp != 0 && (held == 0 || r.Exp < held) {
				held = r.Exp
			}
			return true
		})

		switch {
		case held == 0:
			t.Errorf("at %d the table holds no expiring entry at all, so nothing here is "+
				"about a table with a deadline to report", now)
		case reported == 0:
			t.Errorf("at %d the shards report no pending deadline while the table still "+
				"holds one at %d, so a front end told this shard is finished with leaves "+
				"that entry where it is", now, held)
		case reported > now && reported > held:
			t.Errorf("at %d the shards report the next deadline at %d, which is still to "+
				"come, while the table holds one at %d, so a front end that waits for the "+
				"reported one refuses a write the earlier entry has room for",
				now, reported, held)
		}
	}
}

// TotalBytes returns the bytes of keys and of values a table holds added
// together.
//
// It exists because [engine.Engine.Bytes] reports the two apart, and a test
// that only cares how much the table holds should not have to name a variable
// it is about to add to another one. A test about the split itself calls Bytes
// and asserts each half; see the LenAndBytes case in [Run].
func TotalBytes(e engine.Engine) int64 {
	keys, values := e.Bytes()
	return keys + values
}

// requireBytewise checks that a walk of the table is in bytewise key order,
// naming where it broke and what the table had just been doing.
func requireBytewise(t *testing.T, e engine.Engine, when string) {
	t.Helper()
	var previous string
	first := true
	seen := 0
	e.Range(0, func(key string, _ engine.Record) bool {
		if !first && key <= previous {
			t.Fatalf("%s the walk handed back %q after %q, at position %d", when, key, previous, seen)
		}
		previous, first = key, false
		seen++
		return true
	})
	if seen == 0 {
		t.Fatalf("%s the walk was empty, so the order was not checked", when)
	}
}

// SnapshotShards is how many shards to build a table with for
// [RunSnapshotIsOneInstant]. A torn view needs a write to land while the shards
// are being collected, so a table with a handful of them passes whether or not
// it is sound.
const SnapshotShards = 1024

// RunSnapshotIsOneInstant checks that a snapshot is a state the table was in.
//
// It is apart from [Run] because it needs a table of [SnapshotShards] shards,
// and the rest of the suite is about small ones.
func RunSnapshotIsOneInstant(t *testing.T, newTable Factory) {
	t.Helper()

	for _, c := range []struct {
		name  string
		write func(e engine.Engine, hs []uint64, keys []string, val string) error
		torn  func(first, second int) bool
	}{
		{
			name: "OrderedWrites",
			write: func(e engine.Engine, hs []uint64, keys []string, val string) error {
				for i, k := range keys {
					if _, err := e.Update(hs[i], k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: val}, engine.ActionSet, nil
					}); err != nil {
						return err
					}
				}
				return nil
			},
			torn: func(first, second int) bool { return second > first },
		},
		{
			name: "AtomicBatches",
			write: func(e engine.Engine, hs []uint64, keys []string, val string) error {
				_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: val}, engine.ActionSet, nil
				}, true)
				return err
			},
			torn: func(first, second int) bool { return first != second },
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newTable(t)
			sn, ok := e.(engine.Snapshotter)
			if !ok {
				t.Fatal("this table has no snapshots")
			}
			// The first and last shards, because the whole collection lies
			// between them.
			keys := []string{keyInShard(e, 0), keyInShard(e, e.Shards()-1)}
			if keys[0] == keys[1] {
				keys[1] += "-other"
			}
			hs := hashes(e, keys)
			if err := c.write(e, hs, keys, "0"); err != nil {
				t.Fatal(err)
			}

			var (
				wg       sync.WaitGroup
				stop     atomic.Bool
				rounds   atomic.Int64
				writeErr error
			)
			wg.Go(func() {
				for n := 1; !stop.Load(); n++ {
					if writeErr = c.write(e, hs, keys, strconv.Itoa(n)); writeErr != nil {
						return
					}
					rounds.Store(int64(n))
				}
			})

			// Both floors have to be met, because a collection that holds the
			// writer off for most of the run would otherwise be checked
			// against a table that hardly changed.
			const snapshots, writes = 2000, 100
			torn, taken := 0, 0
			deadline := time.Now().Add(30 * time.Second)
			for taken < snapshots || rounds.Load() < writes {
				if time.Now().After(deadline) {
					t.Errorf("%d snapshots and %d rounds of writes in 30s, which is too few to settle anything", taken, rounds.Load())
					break
				}
				view := sn.Snapshot()
				var got [2]int
				for i, k := range keys {
					r, found := view.Get(hs[i], k, 0)
					v, err := strconv.Atoi(r.Val)
					if !found || err != nil {
						t.Errorf("the snapshot holds %q for %q, found=%v", r.Val, k, found)
					}
					got[i] = v
				}
				view.Release()
				taken++
				if c.torn(got[0], got[1]) {
					torn++
				}
			}
			stop.Store(true)
			wg.Wait()

			if writeErr != nil {
				t.Fatalf("writing: %v", writeErr)
			}
			if torn != 0 {
				t.Errorf("%d of %d snapshots show a state the table was never in", torn, taken)
			}
		})
	}
}

// keyInShard returns a key the table files under the given shard.
func keyInShard(e engine.Engine, shard int) string {
	for i := 0; ; i++ {
		k := "k" + strconv.Itoa(i)
		if ihash.Shard(e.Hash(k), e.Shards()) == shard {
			return k
		}
	}
}

func put(t *testing.T, e engine.Engine, key, value string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func update(t *testing.T, e engine.Engine, key string, now int64, fn engine.UpdateFunc) engine.Result {
	t.Helper()
	res, err := e.Update(e.Hash(key), key, now, fn)
	if err != nil {
		t.Fatalf("updating %q: %v", key, err)
	}
	return res
}

// expireKeys asks a table to remove the named entries, filing each key under
// the shard the front end would have filed it under, and reports how many went.
//
// The partition is hash.Shard of the key's hash over the shard count, which is
// what [engine.Engine.ExpireKeys] documents the caller to pass and what the
// memory package's own sweeper passes. Grouping the keys first rather than
// calling once per key is also what the front end does, since the point of the
// call is to take one shard's lock and remove everything due in it.
func expireKeys(e engine.Engine, now int64, keys []string, onExpire func(string, engine.Record)) int {
	byShard := map[int][]string{}
	for _, k := range keys {
		shard := ihash.Shard(e.Hash(k), e.Shards())
		byShard[shard] = append(byShard[shard], k)
	}
	reclaimed := 0
	for shard, group := range byShard {
		reclaimed += e.ExpireKeys(shard, now, group, onExpire)
	}
	return reclaimed
}

func hashes(e engine.Engine, keys []string) []uint64 {
	out := make([]uint64, len(keys))
	for i, k := range keys {
		out[i] = e.Hash(k)
	}
	return out
}
