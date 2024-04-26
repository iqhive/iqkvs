package swiss

import (
	"strconv"
	"testing"
)

// This is the property backward-shift deletion buys, and the one a reviewer
// will assume rather than check: churn does not make lookups slower.
//
// A table that marks a removed slot deleted and leaves it there fails here and
// nowhere else. Every deleted marker occupies a slot and stops no probe, so
// under a steady insert-and-delete load the markers accumulate, unsuccessful
// lookups walk further and further, and eventually every probe crosses the
// whole table. Nothing about the table's size, its contents or its hash
// explains the slowdown, and the numbers only turn bad after the table has been
// running for a while, which is why this has to be a test and not a benchmark.
//
// The measurement is in groups, because a group is one cache line and one word
// test, and it is taken at the same live size throughout: everything that could
// make a probe longer other than the deletion policy is held still.
func TestChurnDoesNotLengthenProbes(t *testing.T) {
	const (
		live      = 4096
		rounds    = 300
		tolerance = 1.15
	)

	tbl := New[int](live)
	for i := range live {
		k := "key/" + strconv.Itoa(i)
		tbl.Put(hashOf(k), k, i)
	}

	settled := tbl.Metrics()
	t.Logf("filled: %d entries in %d slots, mean probe %.2f groups, mean miss probe %.2f groups, max probe %d groups",
		settled.Entries, settled.Capacity, settled.MeanProbe, settled.MeanMissProbe, settled.MaxProbe)

	worst := settled
	for round := range rounds {
		for i := range live {
			n := (round+1)*live + i
			out := "key/" + strconv.Itoa(n-live)
			in := "key/" + strconv.Itoa(n)
			tbl.Delete(hashOf(out), out)
			tbl.Put(hashOf(in), in, n)
		}

		m := tbl.Metrics()
		if m.Entries != live {
			t.Fatalf("round %d left %d entries, want %d", round, m.Entries, live)
		}
		if m.MeanMissProbe > worst.MeanMissProbe {
			worst = m
		}
	}
	checkTable(t, tbl)

	final := tbl.Metrics()
	t.Logf("after %d turnovers: mean probe %.2f groups, mean miss probe %.2f groups, max probe %d groups, %d deleted markers in %d slots",
		rounds, final.MeanProbe, final.MeanMissProbe, final.MaxProbe, final.Deleted, final.Capacity)
	t.Logf("worst round: mean miss probe %.2f groups, max probe %d groups, %d deleted markers",
		worst.MeanMissProbe, worst.MaxProbe, worst.Deleted)

	// The thresholds are proportions of the freshly filled table rather than
	// absolute numbers, so they say "churn changed nothing" rather than
	// "this machine was fast enough".
	if worst.MeanMissProbe > settled.MeanMissProbe*tolerance {
		t.Errorf("an unsuccessful lookup walks %.2f groups after churn against %.2f when the table was filled: probes are lengthening",
			worst.MeanMissProbe, settled.MeanMissProbe)
	}
	if worst.MeanProbe > settled.MeanProbe*tolerance {
		t.Errorf("a successful lookup walks %.2f groups after churn against %.2f when the table was filled",
			worst.MeanProbe, settled.MeanProbe)
	}
	if worst.MaxProbe > settled.MaxProbe*2 {
		t.Errorf("the worst-placed key is %d groups from home after churn against %d when the table was filled",
			worst.MaxProbe, settled.MaxProbe)
	}
	// Markers are meant to be transient. Holding a fixed fraction of capacity
	// is the difference between a marker that is reclaimed and one that is not.
	if limit := final.Capacity / 8; worst.Deleted > limit {
		t.Errorf("%d slots are marked deleted, more than the %d this table allows itself: markers are not being reclaimed",
			worst.Deleted, limit)
	}
}

// The same property under a hash that puts every key in one of four groups.
// Clusters here are as long as the table allows, so a delete that gave up and
// left a marker behind has the most to lose, and the shift has the most work to
// do.
func TestChurnUnderACollidingHashDoesNotLengthenProbes(t *testing.T) {
	const (
		live   = 512
		rounds = 100
	)

	tbl := New[int](live)
	for i := range live {
		k := "key/" + strconv.Itoa(i)
		tbl.Put(clusteredHashOf(k), k, i)
	}
	settled := tbl.Metrics()

	worstMiss := settled.MeanMissProbe
	for round := range rounds {
		for i := range live {
			n := (round+1)*live + i
			out := "key/" + strconv.Itoa(n-live)
			in := "key/" + strconv.Itoa(n)
			tbl.Delete(clusteredHashOf(out), out)
			tbl.Put(clusteredHashOf(in), in, n)
		}
		worstMiss = max(worstMiss, tbl.Metrics().MeanMissProbe)
	}
	checkTable(t, tbl)

	final := tbl.Metrics()
	t.Logf("colliding hash: filled mean miss probe %.2f groups, after %d turnovers %.2f, worst %.2f, %d deleted markers in %d slots",
		settled.MeanMissProbe, rounds, final.MeanMissProbe, worstMiss, final.Deleted, final.Capacity)

	// With four home groups the whole table is one cluster, so the absolute
	// numbers are bad by construction. What must not happen is that they get
	// worse as the table runs.
	if worstMiss > settled.MeanMissProbe*1.15 {
		t.Errorf("an unsuccessful lookup walks %.2f groups after churn against %.2f when the table was filled",
			worstMiss, settled.MeanMissProbe)
	}
	if final.Entries != live {
		t.Errorf("Len = %d after churning at a steady size, want %d", final.Entries, live)
	}
}

// The shift is bounded, so there is a path where a delete gives up and leaves a
// deleted marker behind rather than walking a cluster to its end. That path
// exists to bound what one delete costs, and this test says two things about
// it: it is reached, so it is not untested code, and what it leaves behind is
// transient rather than permanent.
//
// If the first of those ever fails, the bounded path has stopped being reached
// by this workload rather than stopped working; raise the load or the collision
// rate, or remove the budget and this test together.
func TestABoundedShiftLeavesOnlyTransientMarkers(t *testing.T) {
	const (
		live   = 512
		rounds = 20
	)

	tbl := New[int](0)
	for i := range live {
		k := "key/" + strconv.Itoa(i)
		tbl.Put(clusteredHashOf(k), k, i)
	}

	marked, worst := 0, 0
	for round := range rounds {
		for i := range live {
			n := (round+1)*live + i
			out := "key/" + strconv.Itoa(n-live)
			in := "key/" + strconv.Itoa(n)

			tbl.Delete(clusteredHashOf(out), out)
			if tbl.dead > 0 {
				marked++
			}
			worst = max(worst, tbl.dead)

			tbl.Put(clusteredHashOf(in), in, n)
		}
	}
	checkTable(t, tbl)

	if marked == 0 {
		t.Error("no delete in this workload ran out of shift budget, so the marker path is not covered here")
	}
	if limit := tbl.Metrics().Capacity / 8; worst > limit {
		t.Errorf("%d markers were outstanding at once, more than the %d this table allows itself", worst, limit)
	}
	if got := tbl.Metrics().Deleted; got != 0 {
		t.Errorf("%d markers survived %d turnovers of the whole table; they are meant to be reclaimed as clusters break up",
			got, rounds)
	}
}
