package cells

import (
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	ihash "github.com/iqhive/iqkvs/internal/hash"
)

// balsweepBenchmarks returns every benchmark of the suite with the cells it
// runs, in the order the file declares them.

// balsweepBenchmarks returns every benchmark of the suite with the cells it
// runs, in the order the file declares them.
func balsweepBenchmarks() []struct {
	bench string
	cells []balsweepCell
} {
	return []struct {
		bench string
		cells []balsweepCell
	}{
		{"BenchmarkBalsweepShards", balsweepShardCells()},
		{"BenchmarkBalsweepContention", balsweepContentionCells()},
		{"BenchmarkBalsweepWriteTail", balsweepWriteTailCells()},
		{"BenchmarkBalsweepFreshTail", balsweepFreshCells()},
		{"BenchmarkBalsweepTTLChurn", balsweepTTLCells()},
		{"BenchmarkBalsweepTombstones", balsweepTombstoneCells()},
		{"BenchmarkBalsweepGrowth", balsweepGrowthCells()},
		{"BenchmarkBalsweepOrdered", balsweepOrderedCells()},
	}
}

// balsweepCellPaths returns the full name of every cell the suite runs, as go
// test prints it before the processor suffix, benchmark function first.
func balsweepCellPaths() []string {
	var out []string
	for _, l := range balsweepBenchmarks() {
		for _, c := range l.cells {
			out = append(out, l.bench+"/"+c.name)
		}
	}
	return out
}

// balsweepSuites returns the Balanced suites and the benchmarks each runs, so
// that the count test and the partition test walk one list.
func balsweepSuites() map[string][]string {
	return map[string][]string{
		balsweepShardSuite:  {"BenchmarkBalsweepShards"},
		balsweepTailSuite:   {"BenchmarkBalsweepContention", "BenchmarkBalsweepWriteTail", "BenchmarkBalsweepTombstones"},
		balsweepFreshSuite:  {"BenchmarkBalsweepFreshTail"},
		balsweepTTLSuite:    {"BenchmarkBalsweepTTLChurn"},
		balsweepResizeSuite: {"BenchmarkBalsweepGrowth"},
		balsweepScanSuite:   {"BenchmarkBalsweepOrdered"},
	}
}

// TestBalsweepCellNamesAreUnique fails if two cells of the suite would share
// a name, or if a Balanced benchmark would run none, for the reason
// TestCellNamesAreUnique gives.
func TestBalsweepCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	families := map[string]int{}
	for _, path := range balsweepCellPaths() {
		if seen[path] {
			t.Errorf("two cells share the name %q", path)
		}
		seen[path] = true
		bench, _, _ := strings.Cut(path, "/")
		families[bench]++
	}
	for _, l := range balsweepBenchmarks() {
		if families[l.bench] == 0 {
			t.Errorf("%s has no cells", l.bench)
		}
	}
}

// TestBalsweepSuitesStateTheirCellCounts holds each of the Balanced suites to
// the cell count its registration states, by enumerating every cell the suite
// would run and counting those the suite's match selects, and holds the five
// to a partition of the suite's cells, so that no cell is counted by two
// suites and none by none.
func TestBalsweepSuitesStateTheirCellCounts(t *testing.T) {
	paths := balsweepCellPaths()
	selectedBy := map[string][]string{}
	for name, benches := range balsweepSuites() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Errorf("no suite is registered as %q", name)
			continue
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Error(err)
			continue
		}
		got := 0
		for _, path := range paths {
			if !s.Selects(path) {
				continue
			}
			got++
			selectedBy[path] = append(selectedBy[path], name)
			bench, _, _ := strings.Cut(path, "/")
			if !slices.Contains(benches, bench) {
				t.Errorf("suite %s selects %s, which belongs to another suite", name, path)
			}
		}
		if got == 0 {
			t.Errorf("suite %s selects none of the suite's cells", name)
		}
		if got != p.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", name, p.Cells, got)
		}
	}
	for _, path := range paths {
		if n := len(selectedBy[path]); n != 1 {
			t.Errorf("%s is selected by %d of the Balanced suites: %v", path, n, selectedBy[path])
		}
	}
}

// TestBalsweepEnginesAreTheBalancedCandidates holds the engine list to the
// engines package: every candidate is registered there as a map-class engine
// without a snapshot, every map-class engine that is a store of the memory
// package without a snapshot is a candidate, every candidate has a sharded
// constructor, and the flags the sweeps ask are carried by at least one
// candidate each, so that the labels they select have something to label.
func TestBalsweepEnginesAreTheBalancedCandidates(t *testing.T) {
	candidates := map[string]bool{}
	for _, e := range balsweepEngines() {
		f, ok := engines.Lookup(e.name)
		if !ok {
			t.Errorf("%s is a candidate under a name no sweep uses", e.name)
			continue
		}
		if f.Class != engines.ClassMap {
			t.Errorf("%s is in class %q, and the Balanced candidates are maps", e.name, f.Class)
		}
		if f.Snapshots {
			t.Errorf("%s offers a snapshot, so the engines package serves it read-mostly and it is not a Balanced candidate", e.name)
		}
		candidates[e.name] = true
	}
	for _, f := range engines.OfClass(engines.ClassMap) {
		if f.Snapshots {
			continue
		}
		if _, err := harness.ExpiryEngineOf(f.Name); err != nil {
			// A bare structure from outside the library takes no configuration
			// and has no row here.
			continue
		}
		if !candidates[f.Name] {
			t.Errorf("%s is a map-class store without a snapshot and no cell here runs it", f.Name)
		}
	}
	if len(candidates) == 0 {
		t.Fatal("no Balanced candidate was found")
	}
	// Every row here names a shard count or says what became of it, so every
	// candidate has to be one the engines package hands the count to,
	// whatever its table then does with it.
	ignoring, sweeperOnly := 0, 0
	for _, e := range balsweepEngines() {
		if balsweepFactory(e).NewSharded == nil {
			t.Errorf("%s is swept over shard counts and the engines package has no sharded constructor for it", e.name)
		}
		if balsweepIgnoresShards(e) {
			ignoring++
		}
		if balsweepSweeperOnlyShards(e) {
			sweeperOnly++
		}
		if balsweepIgnoresShards(e) && balsweepSweeperOnlyShards(e) {
			t.Errorf("%s both drops the shard count and hands it to its sweeper, which cannot both be true", e.name)
		}
		if (balsweepShardsReachWritesAbove(e) > 0) != balsweepSweeperOnlyShards(e) {
			t.Errorf("%s carries a bound of %d above which the count reaches its writes and hands the count to its sweeper alone (%v), and the bound belongs to that flag",
				e.name, balsweepShardsReachWritesAbove(e), balsweepSweeperOnlyShards(e))
		}
	}
	if ignoring == 0 {
		t.Errorf("no candidate drops the shard count, so the %q label has nothing to label and the rows that carry it are untested", balsweepIgnored)
	}
	if sweeperOnly == 0 {
		t.Errorf("no candidate hands the shard count to its sweeper alone, so the %q label has nothing to label and the rows that carry it are untested", balsweepSweeperOnly)
	}
	if want := len(balsweepEngines()) - ignoring - sweeperOnly; len(balsweepShardReachingEngines()) != want {
		t.Errorf("the count reaches %d candidates, and the candidates less the %d that drop it and the %d that hand it to their sweeper are %d",
			len(balsweepShardReachingEngines()), ignoring, sweeperOnly, want)
	}
	for _, e := range balsweepShardReachingEngines() {
		if !balsweepShardsReach(e, balsweepShards) {
			t.Errorf("%s is listed among the candidates the count reaches at the default count and the flags say it does not", e.name)
		}
	}
}

// TestBalsweepStripeRowsAreTheCountsAboveTheBound holds the shard sweep on
// the candidate whose table hands the count to its sweeper alone up to a
// bound to that bound: the bound is at or above the file's default count, so
// that the default rows of that candidate are the state every count up to the
// bound builds and carry the sweeper's label, and below the sweep's largest
// count, so that the sweep has a row above it; the sweep runs that candidate
// once at the default and then at exactly the counts of the list above the
// bound, ascending; the count reaches the candidate at a count exactly when
// the count is above the bound; and a row above the bound names the count
// and the stripe count it sized, which is the count, where a row at or below
// names the sweeper. Every other candidate carries no bound and sizes no
// stripes at any count.
func TestBalsweepStripeRowsAreTheCountsAboveTheBound(t *testing.T) {
	for _, e := range balsweepEngines() {
		bound := balsweepShardsReachWritesAbove(e)
		if !balsweepSweeperOnlyShards(e) {
			if bound != 0 {
				t.Errorf("%s takes the count to its locks or drops it, and carries a bound of %d", e.name, bound)
			}
			for _, n := range balsweepShardCounts() {
				if balsweepStripesSized(e, n) || strings.Contains(balsweepShardSegment(e, n, false), "/"+balsweepStripes+"=") {
					t.Errorf("%s sizes no stripes from the count and its row at %d says it did", e.name, n)
				}
			}
			continue
		}
		if bound < balsweepShards || bound >= balsweepMaxShards {
			t.Errorf("%s reaches its writes above %d shards, and the bound has to be at or above the default of %d, so that the default rows are the sweeper's, and below the sweep's largest count of %d, so that the sweep has a row above it",
				e.name, bound, balsweepShards, balsweepMaxShards)
		}
		var above []int
		for _, n := range balsweepShardCounts() {
			if n > bound {
				above = append(above, n)
			}
			if got := balsweepShardsReach(e, n); got != (n > bound) {
				t.Errorf("the count reaches %s at %d shards (%v), and the bound is %d", e.name, n, got, bound)
			}
			seg := balsweepShardSegment(e, n, false)
			switch {
			case n > bound:
				if want := "/shards=" + strconv.Itoa(n) + "/" + balsweepStripes + "=" + strconv.Itoa(n); seg != want {
					t.Errorf("the row of %s at %d shards, above the bound of %d, says %q and should say %q", e.name, n, bound, seg, want)
				}
			default:
				if want := "/shards=" + balsweepSweeperOnly; seg != want {
					t.Errorf("the row of %s at %d shards, at or below the bound of %d, says %q and should say %q", e.name, n, bound, seg, want)
				}
			}
		}
		if want := append([]int{balsweepShards}, above...); !slices.Equal(balsweepShardCountsFor(e), want) {
			t.Errorf("the sweep runs %s at %v and should run it once at the default and at each count above %d: %v", e.name, balsweepShardCountsFor(e), bound, want)
		}
		if seg := balsweepShardSegment(e, balsweepShards, true); seg != "/shards="+strconv.Itoa(balsweepShards) {
			t.Errorf("the row of %s that sets deadlines says %q of the default count and should name it", e.name, seg)
		}
	}
}

// TestBalsweepIgnoredFieldsRunOnce holds every sweep of the suite to the
// engines package's word on which fields reach which table: a candidate whose
// table drops the shard count or hands it to its sweeper alone at the default
// count has one row in the shard sweep at that count, and the latter one more
// at each count of the sweep above its bound, and no row in the one-shard
// cell, every row of it that sets no deadline at the default names the count
// as dropped or as the sweeper's, and the TTL churn row of the latter names
// the count; a candidate whose table cannot
// be presized has one row in the growth cell and every row of it that names
// the size its store was built for names it as dropped; and no row of any
// other candidate carries any label. It is the test that would have caught
// the first two drafts, which swept one state under eight names.
func TestBalsweepIgnoredFieldsRunOnce(t *testing.T) {
	rows := func(cells []balsweepCell, engine string) []string {
		var out []string
		for _, c := range cells {
			if strings.HasPrefix(c.name, "engine="+engine+"/") || strings.Contains(c.name, "/engine="+engine+"/") {
				out = append(out, c.name)
			}
		}
		return out
	}
	labels := []string{balsweepIgnored, balsweepSweeperOnly}
	for _, e := range balsweepEngines() {
		shardRows := rows(balsweepShardCells(), e.name)
		growthRows := rows(balsweepGrowthCells(), e.name)
		oneShardRows := 0
		var every []string
		for _, l := range balsweepBenchmarks() {
			for _, name := range rows(l.cells, e.name) {
				every = append(every, name)
				if strings.Contains(name, "/hash="+balsweepOneShard) {
					oneShardRows++
				}
			}
		}
		switch {
		case balsweepIgnoresShards(e), balsweepSweeperOnlyShards(e):
			label, above := balsweepIgnored, 0
			if balsweepSweeperOnlyShards(e) {
				label = balsweepSweeperOnly
				for _, n := range balsweepShardCounts() {
					if balsweepStripesSized(e, n) {
						above++
					}
				}
			}
			if len(shardRows) != 1+above {
				t.Errorf("the count does not reach %s at the default and reaches it at %d counts of the sweep, and the sweep runs it %d times: %v", e.name, above, len(shardRows), shardRows)
			}
			if oneShardRows != 0 {
				t.Errorf("the count does not reach %s at the default and %d rows pin a shard on it", e.name, oneShardRows)
			}
			for _, name := range every {
				sweeps := strings.Contains(name, "/ttl=")
				sized := strings.Contains(name, "/"+balsweepStripes+"=")
				switch {
				case sized:
					// A sweep row above the bound, which
					// TestBalsweepStripeRowsAreTheCountsAboveTheBound holds
					// to its count; here it has only to be a row of the
					// sweep on the engine that has a bound.
					if label != balsweepSweeperOnly || !slices.Contains(shardRows, name) {
						t.Errorf("the row %q says the count sized the stripes of %s, which is not a sweep row on a table with a bound", name, e.name)
					}
				case sweeps && label == balsweepSweeperOnly:
					if strings.Contains(name, "/shards="+label) || strings.Contains(name, "/shards="+balsweepIgnored) {
						t.Errorf("%s hands the count to its sweeper, and its row %q, which sets deadlines for that sweeper, does not name the count", e.name, name)
					}
				case !strings.Contains(name, "/shards="+label):
					t.Errorf("the count does not reach %s at the default and the row %q does not say %q", e.name, name, label)
				}
				if strings.Contains(name, "/xprocs=") && !sized {
					t.Errorf("the count does not reach %s and the row %q labels it as a multiple of the processors", e.name, name)
				}
			}
		default:
			if len(shardRows) != len(balsweepShardCounts()) {
				t.Errorf("the count reaches %s and the sweep runs it %d times, not %d", e.name, len(shardRows), len(balsweepShardCounts()))
			}
			if oneShardRows != 1 {
				t.Errorf("the count reaches %s and %d rows pin a shard on it, not one", e.name, oneShardRows)
			}
			for _, name := range every {
				for _, label := range labels {
					if strings.Contains(name, "/shards="+label) {
						t.Errorf("the count reaches %s and the row %q says %q", e.name, name, label)
					}
				}
				if strings.Contains(name, "/"+balsweepStripes+"=") {
					t.Errorf("the count reaches %s at every count through its locks and the row %q says it sized the stripes", e.name, name)
				}
			}
		}
		// The size label sits at the end of some names, so every name is
		// read with a slash after it.
		named := 0
		for _, name := range every {
			if !strings.Contains(name, "/expect=") {
				continue
			}
			named++
			if says := strings.Contains(name+"/", "/expect="+balsweepIgnored+"/"); says != balsweepIgnoresExpected(e) {
				t.Errorf("the expected size reaches %s (%v) and the row %q says it is dropped (%v)", e.name, !balsweepIgnoresExpected(e), name, says)
			}
		}
		if named == 0 {
			t.Errorf("no row of %s names the size its store was built for", e.name)
		}
		switch {
		case balsweepIgnoresExpected(e):
			if len(growthRows) != 1 {
				t.Errorf("%s cannot be presized and the growth cell runs it %d times: %v", e.name, len(growthRows), growthRows)
			}
		default:
			if len(growthRows) != len(balsweepGrowthSizings(scaleKeys(balsweepGrowthKeys))) {
				t.Errorf("%s can be presized and the growth cell runs it %d times", e.name, len(growthRows))
			}
		}
	}
}

// TestBalsweepShardSweepCoversBothParameterisations holds the one list of
// shard counts to both of the design's readings: every power of two
// from the smallest to the largest, and the processor cap times every factor,
// with the factor named on exactly the counts that are one.
func TestBalsweepShardSweepCoversBothParameterisations(t *testing.T) {
	counts := balsweepShardCounts()
	if len(counts) == 0 || counts[0] != balsweepMinShards || counts[len(counts)-1] != balsweepMaxShards {
		t.Fatalf("the sweep is %v, which does not run from %d to %d", counts, balsweepMinShards, balsweepMaxShards)
	}
	for i, n := range counts {
		if n&(n-1) != 0 {
			t.Errorf("shard count %d is not a power of two", n)
		}
		if i > 0 && n != 2*counts[i-1] {
			t.Errorf("shard count %d follows %d, which is not a doubling", n, counts[i-1])
		}
	}
	for _, f := range balsweepProcFactors() {
		n := balsweepProcessors * f
		if !slices.Contains(counts, n) {
			t.Errorf("the design's second reading names %d processors times %d, which is %d shards, and the sweep does not run it", balsweepProcessors, f, n)
		}
		if got := balsweepFactorOf(n); got != f {
			t.Errorf("%d shards is the cap times %d and is labelled as times %d", n, f, got)
		}
	}
	for _, n := range counts {
		labelled := balsweepFactorOf(n) > 0
		named := n%balsweepProcessors == 0 && slices.Contains(balsweepProcFactors(), n/balsweepProcessors)
		if labelled != named {
			t.Errorf("%d shards is labelled with a factor %v and is one the design names %v", n, labelled, named)
		}
	}
	for _, c := range balsweepShardCells() {
		_, rest, _ := strings.Cut(c.name, "/shards=")
		shards, _, _ := strings.Cut(rest, "/")
		if shards == balsweepIgnored || shards == balsweepSweeperOnly {
			// The one row of an engine the count does not reach, which
			// TestBalsweepIgnoredFieldsRunOnce holds to its label.
			continue
		}
		n, err := strconv.Atoi(shards)
		if err != nil {
			t.Errorf("cell %q names no shard count", c.name)
			continue
		}
		if has := strings.Contains(c.name, "/xprocs="); has != (balsweepFactorOf(n) > 0) {
			t.Errorf("cell %q carries a factor label %v", c.name, has)
		}
	}
}

// TestBalsweepOneShardHasherPinsTheShardAlone holds the pinning hasher to
// both of its promises at every shard count the sweep runs: every key lands
// in shard zero, and every bit of the hash below the ones the shard count
// needs is the inner hasher's, so the fingerprint, the bucket and the segment
// a table reads are what they would have been.
func TestBalsweepOneShardHasherPinsTheShardAlone(t *testing.T) {
	inner := ihash.NewMaphash()
	keys := harness.Params{Keys: 4096, KeyLen: balsweepKeyLen}.KeySet()
	for _, shards := range append(balsweepShardCounts(), 1, 3, 100) {
		h := balsweepPinToOneShard(inner, shards)
		c := bits.Len(uint(max(shards, 1) - 1))
		low := ^uint64(0) >> c
		moved := 0
		for _, k := range keys {
			got, want := h.String(k), inner.String(k)
			if ihash.Shard(got, shards) != 0 {
				t.Fatalf("at %d shards key %q lands in shard %d", shards, k, ihash.Shard(got, shards))
			}
			if got&low != want&low {
				t.Fatalf("at %d shards the pinned hash of %q differs from the inner one below the top %d bits", shards, k, c)
			}
			if got != want {
				moved++
			}
			if ihash.Fingerprint(got) != ihash.Fingerprint(want) {
				t.Fatalf("at %d shards the fingerprint of %q moved", shards, k)
			}
			if h.Bytes([]byte(k)) != got {
				t.Fatalf("at %d shards the pinned hasher disagrees with itself on %q by route", shards, k)
			}
		}
		if shards > 1 && moved == 0 {
			t.Errorf("at %d shards the pinning changed no hash, so the inner hasher never used the bits the shard reads", shards)
		}
	}
}
