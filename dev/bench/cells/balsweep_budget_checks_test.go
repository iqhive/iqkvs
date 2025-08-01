package cells

import (
	"context"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// TestBalsweepResidueIsolatesTheStore holds the tombstone cell's reading of
// the residue, on every candidate, to the two things it rests on: two stores
// of one configuration populated alike and read the way the cell reads a
// churned store against its control differ by less than
// [balsweepResidueTolerance] an entry, which the second draft failed on every
// engine and on every attempt; and a store churned through the ring for
// longer than the window fills and then read against its control reads no
// smaller than the control, so that a residue the cell reports is what the
// churn left and not the sign the reading gave it. Each is held over the
// attempts [balsweepResidueAttempts] allows, for the reason given there.
//
// Each attempt renders its own key set and hands it to the reading and to
// nothing else, the way a cell does: with the keys referenced by the test's
// own frame through the readings, the reading would agree whether or not it
// held the keys itself, and the test would pass on the second draft, which
// is what it exists to fail on.
func TestBalsweepResidueIsolatesTheStore(t *testing.T) {
	const keys, writes = balsweepResidueTestKeys, 8192
	p := harness.Params{Keys: keys, KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen}
	values := p.Values()
	ctx := context.Background()
	for _, e := range balsweepEngines() {
		t.Run(e.name, func(t *testing.T) {
			cfg := balsweepConfig{engine: e, expected: keys, shards: balsweepShardsFor(e, balsweepShards), hasher: ihash.NewMaphash()}
			build := func(ks []string) *memory.Balanced {
				s, err := balsweepBuild(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := balsweepPopulate(s, ks, values[0]); err != nil {
					t.Fatal(err)
				}
				return s
			}
			alike := func() balsweepResidue {
				ks := p.KeySet()
				s := build(ks)
				return balsweepMeasureResidue(t, cfg, &s, &balsweepChurn{window: balsweepTombstoneWindow, values: values}, ks, p, values[0])
			}
			if !balsweepReadingsAgree(t, "alike", alike, func(r balsweepResidue) bool { return math.Abs(r.residue) <= balsweepResidueTolerance }) {
				t.Errorf("two %s stores populated alike never read within %.0f bytes a live entry of each other in %d attempts, so the reading charges one of them for what both hold",
					e.name, balsweepResidueTolerance, balsweepResidueAttempts)
			}
			churned := func() balsweepResidue {
				ks := p.KeySet()
				s := build(ks)
				churn := &balsweepChurn{ring: balsweepRingKeys(p), window: balsweepTombstoneWindow, values: values}
				for range writes {
					if err := churn.do(ctx, s); err != nil {
						t.Fatal(err)
					}
				}
				if churn.tail == 0 || churn.live() < balsweepTombstoneWindow {
					t.Fatalf("after %d writes the churn had inserted %d and deleted %d, which is not a churn through a window of %d",
						writes, churn.head, churn.tail, balsweepTombstoneWindow)
				}
				return balsweepMeasureResidue(t, cfg, &s, churn, ks, p, values[0])
			}
			if !balsweepReadingsAgree(t, "churned", churned, func(r balsweepResidue) bool { return r.residue >= -balsweepResidueTolerance }) {
				t.Errorf("a churned %s store read smaller than its control by more than %.0f bytes a live entry on each of %d attempts, so the churn left less than nothing",
					e.name, balsweepResidueTolerance, balsweepResidueAttempts)
			}
		})
	}
	runtime.KeepAlive(values)
}

// TestBalsweepConsecutiveValuesDiffer holds the value the overwrite row hands
// a key to the promise that two consecutive writes to one key never carry the
// same bytes, over more visits than the ring has entries, so that the arena
// kind cannot file an overwrite as a metadata change.
func TestBalsweepConsecutiveValuesDiffer(t *testing.T) {
	values := harness.Params{ValueLen: balsweepValueLen}.Values()
	visits := make([]uint32, 1)
	last := values[0]
	for i := range 3 * len(values) {
		v := balsweepNextValue(values, visits, 0)
		if string(v) == string(last) {
			t.Fatalf("visit %d handed the key the bytes it already held", i)
		}
		last = v
	}
}

// TestBalsweepOrderedRowsNameTheirFrontEnd holds the ordered pair to the
// fact its names rest on: the engines package serves the ordered kind through
// the read-mostly front end, so a row of it through the balanced one has to
// say so or be read as the other.
func TestBalsweepOrderedRowsNameTheirFrontEnd(t *testing.T) {
	e := balsweepOrderedKind()
	f, ok := engines.Lookup(e.name)
	if !ok {
		t.Fatalf("%s is not registered in the engines package", e.name)
	}
	if !f.Snapshots {
		t.Errorf("%s is served through the balanced front end everywhere, so the front label on its ordered rows names nothing", e.name)
	}
	if (memory.Config{Engine: e.kind, OrderedScan: true}).Validate(memory.EngineStriped) != nil {
		t.Errorf("%s refuses the ordered scan through the balanced front end", e.name)
	}
	for _, c := range balsweepOrderedCells() {
		if !strings.Contains(c.name, "/front="+balsweepOrderedFront+"/") {
			t.Errorf("cell %q does not name its front end", c.name)
		}
	}
}

// TestBalsweepTailMinSamplesIsTheLeast holds [balsweepTailMinSamples] to the
// harness's percentile arithmetic: over one sample fewer, the highest
// percentile a tail reports is the largest sample, and over the minimum it
// is a sample below the largest, so the minimum is the least count at which
// that percentile is a rank of its own.
func TestBalsweepTailMinSamplesIsTheLeast(t *testing.T) {
	ascending := func(n int) *harness.ExpiryLatencies {
		r := harness.ExpiryLatencyRing(n)
		for i := range n {
			r.Add(int64(i + 1))
		}
		return r
	}
	ps := balsweepTailPercentiles()
	top := ps[len(ps)-1]
	under := balsweepTailMinSamples - 1
	if got := ascending(under).Percentiles(top)[0]; got != int64(under) {
		t.Errorf("over %d samples the p%v is %d and not the largest sample, %d, so the minimum is set above the least", under, top, got, under)
	}
	if got := ascending(balsweepTailMinSamples).Percentiles(top)[0]; got >= int64(balsweepTailMinSamples) {
		t.Errorf("over %d samples the p%v is the largest sample, so the minimum is set below the least", balsweepTailMinSamples, top)
	}
}

// TestBalsweepTailsReachTheirFloorInsideTheLoop holds every tail these cells
// report to the loop its suite registers, and is the test the first
// campaign's failure would have ended in.
//
// A tail reaches [balsweepTailMinSamples] only once its cell has made the
// operations its shape asks of it, which is what the density, the ratio and
// the floor decide between them, and a cell makes operations only for as long
// as its loop: so the densities and the floor cannot be read on their own,
// and neither can the registered loops. This walks every shape, asks each for
// the operations its tail needs and for the operations its goroutines reach
// inside its loop at [balsweepTailOpCeiling], and fails when a shape needs
// more than it reaches. A denser sample of one kind of operation, a longer
// ratio, a higher floor or a shorter loop each fails here, naming the shape,
// rather than in a campaign under a row's own check.
func TestBalsweepTailsReachTheirFloorInsideTheLoop(t *testing.T) {
	shapes := balsweepTailShapes()
	if len(shapes) == 0 {
		t.Fatal("no cell of the suite reports a tail, and every family here does")
	}
	for _, sh := range shapes {
		need, reach := sh.opsForFloor(), sh.reach()
		if need > reach {
			t.Errorf("the %s tail of %s times one operation in %d of the %d in every %d, so it needs %d operations for %d samples, "+
				"and its %d goroutines reach %d inside the %v the %s suite registers at %v an operation",
				sh.tail, sh.cell, sh.every, sh.kind, sh.period, need, balsweepTailMinSamples,
				sh.workers, reach, balsweepLoopOf(sh.suite), sh.suite, balsweepTailOpCeiling)
		}
	}
}

// TestBalsweepFloorAndCeilingBracketTheSameCost holds [balsweepFreshFloor]
// and [balsweepTailOpCeiling] to the one quantity they are the two ends of,
// which is what one operation of these cells costs.
//
// The floor is that cost in wall time across the goroutines and the ceiling
// is the same cost as the goroutine that makes it sees it, so the ceiling
// spread over [balsweepProcessors] is the floor's quantity and has to be
// above the floor. A pair that crossed would have the fresh-key rows sizing
// their pool for one cost and their loop for a smaller one, and those rows
// rest on both at once. Neither figure is measured, so this and the loop
// check are the whole of what the package holds them to; what a wrong figure
// costs is caught by the rows themselves, the pool check on the floor and the
// tail check on the ceiling, and register_balsweep.go records both.
func TestBalsweepFloorAndCeilingBracketTheSameCost(t *testing.T) {
	spread := balsweepTailOpCeiling / balsweepProcessors
	if spread <= balsweepFreshFloor {
		t.Errorf("one operation is taken to cost its goroutine at most %v, which across %d goroutines is %v of wall time, and the pool is sized from a floor of %v on that same wall time; "+
			"the two assumptions have crossed, so lower the floor or raise the ceiling",
			balsweepTailOpCeiling, balsweepProcessors, spread, balsweepFreshFloor)
	}
}

// TestBalsweepFreshDeleteSetupFitsTheSetupBudget times the heaviest setup of
// the fresh-key family on every candidate and holds it to the guard the
// harness puts on a setup the iteration ramp repeats.
//
// It is what relates the three figures the fresh-key rows are sized between.
// The loop the suite registers is bounded from below by the operations both
// tails need and from above by this setup, because the pool grows with the
// loop and the delete row populates every key of it, so the loop is the one
// lever left against a slower machine and this is what says how far it can be
// moved. The guard would catch a breach in a campaign, on the candidate that
// breached it and after the suite had started; this catches it before one,
// on every candidate, and logs what each setup took beside the budget so that
// a reader lengthening the loop can see what is left.
func TestBalsweepFreshDeleteSetupFitsTheSetupBudget(t *testing.T) {
	if cellsRaceDetector || testing.CoverMode() != "" {
		t.Skip("the setup budget is a statement about the plain build the campaign runs; the race detector and a coverage build instrument every operation the population makes, and the guard in harness.Setup holds the budget at run time")
	}
	loop := balsweepLoopOf(balsweepFreshSuite)
	timed := 0
	for _, c := range balsweepFreshConfigs() {
		if c.params.Write != harness.Delete {
			continue
		}
		timed++
		p := c.params
		start := time.Now()
		s, err := balsweepBuild(balsweepConfig{
			engine:   c.engine,
			expected: balsweepExpectedFor(c.engine, c.expected()),
			shards:   balsweepShardsFor(c.engine, c.shards),
		})
		if err != nil {
			t.Fatal(err)
		}
		values := p.Values()
		if err := balsweepPopulate(s, p.KeySet(), values[0]); err != nil {
			t.Fatal(err)
		}
		if err := balsweepPopulate(s, balsweepPoolKeys(p, c.pool), values[0]); err != nil {
			t.Fatal(err)
		}
		took := time.Since(start)
		balsweepClose(t, s)
		t.Logf("the %s delete row builds a store, populates %d keys and populates a pool of %d in %v of the %v a setup the ramp repeats is allowed",
			c.engine.name, p.Keys, c.pool, took.Round(time.Millisecond), harness.SetupBudget)
		if took > harness.SetupBudget {
			t.Errorf("the %s delete row's setup took %v, over the %v a setup the ramp repeats is allowed, at a pool of %d keys sized for the %v loop the %s suite registers; "+
				"shorten that loop, which shortens the pool by the same factor, or populate faster",
				c.engine.name, took.Round(time.Millisecond), harness.SetupBudget, c.pool, loop, balsweepFreshSuite)
		}
	}
	if timed == 0 {
		t.Fatalf("no row of the %s suite deletes, and the delete row is the setup its loop is sized against", balsweepFreshSuite)
	}
}

// TestBalsweepNeitherTailIsTheScarcerSample holds the two densities to
// [balsweepRatio] through the cells that read them: on every cell reporting
// both tails of a mixed period, neither tail asks its run for more operations
// than the other, so the run that ends a ramp either reports both or is short
// for the one reason its check names.
//
// The first campaign's fresh-key rows failed because the write tail, standing
// on the one write of each period at a sparse density, asked more of a run
// than the read tail standing on the ten reads; a density that made the read
// tail the scarcer of the two would put the same failure under the other
// name. [TestBalsweepTailsReachTheirFloorInsideTheLoop] holds both to the
// loop, and this holds them to each other, so that a change to either density
// alone cannot pass by moving the shortfall across.
func TestBalsweepNeitherTailIsTheScarcerSample(t *testing.T) {
	reads := make(map[string]balsweepTailShape)
	writes := make(map[string]balsweepTailShape)
	for _, sh := range balsweepTailShapes() {
		if sh.period == 1 {
			continue
		}
		switch sh.tail {
		case "read":
			reads[sh.cell] = sh
		case "write":
			writes[sh.cell] = sh
		}
	}
	if len(reads) == 0 || len(writes) == 0 {
		t.Fatal("no cell of the suite reports both tails of a mixed period, and every parallel family here does")
	}
	for cell, r := range reads {
		w, ok := writes[cell]
		if !ok {
			t.Errorf("%s reports a read tail and no write tail", cell)
			continue
		}
		if r.opsForFloor() != w.opsForFloor() {
			t.Errorf("on %s a read tail timing one read in %d of the %d in every %d reaches %d samples over %d operations, "+
				"and a write tail timing one write in %d of the %d reaches them over %d, so the scarcer of the two is what a run runs short on",
				cell, r.every, r.kind, r.period, balsweepTailMinSamples, r.opsForFloor(), w.every, w.kind, w.opsForFloor())
		}
	}
}

// TestBalsweepParallelRowsNameWhatTheyBuild holds every parallel row's name
// to the configuration behind it: the size its store is built for is the
// populated keys, and the pool as well on the delete row alone; the
// goroutine count is the processors on every row but the TTL churn row,
// where it is one fewer, and that row is the only one that sets a deadline;
// every row that draws on a pool draws on the one its suite's loop needs,
// and no other row draws on one; and the TTL churn row's loop covers the
// window it requires reclamation within at least twice over, so that the
// check arms on the run that ends the ramp and the churn runs for most of
// the loop.
func TestBalsweepParallelRowsNameWhatTheyBuild(t *testing.T) {
	window := balsweepReclaimWindow(balsweepTTL, balsweepSweepInterval)
	for _, c := range balsweepParallelConfigs() {
		name := c.name() + "/"
		if want := "/expect=" + balsweepExpectLabel(c.engine, c.expected()) + "/"; !strings.Contains(name, want) {
			t.Errorf("row %q does not name the size %d its store is built for", c.name(), c.expected())
		}
		built := c.params.Keys
		if c.params.Write == harness.Delete {
			built += c.pool
		}
		if c.expected() != built {
			t.Errorf("row %q is built for %d keys, and its populated keys with, on a delete, its pool are %d", c.name(), c.expected(), built)
		}
		if !strings.Contains(name, "/p="+strconv.Itoa(c.workers())+"/") {
			t.Errorf("row %q does not name the %d goroutines it runs", c.name(), c.workers())
		}
		switch {
		case c.sweeps():
			if c.workers() != balsweepTTLWorkers || c.suite != balsweepTTLSuite || c.params.Write != balsweepTTLChurn {
				t.Errorf("row %q sets a deadline and is not the TTL churn row on %d goroutines in the %s suite", c.name(), balsweepTTLWorkers, balsweepTTLSuite)
			}
			if loop := c.loop(); loop < 2*window {
				t.Errorf("the TTL churn row runs for %v and requires reclamation within %v, which its loop does not cover twice over", loop, window)
			}
		default:
			if c.workers() != balsweepProcessors {
				t.Errorf("row %q sets no deadline and runs %d goroutines rather than one per processor", c.name(), c.workers())
			}
			if c.params.Write == balsweepTTLChurn {
				t.Errorf("row %q is a TTL churn that sets no deadline", c.name())
			}
		}
		fresh := c.params.Write == harness.Insert || c.params.Write == harness.Delete || c.params.Write == balsweepTTLChurn
		if fresh != (c.pool > 0) {
			t.Errorf("row %q has a pool of %d for a write class that needs one: %v", c.name(), c.pool, fresh)
		}
		if c.pool > 0 && c.pool != balsweepPoolFor(c.loop()) {
			t.Errorf("row %q draws on a pool of %d and its suite's loop of %v needs %d", c.name(), c.pool, c.loop(), balsweepPoolFor(c.loop()))
		}
	}
}
