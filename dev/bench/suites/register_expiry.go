package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the suites that decide the two criteria about
// time: the clock a read consults (criterion 2) and how an expired entry
// is reclaimed (criterion 14). Both are cited by the engine-naming and expiry rules as B-MEM-02 and
// B-MEM-03, and each is listed by exactly one suite here, because the record's
// selection criterion for each is computed from that suite's cells and from
// nothing else.
//
// The counts are written out as the sweeps the cells package performs, and
// TestExpirySuitesStateTheirCellCounts there holds each to the cells the
// suite's match selects.
//
// What the projection charges. Each execution of a cell is charged the bench
// time and the setup allowance, and the allowance is an allowance: it is not
// what a cell's setup costs and the projection does not know what that is. A
// suite whose setups outrun the allowance is therefore not caught by the
// projection test but by the guard at run time, cell by cell, and that is by
// design, because the projection has to admit a suite before anything runs.
// It is also why the setups of these cells are timed at the registered
// keyspace before a suite is registered at it: the smoke pass scales the
// keyspace by a hundredth and passed a draft of these suites whose every cell
// then failed its own guard at full size.

// The sweep sizes of the expiry cells, each the length of a list in the cells
// package.
const (
	// expiryClockResolutions is how many clocks the clock cell sweeps: a
	// precise read per operation and the coarse clock at its default tick.
	// The two coarser ticks the sweep once carried measured the same atomic
	// load under other names, because the resolution changes what the ticker
	// writes and how a deadline is rounded and neither reaches a read; the
	// cells say so, and they are gone.
	expiryClockResolutions = 2
	// expiryClockShares is how many shares of the keys carry a deadline:
	// none, a tenth and all.
	expiryClockShares = 3
	// expiryClockUnusedCells is the one cell per engine at no keys whose
	// store has never held a deadline and whose reads consult no clock,
	// which names no resolution because none would reach the read.
	expiryClockUnusedCells = 1
	// expirySweeperEngines is the two shipped front ends the refresh cell
	// runs, one per way a shard gives an entry back.
	expirySweeperEngines = 2
	// expiryRefusalGatedCells is the refusal cell's rows on which nothing is
	// ever due and the clock is after the epoch, so a look closes the gate
	// and the refusals behind it are spared theirs: one per clock, because
	// the clock decides how long the gate holds and the cell's clock runs
	// with the wall clock so that a tick of it passes, on the shard walk
	// alone, because the strategy is consulted only by the look.
	expiryRefusalGatedCells = 2
	// expiryRefusalArmsPerStrategy is how many rows each strategy that is
	// distinct on a refusal runs: the ungated refusal, on a clock before the
	// epoch, where every refusal looks and the look is the strategy's
	// answer; and the refusal that reclaims, where every write reclaims one
	// entry through the strategy.
	expiryRefusalArmsPerStrategy = 2
)

// What one execution of a refresh cell spends waiting, written as the cell
// computes it, because an execution of such a cell spends this on the wall
// clock and no loop measures any of it.
//
// The cell writes the sample that is left to expire, waits the deadline out,
// and then watches the store give the sample's space back for as long as the
// slowest strategy needs to cover every shard: the passes that strategy needs
// at the pass interval, and half an interval for the phase the sample's
// deadline falls at. These are the constants the cells package names
// expirySweeperTTL and expirySweepInterval, and the passes expirySweeperWindow
// derives from the keyspace, the shard count and the budget;
// TestExpirySweeperCellFitsTheCellBudget there holds their sum plus the setup
// budget and a margin to the cell budget. They are restated here rather than
// read from there because the cells are a test package the registry cannot
// import.
//
// Nothing made a change to one without the other show up until
// TestTheSweeperRegistrationRestatesTheCellsOwnWait was written, which is in
// the cells package because that is the side of the comparison the registry
// cannot reach. It computes the wait from the keyspace, the shard count and
// the budget the cells hold, and fails when it is not the wait charged here.
// The passes in particular are a literal here and derived there, so the two
// disagreed as soon as either moved and the projection went stale with nothing
// to show it.
const (
	expirySweeperDeadline = time.Second
	expirySweeperInterval = 400 * time.Millisecond
	expirySweeperPasses   = 2
)

// expirySweeperWait is the deadline and the watch past it that one execution
// of one refresh cell spends waiting.
func expirySweeperWait() time.Duration {
	return expirySweeperDeadline + expirySweeperPasses*expirySweeperInterval + expirySweeperInterval/2
}

// expiryStoreEngines is how many engines of the map class are stores of the
// memory package, which is every engine with an expiry to measure. It is read
// from the engines package through the same resolution the cells use, so a
// candidate registered there is counted here without anybody editing this
// file, and the two bare structures in the class are left out as the cells
// leave them out.
func expiryStoreEngines() int {
	n := 0
	for _, f := range engines.OfClass(engines.ClassMap) {
		if _, err := harness.ExpiryEngineOf(f.Name); err == nil {
			n++
		}
	}
	return n
}

// expiryStrategies is how many reclamation strategies the refresh cells run:
// every strategy the memory package has, and the shard walk that is their
// control.
func expiryStrategies() int { return len(harness.ExpirySweepers()) }

// expiryRefusalStrategies is how many strategies the refusal cell runs, which
// is every strategy that differs from the others on a refusal and the shard
// walk. The harness asks the store which those are, and a store that cannot
// answer is a registration that cannot be right, so it fails here as a suite
// that fails its check does.
func expiryRefusalStrategies() int {
	strategies, err := harness.ExpiryRefusalSweepers()
	if err != nil {
		panic("suites: " + err.Error())
	}
	return len(strategies)
}

func registerExpiry() {
	register(Suite{
		Name: "clock",
		Description: "read cost of the clock, every store engine, none, a tenth and all keys with a deadline, " +
			"precise and at the default tick, with a store that never held a deadline as the floor",
		Package:   cellsPkg,
		Match:     "^BenchmarkExpiryClock$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     (expiryClockResolutions*expiryClockShares + expiryClockUnusedCells) * expiryStoreEngines(),
		Criteria: []int{
			2,
		},
		// the engine-naming and expiry rules's clock criterion is read nanoseconds per operation with
		// none, a tenth and all of the entries carrying a deadline, and those
		// are these cells. The design pins B-MEM-02 to that measurement
		// and to nothing else, so this suite lists it alone.
		//
		// The row at no keys is one "unused" cell per engine and one cell per
		// clock. In the unused cell the store has never held a deadline, so
		// its reads consult no clock and a resolution there would name
		// nothing the read does; a store built with expiry switched off takes
		// the same read path and is not a separate cell for the same reason.
		// In the cells that name a clock at no keys the store has held one
		// deadline and let it go before timing, because a store that has ever
		// held one consults its clock on every read from then on, and that is
		// what makes the clock one the read pays for.
		//
		// Not measured: of the engine-naming and expiry rules's four clock candidates, the coarse tick
		// (a) and the precise read (b) are the two clocks swept. Candidate
		// (c), branching on the entry's own deadline first so that a
		// persistent entry never reads a clock, is not what the shipped store
		// does and has no knob. What the store does, in memory/memory.go's
		// lookup, is branch first on whether it has ever held a deadline:
		// while it has not, it passes the table a zero instant and reads no
		// clock, and from the first deadline on it reads its clock on every
		// read before the table is asked, and the table compares the entry's
		// deadline against that instant only if the entry carries one. The
		// clock has been read by then, so a persistent entry in a store that
		// has ever held a deadline pays the read that (c) would spare it,
		// and the rows at a tenth and at all of the keys, on which (c) would
		// pay a tenth and the store pays the same, are where that shows.
		// Candidate (d), starting the ticker on the first deadline, is what
		// the shipped store does under every resolution and has no knob to
		// switch off: the "unused" cell is the store before that write and
		// the rest are the store after it, so its cost is read from those
		// rows against each other and not from a cell of its own.
		// Coarse ticks other than the default are not swept: the coarse clock
		// is one atomic load on a read whatever its tick, so a second tick is
		// the first row under another name. The bare structures in the map
		// class, sync.Map and the map under a mutex, have no expiry and are
		// not run; the cells say so under -v. The store's own documentation
		// says a negative resolution selects the precise clock where the
		// design and the record write it as zero, and the cells pass
		// what the store honours and name it "precise". Every store engine
		// runs, mem-cowsingle included, because these cells populate in
		// atomic batches, which clone that table once per batch rather than
		// once per key. The keyspace is the smaller of the two the ratio
		// sweeps use, because at the larger one the population outran the
		// setup budget on nearly every engine and the smoke pass could not
		// see it.
		Provides: []string{"B-MEM-02"},
	})
	register(Suite{
		Name: "sweeper",
		Description: "reclamation under ten thousand keys at a one second deadline with continuous refresh, " +
			"every strategy and the shard walk, and what a bounded store pays on the write it refuses, " +
			"gated, ungated and reclaiming",
		Package:   cellsPkg,
		Match:     "^BenchmarkExpiry(Sweeper|Refusal)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells: expirySweeperEngines*expiryStrategies() +
			expiryRefusalGatedCells + expiryRefusalArmsPerStrategy*expiryRefusalStrategies(),
		// The refresh cells wait and the refusal cells do not, so only the
		// refresh cells carry the wait. Charging it to all of them would
		// refuse this suite for a cost half its cells do not have, and
		// charging it to none is what put the first campaign past what this
		// suite was admitted on.
		Shapes: []Shape{{
			Cells: expirySweeperEngines * expiryStrategies(),
			Wait:  expirySweeperWait(),
		}},
		Criteria: []int{
			14,
		},
		// the engine-naming and expiry rules's sweeper criterion is a million keys at a one second
		// deadline under continuous refresh, judged on write tail latency,
		// reclamation lag, processor time and resident memory. The refresh
		// cells report all four: the tail from a sample of the writes, the lag
		// from an observer watching the physical entry count give back a
		// sample of keys left to expire, and processor and memory from the
		// runtime's own accounting. The refusal cells are the second place a
		// strategy is paid for, on a bounded store's write path, in three
		// groups of rows: the gated refusal, on which a look has found nothing
		// due and the clock decides how long the refusals behind it are spared
		// theirs, one tick of wall time on the coarse clock and until the
		// earliest deadline on the precise one, so the cell's clock runs with
		// the wall clock and the coarse row reports the ticks its loop
		// spanned; the ungated refusal, on a clock before the epoch, which the
		// plan records as costing the store its gate, where every refusal
		// looks and the look is the strategy's answer; and the refusal that
		// reclaims, where every write finds the store full and reclaims the
		// one entry it needs through the strategy. Each group runs the axes
		// that reach its code and holds the others still, and the cells say
		// which are which.
		//
		// Ten thousand keys and not a million, because one execution of one
		// cell has the cell budget, the deadline is one second of it, and the
		// watch for the sample's reclamation has to hold the strategy that
		// examines a budget of entries per shard per pass: two passes at ten
		// thousand keys over sixty-four shards, and over a hundred at a
		// million. The cells derive the watch from the keyspace, the shard
		// count, the interval and the budget, all of which the name carries,
		// and a test holds the sum to the cell budget. What is lost is the
		// per-entry memory and the lag of the strategies at scale; what is
		// kept is every difference the decision turns on, at a size where a
		// lag is a number. The refresh cells are bound by the wall clock and
		// not by the loop: each refresh execution runs from the sample's
		// write to its deadline and then for up to the window past it. The
		// projection used to charge every execution the loop and the setup
		// allowance and nothing at all for the wait, which is why the first
		// campaign ran this suite past what it was admitted on. The shape
		// above charges the wait, and charges the worst case of it, so a run
		// whose watches close as soon as the space comes back comes in under
		// its projection rather than over.
		//
		// The shard walk's lag is fixed in phase rather than drawn. The walk
		// runs on a ticker that starts at the store's first deadline, and the
		// cells write the sample that is left to expire first, so the
		// deadline falls the time to live after the ticker started; the
		// interval divides the time to live with half an interval over, so
		// the deadline falls halfway between two passes, and the cell reports
		// that phase beside the lag. A strategy that wakes for the deadlines
		// it holds is not bound by the phase and its lag is its own.
		//
		// Not measured: of the engine-naming and expiry rules's six sweeper candidates, the incremental
		// walk (a), the timing wheel (b) and the heap (c) are three of the
		// four strategies the memory package names, and they run here against
		// the shard walk the tables have always done. The fourth, "lazy", is
		// half of candidate (d), which the record writes as lazy on access
		// plus opportunistic on write. The package's lazy is the on-access
		// half alone: it files nothing, starts nothing, and an expired entry's
		// slot is given back only when the same key is written again, when a
		// bound's refusal walks the shard for it, or when Sweep is called by
		// hand. The opportunistic half, a write giving back expired entries
		// beside the one it is aimed at, is not implemented and has no knob,
		// so the "lazy" row measures the on-access half and not (d) as the
		// record states it; a decision that rests on (d) needs the other half
		// first. Batched per-shard cleanup cloning once per batch (e), the
		// candidate the record provisionally assigns to the copy-on-write
		// engine, and the hybrid wheel with an opportunistic sweep (f) have no
		// knob in the memory package and are measured nowhere; a decision
		// that rests on either needs the knob first. The refresh cells run
		// the two shipped
		// engines and not the fourteen candidates, because a strategy lives in
		// the front end and the two front ends are the two ways a shard gives
		// an entry back. The write tail the refresh cells report is the tail
		// of one goroutine that nothing contends with for a shard: what a
		// writer pays while a pass holds its shard's lock, which is what a
		// bounded store's tail usually asks about, is not measured here. The
		// refusal cells run the balanced engine alone, where the plan's own
		// measurement was taken, and do not run lazy reclamation, because a
		// strategy that reclaims nothing of its own accord is told nothing
		// and a refusal walks the shard for it exactly as it does with no
		// strategy: the harness asks the store which strategies those are.
		// The refusal that reclaims runs on the precise clock and at a budget
		// of one, so that every write is the refusal the arm is named for;
		// what a bounded store under churn pays at its default budget, where
		// most writes are admitted into the room a previous refusal made, is
		// the admitted write the ratio suites price plus this number spread
		// over the budget, and is not a cell. The stale-event correctness the
		// criterion also names is fuzzed and not benchmarked, and is not
		// here.
		Provides: []string{"B-MEM-03"},
	})
}
