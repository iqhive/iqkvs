package suites

import "github.com/iqhive/iqkvs/dev/bench/harness"

// This file registers the three calibration suites of the read-mostly side:
// shard sizing, the control-byte probe and ordered scan, which the
// design pins to B-RM-09, B-RM-10 and B-RM-11 and the registry file
// says are each a suite of their own. Their cells are in the cells package's
// rmsweep file, and TestRMSweepSuitesStateTheirCellCounts there holds each
// registration to the cells its families build and to no cell of another
// family.
//
// Shard sizing is the design's grid, five occupancies by seven shard
// counts, on the two directory kinds, which are the two the occupancy
// reaches; every other kind refuses the field, and a test in the cells file
// holds that from the outside. It is three families rather than one because
// the record's rule wants a write tail and a read median per configuration,
// and the write tail is two tails and not one. The overwrite family times
// each write on its own and reports the tail of an overwrite on a stable key
// set, and asserts that no directory widened while the timer ran, so the
// tail it reports is the steady state's and by construction leaves out the
// widening. The widening family is the tail that contains it: a plan of
// fresh inserts, half as many again as the store holds, that carries every
// shard across exactly one widening, timed write by write, with the store
// rebuilt outside the timer between plans so that every plan crosses the
// same widening from the same built store, and the widening count asserted
// from the store's own counter rather than assumed; the cells file says how
// the plan is sized and why it runs only where a shard holds enough for its
// count to be certain, is within one doubling of a widening, and copies no
// more through its inserts' segment clones than one execution of a cell may
// hold, which cuts the top of the occupancy list on one shard. The read
// family reports a read alone, whose mean is what the record takes as its
// median, in the way the hash encoding takes the median across the suite's samples of
// each cell's mean. All three report the store's own index bytes, which is
// the directory alone on the map-segment kind and the directory plus the
// segments' control groups on the swiss-segment kind, and the cells file
// says why the map row's figure is the directory both kinds were built with.
//
// The sweep runs at twenty thousand keys, which is what the setup budget
// affords, and at that count the occupancy is inert in part of the grid: a
// shard presized for fewer entries than one segment's worth is built with
// one segment sized for what it expects, whatever the occupancy, so every
// occupancy at or above the shard's expected count builds the same store.
// The overwrite and read families run those configurations as one row per
// kind and shard count, named for the range of occupancies it stands for,
// rather than as one state under several names, and a test in the cells file
// holds each range to the store's own index accounting. The widening family
// names every row for one occupancy and none for a range, because what the
// occupancy stops changing at those configurations is the store the shard is
// built as, and not the point at which it widens: the directory widens on
// the insert that takes a shard past its segment count times the occupancy,
// so a one-segment shard built the same way at every occupancy of a range
// still widens at each of them at a different count. The plan carries such a
// shard past the lowest occupancy of its range wherever that occupancy is
// within one doubling of the presize; at the higher occupancies of the range
// the capacity is that occupancy itself, each is at least double the lowest
// in the design's list, and the plan stops short of it at this key
// count, so the range's lowest occupancy is a widening row at the shard
// counts where it is within reach and the rest of the range has none. One
// test in the cells file holds the two families' lists to that shape, and
// another holds every configuration of the grid, run or not, to the room a
// probe of the real store has before it widens, so neither claim is
// repeated from this comment. The widening rows report, beside their tail, the
// percentile their widenings sit at when they are the plan's slowest inserts
// and the latency at that rank, which is how a reader tells which of the
// tail's percentiles can hold one. The lists are still the design's,
// and the top of the design's sweep, a million keys with every shard
// holding thousands of entries, is not run.
//
// The probe suite is the end-to-end half of B-RM-10 and there is no isolated
// half, because memory/internal/swiss has one probe form, the word-at-a-time
// one, and the vector form the design names is not built: no build
// tag selects one and the fuzz target the design names for the two
// forms' equivalence does not exist. The probe itself is unexported inside
// an internal package the development module cannot import, so a cell that
// times it alone belongs beside it in that package. What is registered is a
// read through the whole store on the two kinds whose tables probe with that
// form, at a hit and at a miss and at two key counts, beside each kind's map
// twin, which reads through the runtime's own map probe; on this toolchain
// that probe is a compiler intrinsic vectorised on amd64, which is the
// nearest thing to the other half that exists, and each row names the probe
// it ran through. When the vector form is built its cells are these under a
// build tag, in the way the unsafe suite of criterion 1 is registered,
// and a second registration with the tag lists this identifier beside this
// one. The decision the record can make today, that the vector form stays
// unbuilt and so opt-in by absence, rests on these rows.
//
// Ordered scan is two families on the arena kind, which is the one kind
// that honours the option; every other refuses it, and a test in the cells
// file holds that. The write family times each write and reports the tail,
// one row per write class: the overwrite the option leaves alone, the insert
// it adds a search and a splice to, and the delete it adds a filter to,
// because an insert and a delete take different added paths under the option
// and a ring that held both would report neither's tail; each row checks the
// store's class counters so that it is one class and not a blend, and the
// insert and delete rows keep the store at the size they name with an
// untimed companion write the cells file describes. The walk family is the
// record's scan throughput: a full ordered walk of every key as the
// reference, through the store's merge of its sorted runs with the option on
// and through a caller's full walk and sort with it off, which is what the
// design's first alternative costs; and beside it a limited ordered
// scan from a start, with the option on, named for the start's rank as a
// fraction of the store and for the limit, which is the balanced half's so
// that the two halves read against each other. The third round had no range
// row, on the argument that the front end applies a start as a filter over
// the table's whole walk rather than seeking to it and so the limit changes
// nothing; the front end's visitor does filter, and on an ascending scan it
// also stops once it holds the limit, which its own comment calls the point
// of paying on every write, so a limited scan from a start costs the walk up
// to the start's rank plus the limit and is an operation of its own. Every
// walk row enumerates keys and not values, and under the copying build the
// suite runs, since it names no build tag, the arena engine still copies
// both the key and the value of every entry a walk visits into a string of
// its own, so a row is the walk plus those two copies per entry and the
// version token the front end allocates for every entry it yields, keys or
// values alike; the keys-only enumeration spares the front end's second
// copy of the value alone, and the unsafe build, which no suite of this file
// runs, is where the copies go away and the token does not; the cells
// file's header says the same. The
// on rows also run through two views: the live table, and a snapshot of it
// taken through a consistent enumeration, which the front end serves from
// the table's snapshot; on the arena kind the table's live walk and the
// snapshot's walk hand the same merge the generations each holds, one load
// per shard taken during the walk or before it, so the snapshot row measures
// the snapshot's collection and release beside that merge. The
// design's second alternative claims ordered scans and snapshot
// iteration are free at read time, one claim per view, and the on rows are
// one per claim. The off setting has no snapshot row: with the option off
// both views are one function over the shards' generations with the
// caller's sort on top, and that row is the one that paid for the range row.
// Each walk row also samples the live heap around its population and reports
// the bytes per entry, which the second round had a family of its own for,
// with a read as its timed loop; the cells file says why a read on the option
// is the loop that could go: a lookup is not among the sites the option adds
// to the arena package, which that package counts from its own source with a
// test. Beside the heap sample is the store's own accounting, which sums its
// index and its arena and nothing for the ordered run, and a column that
// reports the run at the arena package's figure of four bytes per entry the
// index names, so that what the store holds under the option is in the table
// rather than in a sentence; a test in the cells file holds that the store's
// figure is the same with the option on and off over one population under
// one hash. The off rows exist so that
// what a store pays with the option off is measured beside the on rows rather
// than assumed; what no row can show is what the store paid before the option
// existed, and the arena package's own source-counting test is what holds
// that.
//
// Every cell runs on one goroutine, so nothing here names harness.MaxProcs.
//
// Every package-level identifier here begins with "rmsweep", the group key
// of the cells these suites run.

// The sweep sizes of the rmsweep families, which
// TestRMSweepSuitesStateTheirCellCounts in the cells package holds this file
// to at the full key count.
//
// The shard-sizing rows are the grid with its inert occupancies collapsed,
// per kind: at one shard and at sixteen every occupancy is a row of its own,
// which is five each; at sixty-four shards the three largest occupancies are
// one row, which is three rows; at a hundred and twenty-eight the four
// largest are one, which is two; and at the three largest shard counts all
// five are one, which is one row each. The widening rows are the
// configurations within one doubling of a widening whose shards hold enough
// entries for the plan's count to be certain and whose plan the cell budget
// holds, per kind: the four smallest occupancies at one shard, where the
// largest is cut by the budget, the four smallest at sixteen, the three
// smallest at sixty-four and the two smallest at a hundred and twenty-eight.
// Both counts are
// literals rather than arithmetic over the cells package because the collapse
// and the reach are facts about the memory package's presize that the cells
// file holds with tests and this package cannot see. The remaining sizes are
// the lengths of lists in the cells file: the directory kinds, the families
// that run the collapsed grid, the engines, key counts and hit rates of the
// probe family, the option's two settings, the three write classes of the
// ordered write family and the two views of the walk family. The walk
// family's rows are the whole walk with the option off through the live view
// alone, the whole walk with it on through both views, and the one range
// row, with it on; the comment above says why the off setting has one view.
const (
	rmsweepShardRows       = 5 + 5 + 3 + 2 + 1 + 1 + 1
	rmsweepWideningRows    = 4 + 4 + 3 + 2
	rmsweepDirectoryKinds  = 2
	rmsweepShardFamilies   = 2
	rmsweepProbeEngines    = 4
	rmsweepProbeKeyCounts  = 2
	rmsweepProbeHitRates   = 2
	rmsweepOrderedOptions  = 2
	rmsweepOrderedWrites   = 3
	rmsweepOrderedViews    = 2
	rmsweepOrderedOffWalks = 1
	rmsweepOrderedOnWalks  = rmsweepOrderedViews
	rmsweepOrderedRanges   = 1
)

func registerRmsweep() {
	register(Suite{
		Name: "rmshards",
		Description: "shard sizing on the two directory kinds: the design's grid of segment occupancy " +
			"by shard count with its inert occupancies collapsed, an overwrite's tail timed write by write, " +
			"an insert plan's tail that crosses exactly one widening per shard with the percentile the " +
			"widenings sit at, and a read alone per configuration, each with the store's own index bytes, " +
			"at the key count the setup budget affords",
		Package:   cellsPkg,
		Match:     "^BenchmarkRMSweepShard(Write|Widening|Read)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The collapsed grid once per family, and the widening rows once,
		// over the two directory kinds.
		Cells: rmsweepDirectoryKinds * (rmsweepShardFamilies*rmsweepShardRows + rmsweepWideningRows),
		Criteria: []int{
			5,
		},
		// The record's rule is the minimiser of write p99 times directory
		// bytes with read p50 within two per cent of the best, and all three
		// are columns of these cells: the tail from the overwrite family and
		// the tail that contains the widening from the widening family, the
		// read from the read family, and the index bytes from any. The
		// design pins the sweep to this identifier and this is the
		// suite that runs it.
		Provides: []string{"B-RM-09"},
	})
	register(Suite{
		Name: "rmprobe",
		Description: "the control-byte probe end to end: a read through the store on the two kinds whose tables " +
			"probe with the swiss package's word-at-a-time form and on their map twins, at a hit and at a miss, " +
			"resident in cache and at the count the budget affords; the vector form is not built and the probe " +
			"alone belongs beside it in the swiss package, as register_rmsweep.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkRMSweepProbe$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// Every probe engine at each key count and each hit rate.
		Cells: rmsweepProbeEngines * rmsweepProbeKeyCounts * rmsweepProbeHitRates,
		Criteria: []int{
			8,
		},
		// The record's rule is opt-in unless the vector form wins, and the
		// win is computed end to end from these rows against the same rows
		// under the vector build, which does not exist yet. Until it does the
		// record decides that the form stays unbuilt, and that decision rests
		// on what these rows record: the word-at-a-time form's read, and the
		// runtime's vectorised map probe beside it as the nearest control.
		Provides: []string{"B-RM-10"},
	})
	register(Suite{
		Name: "rmordered",
		Description: "ordered scan on the arena kind with the option off and on: the write tail per write class " +
			"with the insert and the delete as rows of their own; a full ordered walk of every key as the " +
			"reference, through the store's merge when on, through the live table and a snapshot of it, " +
			"and through a caller's full walk and sort when off; and a limited scan from a start at a " +
			"stated rank when on, which the front end filters to and stops after, with bytes per entry " +
			"sampled around the population beside the store's own figure and the ordered run it omits",
		Package:   cellsPkg,
		Match:     "^BenchmarkRMSweepOrdered(Write|Walk)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The write family over the option's settings and the write classes,
		// and the walk family's whole walks per setting and its range row,
		// its route being one per setting.
		Cells: rmsweepOrderedOptions*rmsweepOrderedWrites + rmsweepOrderedOffWalks + rmsweepOrderedOnWalks + rmsweepOrderedRanges,
		Criteria: []int{
			15,
		},
		// The record's rule names write p99 and bytes per entry with the
		// option on against off, and ordered range scan throughput, and each
		// is a column of a family here: the tail from the write family, and
		// the bytes and the throughput from the walk family, the last from
		// the range row with the whole walk beside it as its reference. The
		// design pins the read-mostly half of the measurement to this
		// identifier; the balanced half is B-BAL-10, which no cell here runs,
		// because the balanced engines refuse the option.
		Provides: []string{"B-RM-11"},
	})
}
