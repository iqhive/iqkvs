package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the three suites for the criteria about what a
// caller pays for asking for more than one thing at a time, and what the store
// charges on every call: the batched read of criterion 13 (B-MEM-10), the
// write coalescing of criterion 33 (B-MEM-07) and the context check of
// criterion 4 (B-MEM-09). Each identifier is listed by exactly one suite
// here, because the record's selection criterion is computed from that suite's
// cells and from nothing else.
//
// Every suite runs the two shipped front ends and not the fourteen candidate
// kinds, because each thing measured lives in the front end and not in the
// table: the phased read is memory/getmany.go over any table, the merge
// happens in the queue before a write reaches any table, and the check is the
// first thing every operation does. The two front ends are the two ends of what
// a table can do to each number, a read of a shard nobody locks against one
// under a read lock and a clone of a shard against a write in place, and a
// column per candidate would be thirteen more readings of the same front-end
// code over tables the decision does not vary.
//
// Every cell runs on one goroutine, so nothing here names harness.MaxProcs. The
// batched read's overlap of misses is a property of one core's outstanding
// loads, the burst is one caller's writes with the writer's own drain goroutine
// beside it, and the check is a load on the calling goroutine; a second reader
// would add contention in the table to numbers that are meant to be the front
// end's. The runner still passes the cap as -cpu, and the names carry the
// suffix go test adds for it.
//
// Each suite's registration says what the design's line for it asks,
// which of that it runs, and what it does not run and why, so that a record
// built on the suite says what regime it was measured in rather than
// inheriting the design's by the identifier alone.
//
// The counts are written out as the sweeps the cells package performs, each
// the length of a list there, and TestBatchSuitesStateTheCellsTheyRun there
// holds each suite to the cells its match selects. The front end count is a
// literal rather than a count over the engines package, because which two
// engines are the shipped front ends is a fact the cells file states and holds
// with a test of its own, and no sweep in the engines package names them apart
// from the candidates.

// The sweep sizes of the batch cells, each the length of a list in the cells
// package's batch file.
const (
	// batchFrontEnds is the two shipped front ends, read-mostly and balanced,
	// under the names the sweeps use for them.
	batchFrontEnds = 2
	// batchStoreSizes is the two store sizes the batched read runs at, ten
	// thousand keys at the default shard count and a hundred thousand at a
	// shard count raised with the key count, for the reason the cells file
	// gives.
	//
	// The campaign runs both, and the smaller is the largest cut this round
	// found and did not make. The design's line for this suite names a
	// hundred thousand, a million and ten million entries and no count below
	// them, and the criterion's throughput clause names ten million, so of the
	// counts in play the sweep reaches one and it is the larger of the two
	// built here; the smaller is run beside it so that each row has a
	// neighbour at the count every other component suite uses, which is a
	// comparison a reader makes rather than a figure any criterion is computed
	// from. Taking it off the campaign is a narrower match below and half the
	// count beside it, and it is not made because
	// TestBatchSuitesStateTheCellsTheyRun in the cells package requires this
	// suite's match to select every cell this family builds, so the cut is a
	// change on both sides and the second side is not this file. What it is
	// worth to the campaign is in `iqkvs-bench budget`.
	batchStoreSizes = 2
	// batchHitRates is every key present, every other key absent, and every
	// key absent.
	batchHitRates = 3
	// batchLengths is how many keys one call reads, which is the
	// design's own list for the suite: one, a handful, the batch the
	// record's criterion names, a page of keys, and the largest it names,
	// where the results a call builds outgrow a core's first-level cache.
	batchLengths = 5
	// batchArms is the store's batched read and a loop of its single read.
	batchArms = 2
	// batchBurstShapes is a burst that rewrites one key and a burst of
	// distinct keys.
	batchBurstShapes = 2
	// batchBurstSizes is a burst the queue absorbs whole and one longer than
	// the queue.
	batchBurstSizes = 2
	// batchWriterModes is the synchronous write as the control, the managed
	// writer with the merge off, and the managed writer with it on.
	batchWriterModes = 3
	// batchContexts is a background context, one with a distant deadline, and
	// a cancelled one. The check family runs each once with no store, and the
	// store family runs each through both front ends with the check on and
	// off.
	batchContexts = 3
	// batchChecks is the store's check on and off.
	batchChecks = 2
)

func registerBatch() {
	register(Suite{
		Name: "getmany",
		Description: "the batched read against a loop of single reads, both shipped front ends, at ten thousand and a " +
			"hundred thousand keys, at the design's five batch lengths from one to a thousand and twenty-four, " +
			"which are not the record's own one, ten, a hundred and a thousand, from every key present to none; the " +
			"design's million and ten million entries are not run, because " +
			"the single write, the one of the store's five ways in that the cells populate through, is held to the " +
			"setup budget here at a hundred thousand keys and at no larger count, the atomic batch is held to it in " +
			"other suites at twenty thousand keys and below, the other three are held to it nowhere, and the fused arm " +
			"the memory package keeps is not reachable from here and is timed by that package's own batch " +
			"benchmarks, which populate a million entries under no guard, as register_batch.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkBatchGetMany$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// Both arms of every configuration: the two front ends at the two
		// store sizes, at each hit rate, at each batch length.
		Cells: batchFrontEnds * batchStoreSizes * batchHitRates * batchLengths * batchArms,
		Criteria: []int{
			13,
		},
		// the batch result shape's memory-level parallelism criterion is the batched read's
		// per-key throughput against a loop of single reads, and the two arms
		// are these cells, adjacent and in one run, each reporting the keys it
		// read and the hits it found so that the per-key figure can be taken
		// from either arm's row. The design pins B-MEM-10 to that
		// measurement, and this is the one suite that lists it. What the
		// batched read's shape is, and what would distinguish the arms, is on
		// the cells; no figure is here.
		//
		// What the design's line asks, and what of it runs. The line
		// names batches of one, eight, sixty-four, two hundred and fifty-six
		// and a thousand and twenty-four, at a hundred thousand, a million and
		// ten million entries, hit and miss. Every batch length it names is
		// swept, at both stores and at every hit rate, and hit and miss are
		// the hundred and the zero rows with the half rate between them. Of
		// its three entry counts the hundred thousand runs and the other two
		// do not, and a smaller store the line does not name runs beside it:
		// the ten thousand is the count every other component suite runs, so
		// that each row here has a neighbour there.
		//
		// the batch result shape's own selection criterion names other lengths than the
		// design's line: allocations and nanoseconds for batches of
		// one, ten, a hundred and a thousand with buffer reuse, and for the
		// memory engines the per-key throughput against a loop of single
		// reads at ten million entries with a batch of sixty-four. Of the
		// criterion's four lengths the sweep covers one alone, the batch of
		// one; ten, a hundred and a thousand are not run, and the rows nearest
		// them are eight, sixty-four with two hundred and fifty-six, and a
		// thousand and twenty-four. The batch of sixty-four its throughput
		// clause names is run, at ten thousand and at a hundred thousand
		// entries and not at the ten million it names. Every cell reuses its
		// result buffer across calls and reports its allocations, so the
		// reuse the clause assumes holds on every row. A record that takes
		// the criterion's lengths from this suite is reading their
		// neighbours, and has to say so.
		//
		// Not measured, and why. The store's ways to put an entry in are five,
		// and this is every one of them: the single write, whose one-key
		// conditional forms go through the same table update; the non-atomic
		// batch, which hands the table the whole batch to apply key by key
		// and keep what it could; the managed writer, whose drain applies
		// each queued write through the single write; the atomic batch, which
		// the table applies whole or not at all, on the copy-on-write table
		// by comparing every key of the batch against every earlier one and
		// then cloning each shard the batch touches once; and the image load,
		// which decodes an image and applies its entries, with the removal of
		// every key it does not carry, as one atomic batch. A million entries
		// is ten times the count the single write is held to here and ten
		// million a hundred times it, the setup budget is fixed per cell, and
		// a population that outruns it fails the cell rather than slowing it.
		// Whether any of the five would reach either count inside the guard
		// is not measured, so a row at either count waits on that measurement
		// or on a machine with a longer budget, and nothing here says which
		// way it would be. The memory package's own batch benchmarks,
		// BenchmarkGetManySmallStore and BenchmarkGetManyLargeStore, populate
		// a thousand and a million entries through the single write, under
		// no guard and with the population untimed, the larger at the
		// package's raised shard count, and time the phased, fused and loop
		// arms at the package's batch window on present keys alone; that is
		// the one place the design's million is populated and the one
		// place the fused arm is timed, it is outside every budget this
		// module keeps, and it says nothing about whether that population
		// fits one. What the missing counts mean is a regime: the
		// criterion is written for a store whose probes go to memory, and the
		// large store here is one whose payload is past a core's private
		// caches and inside the shared one, so a probe here misses the private
		// caches and not memory, and the overlap the phased read buys is the
		// overlap of those misses. A record that adopts or rejects the phased
		// read on this suite must say so.
		//
		// Where each of the five is timed and where it is held to the setup
		// guard, which are two different things: timed is the work inside a
		// benchmark's loop, and held to the guard is a population a cell makes
		// before its timer under harness.Setup at a stated count. The single
		// write is timed as work by the write families of this module's sweeps
		// and by the coalesce suite's control rows, and in the memory package
		// by its own write benchmarks, which write through it. As a population
		// it is the one the cells here populate through, under the guard in
		// every cell and timed at full size by
		// TestBatchPopulationFitsTheSetupBudget, at ten thousand keys at the
		// default shard count and at a hundred thousand at the raised one, on
		// both front ends and at no larger count. Elsewhere it is the
		// population path of the evictcost suite at a hundred thousand keys,
		// on the balanced front end, the mem-swisslock candidate and the
		// bounded cache, none of which copies a shard on a write, where
		// TestEvictCostSetupsFitTheSetupBudget times the largest setup of
		// each family at full size; of the release sweeps at both their
		// counts, the hundred thousand on the read-mostly front end at the
		// default shard count among them, under no guard at all, since those
		// cells reset the timer and time nothing before it, so their rows say
		// nothing about whether that population fits one; and of the hash,
		// rmprobe and rmordered suites and the five balanced sweeps, at the
		// counts their files set and under the guard alone. The atomic batch
		// is timed as work nowhere, in this module or in the memory package,
		// whose benchmarks never call it; it is held to the guard at run time
		// and by no test at full size, as
		// the population path of the rmshards suite at twenty thousand keys
		// on the directory kinds, with each rebuild between the widening
		// family's plans held to the same budget inside its loop; of the
		// layout, zerocopy and reclaim suites at twenty thousand, and at ten
		// thousand for the footprint cell and five thousand for the churn
		// cell, on the three engines whose single write copies its shard,
		// the read-mostly front end among them; of the stats, safe and unsafe
		// suites at ten thousand on the memory package's byte stores; and of
		// the clock and sweeper suites at ten thousand on the store engines
		// those suites run, both front ends among them. No suite populates
		// through it above twenty thousand. The managed writer is a
		// population path nowhere; the coalesce suite here times it as the
		// work, a burst of the registered length over a store of ten thousand
		// keys the single write populated, which is what a burst costs and
		// not what a population would, and the memory package's writer
		// benchmarks time its enqueue. The non-atomic batch is called by no
		// cell in this module, so it is held to the guard nowhere and at no
		// count, and it is timed as work by one benchmark in the memory
		// package, BenchmarkBatchAtTheBound, whose loop writes batches of
		// eight keys through it on the balanced front end against a bound of
		// four thousand and ninety-six entries with a goroutine per processor,
		// on arms where the bound refuses the batch and on one where the
		// batch rewrites keys the store already holds: that is the batch
		// under a bound and not a population through it, and nothing there
		// says what a population would cost at any count. The image load is
		// called by no cell in this module and by no benchmark in the memory
		// package, where every caller of it is a test, so it is the one path
		// of the five that is timed nowhere and held to the guard nowhere.
		//
		// The large store's shard count is raised from the default, and the
		// raised count is the one the population test holds to the budget. A
		// write on a copy-on-write store clones the shard it lands in, so
		// what one write of a population copies is the shard's size and what
		// the whole population copies grows with the square of the key count
		// over the shard count; raising the shard count with the key count
		// is what keeps the copy behind each write from growing with the
		// store. That is the shape of the cost and not a measurement of it:
		// nothing here times the default count at that size and nothing here
		// says what it would take; the cells file gives the arithmetic and
		// the memory package's own measurement of this decision makes the
		// same choice. Within a cell both arms read one store, so the count
		// changes nothing the decision is made from; across the size axis it
		// is a second difference beside the key count, the names carry it,
		// and a reader comparing the two sizes is comparing two stores that
		// differ in both.
		//
		// The memory package keeps a third arm, a fused variant that hashes and
		// probes in one loop and builds its results in a pass of their own,
		// which would attribute the phased read's effect to one of its two
		// splits. It is an unexported method in that package's test file and
		// reaches no public surface, so no cell in this module can run it; a
		// suite that ranks the three arms together needs the fused read
		// exported, behind a build tag or a testing hook, and until then the
		// attribution it exists for is not measured here. The loop arm here is
		// a loop of the public read, which checks the context, looks the key
		// up and copies the value from the table's string into bytes the
		// caller owns, as a caller's loop does, and not the package's own loop
		// arm. That arm makes the same copy per key, the table's string into
		// bytes, and differs from the public read in skipping the context
		// check and in passing the table a zero clock rather than the store's;
		// the two loops bound one another and the public one is the one a
		// caller can write.
		Provides: []string{"B-MEM-10"},
	})
	register(Suite{
		Name: "coalesce",
		Description: "a burst of writes through the synchronous write, the managed writer, and the managed writer " +
			"coalescing, both shipped front ends, a burst that rewrites one key and one of distinct keys, at a burst " +
			"the queue absorbs and one that overflows it, with the writes that reached the store and the publications " +
			"the table counted reported beside each; one writer and no reader, and the merge rather than a group " +
			"commit, because the shipped writer has no commit window to set, as register_batch.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkBatchCoalesce$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The three modes of every burst: the two front ends, each shape, each
		// burst size.
		Cells: batchFrontEnds * batchBurstShapes * batchBurstSizes * batchWriterModes,
		Criteria: []int{
			33,
		},
		// the capacity and coalescing rules's criterion is that coalescing is measured under bursty
		// writers and stays off unless it wins there, and the two queue rows on
		// each burst are that measurement, with the synchronous write beside
		// them as the floor; the design pins B-MEM-07 to it and this is
		// the one suite that lists it. Which shape the merge wins on and which
		// it is overhead on is what the two shapes are for, and each row
		// reports how many writes reached the store and how many publications
		// the table counted, so that a merge that merged nothing is visible on
		// its own row rather than inferred from its time. The store holds
		// every key the burst wrote at the last value it was given, which
		// every row checks.
		//
		// What the design's line asks, and what of it runs. The line
		// describes the writer's option as write coalescing or group commit,
		// and says the suite measures publications a second and the read tail
		// during ingest against bursts through the synchronous write. The
		// bursts through the synchronous write are the control rows. The
		// publications are on every row, per burst with the burst's time
		// beside it, which is the rate the line names taken from two columns
		// rather than one; they are a figure of the read-mostly front end,
		// whose table replaces and counts a shard per applied write, and the
		// balanced front end's table writes in place and counts nothing, so
		// its column is zero by the table's design. The rows hold the two
		// figures equal on the front end that publishes, because the shipped
		// writer applies each queued write on its own and nothing but the
		// merge can make one fewer than the other.
		//
		// Not measured, and why. The record's other clause, that the writer
		// never delays a synchronous Set, has no row: no cell times the store's
		// synchronous write while the drain goroutine is applying a burst
		// beside it, and the queue's full policy runs at its default alone, so
		// the reject policy is a constant here rather than a column. Group
		// commit, several queued writes applied
		// and published as one, is not built: the writer's drain takes one
		// write at a time and applies it through the store's synchronous
		// write, its configuration has a depth, a full-queue policy and the
		// merge and no commit window or batch size, so a row for a commit
		// window has nothing to configure, and what the queue rows measure is
		// the per-key merge, which is the one knob criterion 33 shipped.
		// The read tail during ingest is not measured because every cell here
		// is one goroutine, for the reason at the top of this file: a reader
		// beside the ingest would time the table's contention under the drain
		// goroutine, which the two front ends differ in by design, and a tail
		// taken at the count the suite runs is a tail of that contention on a
		// shared machine before it is a tail of the writer. A cell that
		// measured it would be a family of its own, a writer ingesting through
		// each mode with readers sampling their latency into the harness's
		// ring, naming harness.MaxProcs and holding its readers to the pitfalls
		// the parallel suites record, and it is not here because the campaign
		// holds no room for a family beside these rows without cutting the rows
		// the criterion is made from. The record describes an explicit batch as
		// the second place coalescing would apply, and that half is not
		// implemented either: the store applies a batch as it is called, entry
		// by entry, whatever the writer's field says, so there is no batch row
		// here and a decision that rests on that half needs it built first. The
		// merge's effect on a subscriber, one event where a synchronous caller
		// would see several, is a change of meaning the record documents and
		// no cell prices. How often the merge actually merges is a property of
		// how far the drain goroutine had got when the next write to a waiting
		// key arrived, which is a property of the front end's write cost
		// against the caller's enqueue rate on the machine the suite ran on;
		// the applied count on each row says what it was, and no row claims it
		// in advance.
		Provides: []string{"B-MEM-07"},
	})
	register(Suite{
		Name: "ctx",
		Description: "what the context check costs: the context's own Err on a background context, one with a distant " +
			"deadline and a cancelled one, with no store around it, which is the criterion's own measurement; and the " +
			"whole copying read through both shipped front ends on the same three contexts with the check on and off, " +
			"which is what a caller pays end to end and cannot resolve the criterion's threshold, as register_batch.go " +
			"says",
		Package:   cellsPkg,
		Match:     "^BenchmarkBatchContext(Check)?$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The check on its own on each context, and then both checks of every
		// context through the copying read on both front ends.
		Cells: batchContexts + batchFrontEnds*batchContexts*batchChecks,
		Criteria: []int{
			4,
		},
		// the memory engines' context semantics's criterion is the difference between reading a background
		// context's Err and a cancellable context's, against a threshold of a
		// nanosecond: below it the check is on by default, and above it the
		// check is off and documented. The design pins B-MEM-09 to that
		// measurement and this is the one suite that lists it. Two families
		// run here, and the registration says which answers what.
		//
		// The check family is the criterion's own measurement. Each of its
		// rows calls the context's Err and nothing else, with no store around
		// it, and that call is the one the store's check makes in
		// memory/memory.go after a nil comparison and a load of its closed flag
		// that neither setting removes. The background row and the deadline
		// row are the criterion's two reads, and their difference against the
		// threshold is the decision; the cancelled row is the refusal's own
		// cost. Each row reports how many of its calls returned an error and
		// holds the count to its name.
		//
		// The store family is what a caller pays end to end. Its rows make the
		// whole copying read through each front end, and the difference between
		// the check-on row and the check-off row on the background context and
		// on the one with a deadline is the check's share of a read, which is
		// the number a caller who never cancels pays for the feature. What the
		// store rows cannot do is decide the criterion: its threshold is a
		// fraction of what one read costs, and a difference of that size
		// between two rows timing a whole read, at the count the suite runs,
		// is inside the spread a shared machine puts on the rows themselves.
		// A record that read the criterion off the store rows would be reading
		// noise, and the check family exists so that it need not. The cancelled
		// rows are the feature working, a read refused before the table is
		// touched, and the feature switched off, a read served on a context the
		// caller has abandoned; each row reports how many of its reads were
		// refused, so that the two cannot be mistaken for one another.
		//
		// Not measured, and why. The record's constraint says the choice must
		// be visible in the descriptor, and it is not: the descriptor of either
		// front end says nothing about the check, so every store row asserts
		// its setting from behaviour, by reading on a cancelled context before
		// its timer, and no cell can check the descriptor until the descriptor
		// says. The read that copies nothing is not a row of its own: it was a
		// second bound on the check's share of a read while nothing measured
		// the check directly, and the check family measures it directly. The
		// check on a write, a batch or a flush is not a row either, because it
		// is the same load at the start of a longer operation and the read is
		// where it is the largest share of the whole. The deadline row's
		// context is derived from the background one with an hour to run, so
		// its cost is the cancellation state's load and not a timer's; a
		// context that reaches its deadline during a run is the cancelled row
		// from that moment, and no row here does.
		Provides: []string{"B-MEM-09"},
	})
}

// The sweep sizes of the hash suite, each the length of a list in the cells
// package's hash file, which TestHashSuiteCountsItsCells there holds this file
// to: the candidate hashers, and how many of them a store hashes an int64
// through; the key lengths the per-hash and end-to-end cells sweep on string
// keys; the byte engines the string end-to-end sweep runs, which are the six
// whose tables index by the hash and the two shipped defaults; the generic
// stores the int64 end-to-end sweep runs, which are the two structures that
// package offers; and the string corpora the distribution and isolation cells
// hash, which are the padded key set at each of the key lengths and a hex
// identifier, with the integer corpus beside them for the hashers a store
// hashes an int64 through. The engine counts are literals rather than counts
// over the engines package because which engines consume the hash is a fact
// about their tables the cells file states and this package cannot see, and
// no sweep in the engines package names a generic store.
const (
	hashCandidates    = 4
	hashIntHashers    = 2
	hashKeyLengths    = 4
	hashGetEngines    = 8
	hashIntEngines    = 2
	hashStringCorpora = hashKeyLengths + 1
)

func registerHash() {
	register(Suite{
		Name: "hash",
		Description: "the hash function: ns per hash by key length, end-to-end reads on string keys through the byte " +
			"engines whose tables index by the hash with the two shipped defaults as controls and on int64 keys " +
			"through the two generic stores for the two hashers they accept, distribution over the bits each " +
			"consumer reads at every key length the reads use and on int64, and seed isolation; the two byte hashes " +
			"are not ranked on int64 because no store hashes one through them, binary size is taken from the symbol " +
			"table, not by a cell, the architecture is the manifest's and the record needs a run on refbox-amd64 " +
			"alone, and the copied-source memhash is not built, as register_hash.go says",
		Package:   cellsPkg,
		Match:     "^BenchmarkHash(Function|Get|Distribution|SeedIsolation)$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		// The per-hash cells at each key length, and on an int64 for the
		// hashers a store hashes one through; the end-to-end cells over
		// hashers, byte engines and key lengths, and over those hashers and
		// the generic stores on an int64; and the distribution and isolation
		// cells over hashers and the string corpora, and over those hashers
		// and the integer corpus.
		Cells: hashCandidates*hashKeyLengths + hashIntHashers +
			hashCandidates*hashGetEngines*hashKeyLengths + hashIntHashers*hashIntEngines +
			2*(hashCandidates*hashStringCorpora+hashIntHashers),
		Criteria: []int{
			3,
		},
		// the hash encoding's criterion is the lowest end-to-end median read latency
		// per engine with an acceptable chi-squared distribution, on 8, 16,
		// 64 and 250-byte keys and on int64. The end-to-end cells and the
		// distribution cells are both here, and the criterion is computed
		// from the two together, so this is the one suite that lists the
		// identifier. The median the criterion names is the median across
		// the suite's samples of each cell's mean, which is what the summary
		// records for every cell; no cell reports a per-operation
		// percentile. The distribution cells hash the padded key set, which
		// is what the string end-to-end cells read, at each of those four
		// lengths, and the integer corpus, which is what the int64 cells
		// read, for each hasher those cells run, so every latency row has
		// the distribution row it is paired with and no distribution row is
		// without a latency row.
		//
		// The int64 half is ranked between two of the four candidates on the
		// two generic stores, and the top of this file says why that is the
		// whole of it: no other store takes an int64, and the generic store
		// refuses the two byte hashes for a K. The record therefore ranks
		// the four candidates on string keys and two of them on int64, and
		// a default chosen for the byte stores from the first is a separate
		// decision from a default chosen for the generic store from the
		// second.
		//
		// The end-to-end sweep does not run every map-class engine. The hash
		// reaches the probe on six kinds, the two swiss tables, the trie, the
		// cache-line table, the seqlock table and the arena-indexed table,
		// and those are where a hasher can be ranked, because a hash that
		// clusters lengthens their probes. On the other nine the table is a
		// Go map or sync.Map that hashes the key again for itself, so the
		// hash the store computed chose the shard and reached nothing else,
		// and what a hasher changes there is its own cost, which the per-hash
		// cells report, and how evenly it fills the shards, which the shard
		// family of the distribution cells reports; nine columns of those two
		// numbers would be the same two numbers nine times. The two shipped
		// defaults are kept from the nine as controls, so that the record can
		// say what the choice does to the read a caller actually gets. That
		// takes the sweep from fifteen engines to eight, which is what keeps
		// this suite's share of the campaign in proportion to what it
		// decides. The unsharded copy-on-write engine goes with the nine, and
		// the evicting engine is left out because ranking it needs the cache
		// suite's bound and policy.
		//
		// The end-to-end sweep runs at the smaller of the two key counts the
		// ratio sweeps use. The arena-indexed table clones its whole index
		// for every key added, by its single write and by its atomic batch
		// alike, so at the larger count its population alone would outrun
		// the setup budget and one of the six probed engines would fail every
		// cell; the cells file says what the smaller count keeps and what it
		// gives up.
		//
		// Every cell whose result depends on the shard count carries it in
		// its name: the distribution and isolation cells bin over it, and the
		// end-to-end cells configure their stores with it rather than taking
		// the memory package's default, so the number in a read's name is
		// the number the store ran at and can be lined up with a distribution
		// binned at the same. The one exception is the trie, which has no
		// partitions: the memory package accepts a shard count for it and the
		// table reports one, so its end-to-end cells neither pass a count nor
		// name one, and the cells file keeps the list of such kinds beside
		// the reason. The count is the value a caller who configures nothing
		// gets today, restated in the cells file because the package does not
		// export it.
		Provides: []string{"B-MEM-01"},
	})
}
