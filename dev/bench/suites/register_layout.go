package suites

import (
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the three suites that read the runtime rather than a
// clock: the value storage layout of criterion 36 and the reclamation of
// superseded tables of criterion 9, and the suite that serves both under
// the zero-copy build. All are component suites over every non-evicting
// engine, because the layout is a property of the engine kind rather than an
// option a caller can set, and the reclamation strategy is the difference
// between two of those kinds.
//
// Two of them run under the default build and one under iqkvs_unsafe, and the
// split is what the second review of these suites asked for. The borrowed
// reads copy under the default build, because the conversion they go through
// copies there, and the arena engine's string read resolves its value through
// the same conversion; a zero-copy row measured under that build is a copying
// read under a zero-copy name, which is what the second draft's rows were.
// The reads that copy nothing, and the cell that measures what a zero-copy
// result holds alive, are therefore one suite built under the tag, in the way
// the unsafe suite of criterion 1 is, and the cells refuse a measurement
// run on any other build. The copying read runs under both, which is what the
// third review asked for: it is one copy on every engine whichever build it
// is, except on the arena engine, where the conversion that resolves the
// value copies under the default build before the read copies again, so its
// row under the default build alone carried a build cost on exactly the
// layout the record positions. The layout suite runs the read under the
// default build and the zerocopy suite under the tag, each raw file says
// which on its config line, and a table sets the pair side by side.
//
// The build is the config line's and not the name's, which is the safe and
// unsafe pair's convention and, as the fourth check of these suites asked, a
// decision: the read rows carry one name in both files, and benchstat is
// told to split its columns on the line's key, "-col unsafe", as the unsafe
// registration explains. The line applies to the rows after it and to none
// before, so every family of the cells' file prints it before its first row,
// and the line precedes every row of every raw file of these three suites
// whichever family the match selects first; the fourth check found the
// layout suite's footprint rows without the key, because only the read
// family printed it and the footprint family ran first. The comparison is
// therefore the same as the unsafe pair's: the two suites run to two
// directories, and benchstat with the column flag over the two raw files
// sets the read rows side by side and leaves the rows only one file has in
// one column.
//
// Every cell but the churn's runs at twenty thousand entries, the count the
// cells' file sets by the arithmetic beside it and the setup guard holds to
// the machine, and the cells say what that count means against the reference
// machine's cache. The footprint cell sweeps ten thousand as well, so that
// the collection time has two points. The churn cell runs at five thousand,
// because its overwrite passes are each a population's worth of writes
// through the population's path, and at two shard counts on every engine the
// count reaches, because what a pass leaves in the arena engine depends on
// where a shard's occupancy sits against its compaction floor: at the
// default count a shard of that key set is below the floor and the row is
// the passes' waste, and at the count the cell chooses so that every shard is
// above it the row is the compaction rule's steady state, which is the state
// the record's criterion is about. Which engines the count reaches is the
// engines package's answer and not this file's: an engine with no sharded
// constructor has one row with no count, and so does each engine whose
// factory offers a constructor and declares that the count does not reach
// what the cell measures, which the cells ask about under both of the
// factory's declarations before they sweep, the sync.Map table, whose table
// drops the count, and the bucket-locked table, whose table honours it for
// the expiry sweeper's partition and for nothing the cell does, since the
// cell sets no expiry. Each runs once under a name that says which, because
// the first check of these suites found the sync.Map table run at both counts
// and a later one found the bucket-locked table run at both, one state under
// two names differing by noise. The population is made the way a caller
// writes, one key at a time, on every engine but the three whose single
// write copies its shard; those go through the store's atomic batch, which
// on those alone leaves the table single writes leave, and the cells say why
// the layered engines are not populated that way and what the third draft
// measured when they were. The churn passes take the batch on two of those
// three and single writes on the one that recycles its generations, because
// a batch there leaves its ring holding a batch's worth of superseded values
// where single writes leave a write's worth, which the cells' equivalence
// test holds both ways; that engine is churned at the default count alone,
// where a shard is small enough for a pass of single writes to fit the guard.
//
// What the suites do not measure is recorded here as well as in the cells, so
// that the decisions can decide it rather than discover it. The
// collection time at ten million entries, which the design names, is
// not swept: every population runs under the setup guard, which bounds it at
// a fixed budget whatever the count. The deadline width sub-option of
// criterion 36, a thirty-two bit count of coarse seconds from a store
// epoch against the sixty-four bit nanosecond deadline every table stores,
// fixed at construction, is not built: no configuration selects it, so no
// cell can, and the value storage layout decides it on that record. Two of the layouts the
// same record lists are not built and have no row, and the record decides
// them as not built: a byte slice per entry, which is the string layout with
// a mutable header, the same pointer and a word more, and a borrowed read
// that would hand out memory a caller could write to, so that no engine of
// the library holds its values that way and the record can weigh it from the
// string rows as those plus a word per entry; and a struct-of-arrays table,
// which is a table of its own rather than an option on one, on which no
// candidate kind was written, so it has no engine and no figure. The
// inline-value layout the record lists for the generic package is measured,
// as the generic-inline row of the layout suite, through that package's
// balanced front end alone: its read-mostly front end copies a shard of
// inline values on every write and the package has no batch, so a population
// there is the square of a shard's occupancy in values of that length where
// the balanced front end's is one write per key, and the engines package says
// so beside the factory. Of the pinners criterion 9 names, the snapshot
// and the zero-copy result each have a cell, and the long reader has none of
// its own because the store's public surface has no read that holds a
// generation across a call other than those two: a View's callback holds
// what a zero-copy result holds, and the held cell answers for both. The
// time a superseded table stays live while it is pinned, which the
// design gives as the criterion for those pinners and says the
// statistics expose, is measured by no cell: the interface declares it, as
// SupersededRetainedNanosMax beside the count SupersededTablesLive, and no
// engine fills it, which TestLayoutNoEngineFillsTheRetentionTime in the
// cells package holds so that this record cannot outlive the fact. The
// pinned and held cells hold their pin for the whole of their burst by
// construction, so on them that time is the bench time and a parameter, and
// what they report is the bytes the pin kept across the burst, from the
// heap, with the count the interface declares beside it under a unit that
// says it is a claim; one engine fills the count, from a sample its own
// package says is not a leak detector, and the rest leave it at zero. The
// record decides the retention criterion on those bytes and on this
// statement that the time is declared and unfilled, rather than on a figure.
// The overlap between an old generation and the new one is derived from the
// collector's cycle rate rather than observed per generation, and the bursts
// cell says how and what the collector's write barrier does to it.
//
// How many cells each suite has is stated beside it as the sweep the cells
// package performs, written out over the engines package's own answers to
// which engines offer what, so that an engine registered there is counted here
// without anybody editing this file. The sweep sizes are the lengths of lists
// in the cells package, and TestLayoutSuitesStateTheirCellCounts there holds
// this file to them; TestLayoutSuitesBuildWhatTheirCellsNeed holds each suite
// to the build tag its cells need.
//
// Every package-level identifier here begins with "layout", the group key of
// the cells these suites run.

// The sweep sizes of the layout families, each the length of a list in the
// cells package: the key counts the footprint cell sweeps, the read paths the
// zero-copy cell drives, the write classes the bursts cell runs, the writer
// counts the readers cell runs beside, and the shard counts the churn cell
// sweeps on the engines the count reaches.
//
// The readers cell runs one writer count where an earlier draft ran two, and
// the bursts cell two classes where it ran one: the campaign's total is at
// its ceiling, so the structural class a check of these suites asked
// for was paid for by the readers cell's second writer count, which was a
// second point on a cell whose decision names one writer, where the class is
// a write the arena engine's design distinguishes and every reclaim row had
// measured the other.
const (
	layoutFootprintKeyspaces = 2
	layoutZeroCopyAPIs       = 3
	layoutBurstWrites        = 2
	layoutWriterCounts       = 1
	layoutChurnShardCounts   = 2
)

// layoutZeroCopyBuildTag is the build under which the borrowed reads copy
// nothing, which is the build the zero-copy suite is compiled with.
const layoutZeroCopyBuildTag = "iqkvs_unsafe"

// layoutZeroCopyEngines is how many map-class engines offer the borrowed and
// string reads, which is how many the zero-copy read cell drives through each
// of them and how many the held cell runs.
func layoutZeroCopyEngines() int {
	n := 0
	for _, f := range engines.OfClass(engines.ClassMap) {
		if f.ZeroCopy {
			n++
		}
	}
	return n
}

// layoutSnapshotEngines is how many map-class engines a reader can pin, which
// is how many the pinned cell runs.
func layoutSnapshotEngines() int {
	n := 0
	for _, f := range engines.OfClass(engines.ClassMap) {
		if f.Snapshots {
			n++
		}
	}
	return n
}

// layoutChurnRows is how many churn cells the layout suite runs, summed over
// the value layout engines from the engines package's own answers: an engine
// the shard count does not reach has one row, whether because it has no
// sharded constructor, because its table accepts the count and ignores it,
// which the factory says through IgnoresShards, or because its table honours
// the count for the expiry sweeper's partition alone, which the factory says
// through ShardsPartitionOnlyTheSweeper and which the churn cell, setting no
// expiry, never reaches; the engine whose single write copies its shard and
// whose generations are recycled has one row, at the default count, because
// its passes are single writes and at the other count a pass of them is a
// population past the guard, as the cells' file says; and every other engine
// has a row per count of the sweep.
func layoutChurnRows() int {
	n := 0
	for _, f := range append(engines.OfClass(engines.ClassMap), engines.Generic()...) {
		switch {
		case f.NewSharded == nil, f.IgnoresShards, f.ShardsPartitionOnlyTheSweeper, f.WriteCopiesShard && f.RecyclesGenerations:
			n++
		default:
			n += layoutChurnShardCounts
		}
	}
	return n
}

// layoutGenericEngines is how many stores of the generic package the value
// layout cells run beside the map-class engines, which is the count the
// engines package lists apart from its registry, for the reason it gives
// there.
func layoutGenericEngines() int { return len(engines.Generic()) }

// layoutValueEngines is how many engines the value layout cells run, the
// footprint, the copying read and churn: every map-class engine and the
// generic store beside them.
func layoutValueEngines() int { return mapEngines() + layoutGenericEngines() }

func registerLayout() {
	register(Suite{
		Name:        "layout",
		Description: "value storage layout under the default build: bytes, scanned words and objects per entry, collection time, the copying read, and waste after churn at two shard counts on the engines the count reaches, every non-evicting engine and the generic package's inline-value store",
		Package:     cellsPkg,
		Match:       "^BenchmarkLayout(Footprint|Get|Churn)$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		// The footprint cell at each of its key counts over every value layout
		// engine; the copying read over every value layout engine; and the
		// churn cell over every value layout engine, at each shard count of
		// its sweep on most, at the default alone on the recycling engine,
		// and once with no count on the engines the count does not reach,
		// which are the two baselines, the two kinds of the library whose
		// table has one partition by construction, the kind whose table
		// accepts the count and ignores it, and the kind whose table honours
		// it for its sweeper alone; [layoutChurnRows] sums it.
		Cells: layoutFootprintKeyspaces*layoutValueEngines() +
			layoutValueEngines() +
			layoutChurnRows(),
		Criteria: []int{
			36,
		},
		// the value storage layout's criterion is bytes per entry, garbage collector pointers
		// per entry, mark time, read nanoseconds and arena waste after churn.
		// Four of those are columns of these cells, and the read is split
		// between this suite and the zerocopy one: the copying read is here
		// under the default build and there under the zero-copy one, because
		// on the arena engine it is a different number of copies under each,
		// and the zero-copy reads are there alone, because they copy nothing
		// only under that suite's build. Two columns are not what the
		// record's words say. The pointer figure is the words the collector
		// scanned per entry, derived from the runtime, which bounds the
		// pointer count from above and is zero exactly when the pointer count
		// is; the store's own number is reported beside it under a unit that
		// says it is a claim, which is what the derived figure exists to
		// check. The mark time is at twenty thousand entries and not the ten
		// million the design names, for the population cost given
		// above. The arena waste is the runtime's view of what churn left
		// behind, for every engine, with the arena engine's own accounting
		// and the compactions the passes caused beside it; the row at the
		// shard count above the arena's floor is the one the criterion is
		// computed from, and the row at the default count says what a caller
		// at the default gets, which the cell's doc says is the passes and
		// not the rule.
		Provides: []string{"B-MEM-08"},
	})
	register(Suite{
		Name:        "zerocopy",
		Description: "the zero-copy build: each read that copies nothing, per non-evicting engine of the library, the copying read again so that the arena engine's one copy here sits beside its two under the default build, and what a zero-copy result holds alive once superseded and across a burst",
		Package:     cellsPkg,
		BuildTags:   []string{layoutZeroCopyBuildTag},
		Match:       "^BenchmarkLayout(ZeroCopy|ReclaimHeld|Get)$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		// The zero-copy read cell's three paths over every engine that has
		// them, which is every engine but the two baselines from outside the
		// library; the held cell over the same engines; and the copying read
		// over every value layout engine, the same cells the layout suite
		// runs under the default build. The runner passes the tag, and each
		// zero-copy cell proves in its setup that the path it is named for
		// allocates nothing on the build it was compiled as, so a run whose
		// tag did not reach the compiler produces no rows rather than rows
		// that are copies; the copying read proves that it allocates once at
		// most under this build, which is the claim its row here makes.
		Cells: layoutZeroCopyAPIs*layoutZeroCopyEngines() + layoutZeroCopyEngines() + layoutValueEngines(),
		Criteria: []int{
			36, 9,
		},
		// the value storage layout's read nanoseconds are computed from the copying read in
		// the layout suite and here, and from the zero-copy reads here,
		// because zero-copy on read is the claim the layout is positioned on
		// and it can only be measured on the build that has it, and because
		// the copying read on that layout is two copies under the default
		// build and one under this. the table reclamation rule's criterion wants how long a
		// superseded table stays pinned by a zero-copy result, and the held
		// cell is what these suites have of that: it holds a result for one
		// key in sixteen, supersedes each of those keys once before its burst
		// so that every result is a superseded value whatever the burst then
		// reaches, with a ring value the burst's first pass changes again so
		// that the burst stores new bytes on every held key as well, which
		// the cell holds to the store's own write classes on the engine that
		// distinguishes them, holds them across the burst, and reports what
		// the results kept and how many passes the burst made over the key
		// set. On a map layout that is the value alone. On the arena layout
		// it is the array
		// each shard's arena was in when the results were read, because a
		// string read there aliases the shard's append-only buffer as it was
		// at the read, and the buffer leaves that array behind the moment a
		// write outgrows it, which every burst does within its first pass
		// over the key set, long before the burst compacts anything; the
		// first check of these suites found the cell's doc saying the pins
		// formed at a compaction and the cell offering the compaction count
		// as the figure that showed them, which it cannot, so the cell now
		// reports the arena bytes the results aliased when they were read,
		// which what they kept is at or above once every shard's buffer has
		// moved on, and holds itself to that at full size once the burst has
		// made a pass. How long the pins are held is the bench time by
		// construction, and the time the interface declares for it is a
		// statistic no engine fills, as this file's header says. The hazard is
		// not a property of this build on every layout: the string read
		// returns the store's own string on every map layout under either
		// build, so a held result keeps its value alive there whichever build
		// it is. It is on the arena layout alone that the hazard exists only
		// here, because the copying build's string read returns a copy that
		// holds nothing in the store, and the cell runs under this build so
		// that the arena's row measures the hazard rather than its absence.
		Provides: []string{"B-MEM-08", "B-MEM-06"},
	})
	register(Suite{
		Name:        "reclaim",
		Description: "reclamation of superseded tables: the collector's cost per write under a sustained burst of each write class, a read beside a writer that never stops on the campaign's processors, and what a snapshot holds alive",
		Package:     cellsPkg,
		Match:       "^BenchmarkLayoutReclaim(Bursts|Readers|Pinned)$",
		BenchTime:   harness.BenchTime,
		Count:       harness.Count,
		// The bursts cell over every engine at each write class; the readers
		// cell over every engine at each writer count, on harness.MaxProcs
		// processors, which is in each cell's name; and the pinned cell over
		// every engine a reader can pin, which is every engine the memory
		// package serves through its read-mostly front end. The engines
		// served through the balanced front end, the two baselines and the
		// shipped balanced store among them, have no snapshot and so nothing
		// a pin could hold: they have no pinned row, and that is a fact about
		// the front end rather than a gap in the measurement.
		Cells: layoutBurstWrites*mapEngines() + layoutWriterCounts*mapEngines() + layoutSnapshotEngines(),
		Criteria: []int{
			9,
		},
		// the table reclamation rule makes recycling the default only if it cuts the collector's
		// processor time by a quarter with no read regression. The cut is
		// computed from the bursts cell, which reports the collector's
		// processor time per write and the interval its cycles leave a
		// superseded generation resident for, and the regression from the
		// readers cell, which reports a read beside a writer that never
		// stops; both run every non-evicting engine, and the pair the
		// decision is between are readmostly, which leaves its generations to
		// the collector, and mem-cowrcu, which recycles them. The bursts cell
		// runs two classes of write, and the cut is computed from the
		// overwrite class, because on the pair the decision is between an
		// overwrite and an insert supersede a shard's generation alike and the
		// overwrite is the write the record names. The second class, a churn
		// of inserts and deletes, is there for the one engine on which the
		// classes differ: on the arena engine an overwrite abandons no index
		// and an insert or a delete rebuilds one, so its overwrite row
		// measures the class that reclaims nothing and its churn row the
		// class the reclamation question is about, and a reader who sets the
		// arena engine beside the pair reads its churn row against their
		// rows, which are the same write under either class. The cell holds
		// the arena engine's burst to the class its name says through the
		// store's own counters, and reports the counters as claims on every
		// engine that fills them; the cells' file says why the pinned and
		// held cells run the overwrite class alone. The record's
		// constraint also wants what a superseded table costs while a
		// snapshot holds it. That is the pinned cell, which holds a snapshot
		// across a burst of writes and reports what taking the pin cost, what
		// the pin kept and what the writers paid meanwhile; what the writers
		// paid is read from the window the bursts cell reads its own from,
		// one that holds the burst and the forced collection that closes it
		// and none of the collections the heap samples force, and the cells'
		// file holds every cell that reports the collector's cost to that
		// shape by reading itself. What a snapshot is differs by engine, a
		// capture on the engines that leave their generations to the
		// collector and a clone on the one that recycles them, and the cell
		// measures the difference rather than assuming either. What the
		// record's criterion says of that cost is a time,
		// how long the superseded table stays live while pinned, and it says
		// the statistics expose it: the interface declares it and no engine
		// fills it, as the file's header records and a test in the cells
		// package holds, so the pinned cell reports the bytes the pin kept
		// across a burst of the bench time, which is how long it is held by
		// construction, and the engine's own count of superseded tables
		// beside them under a unit that says it is a claim. The zero-copy
		// result the same constraint names is the held cell of the zerocopy
		// suite, which lists this identifier too.
		Provides: []string{"B-MEM-06"},
	})
}
