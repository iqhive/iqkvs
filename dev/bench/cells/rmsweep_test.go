package cells

// This file holds the three calibration sweeps of the read-mostly side: shard
// sizing (criterion 5, B-RM-09), the control-byte probe (criterion
// 8, B-RM-10) and ordered scan (criterion 15, B-RM-11). Each is a suite
// of its own in register_rmsweep.go, because each decision cites its
// own identifier and a reader following one should land on the cells that
// decision was made from and nothing beside them.
//
// Every cell builds its store through the public constructors rather than
// through [engines.Factory], because a factory builds one fixed configuration
// and these cells exist to vary one: the segment occupancy and the shard
// count on the two directory kinds, the ordered-scan option on the arena
// kind. The probe cells vary nothing the store takes, and they still build
// their own stores, so that the shard count and the occupancy they ran at are
// in their names rather than in a default that criteria 5 and 24 are
// about to move. The engine names are the names the sweeps use, so that a row
// here lines up with a row in the ratio tables, and
// TestRMSweepEnginesAreTheOnesTheTablesName holds the two together.
//
// # Shard sizing
//
// Config.MaxShardEntries reaches the two directory kinds and is refused on
// every other, which TestRMSweepOccupancyReachesTheDirectoryKindsAlone holds
// from the outside, so the sweep is over those two. The grid is the
// design's, and TestRMSweepGridIsTheDesigns holds the lists to
// it. The record's rule wants three quantities per configuration, and the
// sweep is three families so that each is measured on its own: the write
// family reports the tail of an overwrite on a store that is not growing,
// timed write by write; the widening family reports the tail of an insert
// stream that carries every shard across one widening, timed write by write;
// and the read family reports a read with nothing else happening, whose mean
// is what the record takes as its median, in the way the hash encoding takes the
// median of a cell's means across the suite's samples. All three report the
// store's own index bytes, which on the map-segment kind is the directory
// alone, because a Go map does not say what its buckets cost, and on the
// swiss-segment kind is the directory plus the segments' control groups; the
// two kinds share one constructor and one widening schedule, so the map row's
// figure is the directory both were built with at that configuration.
//
// The overwrite family's write is an overwrite and its key set is stable. A
// write on a directory kind clones the segment it lands in and the directory
// that indexes it, and that pair, one growing with the occupancy and the
// other shrinking with it, is the trade the knob makes and what an overwrite
// pays on every write. What an overwrite never pays is a widening: the
// directory doubles only on the insert that takes a shard past its capacity,
// and it rehashes the whole shard when it does. The cell asserts from the
// store's own counters that no widening happened inside its timed region, so
// the tail it reports is the tail of the steady state, and by construction it
// leaves out the one event criterion 5 trades the occupancy against.
// That event is the widening family's, described below.
//
// The key count is twenty thousand, which is what the setup budget affords,
// and at this count the occupancy is inert in part of the grid. A shard
// presized for fewer entries than one segment's worth is built with one
// segment whatever the occupancy, and that segment is sized for what the
// shard expects and not for the occupancy, so every occupancy at or above the
// shard's expected count builds the same store. The first round ran those
// configurations as separate rows so that the table would show the knob doing
// nothing, and that was one state reported under several names, which is the
// defect the first check of these suites found in another suite: a record
// reading the table could have preferred one of the names to the others for
// no reason at all. They are now one row per kind, shard count and family,
// named for the range of occupancies it stands for and built at the lowest of
// them, and TestRMSweepInertRangeIsOneStore holds the range to the store's own
// index accounting: every occupancy in the range builds a store with the
// row's index bytes, and the occupancy just below it does not. The lists the
// tests hold are still the design's; what collapsed is the rows. What
// the count gives up is the top of the design's sweep, where every
// shard holds thousands of entries and the directory clone is what a write
// costs; the file says so where the count is set. The stores are populated
// through the atomic batch, which clones each touched segment once per batch,
// because a single-write population clones a segment per key and at the
// largest occupancy that is a copy of thousands of entries per key. The
// population leaves the directory the same width single writes would, since
// both size it by the same rule and the directories are presized from the key
// count, and it leaves the segments' control groups the same size, since a
// segment's groups grow on its load and not on how its entries arrived.
//
// The widening family is the row the overwrite family cannot contain. Its
// store is built and populated exactly as the overwrite family's is, and it
// asserts that the population widened nothing; its timed region then inserts
// a plan of fresh keys, half as many again as the store holds, timing each
// insert on its own, and asserts from the store's widening counter that every
// shard widened exactly once while the plan ran. The plan is sized against
// the presize. A shard presized for its share of the keys is within one
// doubling of its capacity, so half as many keys again carries it past that
// capacity, and the capacity it then has is twice the old one, which half as
// many again does not reach. TestRMSweepWideningPlanCrossesOnce measures the
// room each row's shard has on a probe presized like one shard of it, and
// holds the plan inside the window between the first widening and the second
// by six standard deviations of what hashing spreads across the shards. That
// window closes as the shards get small, because the spread grows against
// the room, so the family runs where a shard holds at least
// [rmsweepWideningMinShardEntries] entries; and it runs only the occupancies
// at which the presized shard is within one doubling of its capacity, because
// at the others the plan would not reach a widening at all, and a row that
// timed inserts without one would be the overwrite family's row under another
// name. One more rule is the cell budget's and not the plan's: a single
// insert on a directory kind clones the segment it lands in, so what a plan
// copies grows with the occupancy times its inserts, and at the top of the
// occupancy list on one shard that copying is more than one execution of one
// cell may hold, the widening included or not, since the inserts needed to
// reach it alone outrun the budget. [rmsweepWideningMaxCopies] bounds the
// product. The rows it excludes are absent rather than shortened, because a
// shorter plan at that occupancy would not reach the widening either, and
// TestRMSweepWideningPlanCrossesOnce holds the bound to cutting a row that
// would otherwise run, so that it cannot fall silent.
//
// The unit the widening family's loop counts is the plan and not the write,
// because the state a cell measures has to be a function of its name, and a
// store that has widened once is not the store that has widened twice: after
// each plan the store is closed and rebuilt outside the timer, so every plan
// runs from the same built store and crosses the same widening. The tail is
// over every insert of every plan the last measurement ran, each rebuild is
// timed, held to the setup budget and reported, and the cell reports the
// plan's widening count, which is the shard count, beside the tail. Where a
// widening lands in that tail is a matter of shape, and the shape is the
// directory's: a growing shard widens once per doubling of a capacity that
// starts at the occupancy, so widenings come rarer as the occupancy rises and
// rarer again as the shard grows, and each rehashes the whole shard, so one
// costs more the more the shard holds. In this family the plan fixes the
// count at one per shard, so the share of the timed inserts that are
// widenings is the shard count over the plan's inserts, and the cell reports
// the percentile that share puts them at beside the tail, with the latency
// the ring holds at that percentile, so that the row itself says which of its
// percentiles can hold a widening and what the insert at the widenings' own
// rank cost. The ring is sized to hold whole plans, so that the share is
// exact over whatever the ring kept. The record reads the row with that
// percentile in view rather than taking any fixed percentile for the
// widening's cost.
//
// # The probe
//
// memory/internal/swiss has one probe: the word-at-a-time form, which tests
// the eight control bytes of a group in one integer word. The vector form the
// design names is not built, no build tag selects one, and the package
// says so in its own header; the fuzz target the design names for the
// two forms' equivalence does not exist, because there is one form to be
// equivalent to. What the package has is a test that reads the bytes one at a
// time and holds the word form to it, and a fuzz target that holds the whole
// table to a map. The probe in isolation therefore has no cell here: it is
// unexported inside an internal package this module cannot import, so a
// benchmark of it alone belongs beside it in the swiss package, and this task
// owns no file there. What is here is the end-to-end half, a read through the
// whole store on the two kinds whose tables probe with that form, at a hit
// and at a miss, because a miss is where the probe does its rejecting and a
// hit is where it stops, and at two key counts, the smaller resident in cache
// and the larger the count the budget affords, because a probe that is
// quicker in isolation and invisible behind a cache miss is a result worth
// recording as such. A store larger than the last-level cache is not among
// them, for the reason the key count gives. Beside each swiss kind is its map
// twin, the same engine with the table replaced, and on this toolchain a Go
// map is itself a swiss table whose group match is a compiler intrinsic
// vectorised on amd64 and word-at-a-time elsewhere, so the twin is the
// nearest thing to the other half of the comparison that exists, and the
// cells say which probe each row ran through in their names.
//
// # Ordered scan
//
// Config.OrderedScan is honoured by the arena kind and refused on every
// other, which TestRMSweepOrderedScanReachesTheArenaKindAlone holds, so the
// cells that vary it are that kind's. Two families: the write family is the
// record's write tail, and the walk family is its scan throughput and carries
// its bytes per entry, because the bytes are a fact about the built store and
// the walk is the loop the option reaches.
//
// The write family times each write and reports the tail, one class per row,
// on the three classes the option treats differently: an overwrite, which the
// option does not touch; an insert, to which the option adds a binary search
// and a splice of the shard's sorted run; and a delete, to which it adds a
// filter of that run. An insert and a delete take different added paths, and
// the first round timed them alternately into one ring, so the median sat
// between two classes and the tail was whichever was dearer; the probe family
// refuses a mixed hit rate on the same argument, and the rows are now
// separate. A row of the insert or the delete class has to keep the store at
// a stated size, since an insert stream grows the run it splices into and a
// delete stream empties it, so each timed write is followed by an untimed
// companion of the other class one write behind: the insert row deletes the
// key it inserted the write before, and the delete row puts back the key it
// deleted the write before. The companion is inside the loop and outside the
// ring, so the framework's time per operation is the pair's and the tail is
// the class's, and the class counters are held to exactly the timed writes
// plus their companions. The insert row's fresh keys come from the spare
// range and wrap when it is exhausted; on this kind a key's earlier presence
// leaves nothing keyed to it, since an index tombstone names no key and the
// arena's dead payload waits for a compaction, so an insert after the wrap
// takes the path the first insert took. Two costs of the engine's own land
// in these rows beside the option's, and a reader comparing the two tails
// should know where: the index rebuild the engine performs when the
// tombstones its deletes leave reach the load bound is an insert's cost, so
// it falls on a timed write in the insert row and on a companion in the
// delete row; and a compaction falls on whichever write, timed or companion,
// takes a shard's waste past its bound, in either row, and each cell reports
// how many there were. Each cell reads the store's class counters across the
// timed region and fails if the writes it timed were not
// the class its name claims, because an overwrite that stores the bytes
// already stored is a metadata write on this engine, which appends nothing
// to its arena, and a cell that performed it under another class's name
// would be the defect the harness comment on value rings describes.
//
// The walk family reports two operations with the option on and one with it
// off. Every row enumerates keys rather than values, and what that leaves
// out is narrower than the fourth round's header said. Under the build the
// suite runs, which is the copying build because the rmordered suite names
// no build tag, the arena engine resolves both the key and the value of
// every entry a walk visits into a fresh string, in its slot-order walk and
// in the merge alike, and the front end then holds each key in an entry of
// the result it materialises before it yields the first one, with a version
// token it allocates for every entry, keys or values alike; asking for
// keys spares only the front end's second copy of the value, from that
// string into bytes the caller would own. A row here is therefore the walk
// plus two copies per entry made by the engine and one allocation per entry
// made by the front end, and the copies go away under the unsafe build
// alone, where the engine's strings alias the arena, which is a build no
// suite of this file runs, while the token stays under either build. The
// reference is a full ordered
// walk of every key: with the option on, through the store's merge of the
// shards' sorted runs; with it off, through the route a caller of an
// unordered store has, which is the full walk and a sort, because that is
// what the design's first alternative costs and the row with the
// option off has to show it rather than a refusal. Beside the reference is a
// limited ordered scan from a start, which is the operation the record's
// rule names. The first round registered such a scan and the second dropped
// it, on the argument that the front end applies a start as a filter over
// the table's whole merged walk rather than seeking to it, so the cost had
// nothing to do with the limit; the premise is right and the conclusion is
// not. The front end's visitor passes over every key below the start, and
// the merge resolves a key for each one it passes, so there is no seek; but
// on an ascending scan the visitor returns false once it holds the limit,
// and its own comment says that stopping early is the point of paying on
// every write. A limited scan from a start therefore costs the walk up to
// the start's rank plus the limit, which is a cost of its own and not the
// whole walk's, and the range row measures it. The row names the start's
// rank as a fraction of the store and the limit. The rank is fixed at the
// middle rather than drawn from the key set, because the cost is the rank's,
// and a row whose starts were spread over the store would report the mean of
// costs its name did not state. The range row runs with the option on alone:
// with it off the store has no order to give, and the caller's route to a
// range is the full walk, the sort and a slice, which is the off whole-walk
// row plus a search, so the design's first alternative is measured by
// that row and not repeated by another. TestRMSweepWalkRoutesAgree holds
// both routes to the same range through the sorted key set, and the range
// row's limit is the balanced half's, so that the two halves read against
// each other.
//
// The two views are the live table and a snapshot of it, taken through a
// consistent enumeration, which the front end serves from the table's
// snapshot and refuses on a table that has none. On the arena kind the two
// views are one walk: the table's live Range loads one generation per shard
// and hands them to the merge of the sorted runs, and a snapshot is those
// same loads taken before the walk is asked for and handed to the same
// merge, so the snapshot row measures the snapshot's collection and release
// beside the walk, and not a walk of its own. The design's second
// alternative says the sorted arena makes ordered scans and snapshot
// iteration free at read time, which is two claims, one per view, and the
// on rows are one per claim. With the option off the two views are again
// one function over the shards' generations, in slot order, with the
// caller's sort on top of either, so an off snapshot row would be the off
// live row again with the snapshot's collection beside it; the third round
// had that row, and it is the row that paid for the range row.
// TestRMSweepSnapshotViewReachesTheWalk holds that the consistent option is
// honoured by the front end rather than ignored, so that the snapshot row
// cannot be the live row under another name, and the cell checks every
// row's keys against the sorted key set.
//
// Each walk row also samples the live heap around its population and reports
// what an entry costs with the option on and off, beside the store's own
// accounting and what that accounting leaves out. The store's figure sums
// its index and its arena and nothing for the ordered run, which the arena
// package's header puts at four bytes per entry the index names, and
// TestRMSweepClaimedBytesOmitTheOrderedRun holds from the outside that the
// figure is the same with the option on and off over one population under
// one hash. So each row also reports
// the run at the package's figure, from the entry count the store reports,
// under a unit of its own, and a reader adding the columns has what the
// store holds rather than what it claims; the heap sample is where the run
// shows in bytes the runtime counted. The second round had a family of its
// own for the heap sample, whose timed
// loop was a read so that the same row said what the option cost a read; it
// is gone, and the snapshot rows are what its two cells paid for. What its
// loop timed was a path the option does not reach: a lookup never touches
// the sorted run, and the arena package counts the predicate sites the option
// adds to its source with a test, of which the two walks are two and neither
// lookup is one, so a read row on the option confirmed that test at the price
// of two cells. The bytes per entry are a fact about the built store and not
// about the loop, so they are reported from the rows whose loops the option
// does reach, and a reader who wants the read cost of the option has the
// package's count.
//
// The off rows are the rows that matter most, and they exist so that what a
// store pays with the option off is measured beside what it pays with the
// option on rather than assumed to be nothing. What the off rows cannot show
// is what the store paid before the option existed, because no build without
// it remains; the arena package counts the predicate sites the option adds to
// an unordered table with a test over its own source, and that count is the
// whole of what an off store pays for the option's existence.
//
// # What every cell shares
//
// Seeds are the harness's. Traces are precomputed. Values come from the
// harness's ring, and a key's next value is chosen from a per-key count so
// that two consecutive writes to one key never carry the same bytes, which
// the ring alone does not guarantee. Every timed write is timed with two
// clock reads, a fixed cost every configuration pays alike and which the
// ring's median includes. Every cell prepares under harness.Setup, verifies a
// sample of what it wrote before and after timing, and reports anything that
// is not time under a named unit. Every cell runs on one goroutine, so
// nothing here names harness.MaxProcs.
//
// The lists of cells are functions of the key count they are built for,
// because which rows collapse and which widening rows are within reach are
// facts about the store at that count. The benchmarks build their lists at
// the count the run scales to, and the tests that hold the registrations
// build theirs at the full count, which is the count a measurement runs.
//
// Every package-level identifier here begins with "rmsweep", which is this
// file's group key.

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory"
)

// rmsweepKeys is the key count every sweep here runs at, before the smoke
// scaling.
//
// It is what the setup budget affords for the most expensive population in
// the file, which is a directory kind at the largest occupancy: an atomic
// batch clones every segment it touches, a batch of a few hundred keys
// touches most of a shard's segments, and the copying therefore grows with
// the square of the key count divided by the batch size, whatever the
// configuration. Twenty thousand keeps that inside the budget with room on
// the machine these cells were built on, and it is the count the layout cells
// settled on for the same reason. What it gives up is stated at the top of
// the file: the design sweeps shard sizing at a million keys, where
// every shard holds thousands of entries, and here a shard holds thousands
// only at the smallest shard counts.
const rmsweepKeys = 20_000

// rmsweepKeyLen and rmsweepValueLen are the headline shape's, so that a row
// here lines up with a row in the ratio tables.
const (
	rmsweepKeyLen   = 16
	rmsweepValueLen = 64
)

// rmsweepPopulateBatch is how many keys one atomic batch carries when a
// directory kind is populated.
//
// The batch's plan compares each key with every earlier key of the batch, so
// the plan grows with the square of the batch, while the copying grows with
// the key count divided by it; a few hundred keeps both small at the counts
// these cells populate, and it is between the two sizes the stats and layout
// cells chose for their own populations.
const rmsweepPopulateBatch = 512

// rmsweepLatencyRing is how many timed writes a tail is computed over. The
// ring keeps the most recent samples when a loop outruns it, and the cell
// reports how many the percentiles were taken from.
const rmsweepLatencyRing = 1 << 18

// rmsweepTraceLen is the length of every access trace here, the same as the
// ratio cells'.
const rmsweepTraceLen = 1 << 16

// rmsweepDefaultShards is the shard count a caller who configures nothing
// gets today, restated here because the memory package does not export it.
// The probe and ordered cells pass it and name it, so that when decision
// point 24 or 28 moves the default their rows still say what they ran at.
const rmsweepDefaultShards = 64

// rmsweepDefaultOccupancy is the segment occupancy a directory kind is built
// with when Config.MaxShardEntries is zero, restated here because the
// directory package's constant is not reachable from this module. The probe
// cells pass it and name it, for the reason rmsweepDefaultShards gives.
const rmsweepDefaultOccupancy = 64

// rmsweepWideningMinShardEntries is the fewest entries a shard may hold for
// the widening family to run at that shard count.
//
// The plan crosses exactly one widening per shard only while the room a shard
// has before its capacity, and the room it has after doubling, are both large
// beside what hashing spreads across the shards, which grows with the square
// root of a shard's count while the room grows with the count itself. A
// hundred and fifty is where the plan sits six standard deviations inside the
// window at this file's key count, and TestRMSweepWideningPlanCrossesOnce
// holds the arithmetic on a probe; a shard count that leaves a shard with
// fewer is out, because a row that fails its own assertion one run in a
// thousand is a row nobody can rerun.
const rmsweepWideningMinShardEntries = 150

// rmsweepWideningSigmas is how many standard deviations of the hashing spread
// the widening plan is held inside its window by, on every row the family
// runs.
const rmsweepWideningSigmas = 6

// rmsweepWideningMaxCopies is the most entries a widening plan may copy
// through the segment clones its inserts perform, counted as the occupancy
// times the plan's inserts, for the row to run.
//
// It is what the cell budget affords: a single insert on a directory kind
// clones the segment it lands in, whose size is bounded by the occupancy, so
// the product bounds the copying a plan does whatever the shard count, and
// the rows above it are the ones whose inserts alone, before any widening,
// take one execution of the cell past its budget. The file's header says why
// those rows are cut rather than given a shorter plan.
const rmsweepWideningMaxCopies = 1 << 25

// rmsweepOrderedLag is how many writes behind its timed write an ordered
// insert or delete row's untimed companion runs. One write, so that the
// store's size is never more than one entry from the count the row names.
const rmsweepOrderedLag = 1

// rmsweepArenaEngine is the name the sweeps give the arena kind, which is the
// one kind that honours the ordered-scan option.
const rmsweepArenaEngine = "mem-rmk"

// rmsweepScanLimit is how many keys the range row asks for. It is the
// balanced half's limit, so that the two halves' range rows read against
// each other, and TestRMSweepWalkCellsAreTheReferenceAndTheRange holds the
// two constants together.
const rmsweepScanLimit = 100

// rmsweepScanStartPercent is the rank of the range row's start as a
// percentage of the sorted key set: the middle. The file's header says why
// the rank is fixed rather than drawn from the key set.
const rmsweepScanStartPercent = 50

// rmsweepOrderedRunBytes is what the ordered run holds per entry the index
// names, as the arena package's header states it: one identifier of four
// bytes. The store's own accounting sums the index and the arena and nothing
// for the run, which TestRMSweepClaimedBytesOmitTheOrderedRun holds, so the
// walk rows report the run at this figure beside the store's own.
const rmsweepOrderedRunBytes = 4

// The labels the names carry for the axes that are not numbers.
const (
	rmsweepProbeSWAR    = "swar"
	rmsweepProbeRuntime = "runtime"
	rmsweepOrderedOn    = "on"
	rmsweepOrderedOff   = "off"
	rmsweepRouteMerge   = "merge"
	rmsweepRouteSort    = "sort"
	rmsweepViewLive     = "live"
	rmsweepViewSnapshot = "snapshot"
)

// rmsweepParams describes one cell of the three sweeps. Every field that is
// set appears in the cell's name, for the reason [harness.Params] gives, and
// a family leaves the axes it does not vary at their zero value so that they
// do not appear.
type rmsweepParams struct {
	// Engine names the implementation under test, as the engines package
	// names it.
	Engine string
	// Probe names the form of control-byte probe the engine's table reads
	// with, on the probe cells alone.
	Probe string
	// Shards is the store's shard count, named whenever a cell sets it.
	Shards int
	// Occupancy is Config.MaxShardEntries, the mean segment occupancy a
	// directory grows to keep, on the directory kinds alone. It is what the
	// store is built with.
	Occupancy int
	// OccupancyTo is the largest occupancy of the range this row stands for,
	// when the occupancy is inert at the row's shard count and key count and
	// the row stands for every occupancy from Occupancy up to it; it is zero
	// on a row that stands for one occupancy.
	OccupancyTo int
	// Ordered is the ordered-scan option's label, on the arena kind alone.
	Ordered string
	// Keys, KeyLen and ValueLen are the key set's shape.
	Keys, KeyLen, ValueLen int
	// Dist is the read distribution, on the families that read.
	Dist harness.Distribution
	// Write is the write type, on the families that write.
	Write harness.WriteType
	// Hit is the percentage of reads that find a key, named on the probe
	// cells, which are the family that sweeps it.
	Hit int
	// Inserts is how many fresh keys one plan of the widening family inserts.
	Inserts int
	// Route says how the walk cell produced an ordered walk: through the
	// store's merge of its sorted runs, or through a full walk sorted by the
	// caller.
	Route string
	// View says which view the walk cell walked: the live table, or a
	// snapshot of it taken through a consistent enumeration.
	View string
	// StartPercent is the rank of the scan's start as a percentage of the
	// sorted key set, on the range row alone; a row whose Limit is zero has
	// no start.
	StartPercent int
	// Limit is how many keys the scan asks for, on the range row alone; zero
	// is the whole walk.
	Limit int
}

// Name renders the parameters as a sub-benchmark path, in a fixed order so
// that benchstat can pair two runs of one cell.
func (p rmsweepParams) Name() string {
	var b strings.Builder
	add := func(k, v string) {
		if b.Len() > 0 {
			b.WriteByte('/')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(v)
	}
	add("engine", p.Engine)
	if p.Probe != "" {
		add("probe", p.Probe)
	}
	if p.Shards > 0 {
		add("shards", strconv.Itoa(p.Shards))
	}
	if p.Occupancy > 0 {
		add("occ", p.OccupancyLabel())
	}
	if p.Ordered != "" {
		add("ordered", p.Ordered)
	}
	add("keys", rmsweepCount(p.Keys))
	add("klen", strconv.Itoa(p.KeyLen))
	add("val", strconv.Itoa(p.ValueLen))
	if p.Dist != "" {
		add("dist", string(p.Dist))
	}
	if p.Write != "" {
		add("write", string(p.Write))
	}
	if p.Probe != "" {
		add("hit", strconv.Itoa(p.Hit))
	}
	if p.Inserts > 0 {
		add("inserts", rmsweepCount(p.Inserts))
	}
	if p.Route != "" {
		add("route", p.Route)
	}
	if p.View != "" {
		add("view", p.View)
	}
	if p.Limit > 0 {
		add("start", strconv.Itoa(p.StartPercent)+"pct")
		add("limit", strconv.Itoa(p.Limit))
	}
	return b.String()
}

// OccupancyLabel renders the occupancy for a cell name: the one occupancy the
// row was built at, or the range it stands for as the lowest and the highest
// joined by a hyphen, the way the eviction cells render a range of value
// lengths.
func (p rmsweepParams) OccupancyLabel() string {
	if p.OccupancyTo > 0 {
		return strconv.Itoa(p.Occupancy) + "-" + strconv.Itoa(p.OccupancyTo)
	}
	return strconv.Itoa(p.Occupancy)
}

// rmsweepCount renders a key count the way the harness renders one, through
// the harness's own name so that the rendering cannot drift from the ratio
// cells'.
func rmsweepCount(n int) string {
	name := harness.Params{Keys: n}.Name()
	for part := range strings.SplitSeq(name, "/") {
		if v, ok := strings.CutPrefix(part, "keys="); ok {
			return v
		}
	}
	return strconv.Itoa(n)
}

// rmsweepOccupancies returns the segment occupancies the shard-sizing sweep
// walks, which are the design's, smallest first.
func rmsweepOccupancies() []int { return []int{128, 256, 512, 1024, 4096} }

// rmsweepShardCounts returns the shard counts the shard-sizing sweep walks,
// which are the design's.
func rmsweepShardCounts() []int { return []int{1, 16, 64, 128, 256, 512, 1024} }

// rmsweepDirectoryKinds returns the two kinds Config.MaxShardEntries reaches,
// which are the two the shard-sizing sweep runs.
func rmsweepDirectoryKinds() []memory.EngineKind {
	return []memory.EngineKind{memory.EngineDirSwiss, memory.EngineDirMap}
}

// rmsweepEngineName renders a kind under the name the sweeps use for it.
func rmsweepEngineName(kind memory.EngineKind) string { return "mem-" + kind.String() }

// rmsweepKindOf resolves a sweep name back to its kind, and reports false for
// a name that is not a candidate kind's, which is how the shipped balanced
// store is told apart from the candidates in the probe cells.
func rmsweepKindOf(name string) (memory.EngineKind, bool) {
	for _, kind := range memory.EngineKinds() {
		if kind != memory.EngineDefault && rmsweepEngineName(kind) == name {
			return kind, true
		}
	}
	return memory.EngineDefault, false
}

// rmsweepShardExpects returns how many entries a directory kind presizes each
// shard for when it is built for keys over shards: the share, and one more.
//
// It restates the directory's own presize, which the directory package
// documents on its expected-entries field and this module cannot import, for
// the two decisions this file makes from it: which occupancies are inert at a
// shard count, and which are within one doubling of a widening. Both are
// held to the real store by tests, TestRMSweepInertRangeIsOneStore and
// TestRMSweepWideningPlanCrossesOnce, so a change to the presize fails here
// rather than moving a row quietly.
func rmsweepShardExpects(keys, shards int) int { return keys/shards + 1 }

// rmsweepOneSegment reports whether a directory kind built for keys over
// shards at the occupancy presizes each shard with a single segment, which is
// when the occupancy is inert: a shard that expects no more than one
// segment's worth is built with one segment sized for what it expects,
// whatever the occupancy, and only an insert past its capacity would tell the
// occupancies apart.
func rmsweepOneSegment(keys, shards, occupancy int) bool {
	return rmsweepShardExpects(keys, shards) <= occupancy
}

// rmsweepWideningWithinReach reports whether a shard of a directory kind built
// for keys over shards at the occupancy is within one doubling of its
// capacity, which is when the widening plan reaches a widening. A shard built
// with several segments always is, because the segment count is the smallest
// power of two that holds what the shard expects; a shard built with one
// segment is when that segment's occupancy is under twice what the shard
// expects.
func rmsweepWideningWithinReach(keys, shards, occupancy int) bool {
	return occupancy < 2*rmsweepShardExpects(keys, shards)
}

// rmsweepWideningPlan returns how many fresh keys one plan of the widening
// family inserts into a store of keys: half as many again, for the reason the
// file's header gives.
func rmsweepWideningPlan(keys int) int { return keys + keys/2 }

// rmsweepWideningFits reports whether a plan of inserts at an occupancy
// copies no more than [rmsweepWideningMaxCopies] entries through its segment
// clones, which is whether the row fits the cell budget.
func rmsweepWideningFits(occupancy, inserts int) bool {
	return occupancy*inserts <= rmsweepWideningMaxCopies
}

// rmsweepWideningRing returns the ring capacity the widening family times a
// plan of inserts into: the most whole plans that fit the file's ring, and
// one plan at the least. A ring that holds whole plans holds, whatever it
// kept, exactly the plan's share of widenings, so the percentile the cell
// reports for them is arithmetic and not an estimate.
func rmsweepWideningRing(inserts int) int {
	return max(rmsweepLatencyRing/inserts, 1) * inserts
}

// rmsweepWideningPercentile returns the percentile at and above which a
// plan's widenings sit in its tail when they are its slowest inserts: a
// hundred less the widenings' share of the inserts, which is the shard
// count's share of the plan.
func rmsweepWideningPercentile(shards, inserts int) float64 {
	return 100 * (1 - float64(shards)/float64(inserts))
}

// rmsweepWideningRankPercentile returns the percentile to ask a ring of kept
// samples for the latency at the widenings' own rank: the sample as many
// places from the top as the ring holds widenings, which is the cheapest
// widening when they are the slowest inserts. The ring resolves a percentile
// to a sample by truncating its product with the count, so the rank is asked
// for at its midpoint rather than at its edge, where a rounding either way
// would hand back a neighbour. A ring that holds other than whole plans has
// no exact widening count, and is refused.
func rmsweepWideningRankPercentile(kept, shards, inserts int) (float64, error) {
	if kept <= 0 || kept%inserts != 0 {
		return 0, fmt.Errorf("the ring kept %d samples, which is not a whole number of plans of %d inserts, so the widenings it holds cannot be counted", kept, inserts)
	}
	widenings := kept / inserts * shards
	rank := kept - widenings
	return 100 * (float64(rank) + 0.5) / float64(kept), nil
}

// rmsweepShardCells returns the shard-sizing grid at a key count, one cell
// per kind, shard count and occupancy, shaped for one family by the fields it
// sets, with the occupancies that are inert at a shard count collapsed into
// one row named for their range and built at the lowest of them. A range of
// one occupancy is a plain row, because there is nothing to collapse.
func rmsweepShardCells(shape rmsweepParams, keys int) []rmsweepParams {
	kinds, shards, occupancies := rmsweepDirectoryKinds(), rmsweepShardCounts(), rmsweepOccupancies()
	out := make([]rmsweepParams, 0, len(kinds)*len(shards)*len(occupancies))
	for _, kind := range kinds {
		for _, shards := range shards {
			for i, occupancy := range occupancies {
				p := shape
				p.Engine, p.Shards, p.Occupancy = rmsweepEngineName(kind), shards, occupancy
				p.Keys, p.KeyLen, p.ValueLen = keys, rmsweepKeyLen, rmsweepValueLen
				if rmsweepOneSegment(keys, shards, occupancy) && i < len(occupancies)-1 {
					p.OccupancyTo = occupancies[len(occupancies)-1]
					out = append(out, p)
					break
				}
				out = append(out, p)
			}
		}
	}
	return out
}

// rmsweepShardWriteCells returns the write family's cells at a key count.
func rmsweepShardWriteCells(keys int) []rmsweepParams {
	return rmsweepShardCells(rmsweepParams{Write: harness.Overwrite}, keys)
}

// rmsweepShardReadCells returns the read family's cells at a key count.
func rmsweepShardReadCells(keys int) []rmsweepParams {
	return rmsweepShardCells(rmsweepParams{Dist: harness.Uniform}, keys)
}

// rmsweepShardWideningCells returns the widening family's cells at a key
// count: every kind, shard count and occupancy of the grid at which a shard
// holds enough entries for the plan's count to be certain, is within one
// doubling of a widening, and copies no more than the cell budget affords,
// each with the plan's size in its name.
func rmsweepShardWideningCells(keys int) []rmsweepParams {
	kinds, shards, occupancies := rmsweepDirectoryKinds(), rmsweepShardCounts(), rmsweepOccupancies()
	out := make([]rmsweepParams, 0, len(kinds)*len(shards)*len(occupancies))
	for _, kind := range kinds {
		for _, shards := range shards {
			if keys/shards < rmsweepWideningMinShardEntries {
				continue
			}
			for _, occupancy := range occupancies {
				if !rmsweepWideningWithinReach(keys, shards, occupancy) || !rmsweepWideningFits(occupancy, rmsweepWideningPlan(keys)) {
					continue
				}
				out = append(out, rmsweepParams{
					Engine: rmsweepEngineName(kind), Shards: shards, Occupancy: occupancy,
					Keys: keys, KeyLen: rmsweepKeyLen, ValueLen: rmsweepValueLen,
					Write: harness.Insert, Inserts: rmsweepWideningPlan(keys),
				})
			}
		}
	}
	return out
}

// rmsweepShardAxisMismatch reports whether the engines package says the shard
// count or the expected entries do not reach what a cell of the shard-sizing
// sweep measures on the named engine. The sweep varies both, so an engine
// whose factory declares that its table ignores either, or honours the shard
// count for its sweeper alone, would be one state measured under many names;
// the sweep asks all three flags rather than the one it expects to be set,
// because the question is whether the axis reaches the table and any of the
// three is a way it does not.
func rmsweepShardAxisMismatch(engine string) error {
	f, ok := engines.Lookup(engine)
	if !ok {
		return fmt.Errorf("%q is not an engine the engines package registers", engine)
	}
	switch {
	case f.IgnoresShards:
		return fmt.Errorf("%s ignores its shard count, so a sweep of it over shards would be one state under many names", engine)
	case f.IgnoresExpectedEntries:
		return fmt.Errorf("%s ignores its expected entries, so a sweep that presizes it would be one state under many names", engine)
	case f.ShardsPartitionOnlyTheSweeper:
		return fmt.Errorf("%s honours its shard count for its sweeper alone, which the sweep does not measure", engine)
	}
	return nil
}

// rmsweepNewDirectory builds a directory store at the cell's shard count and
// occupancy, presized for its keys so that the population widens nothing. It
// asks the engines package first whether the shard count and the presize
// reach the table, because the sweep varies both.
func rmsweepNewDirectory(b *testing.B, p rmsweepParams) *memory.ReadMostly {
	b.Helper()
	if err := rmsweepShardAxisMismatch(p.Engine); err != nil {
		b.Fatal(err)
	}
	kind, ok := rmsweepKindOf(p.Engine)
	if !ok {
		b.Fatalf("%q is not a candidate kind's name", p.Engine)
	}
	cfg := memory.Config{
		Engine:          kind,
		Shards:          p.Shards,
		MaxShardEntries: p.Occupancy,
		ExpectedEntries: p.Keys,
	}
	if err := cfg.Validate(memory.EngineCOW); err != nil {
		b.Fatal(err)
	}
	return memory.NewReadMostly(cfg)
}

// rmsweepOccupancyMismatch reports whether a store's own figures say it was
// built at an occupancy other than the one its cell names.
//
// A directory's collector cost per entry is what an entry costs plus a
// per-segment term divided by what a segment holds, so the term falls in
// proportion as the occupancy rises, and that is the one place the occupancy
// a table was built with reaches the public surface. Two empty references at
// the two smallest occupancies of the sweep give the entry cost and the term
// without restating either from the directory package, and the store's figure
// must be the term rescaled to its own occupancy. The references are built at
// one shard, because the figure is a property of the segment type and the
// occupancy and of nothing else, which is what makes an empty store a
// reference at all.
func rmsweepOccupancyMismatch(kind memory.EngineKind, occupancy int, got iqkvs.Stats) error {
	occupancies := rmsweepOccupancies()
	at := func(occ int) float64 {
		ref := memory.NewReadMostly(memory.Config{Engine: kind, Shards: 1, MaxShardEntries: occ})
		defer func() { _ = ref.Close() }()
		return ref.Stats().GCPointersPerEntry
	}
	low, high := occupancies[0], occupancies[1]
	gLow, gHigh := at(low), at(high)
	// g(occ) = entry + term/occ, so two occupancies give the term and then
	// the entry cost.
	term := (gLow - gHigh) / (1/float64(low) - 1/float64(high))
	entry := gLow - term/float64(low)
	want := entry + term/float64(occupancy)
	if math.Abs(got.GCPointersPerEntry-want) > 1e-6*want {
		return fmt.Errorf("the store reports %.6f collector pointers per entry, and a %s built at an occupancy of %d would report %.6f, so the occupancy did not reach the directory",
			got.GCPointersPerEntry, rmsweepEngineName(kind), occupancy, want)
	}
	return nil
}

// rmsweepPopulateBatched fills a store through its atomic batch, in batches
// of [rmsweepPopulateBatch], every key with one value.
func rmsweepPopulateBatched(s *memory.ReadMostly, keys []string, value []byte) error {
	ctx := context.Background()
	items := make([]iqkvs.SetItem, 0, rmsweepPopulateBatch)
	for start := 0; start < len(keys); start += rmsweepPopulateBatch {
		items = items[:0]
		for _, k := range keys[start:min(start+rmsweepPopulateBatch, len(keys))] {
			items = append(items, iqkvs.SetItem{Key: k, Value: value})
		}
		if err := s.AtomicSetMany(ctx, items); err != nil {
			return err
		}
	}
	return nil
}

// rmsweepPopulateSingly fills a store one write at a time, every key with one
// value, which is how a caller writes and the state the arena kind's cells
// measure.
func rmsweepPopulateSingly(s iqkvs.Store, keys []string, value []byte) error {
	ctx := context.Background()
	for _, k := range keys {
		if err := s.Set(ctx, k, value); err != nil {
			return err
		}
	}
	return nil
}

// rmsweepSpareKeys returns n keys from the range above the populated one,
// which are absent by construction: the miss reads, the ordered insert row
// and the widening plan draw from them.
func rmsweepSpareKeys(keys, n, keyLen int) []string {
	spare := make([]string, n)
	for i := range spare {
		spare[i] = harness.MakeKey(keys+i, keyLen)
	}
	return spare
}

// rmsweepNextValue returns the value key k receives on its next overwrite.
//
// A per-key count rather than the write count, because the ring's values
// repeat every so many writes and a key visited that many writes apart would
// be handed the bytes it already holds, which on the arena kind is a
// metadata write that appends nothing to its arena and not the class the
// cell claims. Advancing
// each key's own count by one per visit means consecutive writes to one key
// are consecutive ring entries, which are never equal, and the first
// overwrite of a key populated with the ring's first value is its second.
// TestRMSweepConsecutiveValuesDiffer holds it.
func rmsweepNextValue(values [][]byte, visits []uint32, k int) []byte {
	visits[k]++
	return values[int(visits[k]%uint32(len(values)))]
}

// rmsweepVerifyStore samples the store, one key in sixteen, and fails the cell
// when a key that was written is missing or the wrong shape.
func rmsweepVerifyStore(b *testing.B, s iqkvs.Store, keys []string, value []byte) {
	b.Helper()
	ctx := context.Background()
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, ok, err := s.Get(ctx, keys[i])
		if err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
		if err := harness.Verify(value, v, ok); err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
	}
}

// rmsweepVerifyAbsent samples the spare keys and fails the cell when one of
// them is present, because a miss cell whose misses hit measures the wrong
// path.
func rmsweepVerifyAbsent(b *testing.B, s iqkvs.Store, spare []string) {
	b.Helper()
	ctx := context.Background()
	for i := 0; i < len(spare); i += max(len(spare)/16, 1) {
		switch _, ok, err := s.Get(ctx, spare[i]); {
		case err != nil:
			b.Fatalf("spare key %d: %v", i, err)
		default:
			if ok {
				b.Fatalf("spare key %d is present, and the spare range is drawn from because it is absent by construction", i)
			}
		}
	}
}

// rmsweepReportTail reports the percentiles of the timed writes and how many
// samples they were taken from. The maximum is the hundredth percentile of
// the ring, which is the largest sample kept.
func rmsweepReportTail(b *testing.B, lat *harness.ExpiryLatencies) {
	b.Helper()
	ps := lat.Percentiles(50, 99, 99.9, 100)
	b.ReportMetric(float64(ps[0]), "p50-ns")
	b.ReportMetric(float64(ps[1]), "p99-ns")
	b.ReportMetric(float64(ps[2]), "p999-ns")
	b.ReportMetric(float64(ps[3]), "max-ns")
	b.ReportMetric(float64(lat.Kept()), "samples")
	if lat.Total() > lat.Kept() {
		b.Logf("the loop timed %d writes and the ring kept the last %d, which is what the tail is taken over", lat.Total(), lat.Kept())
	}
}

// rmsweepReportIndex reports the store's own index bytes, whole and per entry,
// under a unit prefixed as the caller says. The file's header says what the
// figure holds on each directory kind.
func rmsweepReportIndex(b *testing.B, prefix string, st iqkvs.Stats, keys int) {
	b.Helper()
	b.ReportMetric(float64(st.IndexBytes), prefix+"index-B")
	b.ReportMetric(float64(st.IndexBytes)/float64(keys), prefix+"index-B/entry")
}

// rmsweepCheckEntries fails the cell when the store holds other than the keys
// it was given, which is the shape of a population that quietly refused some
// of them.
func rmsweepCheckEntries(b *testing.B, st iqkvs.Stats, keys int) {
	b.Helper()
	if st.Entries != int64(keys) {
		b.Fatalf("the store holds %d entries and the cell wrote %d", st.Entries, keys)
	}
}

// rmsweepCheckUnwidened fails the cell when a population widened a directory,
// because every directory cell here presizes its store so that the population
// widens nothing, and a cell whose store had already widened once would be
// measuring a store its name does not describe.
func rmsweepCheckUnwidened(b *testing.B, st iqkvs.Stats) {
	b.Helper()
	if st.Resizes != 0 {
		b.Fatalf("the population widened %d directories, and the store is presized so that it widens none", st.Resizes)
	}
}

// BenchmarkRMSweepShardWrite is the overwrite half of B-RM-09's write tail: an
// overwrite on a directory kind, timed write by write, at every shard count
// and occupancy of the design's grid, with the inert occupancies
// collapsed as the file's header says.
//
// The tail is the steady state's, and the cell asserts that every write
// published a generation and that no directory widened while the timer ran,
// so a row here is an overwrite's tail and nothing else. The tail that
// contains a widening is [BenchmarkRMSweepShardWidening].
func BenchmarkRMSweepShardWrite(b *testing.B) {
	for _, p := range rmsweepShardWriteCells(scaleKeys(rmsweepKeys)) {
		b.Run(p.Name(), func(b *testing.B) { rmsweepRunShardWrite(b, p) })
	}
}

func rmsweepRunShardWrite(b *testing.B, p rmsweepParams) {
	ctx := context.Background()
	var (
		s      *memory.ReadMostly
		keys   []string
		values [][]byte
		visits []uint32
		trace  harness.Trace
		lat    *harness.ExpiryLatencies
		before iqkvs.Stats
	)
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		visits = make([]uint32, p.Keys)
		trace = harness.NewTrace(harness.Uniform, p.Keys, rmsweepTraceLen)
		lat = harness.ExpiryLatencyRing(rmsweepLatencyRing)
		s = rmsweepNewDirectory(b, p)
		if err := rmsweepPopulateBatched(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		kind, _ := rmsweepKindOf(p.Engine)
		before = s.Stats()
		rmsweepCheckEntries(b, before, p.Keys)
		rmsweepCheckUnwidened(b, before)
		if err := rmsweepOccupancyMismatch(kind, p.Occupancy, before); err != nil {
			b.Fatal(err)
		}
		rmsweepVerifyStore(b, s, keys, values[0])
	})

	writes, i := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		k := trace.At(i)
		v := rmsweepNextValue(values, visits, k)
		t := time.Now()
		err := s.Set(ctx, keys[k], v)
		lat.Add(int64(time.Since(t)))
		if err != nil {
			b.Fatal(err)
		}
		writes++
		i++
	}
	b.StopTimer()

	after := s.Stats()
	if got := after.Publications - before.Publications; got != uint64(writes) {
		b.Fatalf("the cell timed %d writes and the store published %d generations, so what was timed is not one publication per write", writes, got)
	}
	if got := after.Resizes - before.Resizes; got != 0 {
		b.Fatalf("the key set is stable and %d directories widened inside the timed region, so the tail includes a growth the cell does not claim", got)
	}
	b.ReportMetric(0, "widenings")
	rmsweepReportTail(b, lat)
	rmsweepReportIndex(b, "", after, p.Keys)
	rmsweepVerifyStore(b, s, keys, values[0])
}

// BenchmarkRMSweepShardWidening is the growing half of B-RM-09's write tail:
// a plan of fresh inserts on a directory kind that carries every shard across
// exactly one widening, timed write by write, at every configuration of the
// grid at which the plan's count is certain, as the file's header says.
//
// The loop's unit is the plan, and the store is rebuilt between plans outside
// the timer, so every plan crosses the same widening from the same built
// store. The cell asserts from the store's counters that each plan widened
// exactly one directory per shard and published one generation per insert,
// so a row here is the tail of an insert stream that contains its widenings
// and the count of them is in the row.
func BenchmarkRMSweepShardWidening(b *testing.B) {
	for _, p := range rmsweepShardWideningCells(scaleKeys(rmsweepKeys)) {
		b.Run(p.Name(), func(b *testing.B) { rmsweepRunShardWidening(b, p) })
	}
}

func rmsweepRunShardWidening(b *testing.B, p rmsweepParams) {
	ctx := context.Background()
	kind, _ := rmsweepKindOf(p.Engine)
	var (
		s     *memory.ReadMostly
		keys  []string
		spare []string
		value []byte
		lat   *harness.ExpiryLatencies
		built iqkvs.Stats
	)
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	build := func() {
		b.Helper()
		s = rmsweepNewDirectory(b, p)
		if err := rmsweepPopulateBatched(s, keys, value); err != nil {
			b.Fatal(err)
		}
		built = s.Stats()
		rmsweepCheckEntries(b, built, p.Keys)
		rmsweepCheckUnwidened(b, built)
		if err := rmsweepOccupancyMismatch(kind, p.Occupancy, built); err != nil {
			b.Fatal(err)
		}
		rmsweepVerifyStore(b, s, keys, value)
		rmsweepVerifyAbsent(b, s, spare)
	}
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		spare = rmsweepSpareKeys(p.Keys, p.Inserts, p.KeyLen)
		value = harness.Params{ValueLen: p.ValueLen}.Value()
		lat = harness.ExpiryLatencyRing(rmsweepWideningRing(p.Inserts))
		build()
	})

	var rebuilt time.Duration
	var after iqkvs.Stats
	b.ReportAllocs()
	for i := range b.N {
		for _, k := range spare {
			t := time.Now()
			err := s.Set(ctx, k, value)
			lat.Add(int64(time.Since(t)))
			if err != nil {
				b.Fatal(err)
			}
		}
		// The plan's check and the rebuild that follows it are bookkeeping
		// and not inserts, so the timer stops for both: the check reads the
		// store's counters across every shard, and the store that has
		// widened is not the store the row names, so the next plan runs
		// from a fresh one, built outside the timer and held to the same
		// budget the setup was.
		b.StopTimer()
		after = s.Stats()
		if err := rmsweepWideningMismatch(p, built, after); err != nil {
			b.Fatal(err)
		}
		if i < b.N-1 {
			_ = s.Close()
			s = nil
			rebuilt += rmsweepRebuild(b, build)
		}
		b.StartTimer()
	}
	b.StopTimer()

	b.ReportMetric(float64(p.Shards), "widenings/op")
	b.ReportMetric(float64(len(spare)), "inserts/op")
	b.ReportMetric(float64(rebuilt)/float64(time.Millisecond), "rebuild-ms")
	rmsweepReportTail(b, lat)
	// The percentile the widenings sit at and above when they are the plan's
	// slowest inserts, and the latency the ring holds at their rank, so that
	// the row says which of its percentiles can hold one; the file's header
	// says why this is reported rather than stated. The framework prints a
	// metric this close to a hundred to a tenth, so a plan whose widenings
	// are one shard's among many thousands of inserts shows a hundred, which
	// is the maximum, and the exact figure is the widenings over the inserts,
	// both of which the row reports whole.
	b.ReportMetric(rmsweepWideningPercentile(p.Shards, p.Inserts), "widening-pctl")
	rankPctl, err := rmsweepWideningRankPercentile(lat.Kept(), p.Shards, p.Inserts)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(lat.Percentiles(rankPctl)[0]), "widening-pctl-ns")
	rmsweepReportIndex(b, "", built, p.Keys)
	rmsweepReportIndex(b, "widened-", after, p.Keys+len(spare))
	rmsweepVerifyStore(b, s, keys, value)
	rmsweepVerifyStore(b, s, spare, value)
}

// rmsweepRebuild runs a store's rebuild under the setup budget and returns
// what it took. It is the setup guard's rule applied inside a loop the guard
// cannot see, because a rebuild is a population and a population that outran
// the budget would take the cell past its own.
func rmsweepRebuild(b *testing.B, build func()) time.Duration {
	b.Helper()
	start := time.Now()
	build()
	took := time.Since(start)
	if took > harness.SetupBudget {
		b.Fatalf("a rebuild of the store between plans took %v, over the %v budget for one setup of one cell", took.Round(time.Millisecond), harness.SetupBudget)
	}
	return took
}

// rmsweepWideningMismatch reports whether one plan did other than the
// widening row claims: one widening per shard, one publication per insert,
// and a store that grew by exactly the plan.
func rmsweepWideningMismatch(p rmsweepParams, built, after iqkvs.Stats) error {
	if got := after.Resizes - built.Resizes; got != uint64(p.Shards) {
		return fmt.Errorf("the plan inserted %d keys into %d shards and %d directories widened, so the plan did not carry every shard across exactly one widening", p.Inserts, p.Shards, got)
	}
	if got := after.Publications - built.Publications; got != uint64(p.Inserts) {
		return fmt.Errorf("the plan inserted %d keys and the store published %d generations, so what was timed is not one publication per insert", p.Inserts, got)
	}
	if want := int64(p.Keys + p.Inserts); after.Entries != want {
		return fmt.Errorf("the store holds %d entries after the plan and should hold %d", after.Entries, want)
	}
	return nil
}

// BenchmarkRMSweepShardRead is the read half of B-RM-09: a read with nothing
// else happening, on a directory kind, at every shard count and occupancy of
// the grid, with the inert occupancies collapsed as the file's header says.
//
// Its mean is what the record's rule holds within two per cent of the best,
// and the file's header says why the mean stands for the median. The index
// bytes are reported here as well as in the write families so that a row of
// any family carries the third quantity beside its own.
func BenchmarkRMSweepShardRead(b *testing.B) {
	for _, p := range rmsweepShardReadCells(scaleKeys(rmsweepKeys)) {
		b.Run(p.Name(), func(b *testing.B) { rmsweepRunShardRead(b, p) })
	}
}

func rmsweepRunShardRead(b *testing.B, p rmsweepParams) {
	ctx := context.Background()
	var (
		s     *memory.ReadMostly
		keys  []string
		value []byte
		trace harness.Trace
		built iqkvs.Stats
	)
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		value = harness.Params{ValueLen: p.ValueLen}.Value()
		trace = harness.NewTrace(p.Dist, p.Keys, rmsweepTraceLen)
		s = rmsweepNewDirectory(b, p)
		if err := rmsweepPopulateBatched(s, keys, value); err != nil {
			b.Fatal(err)
		}
		kind, _ := rmsweepKindOf(p.Engine)
		built = s.Stats()
		rmsweepCheckEntries(b, built, p.Keys)
		rmsweepCheckUnwidened(b, built)
		if err := rmsweepOccupancyMismatch(kind, p.Occupancy, built); err != nil {
			b.Fatal(err)
		}
		rmsweepVerifyStore(b, s, keys, value)
	})

	local, i := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Get(ctx, keys[trace.At(i)])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			local += len(v)
		}
		i++
	}
	b.StopTimer()
	sink = local

	rmsweepReportIndex(b, "", built, p.Keys)
	rmsweepVerifyStore(b, s, keys, value)
}

// rmsweepProbeEngine is one engine the probe cells read through: the sweep's
// name for it, the kind that builds it, and the probe its table reads with.
type rmsweepProbeEngine struct {
	name  string
	kind  memory.EngineKind
	probe string
}

// rmsweepProbeEngines returns the engines the probe cells read through: the
// two kinds whose tables probe with the swiss package's word-at-a-time form,
// each beside its map twin, which is the same engine with the table replaced
// by a Go map and so reads through the runtime's own probe. The shipped
// balanced store is the striped kind's twin and is named as the sweeps name
// it; the default kind builds it, which rmsweepNewProbeStore resolves.
func rmsweepProbeEngines() []rmsweepProbeEngine {
	return []rmsweepProbeEngine{
		{name: rmsweepEngineName(memory.EngineDirSwiss), kind: memory.EngineDirSwiss, probe: rmsweepProbeSWAR},
		{name: rmsweepEngineName(memory.EngineDirMap), kind: memory.EngineDirMap, probe: rmsweepProbeRuntime},
		{name: rmsweepEngineName(memory.EngineSwissLock), kind: memory.EngineSwissLock, probe: rmsweepProbeSWAR},
		{name: "balanced", kind: memory.EngineDefault, probe: rmsweepProbeRuntime},
	}
}

// rmsweepProbeKeyCounts returns the key counts the probe cells run at: one
// small enough that the store is resident in cache, so that the probe's own
// cost is what a read shows, and the count the budget affords.
func rmsweepProbeKeyCounts() []int { return []int{1_000, rmsweepKeys} }

// rmsweepProbeHitRates returns the hit rates the probe cells run at: every
// read a hit, where the probe stops at its match, and every read a miss,
// where it rejects until it meets an empty slot. The cell knows these two and
// no mixture, because a mixture's number is a blend of two paths.
func rmsweepProbeHitRates() []int { return []int{100, 0} }

// rmsweepProbeCells returns the probe family's cells.
func rmsweepProbeCells() []rmsweepParams {
	probes, counts, hits := rmsweepProbeEngines(), rmsweepProbeKeyCounts(), rmsweepProbeHitRates()
	out := make([]rmsweepParams, 0, len(probes)*len(counts)*len(hits))
	for _, e := range probes {
		for _, keys := range counts {
			for _, hit := range hits {
				p := rmsweepParams{
					Engine: e.name, Probe: e.probe, Shards: rmsweepDefaultShards,
					Keys: scaleKeys(keys), KeyLen: rmsweepKeyLen, ValueLen: rmsweepValueLen,
					Dist: harness.Uniform, Hit: hit,
				}
				if rmsweepHasDirectory(e.kind) {
					p.Occupancy = rmsweepDefaultOccupancy
				}
				out = append(out, p)
			}
		}
	}
	return out
}

// rmsweepHasDirectory reports whether a kind is one of the two the occupancy
// reaches.
func rmsweepHasDirectory(kind memory.EngineKind) bool {
	return slices.Contains(rmsweepDirectoryKinds(), kind)
}

// rmsweepNewProbeStore builds the store a probe cell reads through, at the
// shard count and, where the kind has one, the occupancy the cell names,
// through the front end the kind serves: the read-mostly one where the
// memory package accepts the kind for it, and the balanced one otherwise,
// which is the question the engines package asks.
func rmsweepNewProbeStore(b *testing.B, e rmsweepProbeEngine, p rmsweepParams) iqkvs.ManagedStore {
	b.Helper()
	cfg := memory.Config{Engine: e.kind, Shards: p.Shards, MaxShardEntries: p.Occupancy, ExpectedEntries: p.Keys}
	if e.kind == memory.EngineDefault {
		return memory.NewBalanced(cfg)
	}
	if cfg.Validate(memory.EngineCOW) == nil {
		return memory.NewReadMostly(cfg)
	}
	if err := cfg.Validate(memory.EngineStriped); err != nil {
		b.Fatal(err)
	}
	return memory.NewBalanced(cfg)
}

// BenchmarkRMSweepProbe is the end-to-end half of B-RM-10: a read through the
// whole store, on the kinds whose tables probe with the swiss package's
// word-at-a-time form and on their map twins, at a hit and at a miss, at a
// count resident in cache and at the count the budget affords.
//
// The file's header says why there is no isolated half here and what the
// twins stand in for. The reads all hit or all miss, the trace is uniform,
// and there are no writes, so what a cell measures is the read path with the
// probe varied by the engine and nothing else.
func BenchmarkRMSweepProbe(b *testing.B) {
	for _, p := range rmsweepProbeCells() {
		b.Run(p.Name(), func(b *testing.B) { rmsweepRunProbe(b, p) })
	}
}

func rmsweepRunProbe(b *testing.B, p rmsweepParams) {
	ctx := context.Background()
	engine, ok := rmsweepProbeEngineNamed(p.Engine)
	if !ok {
		b.Fatalf("%q is not an engine the probe cells read through", p.Engine)
	}
	var (
		s     iqkvs.ManagedStore
		keys  []string
		read  []string
		value []byte
		trace harness.Trace
	)
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		value = harness.Params{ValueLen: p.ValueLen}.Value()
		trace = harness.NewTrace(p.Dist, p.Keys, rmsweepTraceLen)
		s = rmsweepNewProbeStore(b, engine, p)
		if err := rmsweepPopulateSingly(s, keys, value); err != nil {
			b.Fatal(err)
		}
		rmsweepVerifyStore(b, s, keys, value)
		switch p.Hit {
		case 100:
			read = keys
		case 0:
			read = rmsweepSpareKeys(p.Keys, p.Keys, p.KeyLen)
			rmsweepVerifyAbsent(b, s, read)
		default:
			b.Fatalf("the probe cells read every key as a hit or every key as a miss, and this one asks for %d per cent", p.Hit)
		}
	})

	local, i := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Get(ctx, read[trace.At(i)])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			local += len(v)
		}
		i++
	}
	b.StopTimer()
	sink = local

	rmsweepVerifyStore(b, s, keys, value)
	if p.Hit == 0 {
		rmsweepVerifyAbsent(b, s, read)
	}
}

// rmsweepProbeEngineNamed returns the probe engine the sweeps name so.
func rmsweepProbeEngineNamed(name string) (rmsweepProbeEngine, bool) {
	for _, e := range rmsweepProbeEngines() {
		if e.name == name {
			return e, true
		}
	}
	return rmsweepProbeEngine{}, false
}

// rmsweepOrderedOptions returns the two settings of the ordered-scan option,
// off first because off is the default and the baseline.
func rmsweepOrderedOptions() []string { return []string{rmsweepOrderedOff, rmsweepOrderedOn} }

// rmsweepOrderedWrites returns the write classes the ordered write cells time,
// one row each: an overwrite, which the option does not touch, an insert,
// which is the class the option adds its search and splice to, and a delete,
// which is the class it adds its filter to.
func rmsweepOrderedWrites() []harness.WriteType {
	return []harness.WriteType{harness.Overwrite, harness.Insert, harness.Delete}
}

// rmsweepOrderedShape returns the fields every ordered cell shares.
func rmsweepOrderedShape(ordered string) rmsweepParams {
	return rmsweepParams{
		Engine: rmsweepArenaEngine, Shards: rmsweepDefaultShards, Ordered: ordered,
		Keys: scaleKeys(rmsweepKeys), KeyLen: rmsweepKeyLen, ValueLen: rmsweepValueLen,
	}
}

// rmsweepOrderedWriteCells returns the ordered write family's cells.
func rmsweepOrderedWriteCells() []rmsweepParams {
	options, writes := rmsweepOrderedOptions(), rmsweepOrderedWrites()
	out := make([]rmsweepParams, 0, len(options)*len(writes))
	for _, ordered := range options {
		for _, w := range writes {
			p := rmsweepOrderedShape(ordered)
			p.Write = w
			out = append(out, p)
		}
	}
	return out
}

// rmsweepOrderedViews returns the two views the walk family walks through,
// the live table first because it is what an enumeration without the
// consistent option takes.
func rmsweepOrderedViews() []string { return []string{rmsweepViewLive, rmsweepViewSnapshot} }

// rmsweepOrderedWalkCells returns the ordered walk family's cells: the whole
// walk with the option off through the live view and with it on through both
// views, and the limited scan from a start with it on through the live view.
// The route follows the option, because with the option off the store has no
// order to give and the caller's sort is the only route there is; the file's
// header says why the off setting has neither a snapshot row nor a range
// row.
func rmsweepOrderedWalkCells() []rmsweepParams {
	walk := func(ordered, view string) rmsweepParams {
		p := rmsweepOrderedShape(ordered)
		p.Route = rmsweepRouteSort
		if ordered == rmsweepOrderedOn {
			p.Route = rmsweepRouteMerge
		}
		p.View = view
		return p
	}
	scan := walk(rmsweepOrderedOn, rmsweepViewLive)
	scan.StartPercent, scan.Limit = rmsweepScanStartPercent, rmsweepScanLimit
	return []rmsweepParams{
		walk(rmsweepOrderedOff, rmsweepViewLive),
		walk(rmsweepOrderedOn, rmsweepViewLive),
		walk(rmsweepOrderedOn, rmsweepViewSnapshot),
		scan,
	}
}

// rmsweepScanRange returns the start key and the expected answer of a walk
// row's enumeration over a sorted key set: no start and the whole set on a
// row whose limit is zero, which is the whole walk, and otherwise the key at
// the named rank and the limit keys from it.
func rmsweepScanRange(sorted []string, startPercent, limit int) (string, []string) {
	if limit == 0 {
		return "", sorted
	}
	rank := len(sorted) * startPercent / 100
	return sorted[rank], sorted[rank:min(rank+limit, len(sorted))]
}

// rmsweepRunBytes returns what the ordered run holds on a built store, at the
// arena package's figure per entry the index names, and zero on a store
// built without the option, whose run is nil.
func rmsweepRunBytes(ordered string, st iqkvs.Stats) float64 {
	if ordered != rmsweepOrderedOn {
		return 0
	}
	return float64(rmsweepOrderedRunBytes) * float64(st.Entries)
}

// rmsweepNewArena builds the arena store with the ordered-scan option as the
// cell names it, and checks from the descriptor that the store took it: an
// ordered store reports bytewise ordering and the ordered-scan capability,
// and an unordered one reports neither, so a request the store did not honour
// fails the cell rather than being measured under the option's name.
func rmsweepNewArena(b *testing.B, p rmsweepParams) *memory.ReadMostly {
	b.Helper()
	kind, ok := rmsweepKindOf(p.Engine)
	if !ok {
		b.Fatalf("%q is not a candidate kind's name", p.Engine)
	}
	cfg := memory.Config{
		Engine:          kind,
		Shards:          p.Shards,
		OrderedScan:     p.Ordered == rmsweepOrderedOn,
		ExpectedEntries: p.Keys,
	}
	if err := cfg.Validate(memory.EngineCOW); err != nil {
		b.Fatal(err)
	}
	s := memory.NewReadMostly(cfg)
	if err := rmsweepOrderingMismatch(s.Descriptor(), cfg.OrderedScan); err != nil {
		_ = s.Close()
		b.Fatal(err)
	}
	return s
}

// rmsweepOrderingMismatch reports whether a descriptor describes a store
// other than the one the option asked for.
func rmsweepOrderingMismatch(d iqkvs.Descriptor, ordered bool) error {
	wantOrdering := iqkvs.Unordered
	if ordered {
		wantOrdering = iqkvs.Bytewise
	}
	if d.Ordering != wantOrdering {
		return fmt.Errorf("the store was built with OrderedScan %t and its descriptor reports %v ordering", ordered, d.Ordering)
	}
	if has := d.Capabilities&iqkvs.CapOrderedScan != 0; has != ordered {
		return fmt.Errorf("the store was built with OrderedScan %t and its descriptor offers the ordered-scan capability: %t", ordered, has)
	}
	return nil
}

// BenchmarkRMSweepOrderedWrite is the write tail of B-RM-11: each write timed
// on its own, on the arena kind with the ordered-scan option off and on, one
// row per write class: the overwrite the option leaves alone, the insert it
// adds a search and a splice to, and the delete it adds a filter to.
//
// The insert and delete rows keep the store at the size the row names with
// an untimed companion write, as the file's header says. Each cell reads the
// store's class counters across the timed region and fails when the writes
// and their companions were not the classes its name claims, so a row here
// is the tail of exactly one class.
func BenchmarkRMSweepOrderedWrite(b *testing.B) {
	for _, p := range rmsweepOrderedWriteCells() {
		b.Run(p.Name(), func(b *testing.B) { rmsweepRunOrderedWrite(b, p) })
	}
}

func rmsweepRunOrderedWrite(b *testing.B, p rmsweepParams) {
	ctx := context.Background()
	var (
		s      *memory.ReadMostly
		keys   []string
		spare  []string
		values [][]byte
		visits []uint32
		trace  harness.Trace
		lat    *harness.ExpiryLatencies
		before iqkvs.Stats
	)
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		spare = rmsweepSpareKeys(p.Keys, p.Keys, p.KeyLen)
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		visits = make([]uint32, p.Keys)
		trace = harness.NewTrace(harness.Uniform, p.Keys, rmsweepTraceLen)
		lat = harness.ExpiryLatencyRing(rmsweepLatencyRing)
		s = rmsweepNewArena(b, p)
		if err := rmsweepPopulateSingly(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		before = s.Stats()
		rmsweepCheckEntries(b, before, p.Keys)
		rmsweepVerifyStore(b, s, keys, values[0])
		rmsweepVerifyAbsent(b, s, spare)
	})

	// The insert and delete rows walk their key range in order, timing the
	// write at j and following it with the untimed companion at j less the
	// lag: the insert row deletes the spare key it inserted the lag before,
	// and the delete row puts back the key it deleted the lag before. The
	// companions count is what the class check holds the counters to.
	writes, companions, i, j := 0, 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		var err error
		switch p.Write {
		case harness.Insert:
			t := time.Now()
			err = s.Set(ctx, spare[j], values[0])
			lat.Add(int64(time.Since(t)))
			if err == nil && writes >= rmsweepOrderedLag {
				err = s.Delete(ctx, spare[rmsweepOrderedBehind(j, len(spare))])
				companions++
			}
			j = (j + 1) % len(spare)
		case harness.Delete:
			t := time.Now()
			err = s.Delete(ctx, keys[j])
			lat.Add(int64(time.Since(t)))
			if err == nil && writes >= rmsweepOrderedLag {
				err = s.Set(ctx, keys[rmsweepOrderedBehind(j, len(keys))], values[0])
				companions++
			}
			j = (j + 1) % len(keys)
		default:
			k := trace.At(i)
			v := rmsweepNextValue(values, visits, k)
			t := time.Now()
			err = s.Set(ctx, keys[k], v)
			lat.Add(int64(time.Since(t)))
			i++
		}
		if err != nil {
			b.Fatal(err)
		}
		writes++
	}
	b.StopTimer()

	after := s.Stats()
	if err := rmsweepClassMismatch(p.Write, before, after, writes, companions); err != nil {
		b.Fatal(err)
	}
	if err := rmsweepOrderedSizeMismatch(p, after, writes, companions); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(after.Compactions-before.Compactions), "compactions")
	b.ReportMetric(float64(companions)/float64(max(writes, 1)), "companions/op")
	rmsweepReportTail(b, lat)
	// The companions left the last timed write of the insert and delete rows
	// unanswered, so it is answered here before the store is checked against
	// the key set it was populated with.
	if err := rmsweepOrderedSettle(ctx, s, p, keys, spare, values[0], writes, companions, j); err != nil {
		b.Fatal(err)
	}
	rmsweepVerifyStore(b, s, keys, values[0])
	rmsweepVerifyAbsent(b, s, spare)
}

// rmsweepOrderedBehind returns the index the lag behind j in a range of n
// that wraps.
func rmsweepOrderedBehind(j, n int) int { return (j - rmsweepOrderedLag + n) % n }

// rmsweepClassMismatch reports whether the writes a cell timed, and their
// companions, were counted by the store under the class the cell's name
// claims.
//
// An overwrite must be a payload write and nothing else: a metadata write
// would mean the cell handed the store the bytes it already held, and a
// structural one would mean it inserted. An insert or a delete must be
// structural and nothing else, since changing the set of keys is the one
// thing either does, and so must its companion, which is the other of the
// two; so the structural count is the timed writes and the companions
// together, and the other two counts are zero.
func rmsweepClassMismatch(w harness.WriteType, before, after iqkvs.Stats, timed, companions int) error {
	structural := after.StructuralPublications - before.StructuralPublications
	payload := after.PayloadPublications - before.PayloadPublications
	metadata := after.MetadataPublications - before.MetadataPublications
	switch w {
	case harness.Insert, harness.Delete:
		if want := uint64(timed + companions); structural != want || payload != 0 || metadata != 0 {
			return fmt.Errorf("the cell timed %d %s writes with %d companions and the store counted %d structural, %d payload and %d metadata, so what was timed is not the structural class alone",
				timed, w, companions, structural, payload, metadata)
		}
	case harness.Overwrite:
		if companions != 0 {
			return fmt.Errorf("the cell timed %d overwrites with %d companions, and an overwrite has none", timed, companions)
		}
		if payload != uint64(timed) || structural != 0 || metadata != 0 {
			return fmt.Errorf("the cell timed %d overwrites and the store counted %d payload, %d structural and %d metadata, so what was timed is not the payload class",
				timed, payload, structural, metadata)
		}
	default:
		return errors.New("rmsweep: no ordered write row times the class " + string(w))
	}
	return nil
}

// rmsweepOrderedSizeMismatch reports whether the store's size after an
// ordered write row is other than the row's companions leave it: the key
// count, plus the timed inserts the companions have not yet deleted, or less
// the timed deletes they have not yet put back, or the key count alone after
// the overwrite row, which changes no key.
func rmsweepOrderedSizeMismatch(p rmsweepParams, after iqkvs.Stats, timed, companions int) error {
	outstanding := int64(timed - companions)
	want := int64(p.Keys)
	switch p.Write {
	case harness.Insert:
		want += outstanding
	case harness.Delete:
		want -= outstanding
	case harness.Overwrite:
		// Nothing is outstanding, because an overwrite has no companion.
	default:
		return errors.New("rmsweep: no ordered write row times the class " + string(p.Write))
	}
	if after.Entries != want {
		return fmt.Errorf("the store holds %d entries after %d timed %s writes and %d companions, and should hold %d", after.Entries, timed, p.Write, companions, want)
	}
	return nil
}

// rmsweepOrderedSettle answers the timed writes the companions had not
// reached when the loop stopped, so that the store holds exactly the keys it
// was populated with: the insert row deletes the spare keys still present,
// and the delete row puts back the keys still absent. The overwrite row has
// no companions and nothing to answer, and a class no row times is refused
// rather than walked. Nothing here is timed.
func rmsweepOrderedSettle(ctx context.Context, s *memory.ReadMostly, p rmsweepParams, keys, spare []string, value []byte, timed, companions, next int) error {
	var (
		set    []string
		answer func(k string) error
	)
	switch p.Write {
	case harness.Insert:
		set, answer = spare, func(k string) error { return s.Delete(ctx, k) }
	case harness.Delete:
		set, answer = keys, func(k string) error { return s.Set(ctx, k, value) }
	case harness.Overwrite:
		return nil
	default:
		return errors.New("rmsweep: no ordered write row times the class " + string(p.Write))
	}
	for outstanding := timed - companions; outstanding > 0; outstanding-- {
		next = (next - 1 + len(set)) % len(set)
		if err := answer(set[next]); err != nil {
			return err
		}
	}
	return nil
}

// BenchmarkRMSweepOrderedWalk is the ordered scan of B-RM-11, and its bytes
// per entry. The reference rows walk every key of the store in bytewise
// order, through the store's merge of its shards' sorted runs with the option
// on, through the live table and through a snapshot of it, and through a
// full walk sorted by the caller with it off; the range row asks the ordered
// store for a limited scan from a start at a stated rank, which costs the
// merge up to that rank and then the limit, because the front end filters
// rather than seeks and stops once it holds the limit, as the file's header
// says.
//
// Each iteration is one enumeration, so the time per operation is that
// enumeration's, and the keys it returned are reported beside it. The cell
// checks one enumeration by its route and view against the sorted key set
// before and after timing, and TestRMSweepWalkRoutesAgree holds the routes
// to one answer, whole and ranged, through both views on a store a test can
// afford.
//
// The live heap is sampled around the population, so that the row carries
// what an entry costs with the option on and off beside the store's own
// accounting and the ordered run that accounting leaves out. The keys, their
// sorted copy and the walk's buffer are built
// before the first sample, so that they are in both samples and cancel, and
// the arena kind copies each key into its arena rather than keeping the
// caller's string, so what the store holds of them is in the second sample
// alone; the arena bytes the store reports say so.
func BenchmarkRMSweepOrderedWalk(b *testing.B) {
	for _, p := range rmsweepOrderedWalkCells() {
		b.Run(p.Name(), func(b *testing.B) { rmsweepRunOrderedWalk(b, p) })
	}
}

func rmsweepRunOrderedWalk(b *testing.B, p rmsweepParams) {
	ctx := context.Background()
	var (
		s             *memory.ReadMostly
		keys          []string
		sorted        []string
		start         string
		want          []string
		value         []byte
		buf           []string
		before, after layoutHeap
		built         iqkvs.Stats
	)
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	check := func() {
		b.Helper()
		got, err := rmsweepWalk(ctx, s, p.Route, p.View, start, p.Limit, buf)
		if err != nil {
			b.Fatal(err)
		}
		if !slices.Equal(got, want) {
			b.Fatalf("a scan by the %s route through the %s view returned %d keys and the sorted key set says %d, or they differ in order", p.Route, p.View, len(got), len(want))
		}
	}
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		sorted = slices.Sorted(slices.Values(keys))
		start, want = rmsweepScanRange(sorted, p.StartPercent, p.Limit)
		value = harness.Params{ValueLen: p.ValueLen}.Value()
		buf = make([]string, 0, p.Keys)
		before = layoutSampleHeap(b)
		s = rmsweepNewArena(b, p)
		if err := rmsweepPopulateSingly(s, keys, value); err != nil {
			b.Fatal(err)
		}
		after = layoutSampleHeap(b)
		built = s.Stats()
		rmsweepCheckEntries(b, built, p.Keys)
		rmsweepVerifyStore(b, s, keys, value)
		check()
	})

	returned, walks := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		got, err := rmsweepWalk(ctx, s, p.Route, p.View, start, p.Limit, buf)
		if err != nil {
			b.Fatal(err)
		}
		returned += len(got)
		walks++
	}
	b.StopTimer()
	sink = returned

	b.ReportMetric(float64(returned)/float64(walks), "keys/op")
	n := float64(p.Keys)
	b.ReportMetric((after.live-before.live)/n, "B/entry")
	b.ReportMetric(float64(built.IndexBytes)/n, "index-B/entry")
	b.ReportMetric(float64(built.ArenaBytes)/n, "arena-B/entry")
	b.ReportMetric(float64(built.IndexBytes+built.ArenaBytes)/n, "claimed-B/entry")
	// The run the store's claim leaves out, at the arena package's figure,
	// so that the omission is a column beside the claim and not a sentence
	// in a file.
	b.ReportMetric(rmsweepRunBytes(p.Ordered, built)/n, "run-B/entry")
	check()
	rmsweepVerifyStore(b, s, keys, value)
}

// rmsweepWalk produces keys of the store in bytewise order by the named route
// through the named view: every key when the limit is zero, and otherwise
// the first limit keys at or above the start. The merge route asks the store,
// whose walk on an ordered store is the merge of its sorted runs and whose
// bounded scan is the front end's visitor stopping once it holds the limit;
// the sort route is a caller's, the store's whole walk sorted and, for a
// range, searched and sliced. The view is the live table or the consistent
// enumeration the front end serves from the table's snapshot. No row
// registers the sort route with a limit, for the reason the file's header
// gives; TestRMSweepWalkRoutesAgree walks it to hold the two routes to one
// answer. The buffer is reused across walks so that the caller's sort route
// is charged for its walk and its sort and not for growing a slice.
func rmsweepWalk(ctx context.Context, s *memory.ReadMostly, route, view, start string, limit int, buf []string) ([]string, error) {
	buf = buf[:0]
	switch route {
	case rmsweepRouteMerge, rmsweepRouteSort:
	default:
		return nil, errors.New("rmsweep: no such walk route: " + route)
	}
	o := iqkvs.ScanOptions{Unbounded: true}
	if route == rmsweepRouteMerge && limit > 0 {
		o = iqkvs.ScanOptions{Start: start, Limit: limit}
	}
	switch view {
	case rmsweepViewLive:
	case rmsweepViewSnapshot:
		o.Consistent = true
	default:
		return nil, errors.New("rmsweep: no such walk view: " + view)
	}
	for k, err := range s.Keys(ctx, o) {
		if err != nil {
			return nil, err
		}
		buf = append(buf, k)
	}
	if route == rmsweepRouteSort {
		slices.Sort(buf)
		if limit > 0 {
			from, _ := slices.BinarySearch(buf, start)
			buf = buf[from:min(from+limit, len(buf))]
		}
	}
	return buf, nil
}

// rmsweepFamilies returns every family here with its cells at the full key
// count, keyed by the benchmark's name, which is what the suite tests
// enumerate.
func rmsweepFamilies() map[string][]rmsweepParams {
	return map[string][]rmsweepParams{
		"BenchmarkRMSweepShardWrite":    rmsweepShardWriteCells(rmsweepKeys),
		"BenchmarkRMSweepShardWidening": rmsweepShardWideningCells(rmsweepKeys),
		"BenchmarkRMSweepShardRead":     rmsweepShardReadCells(rmsweepKeys),
		"BenchmarkRMSweepProbe":         rmsweepProbeCells(),
		"BenchmarkRMSweepOrderedWrite":  rmsweepOrderedWriteCells(),
		"BenchmarkRMSweepOrderedWalk":   rmsweepOrderedWalkCells(),
	}
}

// rmsweepSuites returns the suites this file's families are registered under,
// each with the families it exists to run.
func rmsweepSuites() map[string][]string {
	return map[string][]string{
		"rmshards":  {"BenchmarkRMSweepShardWrite", "BenchmarkRMSweepShardWidening", "BenchmarkRMSweepShardRead"},
		"rmprobe":   {"BenchmarkRMSweepProbe"},
		"rmordered": {"BenchmarkRMSweepOrderedWrite", "BenchmarkRMSweepOrderedWalk"},
	}
}

// TestRMSweepSuitesStateTheirCellCounts holds each registration to the cells
// its families build at the full key count: the suite selects every cell of
// its own families, none of any other family here, and states exactly that
// many.
func TestRMSweepSuitesStateTheirCellCounts(t *testing.T) {
	families := rmsweepFamilies()
	for name, own := range rmsweepSuites() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Errorf("no suite is registered as %q", name)
			continue
		}
		projection, err := suites.Project(s)
		if err != nil {
			t.Error(err)
			continue
		}
		got := 0
		for benchmark, cells := range families {
			mine := slices.Contains(own, benchmark)
			for _, p := range cells {
				selected := s.Selects(benchmark + "/" + p.Name())
				switch {
				case selected && !mine:
					t.Errorf("suite %s selects %s, which belongs to another suite", name, benchmark)
				case !selected && mine:
					t.Errorf("suite %s does not select %s/%s, which it exists to run", name, benchmark, p.Name())
				case selected:
					got++
				}
			}
		}
		if got != projection.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", name, projection.Cells, got)
		}
	}
}

// TestRMSweepCellNamesAreUnique fails if two cells of one family would
// produce one name, which is how a collapse that swallowed a distinct
// occupancy, or a shape that left an axis out of the name, would first show.
func TestRMSweepCellNamesAreUnique(t *testing.T) {
	for benchmark, cells := range rmsweepFamilies() {
		if len(cells) == 0 {
			t.Errorf("%s has no cells", benchmark)
		}
		seen := map[string]bool{}
		for _, p := range cells {
			name := p.Name()
			if seen[name] {
				t.Errorf("%s has two cells named %q", benchmark, name)
			}
			seen[name] = true
		}
	}
}

// TestRMSweepGridIsTheDesigns holds the shard-sizing grid to the
// design's lists, so that a row cut for cost is a decision somebody
// makes here rather than a quiet edit, and holds the collapsed families to
// covering the whole grid: every configuration of the lists is either a row
// of its own or inside the range of exactly one collapsed row.
func TestRMSweepGridIsTheDesigns(t *testing.T) {
	if got, want := rmsweepOccupancies(), []int{128, 256, 512, 1024, 4096}; !slices.Equal(got, want) {
		t.Errorf("the occupancies are %v and the design sweeps %v", got, want)
	}
	if got, want := rmsweepShardCounts(), []int{1, 16, 64, 128, 256, 512, 1024}; !slices.Equal(got, want) {
		t.Errorf("the shard counts are %v and the design sweeps %v", got, want)
	}
	for _, family := range []string{"BenchmarkRMSweepShardWrite", "BenchmarkRMSweepShardRead"} {
		cells := rmsweepFamilies()[family]
		for _, kind := range rmsweepDirectoryKinds() {
			for _, shards := range rmsweepShardCounts() {
				for _, occ := range rmsweepOccupancies() {
					covering := 0
					for _, p := range cells {
						if p.Engine != rmsweepEngineName(kind) || p.Shards != shards {
							continue
						}
						if occ == p.Occupancy || (p.OccupancyTo > 0 && occ > p.Occupancy && occ <= p.OccupancyTo) {
							covering++
						}
					}
					if covering != 1 {
						t.Errorf("%s covers %s at %d shards and an occupancy of %d with %d rows, and the grid wants exactly one", family, kind, shards, occ, covering)
					}
				}
			}
		}
	}
}

// TestRMSweepInertRangeIsOneStore holds every collapsed row to what it
// claims: at its shard count and key count, every occupancy in its range
// builds a store with the index bytes the row's occupancy builds, and the
// occupancy just below the range builds a store with different ones. The
// index bytes are the directory and, on the swiss kind, the segments' control
// groups, which is the layout the occupancy could change; the collector
// figure the occupancy check reads is computed from the occupancy and is not
// the layout, so it is not compared.
func TestRMSweepInertRangeIsOneStore(t *testing.T) {
	indexBytes := func(kind memory.EngineKind, shards, occ int) int64 {
		s := memory.NewReadMostly(memory.Config{Engine: kind, Shards: shards, MaxShardEntries: occ, ExpectedEntries: rmsweepKeys})
		defer func() { _ = s.Close() }()
		return s.Stats().IndexBytes
	}
	occupancies := rmsweepOccupancies()
	collapsed := 0
	for _, p := range rmsweepShardWriteCells(rmsweepKeys) {
		if p.OccupancyTo == 0 {
			continue
		}
		collapsed++
		kind, _ := rmsweepKindOf(p.Engine)
		want := indexBytes(kind, p.Shards, p.Occupancy)
		from := slices.Index(occupancies, p.Occupancy)
		for _, occ := range occupancies[from:] {
			if got := indexBytes(kind, p.Shards, occ); got != want {
				t.Errorf("%s at %d shards: an occupancy of %d builds %d index bytes and the row %s stands for it with %d", p.Engine, p.Shards, occ, got, p.OccupancyLabel(), want)
			}
		}
		if from > 0 {
			if got := indexBytes(kind, p.Shards, occupancies[from-1]); got == want {
				t.Errorf("%s at %d shards: an occupancy of %d builds the store the row %s stands for, so the range starts too high", p.Engine, p.Shards, occupancies[from-1], p.OccupancyLabel())
			}
		}
	}
	if collapsed == 0 {
		t.Error("no row is collapsed at the full key count, and the file's header says the occupancy is inert in part of the grid")
	}
}

// TestRMSweepWideningPlanCrossesOnce holds the widening family's rows to the
// plan's claim, on a probe of the real store: for every configuration of the
// grid, a one-shard store presized like one shard of the configuration is
// populated with a shard's share of the keys and fed single inserts until its
// directory widens, which measures the room the shard had; the plan's share
// per shard must then lie above that room and at or below the room a doubled
// directory has, each by the file's margin of the spread hashing puts across
// the shards, for exactly the configurations the family runs and for no
// other, less the configurations the cell budget cuts, of which there must
// be at least one that would otherwise have run, so that the bound cannot
// fall silent when the plan or the key count moves. The doubled room follows
// from the directory's schedule, which is one doubling per widening.
func TestRMSweepWideningPlanCrossesOnce(t *testing.T) {
	ctx := context.Background()
	keys := rmsweepKeys
	family := map[string]bool{}
	for _, p := range rmsweepShardWideningCells(keys) {
		family[p.Name()] = true
	}
	value := harness.Params{ValueLen: rmsweepValueLen}.Value()
	cutByBudget := 0
	for _, kind := range rmsweepDirectoryKinds() {
		for _, shards := range rmsweepShardCounts() {
			share := keys / shards
			plan := rmsweepWideningPlan(keys) / shards
			set := harness.Params{Keys: share, KeyLen: rmsweepKeyLen}.KeySet()
			for _, occ := range rmsweepOccupancies() {
				s := memory.NewReadMostly(memory.Config{Engine: kind, Shards: 1, MaxShardEntries: occ, ExpectedEntries: share})
				if err := rmsweepPopulateBatched(s, set, value); err != nil {
					t.Fatal(err)
				}
				if st := s.Stats(); st.Resizes != 0 || st.Entries != int64(share) {
					t.Fatalf("%s at an occupancy of %d: the probe holds %d entries and widened %d times after its population", kind, occ, st.Entries, st.Resizes)
				}
				// The room is measured by inserting until the directory
				// widens, and the count stops at the plan, because room past
				// the plan means the plan reaches no widening whatever the
				// exact figure.
				room := 0
				for room <= plan && s.Stats().Resizes == 0 {
					if err := s.Set(ctx, harness.MakeKey(share+room, rmsweepKeyLen), value); err != nil {
						t.Fatal(err)
					}
					room++
				}
				_ = s.Close()
				// The shard widens on the insert that takes it past its
				// capacity, so the room before the widening is one less than
				// the inserts it took.
				room--
				spread := 0.0
				if shards > 1 {
					spread = rmsweepWideningSigmas * math.Sqrt(float64(share+plan))
				}
				crossesOnce := float64(plan-room) > spread && float64(share+2*room-plan) >= spread
				fits := rmsweepWideningFits(occ, rmsweepWideningPlan(keys))
				if crossesOnce && !fits {
					cutByBudget++
				}
				name := rmsweepParams{
					Engine: rmsweepEngineName(kind), Shards: shards, Occupancy: occ,
					Keys: keys, KeyLen: rmsweepKeyLen, ValueLen: rmsweepValueLen,
					Write: harness.Insert, Inserts: rmsweepWideningPlan(keys),
				}.Name()
				if family[name] != (crossesOnce && fits) {
					t.Errorf("%s at %d shards and an occupancy of %d: a shard has room for %d inserts before it widens and the plan gives it %d, so the plan crosses exactly one widening with the margin: %t, the plan's copying fits the cell budget: %t, and the family runs the row: %t",
						kind, shards, occ, room, plan, crossesOnce, fits, family[name])
				}
			}
		}
	}
	if cutByBudget == 0 {
		t.Error("the cell budget cuts no row that would otherwise run, and the file's header says it cuts the top of the occupancy list on one shard")
	}
}

// TestRMSweepEnginesAreTheOnesTheTablesName holds every engine name a cell
// here uses to a factory the engines package registers under it, so that a
// row here lines up with a row in the ratio tables, and holds each probe
// label to the kind that earns it.
func TestRMSweepEnginesAreTheOnesTheTablesName(t *testing.T) {
	for benchmark, cells := range rmsweepFamilies() {
		for _, p := range cells {
			if _, ok := engines.Lookup(p.Engine); !ok {
				t.Errorf("%s names %q, which the engines package does not register", benchmark, p.Engine)
			}
		}
	}
	for _, kind := range rmsweepDirectoryKinds() {
		if _, ok := rmsweepKindOf(rmsweepEngineName(kind)); !ok {
			t.Errorf("%s does not resolve back to its kind", rmsweepEngineName(kind))
		}
	}
	// The shard-sizing sweep varies the shard count and presizes every store,
	// so every engine it runs must be one the engines package says honours
	// both for what the cells measure, and the check the cells make must
	// refuse an engine the package flags.
	for _, benchmark := range rmsweepSuites()["rmshards"] {
		for _, p := range rmsweepFamilies()[benchmark] {
			if err := rmsweepShardAxisMismatch(p.Engine); err != nil {
				t.Errorf("%s sweeps %s: %v", benchmark, p.Engine, err)
			}
		}
	}
	flagged := 0
	for _, f := range engines.All() {
		if !f.IgnoresShards && !f.IgnoresExpectedEntries && !f.ShardsPartitionOnlyTheSweeper {
			continue
		}
		flagged++
		if err := rmsweepShardAxisMismatch(f.Name); err == nil {
			t.Errorf("the engines package flags %s and the shard-axis check accepted it", f.Name)
		}
	}
	if flagged == 0 {
		t.Error("no registered engine carries any of the three flags, so the shard-axis check has nothing to refuse and is untested")
	}
	if err := rmsweepShardAxisMismatch("nosuch"); err == nil {
		t.Error("the shard-axis check accepted an engine the engines package does not register")
	}
	if _, ok := rmsweepKindOf(rmsweepArenaEngine); !ok {
		t.Errorf("%s does not resolve back to its kind", rmsweepArenaEngine)
	}
	if _, ok := rmsweepKindOf("balanced"); ok {
		t.Error("the shipped balanced store resolved to a candidate kind, and it is the default kind under the sweeps' own name")
	}
	swiss := map[memory.EngineKind]bool{memory.EngineDirSwiss: true, memory.EngineSwissLock: true}
	for _, e := range rmsweepProbeEngines() {
		if want := swiss[e.kind]; (e.probe == rmsweepProbeSWAR) != want {
			t.Errorf("%s is labelled probe=%s, and its table probes with the swiss package's form: %t", e.name, e.probe, want)
		}
	}
	if got, want := rmsweepProbeHitRates(), []int{100, 0}; !slices.Equal(got, want) {
		t.Errorf("the probe hit rates are %v, and the cell knows only every read a hit and every read a miss", got)
	}
}

// TestRMSweepOccupancyReachesTheDirectoryKindsAlone holds the claim the
// shard-sizing sweep rests on: the memory package accepts
// Config.MaxShardEntries for exactly the two kinds the sweep runs, in either
// role, and refuses it for every other, so that no kind the sweep leaves out
// could have been swept.
func TestRMSweepOccupancyReachesTheDirectoryKindsAlone(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault {
			continue
		}
		cfg := memory.Config{Engine: kind, MaxShardEntries: rmsweepOccupancies()[0]}
		if kind == memory.EngineBounded {
			cfg.Eviction = "s3fifo"
			cfg.MaxEntries = 1
		}
		accepted := cfg.Validate(memory.EngineCOW) == nil || cfg.Validate(memory.EngineStriped) == nil
		if accepted != rmsweepHasDirectory(kind) {
			t.Errorf("%s accepts MaxShardEntries: %t, and the sweep runs it: %t", kind, accepted, rmsweepHasDirectory(kind))
		}
	}
}

// TestRMSweepOrderedScanReachesTheArenaKindAlone holds the claim the ordered
// cells rest on: the memory package accepts Config.OrderedScan for the arena
// kind and refuses it for every other, so the cells that vary it are that
// kind's and no other kind's rows are missing.
func TestRMSweepOrderedScanReachesTheArenaKindAlone(t *testing.T) {
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault {
			continue
		}
		cfg := memory.Config{Engine: kind, OrderedScan: true}
		if kind == memory.EngineBounded {
			cfg.Eviction = "s3fifo"
			cfg.MaxEntries = 1
		}
		accepted := cfg.Validate(memory.EngineCOW) == nil || cfg.Validate(memory.EngineStriped) == nil
		if accepted != (rmsweepEngineName(kind) == rmsweepArenaEngine) {
			t.Errorf("%s accepts OrderedScan: %t, and the ordered cells run %s", kind, accepted, rmsweepArenaEngine)
		}
	}
}

// TestRMSweepOccupancyCheckTellsOccupanciesApart drives the check every
// shard-sizing cell makes with a store built at one occupancy and asked about
// another, on both kinds, so that the check is known to fail when the
// occupancy did not reach the directory and to pass when it did.
func TestRMSweepOccupancyCheckTellsOccupanciesApart(t *testing.T) {
	for _, kind := range rmsweepDirectoryKinds() {
		for _, occ := range rmsweepOccupancies() {
			s := memory.NewReadMostly(memory.Config{Engine: kind, Shards: 4, MaxShardEntries: occ})
			st := s.Stats()
			_ = s.Close()
			if err := rmsweepOccupancyMismatch(kind, occ, st); err != nil {
				t.Errorf("%s at %d: %v", kind, occ, err)
			}
			for _, other := range rmsweepOccupancies() {
				if other == occ {
					continue
				}
				if err := rmsweepOccupancyMismatch(kind, other, st); err == nil {
					t.Errorf("%s built at %d passed as built at %d", kind, occ, other)
				}
			}
		}
	}
}

// TestRMSweepOrderingCheckTellsTheOptionsApart drives the descriptor check the
// ordered cells make with stores built both ways and asked both questions.
func TestRMSweepOrderingCheckTellsTheOptionsApart(t *testing.T) {
	for _, ordered := range []bool{false, true} {
		s := memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK, OrderedScan: ordered})
		d := s.Descriptor()
		_ = s.Close()
		if err := rmsweepOrderingMismatch(d, ordered); err != nil {
			t.Errorf("OrderedScan %t: %v", ordered, err)
		}
		if err := rmsweepOrderingMismatch(d, !ordered); err == nil {
			t.Errorf("a store built with OrderedScan %t passed as built with %t", ordered, !ordered)
		}
	}
}

// TestRMSweepConsecutiveValuesDiffer holds the per-key value choice to what
// it is for: no two consecutive writes to one key carry the same bytes, and a
// key's first overwrite differs from the value it was populated with, over
// more visits than the ring has entries.
func TestRMSweepConsecutiveValuesDiffer(t *testing.T) {
	values := harness.Params{ValueLen: rmsweepValueLen}.Values()
	visits := make([]uint32, 2)
	prev := values[0]
	for i := range 3 * len(values) {
		v := rmsweepNextValue(values, visits, 1)
		if slices.Equal(v, prev) {
			t.Fatalf("visit %d handed the key the bytes it already held", i)
		}
		prev = v
	}
	if visits[0] != 0 {
		t.Error("visiting one key advanced another's count")
	}
}

// TestRMSweepClassCheckTellsTheClassesApart drives the class check the
// ordered write cells make, on counters that say what the cell claims and on
// counters that say otherwise, for each class the family times.
func TestRMSweepClassCheckTellsTheClassesApart(t *testing.T) {
	before := iqkvs.Stats{StructuralPublications: 5, PayloadPublications: 7, MetadataPublications: 11}
	cases := []struct {
		name       string
		write      harness.WriteType
		after      iqkvs.Stats
		companions int
		wantErr    bool
	}{
		{"overwrites counted as payload", harness.Overwrite, iqkvs.Stats{StructuralPublications: 5, PayloadPublications: 10, MetadataPublications: 11}, 0, false},
		{"overwrites counted as metadata", harness.Overwrite, iqkvs.Stats{StructuralPublications: 5, PayloadPublications: 9, MetadataPublications: 12}, 0, true},
		{"overwrites that inserted", harness.Overwrite, iqkvs.Stats{StructuralPublications: 6, PayloadPublications: 10, MetadataPublications: 11}, 0, true},
		{"overwrites with companions", harness.Overwrite, iqkvs.Stats{StructuralPublications: 5, PayloadPublications: 10, MetadataPublications: 11}, 2, true},
		{"inserts and companions counted as structural", harness.Insert, iqkvs.Stats{StructuralPublications: 10, PayloadPublications: 7, MetadataPublications: 11}, 2, false},
		{"inserts counted without their companions", harness.Insert, iqkvs.Stats{StructuralPublications: 8, PayloadPublications: 7, MetadataPublications: 11}, 2, true},
		{"inserts that overwrote", harness.Insert, iqkvs.Stats{StructuralPublications: 9, PayloadPublications: 8, MetadataPublications: 11}, 2, true},
		{"deletes and companions counted as structural", harness.Delete, iqkvs.Stats{StructuralPublications: 10, PayloadPublications: 7, MetadataPublications: 11}, 2, false},
		{"deletes whose companions rewrote the bytes held", harness.Delete, iqkvs.Stats{StructuralPublications: 8, PayloadPublications: 7, MetadataPublications: 13}, 2, true},
		{"a class no row times", harness.Churn, iqkvs.Stats{StructuralPublications: 8, PayloadPublications: 7, MetadataPublications: 11}, 0, true},
	}
	for _, c := range cases {
		err := rmsweepClassMismatch(c.write, before, c.after, 3, c.companions)
		if (err != nil) != c.wantErr {
			t.Errorf("%s: mismatch reported %v, want an error: %t", c.name, err, c.wantErr)
		}
	}
}

// TestRMSweepOrderedCompanionsKeepTheSize drives the insert and delete rows'
// bookkeeping on a store a test can afford: after a run of timed writes with
// their companions the store holds the key count plus or less the writes the
// companions have not reached, the settle puts it back to exactly the key
// count, and the class counters hold every write to the structural class.
func TestRMSweepOrderedCompanionsKeepTheSize(t *testing.T) {
	const keys, writes = 256, 700
	ctx := context.Background()
	for _, w := range []harness.WriteType{harness.Insert, harness.Delete} {
		p := rmsweepParams{Engine: rmsweepArenaEngine, Shards: 4, Ordered: rmsweepOrderedOn, Keys: keys, KeyLen: rmsweepKeyLen, ValueLen: rmsweepValueLen, Write: w}
		set := harness.Params{Keys: keys, KeyLen: rmsweepKeyLen}.KeySet()
		spare := rmsweepSpareKeys(keys, keys, rmsweepKeyLen)
		value := harness.Params{ValueLen: rmsweepValueLen}.Value()
		s := memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK, Shards: p.Shards, OrderedScan: true})
		if err := rmsweepPopulateSingly(s, set, value); err != nil {
			t.Fatal(err)
		}
		before := s.Stats()
		companions, j := 0, 0
		for n := range writes {
			var err error
			switch w {
			case harness.Insert:
				err = s.Set(ctx, spare[j], value)
				if err == nil && n >= rmsweepOrderedLag {
					err = s.Delete(ctx, spare[rmsweepOrderedBehind(j, len(spare))])
					companions++
				}
				j = (j + 1) % len(spare)
			default:
				err = s.Delete(ctx, set[j])
				if err == nil && n >= rmsweepOrderedLag {
					err = s.Set(ctx, set[rmsweepOrderedBehind(j, len(set))], value)
					companions++
				}
				j = (j + 1) % len(set)
			}
			if err != nil {
				t.Fatalf("%s: %v", w, err)
			}
		}
		after := s.Stats()
		if err := rmsweepClassMismatch(w, before, after, writes, companions); err != nil {
			t.Errorf("%s: %v", w, err)
		}
		if err := rmsweepOrderedSizeMismatch(p, after, writes, companions); err != nil {
			t.Errorf("%s: %v", w, err)
		}
		if err := rmsweepOrderedSettle(ctx, s, p, set, spare, value, writes, companions, j); err != nil {
			t.Fatalf("%s: settle: %v", w, err)
		}
		if got := s.Stats().Entries; got != keys {
			t.Errorf("%s: the store holds %d entries after the settle and was populated with %d", w, got, keys)
		}
		for i, k := range set {
			if _, ok, err := s.Get(ctx, k); err != nil || !ok {
				t.Errorf("%s: key %d is missing after the settle", w, i)
				break
			}
		}
		for i, k := range spare {
			if _, ok, err := s.Get(ctx, k); err != nil || ok {
				t.Errorf("%s: spare key %d is present after the settle", w, i)
				break
			}
		}
		_ = s.Close()
	}
}

// TestRMSweepSettleAnswersOnlyTheRowsWithCompanions holds the settle and the
// size check to the rows they exist for: an overwrite row has no companions
// and nothing outstanding, so the settle leaves its store alone whatever the
// timed count and the size check wants the key count, and a class no row
// times is refused by both rather than walked.
func TestRMSweepSettleAnswersOnlyTheRowsWithCompanions(t *testing.T) {
	const keys, timed = 64, 1000
	ctx := context.Background()
	set := harness.Params{Keys: keys, KeyLen: rmsweepKeyLen}.KeySet()
	spare := rmsweepSpareKeys(keys, keys, rmsweepKeyLen)
	value := harness.Params{ValueLen: rmsweepValueLen}.Value()
	s := memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK, OrderedScan: true})
	defer func() { _ = s.Close() }()
	if err := rmsweepPopulateSingly(s, set, value); err != nil {
		t.Fatal(err)
	}
	before := s.Stats()
	p := rmsweepParams{Engine: rmsweepArenaEngine, Keys: keys, Write: harness.Overwrite}
	if err := rmsweepOrderedSettle(ctx, s, p, set, spare, value, timed, 0, 7); err != nil {
		t.Fatal(err)
	}
	after := s.Stats()
	if err := rmsweepOrderedSizeMismatch(p, after, timed, 0); err != nil {
		t.Error(err)
	}
	if after.Publications != before.Publications {
		t.Errorf("the settle of an overwrite row published %d generations, and it has nothing to answer", after.Publications-before.Publications)
	}
	p.Write = harness.Churn
	if err := rmsweepOrderedSettle(ctx, s, p, set, spare, value, timed, 0, 7); err == nil {
		t.Error("the settle walked a class no row times")
	}
	if err := rmsweepOrderedSizeMismatch(p, after, timed, 0); err == nil {
		t.Error("the size check accepted a class no row times")
	}
}

// TestRMSweepWalkRoutesAgree holds the two walk routes to one answer through
// both views: on a store a test can afford, the merged walk of an ordered
// store and the sorted walk of an unordered one return every key in bytewise
// order, which is the sorted key set, through the live table and through a
// snapshot alike.
func TestRMSweepWalkRoutesAgree(t *testing.T) {
	const keys = 512
	ctx := context.Background()
	set := harness.Params{Keys: keys, KeyLen: rmsweepKeyLen}.KeySet()
	sorted := slices.Sorted(slices.Values(set))
	value := harness.Params{ValueLen: rmsweepValueLen}.Value()

	stores := map[string]*memory.ReadMostly{
		rmsweepRouteMerge: memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK, OrderedScan: true}),
		rmsweepRouteSort:  memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK}),
	}
	for route, s := range stores {
		defer func() { _ = s.Close() }()
		if err := rmsweepPopulateSingly(s, set, value); err != nil {
			t.Fatalf("%s: %v", route, err)
		}
	}
	buf := make([]string, 0, keys)
	start, want := rmsweepScanRange(sorted, rmsweepScanStartPercent, rmsweepScanLimit)
	if len(want) != rmsweepScanLimit || want[0] != start || want[0] != sorted[keys*rmsweepScanStartPercent/100] {
		t.Fatalf("the expected range is %d keys from %q, want %d from the key at rank %d", len(want), start, rmsweepScanLimit, keys*rmsweepScanStartPercent/100)
	}
	if _, whole := rmsweepScanRange(sorted, 0, 0); !slices.Equal(whole, sorted) {
		t.Fatal("a row with no limit expects other than the whole sorted key set")
	}
	for _, view := range rmsweepOrderedViews() {
		for route, s := range stores {
			got, err := rmsweepWalk(ctx, s, route, view, "", 0, buf)
			if err != nil {
				t.Fatalf("%s through the %s view: %v", route, view, err)
			}
			if !slices.Equal(got, sorted) {
				t.Errorf("%s through the %s view returned %d keys, want the %d sorted keys in order", route, view, len(got), len(sorted))
			}
			// The range through the same route: the merge route asks the
			// store's bounded scan from the start, and the sort route slices
			// its own sort, and the two must be the same keys.
			got, err = rmsweepWalk(ctx, s, route, view, start, rmsweepScanLimit, buf)
			if err != nil {
				t.Fatalf("%s through the %s view from %q: %v", route, view, start, err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s through the %s view from the key at rank %d returned %d keys, want the %d sorted keys from it in order", route, view, keys*rmsweepScanStartPercent/100, len(got), len(want))
			}
		}
		// The merge route's answer is the store's own order and not the
		// sort's, so the unsorted walk of the ordered store must already be
		// sorted, through either view.
		unsorted := buf[:0]
		for k, err := range stores[rmsweepRouteMerge].Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Consistent: view == rmsweepViewSnapshot}) {
			if err != nil {
				t.Fatal(err)
			}
			unsorted = append(unsorted, k)
		}
		if !slices.IsSorted(unsorted) {
			t.Errorf("the ordered store's own walk through the %s view returned keys out of order, so the merge route would be measuring a sort it does not perform", view)
		}
	}
	if _, err := rmsweepWalk(ctx, stores[rmsweepRouteSort], "nosuch", rmsweepViewLive, "", 0, buf); err == nil {
		t.Error("a route that does not exist produced a walk")
	}
	if _, err := rmsweepWalk(ctx, stores[rmsweepRouteSort], rmsweepRouteSort, "nosuch", "", 0, buf); err == nil {
		t.Error("a view that does not exist produced a walk")
	}
}

// TestRMSweepWalkCellsAreTheReferenceAndTheRange holds the walk family's
// list to the shape the file's header describes: the route follows the
// option; the off setting has a live row and no snapshot row, the header
// saying which row paid for the range; every row but one is the whole walk;
// and the one range row is with the option on, through the live view, at
// the stated rank and the balanced half's limit, so that the two halves'
// range rows read against each other.
func TestRMSweepWalkCellsAreTheReferenceAndTheRange(t *testing.T) {
	if rmsweepScanLimit != balsweepScanLimit {
		t.Errorf("the range row asks for %d keys and the balanced half's asks for %d, and the two rows exist to read against each other", rmsweepScanLimit, balsweepScanLimit)
	}
	ranges := 0
	for _, p := range rmsweepOrderedWalkCells() {
		wantRoute := rmsweepRouteSort
		if p.Ordered == rmsweepOrderedOn {
			wantRoute = rmsweepRouteMerge
		}
		if p.Route != wantRoute {
			t.Errorf("%s takes the %s route, and the route follows the option", p.Name(), p.Route)
		}
		if p.Ordered == rmsweepOrderedOff && p.View == rmsweepViewSnapshot {
			t.Errorf("%s is the off snapshot row, which the header says paid for the range row", p.Name())
		}
		if p.Limit == 0 {
			if p.StartPercent != 0 {
				t.Errorf("%s has a start and no limit, so it is neither the whole walk nor a range", p.Name())
			}
			continue
		}
		ranges++
		if p.Ordered != rmsweepOrderedOn || p.View != rmsweepViewLive {
			t.Errorf("%s is a range row other than through the ordered store's live table", p.Name())
		}
		if p.StartPercent != rmsweepScanStartPercent || p.Limit != rmsweepScanLimit {
			t.Errorf("%s starts at %d per cent with a limit of %d, want %d and %d", p.Name(), p.StartPercent, p.Limit, rmsweepScanStartPercent, rmsweepScanLimit)
		}
	}
	if ranges != 1 {
		t.Errorf("the walk family has %d range rows, want one beside the whole-walk reference", ranges)
	}
}

// TestRMSweepClaimedBytesOmitTheOrderedRun holds the claim the walk rows'
// run column rests on: over one population under one hash, the store's own
// accounting reports the same index and arena bytes with the option on and
// off, so the ordered run is in neither figure and the rows have to report
// it themselves. The day the memory package counts the run, this fails and
// the column is what to remove, because it would then be counting the run
// twice. The two stores share one hasher because a nil hasher is seeded
// afresh for every store, and at more than one shard the index's size
// follows how the seed spread the keys across the shards, which the first
// draft of this test read as the option's doing. They are built at the
// default shard count, since the claim is about the store a caller gets
// rather than about one shard.
func TestRMSweepClaimedBytesOmitTheOrderedRun(t *testing.T) {
	const keys = 512
	set := harness.Params{Keys: keys, KeyLen: rmsweepKeyLen}.KeySet()
	value := harness.Params{ValueLen: rmsweepValueLen}.Value()
	hasher := ihash.NewMaphashSeeded(maphash.MakeSeed())
	var off, on iqkvs.Stats
	for _, ordered := range []bool{false, true} {
		s := memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK, OrderedScan: ordered, Hasher: hasher})
		if err := rmsweepPopulateSingly(s, set, value); err != nil {
			t.Fatal(err)
		}
		st := s.Stats()
		_ = s.Close()
		if st.Entries != keys {
			t.Fatalf("the store built with OrderedScan %t holds %d entries after %d inserts", ordered, st.Entries, keys)
		}
		switch {
		case ordered:
			on = st
		default:
			off = st
		}
	}
	if on.IndexBytes != off.IndexBytes || on.ArenaBytes != off.ArenaBytes {
		t.Fatalf("the store's own accounting differs with the option on and off (index %d against %d bytes, arena %d against %d), so it counts the ordered run and the run column would count it twice",
			on.IndexBytes, off.IndexBytes, on.ArenaBytes, off.ArenaBytes)
	}
	if got, want := rmsweepRunBytes(rmsweepOrderedOn, on), float64(rmsweepOrderedRunBytes*keys); got != want {
		t.Errorf("the run column reports %v bytes on the ordered store, want %v for %d entries", got, want, keys)
	}
	if got := rmsweepRunBytes(rmsweepOrderedOff, off); got != 0 {
		t.Errorf("the run column reports %v bytes on the unordered store, whose run is nil", got)
	}
}

// TestRMSweepSnapshotViewReachesTheWalk holds the claim the snapshot rows
// rest on: the consistent option is honoured by the front end rather than
// dropped, so a walk through the snapshot view is a different walk from the
// live one and not the live one under another name. From outside the store
// that shows as the arena kind offering the consistent-scan capability with
// the option on and off, which is what the front end serves from a table's
// snapshot, and as a store whose table has no snapshot refusing the same
// enumeration rather than walking live and calling it consistent.
func TestRMSweepSnapshotViewReachesTheWalk(t *testing.T) {
	ctx := context.Background()
	for _, ordered := range []bool{false, true} {
		s := memory.NewReadMostly(memory.Config{Engine: memory.EngineRMK, OrderedScan: ordered})
		if d := s.Descriptor(); d.Capabilities&iqkvs.CapConsistentScan == 0 {
			t.Errorf("the arena kind built with OrderedScan %t does not offer a consistent scan, and the snapshot rows walk one", ordered)
		}
		for _, err := range s.Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Consistent: true}) {
			if err != nil {
				t.Errorf("the arena kind built with OrderedScan %t refused a consistent walk: %v", ordered, err)
			}
		}
		_ = s.Close()
	}
	plain := memory.NewBalanced(memory.Config{})
	defer func() { _ = plain.Close() }()
	if d := plain.Descriptor(); d.Capabilities&iqkvs.CapConsistentScan != 0 {
		t.Fatal("the shipped balanced store offers a consistent scan, and this test needs a store that has none to show the option is honoured")
	}
	if err := plain.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	refused := false
	for _, err := range plain.Keys(ctx, iqkvs.ScanOptions{Unbounded: true, Consistent: true}) {
		if errors.Is(err, iqkvs.ErrUnsupported) {
			refused = true
		}
	}
	if !refused {
		t.Error("a store with no snapshot served a consistent walk, so the front end drops the option and the view axis would not reach the walk")
	}
}

// TestRMSweepWideningRowsStandForOneOccupancy holds the widening family's
// shape against the collapsed rows of the other two: a widening row stands
// for one occupancy and never for a range, because the occupancy sets the
// capacity a shard widens at even where it does not change the store the
// shard is built as; so the higher occupancies of a collapsed range, whose
// capacity the plan does not reach, have no widening row, and the range's
// lowest occupancy has one wherever that capacity is within the plan's reach,
// which must be somewhere in the grid, so that the overlap the registration
// describes cannot fall silent. TestRMSweepWideningPlanCrossesOnce holds
// each row to the real store's room; this test holds the two families'
// lists to each other.
func TestRMSweepWideningRowsStandForOneOccupancy(t *testing.T) {
	widening := map[string]rmsweepParams{}
	for _, p := range rmsweepShardWideningCells(rmsweepKeys) {
		if p.OccupancyTo != 0 {
			t.Errorf("widening row %s stands for a range of occupancies, and the plan crosses a different capacity at each", p.Name())
		}
		widening[p.Engine+"/"+strconv.Itoa(p.Shards)+"/"+strconv.Itoa(p.Occupancy)] = p
	}
	at := func(engine string, shards, occ int) bool {
		_, ok := widening[engine+"/"+strconv.Itoa(shards)+"/"+strconv.Itoa(occ)]
		return ok
	}
	occupancies := rmsweepOccupancies()
	overlapping, collapsed := 0, 0
	for _, p := range rmsweepShardWriteCells(rmsweepKeys) {
		if p.OccupancyTo == 0 {
			continue
		}
		collapsed++
		from := slices.Index(occupancies, p.Occupancy)
		for _, occ := range occupancies[from+1:] {
			if at(p.Engine, p.Shards, occ) {
				t.Errorf("%s at %d shards: the occupancy %d is inside the collapsed range %s and has a widening row, and the plan does not reach the capacity a one-segment shard has there", p.Engine, p.Shards, occ, p.OccupancyLabel())
			}
		}
		if at(p.Engine, p.Shards, p.Occupancy) {
			overlapping++
		}
	}
	if collapsed == 0 {
		t.Fatal("no row is collapsed at the full key count, so there is nothing to hold the widening family against")
	}
	if overlapping == 0 {
		t.Error("no collapsed range's lowest occupancy is a widening row, and the registration says the two families overlap there where the capacity is within the plan's reach")
	}
}

// TestRMSweepWideningPercentileFindsTheRank holds the widening percentile's
// arithmetic to the ring: sized to whole plans, the ring's latency at the
// rank percentile is the sample as many places from the top as the plans it
// holds have widenings, which is the cheapest widening when the widenings
// are the slowest inserts, and the sample one place below is the dearest of
// the rest; a ring that holds a partial plan is refused.
func TestRMSweepWideningPercentileFindsTheRank(t *testing.T) {
	const inserts, shards, plans = 3000, 16, 2
	if got := rmsweepWideningRing(inserts); got%inserts != 0 || got > rmsweepLatencyRing || got < inserts {
		t.Errorf("a ring for plans of %d inserts has capacity %d, which is not whole plans inside the file's ring", inserts, got)
	}
	if got := rmsweepWideningRing(rmsweepLatencyRing + 1); got != rmsweepLatencyRing+1 {
		t.Errorf("a ring for a plan larger than the file's ring has capacity %d, and must hold the one plan", got)
	}
	lat := harness.ExpiryLatencyRing(rmsweepWideningRing(inserts))
	// Every plan's ordinary inserts cost their own index and its widenings
	// cost a million more, so the slowest samples are exactly the widenings.
	for range plans {
		for i := range inserts - shards {
			lat.Add(int64(i + 1))
		}
		for i := range shards {
			lat.Add(1_000_000 + int64(i))
		}
	}
	pctl, err := rmsweepWideningRankPercentile(lat.Kept(), shards, inserts)
	if err != nil {
		t.Fatal(err)
	}
	if got := rmsweepWideningPercentile(shards, inserts); got <= 99 || got >= 100 || got >= pctl+100.0/float64(lat.Kept()) || got <= pctl-100.0/float64(lat.Kept()) {
		t.Errorf("the widening percentile is %v and the rank percentile is %v, which should be within one sample of each other and inside the last hundredth", got, pctl)
	}
	step := 100.0 / float64(lat.Kept())
	got := lat.Percentiles(pctl, pctl-step)
	if got[0] != 1_000_000 {
		t.Errorf("the ring's latency at the rank percentile is %d, want the cheapest widening", got[0])
	}
	if want := int64(inserts - shards); got[1] != want {
		t.Errorf("the ring's latency one sample below the rank is %d, want the dearest ordinary insert, %d", got[1], want)
	}
	lat.Add(7)
	if _, err := rmsweepWideningRankPercentile(lat.Kept(), shards, inserts); err == nil {
		t.Error("a ring holding a partial plan was accepted, and its widenings cannot be counted")
	}
	if _, err := rmsweepWideningRankPercentile(0, shards, inserts); err == nil {
		t.Error("an empty ring was accepted")
	}
}
