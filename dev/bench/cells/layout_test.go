package cells

// This file holds the cells for the two criteria about what an entry
// costs the garbage collector: the value storage layout (criterion 36,
// B-MEM-08) and the reclamation of superseded tables (criterion 9,
// B-MEM-06).
//
// They differ from the ratio cells in what they read. A ratio cell reads a
// clock. These read the runtime as well: how many bytes the last collection
// marked live, how many of those bytes it had to examine because they lie
// before the last pointer of an object, how many objects it found, and how
// much processor time the collector charged while the cell ran. Those are the
// numbers the two decisions turn on, and none of them can be inferred from a
// time per operation.
//
// Every figure here is derived from what the runtime reports rather than from
// what a table says about itself, because a figure a table stated about itself
// has already been wrong once in this project. Where an engine can be asked
// for its own figure, it is reported beside the observed one under a unit that
// says it is a claim, so that the two can disagree in a table rather than in a
// review.
//
// The cells run under two builds, and which is which is decided by the
// conversion package rather than by this file. View and ViewValue lend the
// value without copying only under the iqkvs_unsafe build; under the default
// build the conversion they go through copies, and the arena engine's string
// read resolves its value through the same conversion. So the cells that
// measure the zero-copy reads, and the one that measures what a zero-copy
// result holds alive, are registered as a suite built under that tag, and a
// measurement run of them on the copying build is refused rather than filed
// as a copy under a zero-copy name. The copying read is not a copy whichever
// build it is, as the third draft of these cells said: on the arena engine it
// is two copies under the default build, the conversion's and its own, and
// one under the zero-copy build, so the read cell runs under both, its rows
// carry the build in the raw file's config line, and a table sets the pair
// side by side. Everything else runs under the default build alone, because
// nothing it measures goes through the conversion.
//
// The build is in the config line and not in the cell's name, which is the
// safe and unsafe pair's convention and a decision: a name that carried the
// build would pair with nothing across the two files, and the config line is
// the key benchstat is told to split its columns on. A config line applies to
// the rows after it and to none before, so every family of this file prints
// it before its first row, through [layoutRun], and the line precedes every
// row of every raw file whichever family a suite's match selects first. The
// fourth check of these suites found the footprint rows of the layout suite
// without the key, because only the read family printed the line and the
// footprint family ran first.
//
// A store is measured in the state its population left it in, so the cells
// populate every engine the way a caller writes, one key at a time, except
// the three whose single write copies its shard, which no single-write
// population fills at these counts inside the setup budget. Those go through
// the store's atomic batch, which on those engines alone leaves the table a
// sequence of single writes leaves, and TestLayoutBatchLeavesWhatSingleWritesLeave
// holds it to that. An overwrite pass made before a timer, which the churn
// cell and the held cell make, takes the batch on two of those three and
// single writes on the one that recycles its generations, because a batch
// there retires a whole generation's values into its ring at once and single
// writes retire a write's worth, and the same test holds that both ways;
// [layoutPass] says so. The layered engines are not populated through the batch,
// because on them it is not the same state: a batch there is one publication
// sized for the batch, an overlay with room for a thousand keys holding a
// dozen, a layer holding a batch's worth of entries where a write leaves one,
// and the third draft of these cells measured that residue as the entry's
// cost and then measured churn against it, so that churn read as freeing
// memory. [layoutPopulate] says which engines take which path and why.
//
// The bursts of the reclamation cells are of two classes, and the cells say
// which. On every engine but one an overwrite and an insert are the same kind
// of write: a clone of the shard on the copy-on-write engines, a mutation in
// place on the maps, a layer or an overlay entry on the engines that layer
// their writes. The arena engine is the one that distinguishes them, and the
// distinction is what its design rests on: an overwrite there is the payload
// class, which appends to the arena and copies a page and abandons no index,
// and an insert or a delete is the structural class, which rebuilds the
// shard's index and so creates and abandons a generation, which is what a
// reclamation decision is about. A check of these suites found every
// reclamation burst to be overwrites, so that on the one engine where the
// classes differ every reclaim row measured the class that abandons nothing.
// The bursts cell therefore runs both classes, each under a name that says
// which, holds the burst on the arena engine to the class its name says
// through the store's own counters, and reports what the counters claim on
// every engine that fills them; the pinned and held cells run the overwrite
// class alone, hold their bursts to it on that engine the same way, and say
// why the structural one is not run there.
//
// A parallel cell gives each goroutine a stream of its own, a permutation of
// the key set drawn with the goroutine's number beside the seed, rather than
// one permutation walked from several places: goroutines a fixed stride apart
// along one sequence give every key a reader on every goroutine within a few
// thousand accesses of one another, which is a locality the key set does not
// have and a cache would score, and the harness states the rule beside its
// own streams. A check of these suites found the readers cell walking
// one trace at a prime offset per goroutine.
//
// What these suites do not measure is recorded here, with the reason, so that
// the decisions decide it rather than discover it. The collection time
// at ten million entries, which the design names, is not swept: every
// population here runs under the setup guard, and the guard bounds a
// population at a fixed budget whatever the count, so the count is what the
// budget affords and not what the design names. The deadline width
// sub-option of criterion 36, a thirty-two bit count of coarse seconds
// from a store epoch against the sixty-four bit nanosecond deadline every
// table stores, fixed at construction, is not built: no configuration selects
// it, so no cell can, and building it is a layout change in every table. Two
// of the layouts the value storage layout lists are not built either, and have no row. A byte
// slice per entry is the string layout with a mutable header: the same
// pointer, one word more for the capacity, and a borrowed read that would
// hand out memory the caller could write to, so no engine of the library
// holds its values that way and no configuration selects it; the record can
// weigh it from the string rows as those rows plus a word per entry. A
// struct-of-arrays table, control bytes, keys, values and metadata each in
// their own array, is a table of its own rather than an option on one, and no
// candidate kind was written on it, so it has no engine, no row and no figure,
// and the record decides it as not built rather than as measured. The generic
// package's inline-value layout, which the record lists as a candidate, is
// measured through its balanced front end and not its read-mostly one,
// because that front end's write copies a shard of inline values, a key and
// [engines.InlineValueLen] bytes per entry rather than two words, and the
// package has no batch to populate through, so a population there is the
// square of a shard's occupancy in values of that length where the balanced
// front end's is one write per key; [engines.Generic] says so beside the
// factory. A superseded table pinned by a long reader is
// not a cell of its own, because the store's public surface has no read that
// holds a generation across a call: a scan copies its entries into a slice
// before it returns, and a View lends the value for the callback's duration
// and holds exactly what a zero-copy result holds, the value's own bytes on a
// map layout and, on the arena layout under the zero-copy build, the array
// the shard's arena was in when the value was read, which is what the held
// cell measures; the ring slot a lookup on the recycling engine takes is
// released before the lookup returns and cannot be held from outside. The
// time a superseded table stays live while it is pinned, which is the
// design's criterion for criterion 9 and which it says the
// statistics expose, is not measured by any cell here: the interface declares
// it, no engine fills it, and TestLayoutNoEngineFillsTheRetentionTime holds
// that so that the registration's record of it cannot go stale. The pinned
// and held cells hold their pin for the whole of their burst by construction,
// so the time is the bench time and a parameter rather than a result, and
// what they measure is the bytes the pin kept across it; the count of
// superseded tables the interface declares beside the time is reported where
// an engine can be asked for it, under a unit that says it is a claim, and
// the cells say which engine fills it. And the time an old generation
// overlaps the new one is derived rather than observed, because the runtime
// reports when a cycle completed and not when an object was freed; the bursts
// cell says what it derives and from what.
//
// Every package-level identifier here begins with "layout", which is this
// file's group key, so that the files adding to this package cannot collide.
//
// Every cell runs its preparation under [harness.Setup], which fails the cell
// when the preparation outruns the setup budget. The key counts are chosen so
// that it does not, by the arithmetic beside each of them, and the guard is
// what holds that arithmetic to the machine.

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
)

// layoutWordBytes is the size of a pointer, which is what a scanned byte count
// is divided by to give words. The repository builds for 64-bit platforms only,
// so it is a constant rather than something read from the build.
const layoutWordBytes = 8

// layoutChurnRounds is how many complete overwrite passes the churn cell
// applies before it samples the heap.
//
// What a pass does to the arena engine is decided by its compaction rule, and
// [layoutChurnShards] says how the cell's shard counts sit against it. At the
// count where the rule and not its floor decides, a pass wastes exactly the
// live bytes of every shard, so the first pass brings every shard to the
// rule's threshold, dead equal to live, and every pass after it crosses the
// threshold on its first write into each shard and compacts there: the state
// after any pass from the second on is one pass's waste per shard, which is
// the steady state the rule produces, and the compactions column reads the
// shard count times the passes less one. Three passes put the sample in that
// state with a pass to spare rather than on the first pass that reaches it,
// and are few enough that the passes fit the setup budget on every engine;
// the guard is what holds that, and the setup-ms column is where a reader
// sees what the passes cost on each. What a pass is differs by engine in
// shape, and the shapes are stated here where the costs are not: on the arena
// engine at the compacting count every pass rebuilds every shard; on the
// delta chain every write walks the chain to the base to find the record it
// replaces, a chain bounded by the chain's own length and not by the shard,
// allocates one layer, and once per chain length collapses the chain into a
// fresh clone of the shard's base map, which is the one copy a pass makes
// there that is sized by the shard, while a read walks that same chain to
// the base and copies nothing; and on the engines whose passes take the
// batch a pass is the batch's plan once per batch. The pass count is in the
// cell's name because the other engines'
// figures are a function of it: a frozen table's tombstones and a delta
// chain's superseded values grow with the passes until their own rebuild or
// collapse.
const layoutChurnRounds = 3

// layoutLargeKeys is the entry count the footprint, read and reclamation cells
// run at.
//
// What bounds it is the population, which every cell makes under the setup
// guard. On the engines whose single write copies its shard, a population
// made one key at a time costs the square of a shard's occupancy, so those go
// through the store's atomic batch, which clones every shard once per batch
// and plans its keys in a step that costs the square of the batch;
// [layoutBulkBatch] sizes the batches so that the two costs are of one order.
// Every other engine is populated one key at a time, the way a caller writes.
// On the maps and the layered engines those populations are linear in the
// count, each with the constant its write has: a map's insert, an overlay or
// a layer entry. The arena engine's is not linear in the count with a
// constant per write. Its insert is the structural class, which appends the
// pair to the arena and copies a page of the payload vector, and clones the
// shard's whole index, eight bytes a slot, on every insert, or rebuilds the
// index at the next size when the insert would breach its load bound. The
// factory presizes that index for the count, so the clone is the same size
// on every insert of a population unless a shard outgrows its presize, and
// that size is the shard's: a population there costs the count times the
// shard's index, which is the square of a shard's occupancy over eight-byte
// slots, the copy-on-write engines' shape at a slot's width rather than a
// map entry's. The count is what fits the guard on every one of them. The
// guard is what holds it to the machine, and the setup-ms column of a run is
// where a reader sees what each population cost against the budget: a count
// the guard refuses on any engine measures nothing on that engine, and that
// is the reason the count is not larger, not any figure this comment could
// state.
//
// What the count means for the read cells is set by the reference machine's
// cache. The payload alone at this count, a sixteen-byte key and a
// sixty-four byte value per entry, is over a megabyte and a half before any
// index or slot is added to it, which on the reference machine is past a
// core's second-level cache and inside the third-level cache its core complex
// shares. The read cells therefore show what a layout's extra indirection or
// its absence of pointers costs against the third-level cache, and not
// against memory, which a row of several hundred thousand entries would show
// and the budget does not hold. The footprint cell's bytes per entry at the
// same count, times the count, is the working set a reader sets against the
// cache of the machine the run was on. Ten million entries, which the
// design names for the collection time, is not a count any population
// reaches under the guard and is a gap this suite records rather than a row
// it fakes.
const layoutLargeKeys = 20_000

// layoutSmallKeys is the second entry count of the footprint cell, the count
// the ratio cells sweep, so that a footprint can be set beside them and so
// that the collection time has two points to show how it scales with entries.
const layoutSmallKeys = 10_000

// layoutChurnKeys is the entry count the churn cell runs at.
//
// It is smaller than the others because the churn cell applies
// [layoutChurnRounds] complete passes over the key set before its timer, each
// through the path the engine's population takes, so the passes cost the
// rounds times a population at this count: on the engines populated through
// the batch that is the batch's plan once per batch per pass, and on the
// others a single write per key per pass. The count and the shard count
// together set a shard's occupancy, which is what the arena engine's
// compaction rule reads, and [layoutChurnShards] says what the two shard
// counts make of it at this key count.
const layoutChurnKeys = 5_000

// layoutShardsIgnored and layoutShardsSweeperOnly are what the shard segment
// of a churn row says in place of a number, on an engine the factory gives a
// sharded constructor and declares the count does not reach what this cell
// measures; [layoutShardsUnreached] says which engine gets which.
//
// What the segment marks is the factory's declaration and not a fact about
// the store that the engines without it lack. The memory configuration accepts
// a shard count for every kind, and the unsharded copy-on-write map and the
// trie drop it exactly as the sync.Map table does; the engines package gives
// those two no sharded constructor and the sync.Map table one with a flag
// beside it, and this file follows the factory rather than restating the
// tables. So a row with no segment is an engine the factory offers no count
// to, a row with the first word is one whose factory offers a count and says
// the table drops it, and a row with the second is one whose factory offers a
// count and says the table honours it for the expiry sweeper's partition and
// for nothing this cell does, which sets no expiry. A check of these
// suites found an earlier draft of this comment claiming the segment told two
// stores apart, and the bucket-locked table run at both counts of the sweep
// as if the count reached its churn.
//
// The words are the ones the tables' own packages use for what they do with
// the field, so that a row reads as the engines package describes the engine,
// and a filter on a numeric count selects neither.
const (
	layoutShardsIgnored     = "ignored"
	layoutShardsSweeperOnly = "sweeper-only"
)

// layoutShardsUnreached returns what the shard segment of a churn row on the
// engine says in place of a number, or the empty string on an engine whose
// factory offers no sharded constructor or whose table honours the count.
//
// It asks the two declarations the factory carries about the shard count,
// [engines.Factory.IgnoresShards] and
// [engines.Factory.ShardsPartitionOnlyTheSweeper], in that order, so that an
// engine flagged with both would be described by the stronger. The factory's
// third declaration, [engines.Factory.IgnoresExpectedEntries], makes no row
// here: the hint every cell of this file hands a store is the count it then
// populates, and the population reaches every table whether or not the hint
// did, so a name's count is the store's state on every engine.
func layoutShardsUnreached(f engines.Factory) string {
	switch {
	case f.IgnoresShards:
		return layoutShardsIgnored
	case f.ShardsPartitionOnlyTheSweeper:
		return layoutShardsSweeperOnly
	}
	return ""
}

// layoutDefaultShards is the shard count a caller who configures nothing gets,
// which the churn cell names rather than leaves, because it sweeps the count
// and a row at the default has to say so in its name. The memory package
// keeps its default unexported, so the number is restated here, and
// TestLayoutChurnReachesTheArenasCompactionRule holds what this file claims
// about the arena engine at this count to the store rather than to the
// number.
const layoutDefaultShards = 64

// layoutChurnCompactingShards is the shard count at which the churn cell's
// key set puts every shard of the arena engine above its compaction floor, so
// that the compaction rule and not the floor decides when a shard compacts.
//
// The arena engine compacts a shard when its dead bytes exceed both a floor
// the engine fixes at sixty-four kilobytes and the shard's live bytes, and an
// overwrite there wastes the old key and the old value together, so a
// complete pass wastes exactly a shard's live bytes. Above the floor the rule
// therefore fires on the first write of every pass from the second, and the
// state after a pass is one pass's waste per shard, as [layoutChurnRounds]
// says. Below it nothing fires until the passes have piled the floor's worth
// of waste into a shard, and the state after a pass is the passes so far
// times the entry bytes, which is the cell's parameter and not the engine's
// rule. At [layoutChurnKeys] keys of sixteen bytes with values of sixty-four,
// four shards hold twelve hundred and fifty entries each, a hundred thousand
// live bytes against the floor's sixty-five thousand and some, and the
// default count holds under eighty entries each, a few thousand live bytes
// against the same floor, so that at the default the fourth check of these
// suites found the row reporting the passes and not the rule. The two claims,
// that four shards compact once per shard per pass from the second and that
// the default count does not compact at all in these passes, are held to the
// store by TestLayoutChurnReachesTheArenasCompactionRule, and the cell holds
// the first of them at full size in its own setup.
const layoutChurnCompactingShards = 4

// layoutChurnShards returns the shard counts the churn cell sweeps on the
// engines the count reaches, largest first: the default, where the arena's
// floor decides at this key count, and the count where its rule does. Which
// engines run at which of them is [layoutChurnShardsFor]'s answer, and the
// registration counts the churn cells from this list's length and that
// function's three exceptions.
func layoutChurnShards() []int { return []int{layoutDefaultShards, layoutChurnCompactingShards} }

// layoutChurnShardsFor returns the shard counts the churn cell runs one
// engine at: no count named on an engine the count does not reach what the
// cell measures, which is one with no sharded constructor or one whose
// factory declares the count unreached, as [layoutShardsUnreached] says; the
// default alone on the engine whose passes are single writes that each copy a
// shard, which is the recycling copy-on-write map, because at the count
// [layoutChurnCompactingShards] a shard holds enough entries for a pass of
// such writes to be the rounds times the square of that occupancy, which is a
// population the setup guard exists to refuse, and [layoutPass] says why its
// passes cannot take the batch as the other two copying engines' do; and the
// sweep on every other engine.
//
// The factory's declarations are asked before the sweep because the engines
// they cover have a sharded constructor like the engines the count reaches,
// and would otherwise be swept like them, one state under two names whose
// rows differ by noise that a table would read as the count's effect. The
// first check of these suites found the sync.Map table run at both counts,
// and a later one found the bucket-locked table run at both, because the cell
// asked about the first declaration and not the second: that table honours
// the count for its expiry sweeper's partition and for nothing else, and this
// cell sets no expiry, so its two rows were one table. Each runs once, under
// the segment its declaration names.
func layoutChurnShardsFor(f engines.Factory) []int {
	switch {
	case f.NewSharded == nil, layoutShardsUnreached(f) != "":
		return []int{0}
	case f.WriteCopiesShard && !layoutPassBulk(f):
		return []int{layoutDefaultShards}
	default:
		return layoutChurnShards()
	}
}

// layoutBulkBatch is how many keys [layoutPopulate] writes per atomic batch,
// on the engines it populates through the batch.
//
// A batch has two costs on a copy-on-write engine. Its plan compares each key
// against every earlier key of the same batch, so a batch costs the square of
// its length; and it clones every shard it touches once, so a population costs
// the store's size times the number of batches. A thousand keys per batch
// keeps the two of the same order for a store of some tens of thousands of
// entries, which is what these cells populate, and either extreme is worse:
// one batch per key is the single-write population, and one batch for the
// whole key set spends its whole budget in the plan.
const layoutBulkBatch = 1024

// layoutHeldStride is how many keys apart the held cell takes the zero-copy
// results it holds across its burst: one in every sixteen.
//
// Enough results that what they hold together on a layout where each holds
// only its own value is the results times the value, a sum the sampler's
// noise is set against rather than a single value, the noise being whatever
// a store's background goroutine allocated or dropped between two samples;
// and few enough that taking them, and superseding each once before the
// burst, is a stride over the trace and not a pass over it. On the arena
// layout the results between them cover every shard, so the total is the
// array every shard's arena was in when the results were read, and a single
// result holds its own shard's, which the cell's documentation says how to
// read.
const layoutHeldStride = 16

// layoutHeldPassOffset is the ring offset of the held cell's superseding pass:
// the ring value one place back from the key's own, where the population
// writes the key's own and the burst's passes write one place on and then
// further, as [layoutValueFor] says.
//
// The pass exists to change what every held result was read as, and the
// burst's first pass has to change it again, because a write that repeats
// what its key holds is the write the arena engine classes as metadata and
// not the payload write a burst of overwrites is named for. One place back is
// what the population and the burst's first pass both leave alone: the pass
// differs from the key's own value and from the value one place on, and the
// burst's passes reach the value one place back only once every other value
// of the ring but the key's own has been written to the key, each pass
// changing it. The third check of these suites found the
// pass at one place on, the burst's first pass writing the same bytes to
// every held key, and the arena engine counting those writes as metadata.
// TestLayoutHeldPassSupersedesEveryResult holds the offset to the counters,
// and the cell holds its burst and its pass to the payload class at run time.
const layoutHeldPassOffset = harness.ValueRing - 1

// layoutAPI names the read path a read cell drives.
type layoutAPI string

// The read paths, named as the cell name renders them.
const (
	// layoutAPIGet is the copying read every engine has.
	layoutAPIGet layoutAPI = "get"
	// layoutAPIView is the borrowed read through the context-checked path.
	layoutAPIView layoutAPI = "view"
	// layoutAPIViewValue is the borrowed read through the context-free path.
	layoutAPIViewValue layoutAPI = "viewvalue"
	// layoutAPIGetString is the read that returns a string aliasing the store.
	layoutAPIGetString layoutAPI = "getstring"
)

// layoutZeroCopyAPIs returns the read paths that copy nothing under the
// zero-copy build, which only the engines with [engines.Factory.ZeroCopy]
// offer. The registration counts the zero-copy read cells from this list's
// length.
func layoutZeroCopyAPIs() []layoutAPI {
	return []layoutAPI{layoutAPIView, layoutAPIViewValue, layoutAPIGetString}
}

// layoutWriterCounts returns how many goroutines write in the background in
// the readers cell, one row each. One writer is the case the decision names,
// and it is the only count. An earlier draft ran four as well, a second point
// for the collector's cost against the write rate, and that row paid for the
// structural class of the bursts cell when a check of these suites
// asked for it: the campaign's budget is full, and a class the arena engine's
// design distinguishes is worth more to the record than a second write rate
// on a cell whose decision names one. The registration counts the readers
// cells from this list's length.
func layoutWriterCounts() []int { return []int{1} }

// layoutBurstWrites returns the write classes the bursts cell runs, one row
// each, spelt as the ratio cells spell their writes so that a table filters
// both on one key: the overwrite, which supersedes a value under a key that
// stays, and the churn, which inserts a key that was absent and deletes one
// that was present in alternation, so that the store's size holds while its
// set of keys is repeatedly disturbed. The registration counts the bursts
// cells from this list's length.
func layoutBurstWrites() []harness.WriteType {
	return []harness.WriteType{harness.Overwrite, harness.Churn}
}

// layoutParams describes one cell of the layout and reclamation suites.
//
// It is not [harness.Params] because these cells have no read-to-write ratio:
// the footprint cell performs no operation at all inside the timer, the read
// cells perform only reads, and the reclamation cells write on one goroutine
// while reading on the others. The segments it does share with the ratio cells
// are named the same way, so a table can filter both on keys, klen, val and p.
// Every field appears in the name and reaches the code that runs the cell.
type layoutParams struct {
	// Engine names the implementation under test.
	Engine string
	// Keys is the number of entries the store is populated with.
	Keys int
	// KeyLen is the length of a key in bytes.
	KeyLen int
	// ValueLen is the length of a value in bytes.
	ValueLen int
	// Shards is the store's shard count when the cell names one, which the
	// churn cell does on every engine the count reaches, and zero elsewhere,
	// which leaves the store's default and the name without the segment.
	Shards int
	// ShardsUnreached is the word the churn cell puts in the shard segment on
	// an engine whose factory offers a sharded constructor and declares that
	// the count does not reach what the cell measures, one of
	// [layoutShardsIgnored] and [layoutShardsSweeperOnly], so that the row
	// says why it carries no count where the rows beside it carry two; it is
	// empty elsewhere and never set with Shards, because a count the store
	// does not honour is not a count the cell names.
	ShardsUnreached string
	// Write is the class of write a burst is made of, for the bursts cell,
	// and empty elsewhere.
	Write harness.WriteType
	// API is the read path a read cell drives, and empty elsewhere.
	API layoutAPI
	// Rounds is how many complete overwrite passes precede the sample, for
	// the churn cell, and zero elsewhere.
	Rounds int
	// Writers is how many goroutines write in the background while the timed
	// goroutine reads, for the readers cell, and zero elsewhere.
	Writers int
	// Procs is how many processors the readers cell runs its goroutines on,
	// which is the campaign's bound and not a number of this cell's own, and
	// zero elsewhere.
	Procs int
}

// Name renders the cell's parameters as a sub-benchmark path.
//
// The optional segments appear only where they mean something, so that the
// cells that share a shape share a name shape, and a table filtering on one of
// them selects exactly the cells it applies to. The shard segment is spelt as
// the expiry cells spell it, and the write segment as the ratio cells spell
// theirs, so that a table filters both on one key; on an engine whose factory
// declares the count unreached the shard segment carries the word
// [layoutShardsUnreached] gives in place of a number, so that a filter on a
// count never selects the row and a reader of the row sees why it has none.
func (p layoutParams) Name() string {
	segments := []string{
		"engine=" + p.Engine,
		"keys=" + layoutCount(p.Keys),
		"klen=" + strconv.Itoa(p.KeyLen),
		"val=" + strconv.Itoa(p.ValueLen),
	}
	switch {
	case p.Shards > 0:
		segments = append(segments, "shards="+strconv.Itoa(p.Shards))
	case p.ShardsUnreached != "":
		segments = append(segments, "shards="+p.ShardsUnreached)
	}
	if p.Write != "" {
		segments = append(segments, "write="+string(p.Write))
	}
	if p.API != "" {
		segments = append(segments, "api="+string(p.API))
	}
	if p.Rounds > 0 {
		segments = append(segments, "rounds="+strconv.Itoa(p.Rounds))
	}
	if p.Writers > 0 {
		segments = append(segments, "writers="+strconv.Itoa(p.Writers))
	}
	if p.Procs > 0 {
		segments = append(segments, "p="+strconv.Itoa(p.Procs))
	}
	return strings.Join(segments, "/")
}

// layoutCount renders a key count the way the harness renders one, so that
// ten thousand reads as 1e4 in these cells and in the ratio cells alike.
//
// The harness does not export its renderer, and a second copy here would be a
// second place for the two to drift apart, so this asks the harness to render
// a name and takes the count out of it. TestLayoutCountMatchesTheHarness holds
// the two together.
func layoutCount(n int) string {
	_, rest, _ := strings.Cut(harness.Params{Keys: n}.Name(), "/keys=")
	count, _, _ := strings.Cut(rest, "/")
	return count
}

// layoutFootprintKeyspaces are the entry counts the footprint cell sweeps,
// largest first. The registration counts the footprint cells from this
// list's length.
func layoutFootprintKeyspaces() []int {
	return []int{scaleKeys(layoutLargeKeys), scaleKeys(layoutSmallKeys)}
}

// layoutEngines returns the engines the reclamation cells run: every
// non-evicting engine of the registry, less those keep excludes.
//
// The evicting engine is left out for the reason BenchmarkEvicting gives: its
// footprint is a function of the capacity it was given, so a bytes-per-entry
// figure for it is a figure about the capacity. Every other engine keeps what
// it is given, so their entries are comparable.
func layoutEngines(keep func(engines.Factory) bool) []engines.Factory {
	return layoutKeep(engines.OfClass(engines.ClassMap), keep)
}

// layoutValueEngines returns the engines the value layout cells run, the
// footprint, the copying read and churn: every engine [layoutEngines]
// returns and the generic package's inline-value store, less those keep
// excludes.
//
// The generic store is here and not in [layoutEngines] because the layout
// is what it is a candidate for: the value storage layout lists the value inline for the
// generic package beside the byte layouts, and the three figures the record
// weighs it on, bytes and pointers per entry and the copying read, are these
// cells'. It is not a candidate for the reclamation of superseded tables,
// which is a question about the byte engines' generations, so the
// reclamation cells do not run it; and it is not in the registry the ratio
// sweeps run, for the reason [engines.Generic] gives.
func layoutValueEngines(keep func(engines.Factory) bool) []engines.Factory {
	return append(layoutEngines(keep), layoutKeep(engines.Generic(), keep)...)
}

// layoutKeep returns the factories keep admits, or all of them when keep is
// nil.
func layoutKeep(all []engines.Factory, keep func(engines.Factory) bool) []engines.Factory {
	out := make([]engines.Factory, 0, len(all))
	for _, f := range all {
		if keep == nil || keep(f) {
			out = append(out, f)
		}
	}
	return out
}

// layoutZeroCopyEngines returns the engines that offer the zero-copy reads,
// which are the engines the zero-copy read cell and the held cell run.
func layoutZeroCopyEngines() []engines.Factory {
	return layoutEngines(func(f engines.Factory) bool { return f.ZeroCopy })
}

// layoutCell builds the cell for one engine at one key count with the
// standard key and value lengths.
func layoutCell(f engines.Factory, keys int) layoutParams {
	return layoutParams{Engine: f.Name, Keys: keys, KeyLen: 16, ValueLen: 64}
}

// layoutFootprintCells are the cells of BenchmarkLayoutFootprint: every value
// layout engine at each of the footprint key counts.
func layoutFootprintCells() []layoutParams {
	factories, keyspaces := layoutValueEngines(nil), layoutFootprintKeyspaces()
	out := make([]layoutParams, 0, len(factories)*len(keyspaces))
	for _, f := range factories {
		for _, keys := range keyspaces {
			out = append(out, layoutCell(f, keys))
		}
	}
	return out
}

// layoutGetCells are the cells of BenchmarkLayoutGet: the copying read on
// every value layout engine.
func layoutGetCells() []layoutParams {
	factories := layoutValueEngines(nil)
	out := make([]layoutParams, 0, len(factories))
	for _, f := range factories {
		p := layoutCell(f, scaleKeys(layoutLargeKeys))
		p.API = layoutAPIGet
		out = append(out, p)
	}
	return out
}

// layoutZeroCopyCells are the cells of BenchmarkLayoutZeroCopy: each zero-copy
// read on every engine that offers them.
func layoutZeroCopyCells() []layoutParams {
	factories, apis := layoutZeroCopyEngines(), layoutZeroCopyAPIs()
	out := make([]layoutParams, 0, len(factories)*len(apis))
	for _, f := range factories {
		for _, api := range apis {
			p := layoutCell(f, scaleKeys(layoutLargeKeys))
			p.API = api
			out = append(out, p)
		}
	}
	return out
}

// layoutHeldCells are the cells of BenchmarkLayoutReclaimHeld: every engine
// that offers a zero-copy read, at the large key count.
func layoutHeldCells() []layoutParams {
	factories := layoutZeroCopyEngines()
	out := make([]layoutParams, 0, len(factories))
	for _, f := range factories {
		out = append(out, layoutCell(f, scaleKeys(layoutLargeKeys)))
	}
	return out
}

// layoutChurnCells are the cells of BenchmarkLayoutChurn: every value layout
// engine, at the shard counts [layoutChurnShardsFor] gives it: each count of
// the sweep on most, the default alone on the recycling copy-on-write map,
// and once with no count in the name on the engines the count does not
// reach, which on an engine whose factory declares the count unreached is a
// name that says why.
//
// The engine whose single write copies the whole store is here, where the
// third draft of these cells left it out: its passes go through the batch, as
// its population does, and a batch clones the store once per batch rather
// than once per key. It is among the engines the count does not reach, so it
// has one row. TestLayoutChurnNamesTheShardCountWhereItReaches holds the list
// to the factories.
func layoutChurnCells() []layoutParams {
	factories := layoutValueEngines(nil)
	out := make([]layoutParams, 0, len(factories)*len(layoutChurnShards()))
	for _, f := range factories {
		for _, s := range layoutChurnShardsFor(f) {
			p := layoutCell(f, scaleKeys(layoutChurnKeys))
			p.Rounds, p.Shards, p.ShardsUnreached = layoutChurnRounds, s, layoutShardsUnreached(f)
			out = append(out, p)
		}
	}
	return out
}

// layoutBurstCells are the cells of BenchmarkLayoutReclaimBursts: every engine
// at the large key count, once per write class of [layoutBurstWrites].
func layoutBurstCells() []layoutParams {
	factories, writes := layoutEngines(nil), layoutBurstWrites()
	out := make([]layoutParams, 0, len(factories)*len(writes))
	for _, f := range factories {
		for _, w := range writes {
			p := layoutCell(f, scaleKeys(layoutLargeKeys))
			p.Write = w
			out = append(out, p)
		}
	}
	return out
}

// layoutReaderCells are the cells of BenchmarkLayoutReclaimReaders: every
// engine at the large key count, once per writer count, on the campaign's
// processors.
func layoutReaderCells() []layoutParams {
	factories, counts := layoutEngines(nil), layoutWriterCounts()
	out := make([]layoutParams, 0, len(factories)*len(counts))
	for _, f := range factories {
		for _, writers := range counts {
			p := layoutCell(f, scaleKeys(layoutLargeKeys))
			p.Writers, p.Procs = writers, harness.MaxProcs
			out = append(out, p)
		}
	}
	return out
}

// layoutPinnedCells are the cells of BenchmarkLayoutReclaimPinned: every
// engine a reader can pin, at the large key count.
//
// The engines served through the balanced front end have no snapshot and so
// nothing a reader can hold, which is a fact about the front end rather than
// a gap in the measurement: what a pin holds is a question only a store with
// superseded generations can be asked. They are left out of the list rather
// than skipped, so that the row was never built rather than silently empty.
func layoutPinnedCells() []layoutParams {
	factories := layoutEngines(func(f engines.Factory) bool { return f.Snapshots })
	out := make([]layoutParams, 0, len(factories))
	for _, f := range factories {
		out = append(out, layoutCell(f, scaleKeys(layoutLargeKeys)))
	}
	return out
}

// layoutFactory finds the factory a cell names.
//
// The cells are data so that a test can enumerate them without running them,
// and the factory is looked up when the cell runs. A cell naming an engine
// these cells do not have is a bug in this file rather than a skip.
func layoutFactory(b *testing.B, p layoutParams) engines.Factory {
	b.Helper()
	f, ok := layoutLookup(p.Engine)
	if !ok {
		b.Fatalf("no engine these cells run is named %q", p.Engine)
	}
	return f
}

// layoutLookup finds a factory by name among every engine these cells run,
// which is the registry's map class and the generic store beside it. It is
// not [engines.Lookup] because the generic store is not in the registry, for
// the reason [engines.Generic] gives.
func layoutLookup(name string) (engines.Factory, bool) {
	for _, f := range layoutValueEngines(nil) {
		if f.Name == name {
			return f, true
		}
	}
	return engines.Factory{}, false
}

// layoutNew builds the engine a cell names, through the sharded constructor
// when the cell names a shard count and through the plain one otherwise. A
// cell naming a count on an engine the count does not reach is a bug in the
// cell list rather than a row: the name would carry a parameter the store
// dropped, which is the one thing a name here must never do. So is a cell
// whose name says the count is unreached, or says why, on an engine whose
// factory says otherwise, because that row would be read against the sweep as
// if the count had no effect there, or for the wrong reason.
func layoutNew(b *testing.B, f engines.Factory, p layoutParams) engines.Engine {
	b.Helper()
	if p.ShardsUnreached != layoutShardsUnreached(f) {
		b.Fatalf("%s says the shard count does not reach %s for %q, and the factory says %q", p.Name(), f.Name, p.ShardsUnreached, layoutShardsUnreached(f))
	}
	if p.Shards == 0 {
		return f.New(p.Keys)
	}
	if f.NewSharded == nil || p.ShardsUnreached != "" {
		b.Fatalf("%s names shards=%d and the shard count does not reach %s", p.Name(), p.Shards, f.Name)
	}
	return f.NewSharded(p.Keys, p.Shards)
}

// layoutRun prints the build line and runs one family's cells under it.
//
// Every family prints the line, and prints it before anything else, because
// the benchmark format applies a configuration line to the rows after it and
// to none before. The layout and zerocopy suites share the copying read under
// one name per cell, and the line's key is what a table splits its columns on
// to set the pair side by side, so the line has to precede every row of both
// raw files whichever family the suite's match selects first; printing it
// from every family is what makes that true of any match, and repeating it is
// harmless, because the format takes a key's latest value for the rows that
// follow. The families that mean something only under the zero-copy build
// refuse a measurement run on the other build after the line and before any
// row, so that a refused family's file still says which build refused it.
// TestLayoutBenchmarksRunThroughLayoutRun holds every family of this file to
// this, so that no family can print its rows without the key.
func layoutRun(b *testing.B, cells []layoutParams, run func(*testing.B, engines.Factory, layoutParams)) {
	fmt.Printf("unsafe: %s\n", layoutBuildLabel())
	if layoutZeroCopyFamilies()[b.Name()] {
		layoutCheckBuild(b)
	}
	for _, p := range cells {
		b.Run(p.Name(), func(b *testing.B) { run(b, layoutFactory(b, p), p) })
	}
}

// layoutStatser is the shape an engine has when a cell can read the store's
// own accounting through it. Every adapter over an iqkvs store has it; the two
// baselines from outside the library do not, and a cell reports only the
// runtime's figures for them.
type layoutStatser interface {
	Stats() iqkvs.Stats
}

// layoutPinner is the shape an engine has when a reader can hold a snapshot
// of it. Pin takes the snapshot and returns the function that releases it, so
// that the cell can write while the pin is held and measure what the pin kept
// and what taking it cost. [engines.Factory.Snapshots] says in advance which
// engines have it, and TestLayoutFactoriesSayWhatTheyOffer holds the flag to
// the shape. What the snapshot is, a capture of the generations then current
// or a clone of them, differs by engine and is what the pinned cell measures.
type layoutPinner interface {
	Pin() (release func(), ok bool)
}

// layoutBorrower is the shape an engine has when it offers the zero-copy
// reads beside the copying Get: the two borrowed reads, which lend the value
// for the duration of a call, and the string read, which returns a string that
// may alias the store. [engines.Factory.ZeroCopy] says in advance which engines
// have it. Which of them copies nothing is a property of the build, which
// [layoutCheckZeroCopy] holds each cell to.
type layoutBorrower interface {
	View(key string, fn func([]byte) error) bool
	ViewValue(key string, fn func([]byte) error) bool
	GetString(key string) (string, bool)
}

// layoutBulkSetter is the shape an engine has when it can be populated through
// the store's atomic batch, which clones each shard once per batch rather than
// once per key. Every adapter over an iqkvs store has it.
type layoutBulkSetter interface {
	SetBatch(items []iqkvs.SetItem)
}

// layoutBuildLabel names the build this binary was compiled as, from the
// constant the conversion package publishes for exactly this purpose.
//
// It is read from the build rather than from a flag so that a cell cannot be
// told it is measuring one build while running another: the label in the raw
// output and the code on the read path come from the same build constraint.
// The line it is printed on has the form the benchmark format reserves for
// configuration, which benchstat records and does not split on, and it is the
// same line the unsafe build cells print, so that a raw file from either reads
// alike.
func layoutBuildLabel() string {
	if unsafeutil.Unsafe {
		return "on"
	}
	return "off"
}

// layoutCheckBuild refuses to measure a zero-copy cell in a binary whose
// conversions copy.
//
// A measurement run on the copying build is skipped rather than failed, for
// the reason the unsafe build cells give: an untagged run of the whole package
// is a legitimate thing to do, and the only wrong thing would be to file its
// rows under a build they do not name. The zerocopy suite passes the tag, and
// a run of it whose tag did not reach the compiler produces no rows and a
// config line saying which build it was, rather than rows that are copies. A
// smoke run is let through, because it proves the cell executes rather than
// measuring anything, and the same config line says what it executed.
func layoutCheckBuild(b *testing.B) {
	b.Helper()
	if !unsafeutil.Unsafe && !testing.Short() {
		b.Skip("this binary is the copying build, under which the borrowed reads copy and a zero-copy result holds nothing but its copy; " +
			"run the zerocopy suite, which builds with iqkvs_unsafe, or pass -short to smoke the cell")
	}
}

// layoutCheckZeroCopy proves that the read path a cell is named for behaves as
// the build says it does on this engine, before the cell measures it.
//
// On the zero-copy build every path here must allocate nothing: that is the
// claim the row makes, and a row that allocated would be a copying read under
// a zero-copy name, which is what the second draft of these cells was. On the
// copying build the borrowed reads must allocate, because a smoke pass that
// found them allocation-free would be running a build the config line does
// not name; the string read is not held to that, because on this build it
// aliases the store on every layout but the arena, which resolves it through
// the conversion, and the config line is what says the row is not a
// measurement.
func layoutCheckZeroCopy(b *testing.B, e engines.Engine, borrower layoutBorrower, api layoutAPI, key string) {
	b.Helper()
	consume := func(v []byte) error {
		sink = len(v)
		return nil
	}
	var allocs float64
	switch api {
	case layoutAPIView:
		allocs = testing.AllocsPerRun(64, func() { borrower.View(key, consume) })
	case layoutAPIViewValue:
		allocs = testing.AllocsPerRun(64, func() { borrower.ViewValue(key, consume) })
	case layoutAPIGetString:
		allocs = testing.AllocsPerRun(64, func() {
			s, _ := borrower.GetString(key)
			sink = len(s)
		})
	default:
		b.Fatalf("api=%s is not a zero-copy read path", api)
	}
	switch {
	case unsafeutil.Unsafe && allocs != 0:
		b.Fatalf("unsafe=on, and the %s read allocates %.0f times on %s; the read path is not the zero-copy one", api, allocs, e.Name())
	case !unsafeutil.Unsafe && allocs == 0 && api != layoutAPIGetString:
		b.Fatalf("unsafe=off, and the %s read allocates nothing on %s; the borrowed read on the copying build is expected to copy", api, e.Name())
	}
}

// layoutCheckCopies proves that the copying read allocates no more than the
// build it runs under says, on this engine, before the read cell times it.
//
// The read returns a copy, which is one allocation; the arena engine's
// resolves the value through the conversion first, which is a second under
// the default build and nothing under the zero-copy one. So under the
// zero-copy build the read allocates at most once on every engine, and under
// the default build at most twice, and a row that allocated more would be a
// read the pair of rows does not describe. The two baselines allocate
// nothing, because they hand back the slice they hold, and nothing here
// requires a copy of an engine that makes none.
func layoutCheckCopies(b *testing.B, e engines.Engine, key string) {
	b.Helper()
	allocs := testing.AllocsPerRun(64, func() {
		v, _ := e.Get(key)
		sink = len(v)
	})
	most := 2.0
	if unsafeutil.Unsafe {
		most = 1
	}
	if allocs > most {
		b.Fatalf("unsafe=%s, and the copying read allocates %.0f times on %s, more than the %.0f the build's copies account for", layoutBuildLabel(), allocs, e.Name(), most)
	}
}

// layoutHeap is what the runtime reports about the live heap after a forced
// collection.
type layoutHeap struct {
	// live is the bytes the last collection marked live.
	live float64
	// scan is the bytes of that heap the collector had to examine: every byte
	// of a pointerful object up to and including its last pointer, and none
	// of an object that holds no pointers.
	scan float64
	// objects is the live objects the collection found.
	objects float64
}

// layoutSampleHeap forces a collection and reads the live heap.
//
// Two collections rather than one, so that anything a cleanup released after
// the first is gone by the second. The samples are allocated before the
// collections rather than after, because they hold a string each and would
// otherwise be the first scannable bytes counted after the collection.
//
// A metric the runtime does not know fails the cell rather than reading as
// zero, because a zero here is exactly what a pointer-free layout is expected
// to score, and a cell that reported it for every engine because the metric
// was missing would look like a result.
func layoutSampleHeap(tb testing.TB) layoutHeap {
	tb.Helper()
	samples := []metrics.Sample{
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/scan/heap:bytes"},
		{Name: "/gc/heap/objects:objects"},
	}
	runtime.GC()
	runtime.GC()
	metrics.Read(samples)
	for _, s := range samples {
		if s.Value.Kind() != metrics.KindUint64 {
			tb.Fatalf("the runtime does not report %s as an integer on this toolchain, so the footprint cannot be derived", s.Name)
		}
	}
	return layoutHeap{
		live:    float64(samples[0].Value.Uint64()),
		scan:    float64(samples[1].Value.Uint64()),
		objects: float64(samples[2].Value.Uint64()),
	}
}

// layoutSettledHeap samples the heap until the live bytes stop falling, and
// returns the last sample.
//
// A copying engine hands the tables its writes supersede to a reclamation that
// runs when it runs, and two collections do not wait for it. On a quiet
// machine it has always run by then; on a loaded one it sometimes had not, and
// a comparison of single writes against one batch, which supersede a table a
// write and a table a batch, read the tables still waiting as the store's. A
// reading that no longer falls is the one after that reclamation, and it is
// bounded, so a store that really holds more is still reported as holding it.
func layoutSettledHeap(tb testing.TB) layoutHeap {
	tb.Helper()
	h := layoutSampleHeap(tb)
	for range 20 {
		time.Sleep(5 * time.Millisecond)
		next := layoutSampleHeap(tb)
		if next.live >= h.live {
			return h
		}
		h = next
	}
	return h
}

// layoutCPU is what the runtime reports about the collector's processor time
// and pauses, as of the last collection.
//
// The runtime updates every one of these at the end of a collection cycle and
// not between cycles, so a caller that wants a window closed forces a
// collection before sampling. That collection is inside the window on
// purpose: it collects what the window's last writes left behind, which is a
// cost those writes incurred whether or not a cycle had got round to it.
type layoutCPU struct {
	// gc is the collector's processor seconds, all classes together.
	gc float64
	// user is the mutator's processor seconds.
	user float64
	// assist is the part of marking charged to goroutines that were
	// allocating, which is the part a writer feels as latency.
	assist float64
	// mark is the processor seconds spent marking, by dedicated, assisting
	// and idle workers together.
	mark float64
	// cycles is how many collections have completed.
	cycles uint32
	// pauseNs is the total stop-the-world time, in nanoseconds.
	pauseNs uint64
	// pauses is the distribution of individual stop-the-world pauses.
	pauses *metrics.Float64Histogram
}

// layoutSampleCPU reads the collector's accounting without forcing anything.
func layoutSampleCPU(tb testing.TB) layoutCPU {
	tb.Helper()
	samples := []metrics.Sample{
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/user:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/assist:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/dedicated:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/idle:cpu-seconds"},
		{Name: "/gc/pauses:seconds"},
	}
	metrics.Read(samples)
	for _, s := range samples[:5] {
		if s.Value.Kind() != metrics.KindFloat64 {
			tb.Fatalf("the runtime does not report %s on this toolchain, so the collector's cost cannot be derived", s.Name)
		}
	}
	if samples[5].Value.Kind() != metrics.KindFloat64Histogram {
		tb.Fatalf("the runtime does not report %s on this toolchain, so pauses cannot be derived", samples[5].Name)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	// The histogram the runtime hands back may be reused by a later read, so
	// the counts are copied out; the buckets are fixed for the process.
	hist := samples[5].Value.Float64Histogram()
	pauses := &metrics.Float64Histogram{
		Counts:  append([]uint64(nil), hist.Counts...),
		Buckets: hist.Buckets,
	}
	assist := samples[2].Value.Float64()
	return layoutCPU{
		gc:      samples[0].Value.Float64(),
		user:    samples[1].Value.Float64(),
		assist:  assist,
		mark:    assist + samples[3].Value.Float64() + samples[4].Value.Float64(),
		cycles:  ms.NumGC,
		pauseNs: ms.PauseTotalNs,
		pauses:  pauses,
	}
}

// layoutPauseMax returns the longest pause between two samples, in
// microseconds, as the upper edge of the highest histogram bucket that gained
// a count.
//
// The histogram is what the runtime keeps; it does not keep the pauses
// themselves, so the figure is a bound rather than an observation. A bucket
// whose upper edge is infinite reports its lower edge instead, because a
// number a reader can subtract is more use than one they cannot.
func layoutPauseMax(before, after *metrics.Float64Histogram) float64 {
	longest := 0.0
	for i, count := range after.Counts {
		if i < len(before.Counts) && count == before.Counts[i] {
			continue
		}
		edge := after.Buckets[i+1]
		if math.IsInf(edge, 1) {
			edge = after.Buckets[i]
		}
		longest = edge
	}
	return longest * 1e6
}

// layoutReportGC reports what the collector cost between two samples, per
// operation.
//
// The share is the collector's processor time over the collector's and the
// mutator's together, which is what a collector's share means to a caller,
// rather than over the machine's whole capacity, which on a machine with many
// times the campaign's processors would make a single-threaded burst look
// negligible whatever it did. Idle mark workers are inside the collector's
// time on purpose: they are processors the collector took, and a layout that
// gives it less to mark takes fewer. The assist figure is apart because it is
// the part charged to the goroutine that was allocating, which is the part a
// writer feels as latency and the part a reader on the same store feels as a
// stall.
func layoutReportGC(b *testing.B, before, after layoutCPU, ops float64) {
	b.Helper()
	if ops <= 0 {
		return
	}
	gc := after.gc - before.gc
	user := after.user - before.user
	b.ReportMetric(gc*1e9/ops, "gc-cpu-ns/op")
	b.ReportMetric((after.assist-before.assist)*1e9/ops, "assist-ns/op")
	share := 0.0
	if total := gc + user; total > 0 {
		share = gc / total
	}
	b.ReportMetric(share, "gc-cpu-share")

	cycles := float64(after.cycles - before.cycles)
	b.ReportMetric(cycles/ops, "gc-cycles/op")
	pause := 0.0
	if cycles > 0 {
		pause = float64(after.pauseNs-before.pauseNs) / cycles / 1e3
	}
	b.ReportMetric(pause, "pause-us/gc")
	b.ReportMetric(layoutPauseMax(before.pauses, after.pauses), "pause-max-us")
}

// layoutReportOverlap reports the interval at which the collector ran during
// a burst, which is the unit a superseded generation's overlap with the one
// that replaced it is measured in.
//
// Under the collector, a superseded generation is resident from the write
// that replaced it until the sweep that frees it, and the runtime reports when
// a cycle completed rather than when an object was freed, so the overlap is
// not observed per generation. It is derived from the window instead, as the
// mean interval between the collector's cycles during the burst. What that
// interval means follows from what the collector's write barrier does. A
// write that replaces a shard's pointer while no cycle is marking leaves the
// old generation unreferenced, and the next cycle's mark misses it and its
// sweep frees it: it waits the rest of the current interval and the cycle.
// A write that replaces the pointer while a cycle is marking does not free it
// that cycle, because the barrier shades the pointer being overwritten, which
// is what keeps a concurrent mark from losing an object it has yet to reach,
// and a shaded generation is marked live by the cycle it was superseded in
// and freed only by the sweep of the next. So a superseded generation waits
// between a fraction of one interval and about two of them, and the interval
// reported is the unit of that range rather than either end of it; a reader
// who wants the longest wait doubles it. It is a function of how much garbage
// a write produces, because the pacer starts a cycle when the garbage has
// grown to a fixed fraction of the live heap, and that is what makes it an
// engine's figure rather than the runtime's: the bytes an overlap costs are
// the pacer's and are the live heap over again at the default setting, which
// the footprint cell reports per entry, while how quickly a burst reaches
// them is the engine's. The window always holds at least the collection
// forced to close it, so a burst too short for the pacer to start one reports
// the window itself, as a bound.
//
// On the engine that recycles its generations, the generation itself never
// waits for the collector: the ring reuses it two publications of the shard
// later, and it is live in the footprint the whole time. What the interval
// measures for it is the values a write supersedes, which the ring does not
// recycle and which are the whole of its garbage.
func layoutReportOverlap(b *testing.B, before, after layoutCPU, window time.Duration) {
	b.Helper()
	cycles := max(float64(after.cycles-before.cycles), 1)
	b.ReportMetric(float64(window)/cycles/float64(time.Microsecond), "overlap-us")
}

// layoutCheckAffordable ends the cell when the engine cannot be filled with
// this many keys inside the setup budget.
//
// An engine with a population limit is one whose single write copies the
// store, and the limit bounds a population made one write at a time. Every
// such engine in the registry is also one [layoutPopulate] fills through the
// batch, through which a population clones the store once per batch and the
// limit does not apply; the check is for an engine that has the limit and is
// not filled through the batch, which none is today, and it skips for the
// reason skipIfTooLargeToPopulate gives rather than running at a count the
// name does not mention.
func layoutCheckAffordable(b *testing.B, f engines.Factory, e engines.Engine, keys int) {
	b.Helper()
	if _, bulk := layoutBulk(f, e); bulk {
		return
	}
	skipIfTooLargeToPopulate(b, f, keys)
}

// layoutArena is what an engine that holds its values in an arena says about
// the arena, from the store's own accounting. It is present on exactly the
// engines that report arena bytes, which is the arena layout and no other,
// and absent on the rest.
type layoutArena struct {
	present bool
	// bytes is the arena's length over every shard, the store's own count of
	// what its published arenas hold, waste included.
	bytes float64
	// liveFraction is the share of the arena's bytes that a live entry still
	// names, which is the store's own claim about its waste.
	liveFraction float64
	// compactions is how many shard rebuilds the store has performed.
	compactions uint64
}

// layoutArenaOf reads the arena accounting of an engine, or reports it
// absent on an engine that has no arena or no accounting.
func layoutArenaOf(e engines.Engine) layoutArena {
	s, ok := e.(layoutStatser)
	if !ok {
		return layoutArena{}
	}
	st := s.Stats()
	if st.ArenaBytes <= 0 {
		return layoutArena{}
	}
	return layoutArena{
		present:      true,
		bytes:        float64(st.ArenaBytes),
		liveFraction: float64(st.ArenaBytes-st.ArenaWaste) / float64(st.ArenaBytes),
		compactions:  st.Compactions,
	}
}

// layoutCheckChurnCompacted ends the churn cell when its passes did not take
// the arena engine through its compaction rule in every shard, at the shard
// count the cell chose so that they would.
//
// The count is [layoutChurnCompactingShards], and what it promises is that
// every shard compacts once per pass from the second, so the store's count of
// compactions is at least the shard count times the passes less one; a cell
// that fell short would be sampling the floor's waste under a name that says
// the rule's, which is what the fourth check of these suites found at the
// default count. The check is made at full size only, because a smoke pass
// scales the key set down to where no shard reaches the floor, and a smoke
// pass proves the cell executes rather than what it samples; the default
// count is not checked, because there the floor deciding is the fact the row
// records, and its compactions column shows it.
func layoutCheckChurnCompacted(b *testing.B, p layoutParams, arena layoutArena) {
	b.Helper()
	if !arena.present || p.Shards != layoutChurnCompactingShards || testing.Short() {
		return
	}
	if want := uint64(p.Shards * (p.Rounds - 1)); arena.compactions < want {
		b.Fatalf("%s compacted %d times over %d passes on %d shards, and the count is chosen so that every shard compacts once per pass from the second, %d in all; "+
			"the row would be the floor's waste and not the rule's", p.Engine, arena.compactions, p.Rounds, p.Shards, want)
	}
}

// layoutCheckHeldPinned ends the held cell when the pins its documentation
// says a burst forms did not form on the arena engine.
//
// What a held result pins there is the array its shard's arena was in when
// the result was read, once the shard's buffer has left that array behind;
// the cell's documentation says why one complete pass of the burst moves
// every shard's buffer. So once the burst has made a pass, what the results
// kept has to be at least the arena bytes they aliased when they were read,
// because an array is kept at its allocation size and not at the length the
// arena had, and a row below that would be reporting the hazard's absence on
// the one layout that has it, which is what the first check of these suites
// found the cell's compaction count unable to tell apart. The allowance is
// the one TestLayoutHeldResultsSeeWhatTheyHold gives the sampler, for
// whatever a store's background goroutine allocated or dropped between the
// two samples the pinned figure is the difference of. The check is made at
// full size only, because a smoke pass scales the key set down to where a
// shard's buffer is small enough for the runtime's growth rule to leave it
// room for a whole pass, and a smoke pass proves the cell executes rather
// than what it samples.
func layoutCheckHeldPinned(b *testing.B, p layoutParams, aliased layoutArena, passes, pinned float64) {
	b.Helper()
	if !aliased.present || passes < 1 || testing.Short() {
		return
	}
	const slack = 15.0 / 16
	if pinned < slack*aliased.bytes {
		b.Fatalf("%s: the held results kept %.0f bytes across %.1f passes of the burst and aliased %.0f bytes of arena when they were read; "+
			"a pass moves every shard's buffer, so the results should hold every array they alias and the row would be reporting the hazard's absence",
			p.Engine, pinned, passes, aliased.bytes)
	}
}

// layoutReportSuperseded reports the engine's own count of replaced tables
// held alive, as the interface declares it, beside what the cell observed
// the pin to keep.
//
// It is a claim and the unit says so. The interface declares the count as
// the replaced tables a reader, a snapshot or a zero-copy result still holds,
// and exactly one table fills it, the recycling copy-on-write map, from a
// sample of its ring at the moment it is read that its own package says can
// count a slot the writer has just re-reserved and can miss a slot a reader
// has held long enough for the ring to move past it; every other table leaves
// it at zero, which is the interface's zero for a figure a table does not
// keep and not a count of none. So the column reads as the engine's word
// beside the heap's, and a zero beside a pinned figure the size of a
// generation in every shard is a table that does not count, which is what
// the column exists to show. The two baselines from outside the library have
// no statistics and no claim to report.
func layoutReportSuperseded(b *testing.B, e engines.Engine) {
	b.Helper()
	if s, ok := e.(layoutStatser); ok {
		b.ReportMetric(float64(s.Stats().SupersededTablesLive), "claimed-superseded-tables")
	}
}

// layoutBulk returns the batch [layoutPopulate] fills the engine through, and
// reports false when the engine is filled one write at a time instead.
//
// The batch is used on exactly the engines whose single write copies its
// shard, which the factory says, and which offer it, which the engine says.
// The two cannot disagree today, because every engine flagged is an iqkvs
// store and every iqkvs store has the batch, and an engine flagged that lost
// its batch would fail the setup guard at the cells' count rather than being
// populated at a state its name does not mention.
func layoutBulk(f engines.Factory, e engines.Engine) (layoutBulkSetter, bool) {
	if !f.WriteCopiesShard {
		return nil, false
	}
	bulk, ok := e.(layoutBulkSetter)
	return bulk, ok
}

// layoutPopulate fills the engine with every key, and leaves it in the state
// a caller's writes leave.
//
// One write at a time on every engine but three, because a caller writes one
// key at a time and a cell measures the state the population left, so the
// population has to be the caller's. Each write carries its own allocation of
// the value, because the two engines from outside the library keep the
// caller's slice rather than copying it, and under a shared value their
// footprint would be a slice header per entry and no value at all: a caller
// with twenty thousand entries has twenty thousand values, and that is what
// those engines are charged for. On the engines that copy the value in, the
// allocation is garbage the next collection removes and nothing the sample
// sees.
//
// Through the atomic batch, in batches of [layoutBulkBatch], on the engines
// [engines.Factory.WriteCopiesShard] names. On those a single-write population
// costs the square of a shard's occupancy and does not fit the setup budget
// at the cells' key count, and on those alone the batch leaves what single
// writes leave, a map per shard holding every entry, which
// TestLayoutBatchLeavesWhatSingleWritesLeave holds. It is not used on the
// engines that layer their writes, because there it leaves the batch's own
// residue: the frozen engine sizes each shard's overlay for the whole batch
// and a dozen keys land in it, the delta engine publishes a layer holding a
// batch's worth of entries where a write leaves one, and the directory of
// open-addressed segments mutates each touched segment once for a batch's
// worth of puts, so its segments grow and split on the batch's schedule and
// what it holds per entry after a batch is the batch's growth path and not
// the write's. The third draft of these cells populated every engine through
// the batch and measured that residue as bytes per entry on those engines,
// and then measured churn against it, so that churn read as freeing memory.
// The batch items point at the value ring rather than at a copy each, because
// the store copies the value into its own string on the way in.
//
// It is [layoutWriteVia] over every key at offset zero through the batch the
// engine is populated through, or none.
func layoutPopulate(f engines.Factory, e engines.Engine, keys []string, values [][]byte) {
	bulk, _ := layoutBulk(f, e)
	layoutWriteVia(bulk, e, keys, nil, values, 0)
}

// layoutPass overwrites the keys at the given indices, or every key when idx
// is nil, before a cell's timer: the churn cell's passes and the held cell's
// superseding pass. It takes the batch on the engines [layoutPassBulk] names
// and single writes on the rest, so that what the cell then samples is what
// an overwrite leaves and not what a batch leaves.
func layoutPass(f engines.Factory, e engines.Engine, keys []string, idx []int, values [][]byte, offset int) {
	var bulk layoutBulkSetter
	if layoutPassBulk(f) {
		bulk, _ = layoutBulk(f, e)
	}
	layoutWriteVia(bulk, e, keys, idx, values, offset)
}

// layoutPassBulk reports whether an overwrite pass on the engine goes through
// the batch: on the engines whose single write copies its shard, because a
// pass of single writes there is the square of a shard's occupancy and a
// batch clones each shard once, except the one that recycles its
// generations. On the two others an overwrite through the batch leaves what
// single writes leave, because the batch clones the shard, replaces the
// values in the clone and leaves the superseded generation to the collector,
// which is what a single write does once per key. On the recycling engine it
// does not: a publication there clears a ring slot and refills it from the
// current generation, so the ring's older slots hold what the last
// publications superseded, a write's worth of values each after single
// writes and a batch's worth after a batch, and a pass through the batch
// would leave the batch's residue in the ring for the churn cell to measure
// as waste. TestLayoutBatchLeavesWhatSingleWritesLeave holds both.
func layoutPassBulk(f engines.Factory) bool {
	return f.WriteCopiesShard && !f.RecyclesGenerations
}

// layoutWriteVia writes the keys at the given indices, or every key when idx
// is nil, each with the ring value offset places on from the one its index
// selects: through the batch when one is given, in batches of
// [layoutBulkBatch], and otherwise one write at a time with an allocation
// each, for the reasons [layoutPopulate] gives.
//
// The offset is what makes a pass differ from the one before it: a key's
// value under offset r+1 is never the value it held under offset r, nor the
// one it was populated with, so an engine that compares the new value with
// the stored one cannot take its cheapest write.
func layoutWriteVia(bulk layoutBulkSetter, e engines.Engine, keys []string, idx []int, values [][]byte, offset int) {
	if idx == nil {
		idx = layoutIndices(len(keys))
	}
	if bulk == nil {
		layoutOverwriteAt(e, keys, idx, values, offset)
		return
	}
	items := make([]iqkvs.SetItem, 0, layoutBulkBatch)
	for start := 0; start < len(idx); start += layoutBulkBatch {
		items = items[:0]
		for _, i := range idx[start:min(start+layoutBulkBatch, len(idx))] {
			items = append(items, iqkvs.SetItem{Key: keys[i], Value: values[(i+offset)%len(values)]})
		}
		bulk.SetBatch(items)
	}
}

// layoutIndices returns the indices of every key, in order, for a write over
// all of them.
func layoutIndices(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// layoutOverwrite writes every key once, one write at a time, whatever path
// the engine's population takes; it is what the equivalence test sets the
// batch against.
func layoutOverwrite(e engines.Engine, keys []string, values [][]byte, offset int) {
	layoutOverwriteAt(e, keys, layoutIndices(len(keys)), values, offset)
}

// layoutOverwriteAt writes the keys at the given indices, one write at a
// time, each with its own allocation of the ring value offset places on from
// the one the key's index selects.
//
// The allocation per write is for the engines that keep the caller's slice,
// for the reason [layoutPopulate] gives; without it a churn pass would
// replace their values with sixty-four shared ones and their footprint would
// fall.
func layoutOverwriteAt(e engines.Engine, keys []string, idx []int, values [][]byte, offset int) {
	for _, i := range idx {
		v := make([]byte, len(values[0]))
		copy(v, values[(i+offset)%len(values)])
		e.Set(keys[i], v)
	}
}

// layoutTrace returns the order in which a read cell visits the keys: every
// key exactly once per cycle, in a fixed pseudo-random order.
//
// A permutation rather than a sequence of uniform draws, because a draw
// sequence shorter than the key set cycles a fixed subset of the keys and a
// draw sequence long enough to cover the set costs cache the store should
// have. Walked round and round, a permutation touches the whole store and
// nothing else, which is what a read cell at a chosen entry count claims to
// do. The order is seeded from the harness's fixed seed and the key count, so
// that two runs of one cell walk the same order and a surprising result can be
// reproduced. TestLayoutTraceCoversEveryKey holds the coverage. It is stream
// nought of [layoutStream], so a cell on one goroutine and the first goroutine
// of a parallel cell walk one sequence.
func layoutTrace(keys int) []int { return layoutStream(keys, 0) }

// layoutStream returns the permutation the goroutine numbered stream walks in
// a parallel cell: the shape of [layoutTrace], every key once per cycle, drawn
// from a generator salted with the stream's number beside the harness's seed,
// so that no two goroutines of a cell walk one sequence from two places.
//
// The rule is the harness's, stated beside its own streams: goroutines a fixed
// stride apart along one permutation give every key a reader on every
// goroutine within a stride of one another, which is a locality the key set
// does not have and a cache line or a store's own cache would score. Stream
// nought is unsalted and is [layoutTrace]; the salt is the multiplier the
// harness's streams use, which spreads consecutive numbers across the word.
// TestLayoutStreamsAreDrawnApart holds the streams to their shape and apart
// from one another.
func layoutStream(keys, stream int) []int {
	r := rand.New(rand.NewPCG(harness.Seed^layoutStreamSalt(stream), uint64(keys)))
	out := make([]int, keys)
	for i := range out {
		out[i] = i
	}
	r.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// layoutStreamSalt is what separates one stream's generator from the next,
// and is zero for stream nought.
func layoutStreamSalt(stream int) uint64 { return uint64(stream) * 0x9E3779B97F4A7C15 }

// layoutStreams returns one stream per goroutine of a parallel cell on n
// goroutines, numbered from nought.
func layoutStreams(keys, n int) [][]int {
	out := make([][]int, n)
	for s := range out {
		out[s] = layoutStream(keys, s)
	}
	return out
}

// layoutProbe returns the keys the verification pass reads: one in every
// sixteenth of the key set, as [verify] samples.
func layoutProbe(keys []string) []string {
	step := max(len(keys)/16, 1)
	out := make([]string, 0, 16)
	for i := 0; i < len(keys); i += step {
		out = append(out, keys[i])
	}
	return out
}

// layoutFill builds the key set, populates the engine and returns the probe.
//
// The key set is a local of this function so that it is unreachable the
// moment it returns. The footprint cell needs that: a layout that copies its
// keys must not be charged for the originals, and a layout that keeps the
// caller's string must be, and dropping the cell's own references before the
// sample is what makes the runtime's count say which is which.
func layoutFill(f engines.Factory, e engines.Engine, p layoutParams, values [][]byte) []string {
	keys := harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
	layoutPopulate(f, e, keys, values)
	return layoutProbe(keys)
}

// layoutCloser closes the engine a cell built, if it built one.
//
// It is deferred before the guard runs rather than after, because the guard
// ends the cell from inside its closure when the setup is over budget, and a
// store built inside the closure would otherwise be left with its sweeper
// running for the rest of the process.
func layoutCloser(e *engines.Engine) func() {
	return func() {
		if *e != nil {
			(*e).Close()
		}
	}
}

// layoutValueFor returns the value a burst writes under key number k on its
// pass numbered pass over the key set: the ring value one place on from the
// key's own for the first pass, and one place further for each pass after.
//
// The rule is what keeps every write of a burst one that stores new bytes.
// The population gives key k the ring value at the key's own index, so the
// first pass's value differs from what is stored on every key, and each later
// pass's value differs from the pass before it, which is what is stored by
// then. harness.Values says what an engine that compares the new value with
// the stored one makes of a write that does not differ, and the arena engine
// counts such a write as its cheapest class, the metadata write, and not as
// the payload write a burst of overwrites is named for. The earlier drafts'
// bursts took the ring value at the write's own count, which on the first
// pass over the key set repeated the population's value on every key whose
// trace position and index agreed modulo the ring, and the store's counters
// are what tell such a burst apart from one that does the work;
// TestLayoutBurstsAreTheirClassOnTheArena holds this rule to them. It is
// exact for one writer: a second writer on a stream of its own would reach a
// key the first had just written with the same value on the same pass, and
// the cells that write from more than one goroutine run one writer, as
// [layoutWriterCounts] says.
func layoutValueFor(values [][]byte, k, pass int) []byte {
	return values[(k+1+pass)%len(values)]
}

// layoutBurst overwrites keys in trace order for as long as the framework
// runs the loop, with the value [layoutValueFor] gives each write so that no
// write repeats what its key holds, and returns nothing because what it did
// is in b.N.
//
// It is the timed region of every reclamation cell that overwrites on the
// timed goroutine, written once so that the bursts cell's overwrite row, the
// pinned cell and the held cell differ in what they hold across the burst and
// in nothing else; the structural burst is [layoutChurner]. It is a burst of
// unbounded length; a bounded burst followed by a pause would measure the
// pause.
func layoutBurst(b *testing.B, e engines.Engine, keys []string, values [][]byte, trace []int) {
	i, pass, n := 0, 0, len(trace)
	for b.Loop() {
		k := trace[i]
		e.Set(keys[k], layoutValueFor(values, k, pass))
		if i++; i == n {
			i, pass = 0, pass+1
		}
	}
}

// layoutChurner is the state of a structural burst: the two halves of a key
// set, of which one is present and the other absent when a pass begins, the
// permutation the pass walks, and where the burst has got to.
//
// A step is one write. On even steps it inserts the absent half's key at the
// current trace position, and on odd steps it deletes the present half's key
// at the same position and moves on, so that every insert is of a key the
// store does not hold and every delete is of one it does, and the store holds
// the populated count of entries, or one more, at every step; a complete pass
// over the trace swaps the halves' roles. A check of these suites
// named the failure this shape exists to exclude, a churn whose writes are
// refreshes of keys already present, and [layoutCheckChurned] holds the store
// to the set the churner says it holds.
type layoutChurner struct {
	halves [2][]string
	values [][]byte
	trace  []int
	// ops is how many writes have been made.
	ops int
	// pos is the trace position of the pair in progress.
	pos int
	// from is the half the deletes come from, which is the half that was
	// present when the pass began.
	from int
}

// layoutNewChurner builds the churner over a key set twice the trace's
// length, of which the first half is the populated one.
func layoutNewChurner(keys []string, values [][]byte, trace []int) *layoutChurner {
	n := len(trace)
	return &layoutChurner{halves: [2][]string{keys[:n], keys[n:]}, values: values, trace: trace}
}

// step makes the next write.
func (c *layoutChurner) step(e engines.Engine) {
	k := c.trace[c.pos]
	switch c.ops & 1 {
	case 0:
		e.Set(c.halves[1-c.from][k], layoutValueFor(c.values, k, 0))
	default:
		e.Delete(c.halves[c.from][k])
		if c.pos++; c.pos == len(c.trace) {
			c.pos, c.from = 0, 1-c.from
		}
	}
	c.ops++
}

// sets returns the keys the store holds after the writes so far and the keys
// it does not, from the churner's own account of what it did.
func (c *layoutChurner) sets() (present, absent []string) {
	n := len(c.trace)
	present, absent = make([]string, 0, n+1), make([]string, 0, n)
	for pos, k := range c.trace {
		was, now := c.halves[c.from][k], c.halves[1-c.from][k]
		switch {
		case pos < c.pos:
			present, absent = append(present, now), append(absent, was)
		case pos == c.pos && c.ops&1 == 1:
			// The pair in progress has inserted and not yet deleted.
			present = append(present, was, now)
		default:
			present, absent = append(present, was), append(absent, now)
		}
	}
	return present, absent
}

// layoutCheckChurned holds the store to the set the churner says it holds: a
// sample of the keys it says are present are found at the value's length, a
// sample of those it says are absent are not found, and where the engine can
// count its entries the count is the present set's. It is the verification
// [verify] cannot make, because that tolerates a missing key for exactly the
// cells that delete, and a delete that removed nothing or an insert that found
// its key already there is a burst doing less than its name says.
func layoutCheckChurned(tb testing.TB, e engines.Engine, c *layoutChurner, value []byte) {
	tb.Helper()
	present, absent := c.sets()
	for i := 0; i < len(present); i += max(len(present)/16, 1) {
		v, ok := e.Get(present[i])
		if err := harness.Verify(value, v, ok); err != nil {
			tb.Fatalf("after %d churn writes key %q should be present: %v", c.ops, present[i], err)
		}
	}
	for i := 0; i < len(absent); i += max(len(absent)/16, 1) {
		if _, ok := e.Get(absent[i]); ok {
			tb.Fatalf("after %d churn writes key %q was deleted and is still found", c.ops, absent[i])
		}
	}
	if n := e.Len(); n >= 0 && n != len(present) {
		tb.Fatalf("after %d churn writes the store holds %d entries and the churn left %d present", c.ops, n, len(present))
	}
}

// layoutPublications is the store's own count of its writes by class, as the
// interface declares them: structural for a write that changes the set of
// keys, payload for one that stores new bytes under a key that stays, and
// metadata for one that changes an entry's bookkeeping alone or rewrites what
// is already stored.
type layoutPublications struct {
	structural, payload, metadata uint64
}

// layoutPublicationsOf reads the counts, or zeroes on an engine without
// statistics, which is the interface's zero for a figure a table does not
// keep.
func layoutPublicationsOf(e engines.Engine) layoutPublications {
	s, ok := e.(layoutStatser)
	if !ok {
		return layoutPublications{}
	}
	st := s.Stats()
	return layoutPublications{structural: st.StructuralPublications, payload: st.PayloadPublications, metadata: st.MetadataPublications}
}

// since returns the counts made since an earlier reading.
func (p layoutPublications) since(q layoutPublications) layoutPublications {
	return layoutPublications{structural: p.structural - q.structural, payload: p.payload - q.payload, metadata: p.metadata - q.metadata}
}

// layoutReportPublications reports what the store claims its writes were, by
// class and per operation, on an engine that fills any of the counts.
//
// It is a claim and the units say so. The interface declares what each class
// counts, and the engines that fill them do not all fill them with that: the
// arena engine counts its three classes as its own package defines them, the
// delta engine counts a collapse as structural and every other write as
// payload, and the trie counts a change to its shape as structural. The column
// reads as the engine's word beside the burst's name, which is what the file's
// rule about claims asks for; [layoutCheckBurstClass] holds the one engine
// whose word the burst's class is defined by.
func layoutReportPublications(b *testing.B, pubs layoutPublications, ops float64) {
	b.Helper()
	if ops <= 0 || pubs.structural+pubs.payload+pubs.metadata == 0 {
		return
	}
	b.ReportMetric(float64(pubs.structural)/ops, "claimed-structural/op")
	b.ReportMetric(float64(pubs.payload)/ops, "claimed-payload/op")
	b.ReportMetric(float64(pubs.metadata)/ops, "claimed-metadata/op")
}

// layoutCheckBurstClass holds a burst on the engine that distinguishes the
// write classes to the class its name says, through the store's own counters:
// an overwrite burst is payload writes and nothing else, and a churn burst
// structural writes and nothing else, each exactly as many as the burst made.
//
// The engine is the one that reports an arena, because it is the one whose
// design splits the classes and whose counters its own package says exist so
// that a benchmark performing the cheapest class while believing it performs
// another can be told from one that does the work. The other engines that
// fill the counters fill them with meanings of their own, as
// [layoutReportPublications] says, and are reported and not held. The check
// is made at every size, because the class of a write does not depend on the
// count, and it fails rather than skips, because a burst of the wrong class
// under a class's name is the finding this cell's second write class answers.
func layoutCheckBurstClass(tb testing.TB, e engines.Engine, write harness.WriteType, pubs layoutPublications, writes int) {
	tb.Helper()
	if !layoutArenaOf(e).present {
		return
	}
	var want layoutPublications
	switch write {
	case harness.Overwrite:
		want.payload = uint64(writes)
	case harness.Churn:
		want.structural = uint64(writes)
	default:
		tb.Fatalf("write=%s is not a class the bursts cell runs", write)
	}
	if pubs != want {
		tb.Fatalf("%s counted a burst of %d %s writes as %d structural, %d payload and %d metadata publications, and a burst of that class is %d, %d and %d; the burst is not the class its name says",
			e.Name(), writes, write, pubs.structural, pubs.payload, pubs.metadata, want.structural, want.payload, want.metadata)
	}
}

// BenchmarkLayoutFootprint measures what an entry costs the collector at rest.
//
// Three figures per entry are the difference between two forced collections,
// one taken before the store exists and one taken after it is populated: the
// bytes marked live, the bytes the collector examined, and the objects it
// found. The examined bytes divided by the word size is reported as scanned
// words per entry, and it is the closest figure to the design's
// pointers per entry that can be derived from what the runtime reports rather
// than from a constant somebody stated. It bounds the pointer count from
// above: the collector examines every word of a pointerful object up to its
// last pointer, including the non-pointer words between, so a map slot
// holding a string key and a record whose value string comes first scans more
// words than the two pointers it holds, while a layout with no pointers at
// all scores zero on both counts and nothing else does. The store's own claim
// is reported beside it under a unit that says it is a claim, so that the two
// can be compared.
//
// What the difference excludes: the value ring and the probe keys, which are
// on both sides of it; stacks and globals, which the runtime counts apart; and
// the cell's own key set, which is unreachable before the second collection so
// that a layout that copies its keys is not charged for the originals. A
// layout that keeps the caller's string keeps those bytes alive, and is
// charged for them, because that is what it costs its caller. What the
// difference includes that a per-entry figure might not expect: the index the
// store sized for the key count it was told to expect, which is part of the
// cost of an entry at that count.
//
// The state sampled is the one a caller's writes leave: the store populated
// one key at a time, which on the engines that layer their writes is a store
// part way through its own cycle, an overlay or a chain part filled and a
// rebuild or a collapse not long past, because that is the state such a store
// is in after any run of writes. The three engines whose single write copies
// its shard are populated through the batch instead, for the reason
// [layoutPopulate] gives, and on those the batch leaves the same table single
// writes leave, so their state is the same state.
//
// The timed operation is a forced collection with the store live, so the time
// per operation is the collection time at that entry count, and the mark
// processor time per collection is reported beside it from the runtime's own
// accounting of dedicated, assisting and idle mark workers. The cell asks for
// no allocation column, because it allocates nothing inside its timer; the
// column the runner prints beside every cell, because it passes -benchmem to
// every suite, reads zero here for that reason.
func BenchmarkLayoutFootprint(b *testing.B) {
	layoutRun(b, layoutFootprintCells(), runLayoutFootprint)
}

func runLayoutFootprint(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e             engines.Engine
		probe         []string
		value         []byte
		before, after layoutHeap
		cpu0          layoutCPU
		claimed       float64
		claims        bool
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		values := harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		before = layoutSampleHeap(b)
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		probe = layoutFill(f, e, p, values)
		after = layoutSampleHeap(b)
		if s, ok := e.(layoutStatser); ok {
			claimed, claims = s.Stats().GCPointersPerEntry, true
		}
		verify(b, e, probe, value)
		runtime.GC()
		cpu0 = layoutSampleCPU(b)
	})

	for b.Loop() {
		runtime.GC()
	}
	b.StopTimer()
	cpu1 := layoutSampleCPU(b)

	// Reported after the timed region and not before it, because the first
	// iteration of the loop resets the timer and a reset discards every
	// metric reported so far.
	n := float64(p.Keys)
	scan := after.scan - before.scan
	b.ReportMetric((after.live-before.live)/n, "B/entry")
	b.ReportMetric(scan/n, "scanB/entry")
	b.ReportMetric(scan/n/layoutWordBytes, "scanwords/entry")
	b.ReportMetric((after.objects-before.objects)/n, "objects/entry")
	if claims {
		b.ReportMetric(claimed, "claimed-ptrs/entry")
	}
	b.ReportMetric((cpu1.mark-cpu0.mark)*1e6/float64(b.N), "mark-cpu-us/op")
	verify(b, e, probe, value)
}

// BenchmarkLayoutGet measures the copying read, with nothing else happening,
// under each build.
//
// The ratio cells interleave a write and read through the copying Get. The
// layout decision needs the read on its own, at the largest count the budget
// affords and with the trace covering every key, so that a layout's extra
// indirection or its absence of pointers shows against the cache and nothing
// else. The read copies by contract on every engine of the library, and on
// every engine but one it is the same copy whichever build it is: one
// allocation, for the slice it returns. On the arena engine it is not. That
// engine resolves its value from the arena through the conversion in
// internal/unsafeutil, which copies under the default build and aliases under
// the zero-copy one, so its copying read is two copies under the default
// build and one under the other, and the third draft of these cells, which
// ran this cell under the default build alone and called a copy a copy,
// positioned the layout the record rests on with a build cost in its read
// column. The cell therefore runs under both builds: the layout suite runs it
// under the default build and the zerocopy suite under iqkvs_unsafe, each raw
// file's config line, which every family prints before its rows, says which,
// and a table sets the pair side by side by splitting on that key, where
// every engine but the arena shows the build changing nothing. The
// setup proves the claim the pair rests on before the timer starts: under the
// zero-copy build the read allocates once at most on every engine, and under
// the default build twice at most. The two baselines from outside the
// library have no copying read: a map hands back the slice it holds, which is
// the copy-free read a plain map gets for free, and their rows are that. The
// generic inline store's read is the copy of its array out of the map's slot.
// The allocation column is the copy's own, and the zero-copy reads are the
// next cell, under the build in which they copy nothing.
//
// The loop consumes the value's length into the same variable the zero-copy
// cell's loops do, so that the rows of the two cells differ in the read and
// nothing else.
func BenchmarkLayoutGet(b *testing.B) {
	layoutRun(b, layoutGetCells(), runLayoutGet)
}

func runLayoutGet(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e     engines.Engine
		keys  []string
		value []byte
		trace []int
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values := harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		layoutPopulate(f, e, keys, values)
		trace = layoutTrace(p.Keys)
		verify(b, e, keys, value)
		layoutCheckCopies(b, e, keys[0])
	})

	local, i, n := 0, 0, len(trace)
	b.ReportAllocs()
	for b.Loop() {
		if v, ok := e.Get(keys[trace[i]]); ok {
			local += len(v)
		}
		if i++; i == n {
			i = 0
		}
	}
	b.StopTimer()
	sink = local
	verify(b, e, keys, value)
}

// BenchmarkLayoutZeroCopy measures each read that copies nothing, on the
// build in which it copies nothing.
//
// Zero-copy on read is the claim the layout is positioned on: a layout that
// holds its value inline can lend it or alias it for nothing, and a layout
// that resolves it through an arena pays the indirection whichever path is
// taken. The claim can only be measured under the iqkvs_unsafe build, because
// the two borrowed reads go through a conversion that copies under any other
// build, and the arena engine's string read resolves its value through the
// same conversion. The second draft of these cells measured all three under
// the default build and called them zero-copy, and the allocation column said
// otherwise; this cell is registered under the tag, refuses a measurement run
// on the copying build, and proves in its setup, per engine and per path,
// that the path allocates nothing before it times it. The copying read is the
// previous cell, under the default build, and a table sets the two side by
// side.
//
// Every loop consumes the value's length into the same variable, which the
// borrowed paths reach through a closure, so that the rows differ in the read
// and nothing else. The allocation column is the row's own proof: on the
// build this suite runs, every row of it is zero.
func BenchmarkLayoutZeroCopy(b *testing.B) {
	layoutRun(b, layoutZeroCopyCells(), runLayoutZeroCopy)
}

func runLayoutZeroCopy(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e        engines.Engine
		keys     []string
		value    []byte
		trace    []int
		borrower layoutBorrower
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values := harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		var ok bool
		if borrower, ok = e.(layoutBorrower); !ok {
			b.Fatalf("%s is registered as offering the zero-copy reads and the engine does not", f.Name)
		}
		layoutPopulate(f, e, keys, values)
		trace = layoutTrace(p.Keys)
		verify(b, e, keys, value)
		layoutCheckZeroCopy(b, e, borrower, p.API, keys[0])
	})

	local, i, n := 0, 0, len(trace)
	consume := func(v []byte) error {
		local += len(v)
		return nil
	}
	b.ReportAllocs()
	switch p.API {
	case layoutAPIView:
		for b.Loop() {
			borrower.View(keys[trace[i]], consume)
			if i++; i == n {
				i = 0
			}
		}
	case layoutAPIViewValue:
		for b.Loop() {
			borrower.ViewValue(keys[trace[i]], consume)
			if i++; i == n {
				i = 0
			}
		}
	case layoutAPIGetString:
		for b.Loop() {
			if s, ok := borrower.GetString(keys[trace[i]]); ok {
				local += len(s)
			}
			if i++; i == n {
				i = 0
			}
		}
	default:
		b.Fatalf("api=%s is not a zero-copy read path", p.API)
	}
	b.StopTimer()
	sink = local
	verify(b, e, keys, value)
}

// BenchmarkLayoutChurn measures what overwriting leaves behind.
//
// An append-only arena keeps a superseded value until a compaction, a frozen
// table keeps a tombstone, a delta chain keeps every superseded value until it
// collapses, and a map keeps nothing. The cell applies a fixed number of
// complete overwrite passes, named in the cell, each through the path the
// engine's population took, and reports the bytes per entry the store then
// holds beyond what it held when populated, and the fraction of its footprint
// after churn that it already had before, which is the live fraction a caller
// needs to size a store. The reference is the store as its population left
// it, and the passes are made of the writes [layoutPass] chooses: single
// writes on every engine but two, the unsharded copy-on-write map and the
// shipped read-mostly store, whose passes go through the batch as their
// populations do, because on those two the batch leaves what single writes
// leave for an overwrite as for a population; the third engine populated
// through the batch, the recycling one, is churned with single writes, for
// the reason [layoutPassBulk] gives, and TestLayoutBatchLeavesWhatSingleWritesLeave
// holds all three. The third draft
// of these cells took the reference from a batch population on every engine,
// so on the layered engines the passes settled the batch's residue and the
// waste read as negative and the live fraction as above one. A waste below
// zero is still possible, and now means what it says: the overwrite path
// leaves a tighter structure than the insert path grew. The directory of
// open-addressed segments builds each segment with room for the entries it
// was told to expect and drops the spare on every clone, and an overwrite
// clones the segment it lands in, so a churned store there holds its entries
// in segments at their occupancy where a freshly populated one holds them in
// segments at their hint; that is a property of the engine, and its waste
// column can read below zero for that reason. The figures come from the
// runtime with the cell's key set on both sides of the difference, which
// cancels for a layout that copies its keys and slightly understates the
// footprint of one that shares them; the footprint cell, which drops the key
// set, is the figure for bytes per entry.
//
// The state the row samples is the store after the named passes, and what
// that state is on the arena engine depends on the shard count, which is why
// the cell names it and sweeps it on every engine the count reaches. The
// arena compacts a shard when its dead bytes exceed both a fixed floor and
// its live bytes. At the count [layoutChurnCompactingShards] a shard's live
// bytes are above the floor, every shard compacts on the first write of every
// pass from the second, and the row is the rule's steady state: one pass's
// waste per shard, with the compactions column reading the shard count times
// the passes less one, and the cell's setup refuses a full-size run in which
// it does not. At the default count a shard of this key set is below the
// floor, no shard compacts in these passes, the compactions column reads
// zero and the waste column is the passes times the entry bytes, which is
// what a caller at the default count with a store of this size gets after a
// churn of this length and not the rule's steady state: the fourth check of
// these suites found that row alone and read it as the rule's. Every other
// engine has a rule of its own with a cycle of its own, an overlay limit or a
// chain length, and its row is where that cycle stands after the named
// passes at the named count. The engines the count does not reach, the two
// baselines and the two kinds of the library whose table has one partition by
// construction, have one row without it; the recycling copy-on-write map has
// the default count's row alone, because its passes are single writes that
// each copy a shard and a pass at the other count would be a population past
// the guard, as [layoutChurnShardsFor] says.
//
// The timed operation is a further overwrite, a single write whatever path
// the passes took, so the time per operation is an overwrite with the store
// already churned and any compaction amortised into it, and the allocation
// column is that overwrite's own. The arena engine's own accounting of what
// its arena holds live is reported beside the runtime's figure, under a unit
// that says it is the store's claim, and the compactions the passes caused
// beside that.
func BenchmarkLayoutChurn(b *testing.B) {
	layoutRun(b, layoutChurnCells(), runLayoutChurn)
}

func runLayoutChurn(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e                         engines.Engine
		keys                      []string
		values                    [][]byte
		value                     []byte
		trace                     []int
		empty, populated, churned layoutHeap
		arena                     layoutArena
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		trace = layoutTrace(p.Keys)

		empty = layoutSampleHeap(b)
		e = layoutNew(b, f, p)
		layoutCheckAffordable(b, f, e, p.Keys)
		layoutPopulate(f, e, keys, values)
		verify(b, e, keys, value)
		populated = layoutSampleHeap(b)

		// Each pass gives every key a value that differs from the one the
		// previous pass gave it, and from the one it was populated with, for
		// the reason harness.Values gives: an engine that compares the new
		// value with the stored one would otherwise take its cheapest write
		// and waste nothing. Each takes the path layoutPass chooses, so that
		// on the engines it names a pass is a batch's worth of shard clones
		// and not a clone per key.
		for r := range p.Rounds {
			layoutPass(f, e, keys, nil, values, r+1)
		}
		churned = layoutSampleHeap(b)
		arena = layoutArenaOf(e)
		layoutCheckChurnCompacted(b, p, arena)
		verify(b, e, keys, value)
	})

	b.ReportAllocs()
	layoutBurst(b, e, keys, values, trace)
	b.StopTimer()

	// Reported after the timed region for the reason the footprint cell
	// gives: a metric reported before the timer is reset is discarded.
	n64 := float64(p.Keys)
	b.ReportMetric((churned.live-populated.live)/n64, "waste-B/entry")
	fraction := 1.0
	if grown := churned.live - empty.live; grown > 0 {
		fraction = (populated.live - empty.live) / grown
	}
	b.ReportMetric(fraction, "live-fraction")
	if arena.present {
		b.ReportMetric(arena.liveFraction, "claimed-arena-live-fraction")
		b.ReportMetric(float64(arena.compactions), "arena-compactions")
	}
	verify(b, e, keys, value)
}

// BenchmarkLayoutReclaimBursts measures what a sustained burst of writes costs
// the collector, per write, and how long what the burst supersedes stays.
//
// A copy-on-write engine that leaves its superseded generation to the
// collector produces a shard's worth of garbage per write; one that recycles
// its generations produces none once its ring is warm. The difference is
// invisible in a time per write, because the collector does its work on other
// processors and charges the writer only for assists, so this cell reports the
// collector's processor time per write, the assist part of it, its share of
// the process's processor time, and the cycles and pauses it produced, all
// from the runtime's accounting between a collection forced before the timed
// region and one forced after it. The interval between the collector's cycles
// during the burst is reported as the overlap between a superseded generation
// and the one that replaced it, derived as [layoutReportOverlap] says. The
// allocation column is the write's own, because nothing else in the process
// allocates while it runs. The reads that recycling costs are the other half
// of the decision and are the next cell.
//
// The burst is one goroutine writing for as long as the framework runs the
// loop, and it is of the class the row names, because on one engine the class
// is the difference between a write that abandons a generation and one that
// does not. The overwrite row, through [layoutBurst], rewrites keys that stay:
// on the copy-on-write engines that supersedes a shard's generation per
// write, which is the write the decision is about on the pair it is between,
// and on the arena engine it is the payload class, an arena append and a page
// copy that abandons no index. The churn row, through [layoutChurner], inserts
// a key that was absent and deletes one that was present in alternation: on
// the copy-on-write engines that is the same clone per write, on the maps a
// slot taken and a slot freed, on the frozen table a tombstone per delete,
// and on the arena engine it is the structural class, which rebuilds the
// shard's index per write and so creates and abandons a generation, which is
// what its own package says a store that inserts and deletes constantly pays.
// A check of these suites found every reclamation burst to be
// overwrites, so that on the one engine where the classes differ every reclaim
// row measured the class that reclaims nothing. The cell holds the burst on
// that engine to the class its name says through the store's own counters,
// which its package keeps for exactly this, and reports the counters as the
// claims they are on every engine that fills them, as
// [layoutReportPublications] says. After a churn burst the cell holds the
// store to the set of keys the churner says it holds, present and absent both,
// because a churn whose deletes removed nothing would be a burst of inserts
// that found their keys, which is the failure that check named.
func BenchmarkLayoutReclaimBursts(b *testing.B) {
	layoutRun(b, layoutBurstCells(), runLayoutBursts)
}

func runLayoutBursts(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e      engines.Engine
		keys   []string
		values [][]byte
		value  []byte
		trace  []int
		churn  *layoutChurner
		pub0   layoutPublications
		cpu0   layoutCPU
		opened time.Time
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		// The churn burst needs a second half of keys, absent from the store,
		// that its inserts can draw on; the overwrite burst needs the
		// populated half alone, and builds nothing it does not write.
		n := p.Keys
		if p.Write == harness.Churn {
			n *= 2
		}
		keys = harness.Params{Keys: n, KeyLen: p.KeyLen}.KeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		layoutPopulate(f, e, keys[:p.Keys], values)
		trace = layoutTrace(p.Keys)
		if p.Write == harness.Churn {
			churn = layoutNewChurner(keys, values, trace)
		}
		verify(b, e, keys[:p.Keys], value)
		pub0 = layoutPublicationsOf(e)
		runtime.GC()
		cpu0 = layoutSampleCPU(b)
		opened = time.Now()
	})

	b.ReportAllocs()
	switch p.Write {
	case harness.Overwrite:
		layoutBurst(b, e, keys, values, trace)
	case harness.Churn:
		for b.Loop() {
			churn.step(e)
		}
	default:
		b.Fatalf("write=%s is not a class the bursts cell runs", p.Write)
	}
	b.StopTimer()
	runtime.GC()
	cpu1 := layoutSampleCPU(b)
	window := time.Since(opened)
	pubs := layoutPublicationsOf(e).since(pub0)
	layoutReportGC(b, cpu0, cpu1, float64(b.N))
	layoutReportOverlap(b, cpu0, cpu1, window)
	layoutReportPublications(b, pubs, float64(b.N))
	layoutCheckBurstClass(b, e, p.Write, pubs, b.N)
	switch {
	case churn != nil:
		layoutCheckChurned(b, e, churn, value)
	default:
		verify(b, e, keys, value)
	}
}

// BenchmarkLayoutReclaimReaders measures a read beside writers that never
// stop, with every processor the campaign allows reading or writing.
//
// This is the half of criterion 9 that recycling can lose. A recycled
// generation has to be guarded, and the guard is a write to shared memory on
// every read; a collected generation costs a reader nothing until the
// collector runs, and then costs it assists. Which is dearer can only be seen
// with both happening at once: readers on every processor the writers leave,
// and the named number of goroutines overwriting as fast as the engine lets
// them.
//
// The time per operation is one goroutine's read, timed by the framework's
// loop, while the other readers and the writers run in the background from
// before the loop until after it. It is one goroutine's latency under that
// load rather than the aggregate over every reader, and it is measured that
// way for two reasons: a loop on one goroutine sets the store up once where
// the framework's parallel runner sets it up on every step of its iteration
// ramp, and a latency is what a reader beside a writer feels. The background
// reads and writes are counted per timed read, so that a reader of the table
// knows how much reading and writing the timed reads were beside, because the
// writers' rate is an outcome of the engine rather than a parameter of the
// cell; the collector's cost is reported per read over every reader together,
// from the same window as the burst cell. The allocation column the runner
// prints beside this cell, because it passes -benchmem to every suite, is the
// whole process's allocation divided by the timed reads, of which the timed
// read's own share is its one copy per read, while the writers allocate on
// every write and the background readers copy on every read: it is the load's
// allocation per timed read and not the read's cost, and a reader of the
// table reads it as that. The cell does not ask for the column itself, which
// would say it was the read's.
//
// Every goroutine walks a stream of its own, a permutation of the key set
// drawn for it by [layoutStream], from that stream's start, and counts on its
// own stack; the background goroutines are stopped by a flag they alone load,
// so nothing on the read path is shared with them beyond the store itself.
// The streams are the harness's rule for a parallel cell, given in the file
// comment: an earlier draft of this cell walked one permutation from a prime
// offset per goroutine, which gave every key a reader on every goroutine
// within a stride of one another. The writer's values follow
// [layoutValueFor], so that every write stores new bytes, which that rule is
// exact for on the one writer this cell runs. The goroutines number the
// processors in the cell's name exactly: the timed reader, the writers the
// name gives, and background readers for the rest. That number is the
// campaign's bound, [harness.MaxProcs], and not a count of this cell's own;
// the cell sets the runtime's processor count to it for its duration, so that
// a run outside the runner measures the same thing, and it refuses to run on
// a machine with fewer rather than time-share the same goroutines over fewer
// cores and call the result a measurement at that count.
func BenchmarkLayoutReclaimReaders(b *testing.B) {
	layoutRun(b, layoutReaderCells(), runLayoutReaders)
}

func runLayoutReaders(b *testing.B, f engines.Factory, p layoutParams) {
	if n := runtime.NumCPU(); n < p.Procs {
		b.Skipf("the cell needs %d processors and this machine has %d", p.Procs, n)
	}
	var (
		e       engines.Engine
		keys    []string
		values  [][]byte
		value   []byte
		streams [][]int
		cpu0    layoutCPU
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		layoutPopulate(f, e, keys, values)
		// One stream per goroutine of the cell: the timed reader's first,
		// then the writers', then the background readers'.
		streams = layoutStreams(p.Keys, p.Procs)
		verify(b, e, keys, value)
		runtime.GC()
		cpu0 = layoutSampleCPU(b)
		// Last, so that nothing above can fail and leave the process pinned;
		// the restore is a cleanup rather than a defer because the guard's
		// own failure runs after this closure and before any defer below.
		prev := runtime.GOMAXPROCS(p.Procs)
		b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	})

	n := p.Keys
	background := max(p.Procs-1-p.Writers, 0)
	var (
		stop    atomic.Bool
		wg      sync.WaitGroup
		mu      sync.Mutex
		bgReads int
		writes  int
	)
	// Closed once by the first writer to land a write, so that the timed loop
	// cannot begin before a writer is genuinely beside it. Without this a run
	// with one iteration is over before any writer has been scheduled, and the
	// assertion below that a writer wrote is then about the scheduler rather
	// than about the cell; a smoke pass is exactly such a run.
	var firstWrite sync.Once
	written := make(chan struct{})
	for w := range p.Writers {
		wg.Add(1)
		go func(stream []int) {
			defer wg.Done()
			i, pass, c := 0, 0, 0
			for !stop.Load() {
				k := stream[i]
				e.Set(keys[k], layoutValueFor(values, k, pass))
				firstWrite.Do(func() { close(written) })
				if i++; i == n {
					i, pass = 0, pass+1
				}
				c++
			}
			mu.Lock()
			writes += c
			mu.Unlock()
		}(streams[1+w])
	}
	if p.Writers > 0 {
		<-written
	}
	for r := range background {
		wg.Add(1)
		go func(stream []int) {
			defer wg.Done()
			local, c, i := 0, 0, 0
			for !stop.Load() {
				if v, ok := e.Get(keys[stream[i]]); ok {
					local += len(v)
				}
				if i++; i == n {
					i = 0
				}
				c++
			}
			mu.Lock()
			bgReads += c
			sink = local
			mu.Unlock()
		}(streams[1+p.Writers+r])
	}

	trace := streams[0]
	local, i := 0, 0
	for b.Loop() {
		if v, ok := e.Get(keys[trace[i]]); ok {
			local += len(v)
		}
		if i++; i == n {
			i = 0
		}
	}
	b.StopTimer()
	stop.Store(true)
	wg.Wait()
	runtime.GC()
	cpu1 := layoutSampleCPU(b)
	sink = local

	// The loop waited for the first write before it began, so this holds at
	// every iteration count and not only at the ones long enough for the
	// scheduler to get round to a writer.
	if writes == 0 {
		b.Errorf("the cell claims %d writers and none wrote, so it measured reads with no writer beside them", p.Writers)
	}
	timed := float64(b.N)
	if timed > 0 {
		b.ReportMetric(float64(writes)/timed, "bgwrites/op")
		b.ReportMetric(float64(bgReads)/timed, "bgreads/op")
	}
	b.ReportMetric(float64(background+1), "readers")
	layoutReportGC(b, cpu0, cpu1, timed+float64(bgReads))
	verify(b, e, keys, value)
}

// BenchmarkLayoutReclaimPinned measures what a snapshot holds alive across a
// burst of writes, and what taking it cost.
//
// A snapshot is the one read on the store's public surface that holds a
// generation for longer than a call. What it is differs by engine, and the
// cell measures the difference rather than assuming it. On the engines that
// leave superseded generations to the collector, a snapshot captures: it is a
// pointer per shard to the generation then current, so taking it costs nothing
// beyond those pointers, and every generation a later write supersedes stays
// live until the snapshot is released. On the engine that recycles its
// generations, a snapshot clones: a ring slot that a reader held for as long
// as it liked would stop that shard's writers reusing it, so its snapshot
// copies every shard's index at the moment it is taken, holds the copy, and
// holds no ring slot at all. Its writers pay nothing for the pin, and what its
// pin costs is the clone, paid once when it is taken.
//
// Three figures separate the two. The time the pin took to take and the bytes
// per entry it added to the live heap before any write are the clone's cost
// on the recycling engine and nothing on the others. The bytes per entry the
// pin was still holding at the end of the burst, which is the difference
// between the heap with the pin held and the heap after its release, are the
// superseded generations on the collected engines and the clone on the
// recycling one, and they are what a caller pays for holding a snapshot across
// that many writes. The collector's cost per write and the write's allocations
// are reported from the same window as the bursts cell, so that what the
// writers paid beside a pin is read against what they paid without one, which
// is that cell's row for the same engine. The window is the same in shape and
// not in name alone: it opens after the collections the heap sample before
// the burst forced, holds the burst, and closes with one forced collection,
// as the bursts cell's does, before the heap is sampled again, because a
// sample forces collections of its own and a window that held them would
// charge the writers with the sampler's cycles. The third check of these
// suites found the window closing after the samples, so that the columns
// carried the sampler's collections as well as the burst's, and
// TestLayoutCollectorWindowsAreTheBurstsCells now holds every cell that
// reports the collector's cost to this shape. The bytes per entry the burst
// left behind after the release are reported beside them.
//
// The store's own count of replaced tables held alive is reported beside
// those figures, read while the pin is still held, as [layoutReportSuperseded]
// says: the interface declares it as the count a snapshot among other things
// keeps, one engine fills it from a sample of its ring at the instant it is
// read, of which a snapshot there holds no slot, and the others leave it at
// the interface's zero for a figure they do not keep. So on every engine the
// column is the engine's word beside the heap's, which is what the file's
// rule about claims asks for, and the two disagreeing in the table is the
// point of the column rather than a defect in it. The time a replaced table
// stays live, which the interface declares beside that count and the
// design's criterion names, is filled by no engine and is not
// reported; the pin here is held for the whole burst by construction, so
// that time is the bench time and a parameter, and what the cell measures is
// the bytes the pin kept across it. The pin is the read-mostly front end's
// snapshot, so the cell runs on the engines that front end serves; the
// registration says which have no row and why.
//
// The burst is the overwrite class on every engine, which on the arena engine
// is the payload class, and the structural class is not run here. What the
// pin holds is the generation of every shard that was current when the pin
// was taken, and the first write of either class into a shard supersedes that
// generation whole, an overwrite by publishing a new page and an insert by
// publishing a new index, so the bytes the pin keeps across a burst are the
// same generations under either class; what the two classes cost per write,
// which is where they differ, is the bursts cell's pair of rows for the
// engine, and this cell's figures are read against that cell's overwrite row.
func BenchmarkLayoutReclaimPinned(b *testing.B) {
	layoutRun(b, layoutPinnedCells(), runLayoutPinned)
}

func runLayoutPinned(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e              engines.Engine
		keys           []string
		values         [][]byte
		value          []byte
		trace          []int
		before, pinned layoutHeap
		pinTook        time.Duration
		pub0           layoutPublications
		cpu0           layoutCPU
		release        func()
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		pinner, ok := e.(layoutPinner)
		if !ok {
			b.Fatalf("%s is registered as offering a snapshot and the engine does not", f.Name)
		}
		layoutPopulate(f, e, keys, values)
		pub0 = layoutPublicationsOf(e)
		trace = layoutTrace(p.Keys)
		verify(b, e, keys, value)

		before = layoutSampleHeap(b)
		start := time.Now()
		if release, ok = pinner.Pin(); !ok {
			b.Fatalf("%s is registered as offering a snapshot and refused one", f.Name)
		}
		pinTook = time.Since(start)
		pinned = layoutSampleHeap(b)
		cpu0 = layoutSampleCPU(b)
	})

	b.ReportAllocs()
	layoutBurst(b, e, keys, values, trace)
	b.StopTimer()
	// The collector's window closes here, with the one forced collection the
	// bursts cell closes its window with, and before the heap is sampled: a
	// heap sample forces collections of its own, and a window that held them
	// would charge the writers beside a pin with the sampler's cycles, which
	// the writers of the bursts cell are not charged with. The third check of
	// these suites found the columns carrying them, and
	// TestLayoutCollectorWindowsAreTheBurstsCells holds the shape.
	runtime.GC()
	cpu1 := layoutSampleCPU(b)
	held := layoutSampleHeap(b)
	// The engine's own count is read while the pin is held, because that is
	// the moment the interface's definition of it applies to.
	layoutReportSuperseded(b, e)
	release()
	after := layoutSampleHeap(b)
	// The trace's last use is the burst, and the collector treats a local as
	// a root only until its last use, so without this it would be live at the
	// sample taken before the pin and gone at the two taken after the burst,
	// and the difference would charge the burst with freeing eight bytes per
	// entry it never allocated.
	runtime.KeepAlive(trace)

	n64 := float64(p.Keys)
	b.ReportMetric(float64(pinTook)/float64(time.Microsecond), "pin-us")
	b.ReportMetric((pinned.live-before.live)/n64, "pin-B/entry")
	b.ReportMetric((held.live-after.live)/n64, "pinned-B/entry")
	b.ReportMetric((after.live-before.live)/n64, "retained-B/entry")
	// The burst is held to the payload class on the engine that distinguishes
	// the classes, as the bursts cell holds its overwrite row, so that the
	// figures read against that row are figures for the same class of write.
	layoutCheckBurstClass(b, e, harness.Overwrite, layoutPublicationsOf(e).since(pub0), b.N)
	layoutReportGC(b, cpu0, cpu1, float64(b.N))
	verify(b, e, keys, value)
}

// BenchmarkLayoutReclaimHeld measures what a zero-copy result holds alive
// across a burst of writes, on the build in which it is zero-copy.
//
// A string read returns a string that aliases the store, and a View lends a
// slice that does the same for the callback's duration; what either holds is
// the value's backing memory, and what that is depends on the layout. On a
// map layout the value is its own allocation, so a result held after the
// value is overwritten keeps that value and nothing else. On the arena layout
// the value is a range of the array its shard's arena is in, so a result
// keeps that whole array alive: this is the retention hazard the library
// documents, and the cell is where its size is measured rather than
// described. The cell takes a result for one key in every [layoutHeldStride]
// before the burst, in trace order, then supersedes every one of those keys
// once, through the path [layoutPass] chooses for the engine and with the
// ring value [layoutHeldPassOffset] names, before its timer starts, so that
// every held result is a value the store no longer references on every engine
// whatever the burst then reaches, and the burst's first pass over those keys
// still stores new bytes. It holds them all across the burst, samples the
// heap with the results still held and again after they are dropped, and
// reports the difference as what the results held together and as a share
// per result.
//
// The superseding pass is there because the burst is bounded by time and
// walks the trace from its start, so how much of the key set it overwrites
// is the engine's write rate and not the cell's choice: on an engine whose
// write clones a shard it reaches a fraction of the held keys in the bench
// time, and the fourth check of these suites found the per-result figure on
// those engines to be the value times that fraction. With every held key
// superseded once before the burst, the per-result figure is per result on
// every engine, and the burst's own coverage is reported as the passes it
// made over the key set, a complete pass reaching every held key once more
// and a fraction of one reaching that fraction of them in trace order.
//
// The two figures are read differently on the two layouts. On a map layout
// the per-result figure is the value's own object, and the total is that
// times the results; the burst changes neither, because a value superseded
// once is as superseded as one superseded many times. On the arena layout
// what a result aliases is not a generation but an array: the shard writes
// by appending to one array, every arena it publishes is a prefix of that
// array clamped to its length, and a string read under this build aliases
// the array behind the arena that was published when the read happened. So
// long as the shard's buffer is still that array, a held result keeps
// nothing the store does not keep. The buffer leaves the array behind in two
// ways, and the first is the one every burst causes: when an append outgrows
// the array, the runtime allocates a larger one and copies, and every
// generation the shard publishes from then on names the new one; and when
// the shard compacts, the store replaces the buffer with one holding the
// live bytes only. Either way the old array is referenced by nothing but the
// results read before the move, and from then on each result pins the whole
// array at its allocation size, its shard's arena as of the read and the
// spare capacity the array had. Every write of the burst appends its key and
// its value, so one pass over the key set appends the population's bytes to
// every shard once more, which is past any room the runtime's growth rule
// leaves an array of that size, and a pass is a fraction of the bench time
// on this engine: the pins form within the burst's first pass, whether or
// not the burst compacts anything, and at the default shard count it
// compacts nothing until several passes' worth of waste has gathered in a
// shard, as [layoutChurnCompactingShards] says. The first check of these
// suites found the cell's documentation saying the pins formed at a
// compaction and the cell reporting the burst's compaction count as the
// figure that showed them, which it cannot; that count is retired here and
// stays in the churn cell, where it is the rule's figure. What shows the pins
// is reported instead: the store's own arena bytes at the moment the results
// were read, which is the sum over the shards of the lengths of the arrays
// the results alias. What the results kept is that or more when every
// shard's buffer has moved on, more by the arrays' spare capacity, and it
// falls short of it by a shard's share for every shard whose buffer had not;
// at full size, once the burst has made a complete pass, the cell holds
// itself to the first through [layoutCheckHeldPinned]. When the pins have
// formed, the results between them cover every shard, so the total is every
// shard's array and a single result holds its own shard's, which is the
// total over the shards and not over the results; a table reader who wants
// what one result pins reads the total and knows the shard count. The
// engine's own count of replaced tables held alive is reported beside the
// observed figure, as [layoutReportSuperseded] says. The bytes per entry the
// burst left behind after the results are dropped, the collector's cost per
// write and the write's allocations are reported from the same window as the
// bursts cell, so that what the writers paid beside held results is read
// against that cell's row for the same engine; the window opens after the
// collections the heap sample before the burst forced and closes with one
// forced collection before the heap is sampled again, as the pinned cell's
// does and for the reason it gives.
//
// The cell runs under the iqkvs_unsafe build, because on the copying build the
// arena engine's string read returns a copy that holds nothing in the store,
// and a measurement of a hazard on the build that does not have it would
// report that there is none. It refuses a measurement run on any other build,
// and its setup proves that the string read allocates nothing before it takes
// the results it holds.
//
// The burst is the overwrite class on every engine, which on the arena engine
// is the payload class, and the structural class is not run here. The cell
// holds the burst and the superseding pass together to that class on the
// arena engine through the store's counters, as the bursts cell holds its
// overwrite row: the third check of these suites found the pass and the
// burst's first pass writing the same bytes to every held key, which that
// engine classes as a metadata write and not as the payload write the burst
// is named for, and [layoutHeldPassOffset] says what the pass writes now.
// What a held result pins on that engine is the array its shard's arena was
// in at the read, and what moves the buffer off that array is the appending
// of a pass's worth of keys and values, which a structural burst's inserts
// append exactly as an overwrite's writes do; on a map layout a held result
// keeps its value whatever write superseded it. So the pins form the same way
// under either class, and what the classes cost per write is the bursts
// cell's pair of rows for the engine, against whose overwrite row this cell's
// figures are read.
func BenchmarkLayoutReclaimHeld(b *testing.B) {
	layoutRun(b, layoutHeldCells(), runLayoutHeld)
}

func runLayoutHeld(b *testing.B, f engines.Factory, p layoutParams) {
	var (
		e       engines.Engine
		keys    []string
		values  [][]byte
		value   []byte
		trace   []int
		heldIdx []int
		held    []string
		before  layoutHeap
		pub0    layoutPublications
		cpu0    layoutCPU
		aliased layoutArena
	)
	defer layoutCloser(&e)()
	harness.Setup(b, func() {
		keys = harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		value = values[0]
		e = f.New(p.Keys)
		layoutCheckAffordable(b, f, e, p.Keys)
		borrower, ok := e.(layoutBorrower)
		if !ok {
			b.Fatalf("%s is registered as offering the zero-copy reads and the engine does not", f.Name)
		}
		layoutPopulate(f, e, keys, values)
		// The counters are read after the population and before the pass,
		// because the pass is a write of the burst's class too and the check
		// after the burst holds both to it.
		pub0 = layoutPublicationsOf(e)
		trace = layoutTrace(p.Keys)
		verify(b, e, keys, value)
		layoutCheckZeroCopy(b, e, borrower, layoutAPIGetString, keys[0])

		heldIdx = layoutHeldIndices(trace)
		held = make([]string, 0, len(heldIdx))
		for _, k := range heldIdx {
			s, found := borrower.GetString(keys[k])
			if !found {
				b.Fatalf("key %d was written and the string read did not find it", k)
			}
			held = append(held, s)
		}
		// The arena the results alias is read now, before the superseding
		// pass appends to it, because it is the arrays as they were at the
		// read that the results hold and that the figure sets the pins
		// against.
		aliased = layoutArenaOf(e)
		// Every held key is superseded once here, with a value that differs
		// from the one the result was read as and from the one the burst's
		// first pass writes, as [layoutHeldPassOffset] says, so that what the
		// cell holds is a value the store no longer references on every engine
		// before the burst begins, whatever the burst then reaches, and every
		// write of the burst still stores new bytes;
		// TestLayoutHeldPassSupersedesEveryResult holds both on every engine.
		layoutPass(f, e, keys, heldIdx, values, layoutHeldPassOffset)
		before = layoutSampleHeap(b)
		cpu0 = layoutSampleCPU(b)
	})

	b.ReportAllocs()
	layoutBurst(b, e, keys, values, trace)
	b.StopTimer()
	// The collector's window closes here, with the one forced collection the
	// bursts cell closes its window with, and before the heap is sampled: a
	// heap sample forces collections of its own, and a window that held them
	// would charge the writers beside held results with the sampler's cycles,
	// which the writers of the bursts cell are not charged with. The third
	// check of these suites found the columns carrying them, and
	// TestLayoutCollectorWindowsAreTheBurstsCells holds the shape.
	runtime.GC()
	cpu1 := layoutSampleCPU(b)
	holding := layoutSampleHeap(b)
	// The engine's own count is read while the results are held, because
	// that is the moment the interface's definition of it applies to.
	layoutReportSuperseded(b, e)
	// The results are read after the sample and not only before it, because
	// the collector treats a local as a root only until its last use, and a
	// sample taken after the last use would find them already gone. A result
	// the store overwrote must still hold the bytes it was read as, which are
	// the value the population gave its key, or the store handed out memory
	// it went on to reuse, and what the cell measured was the reuse rather
	// than the retention. The bytes are compared and not the length, because
	// the length is in the header the cell holds and says nothing about the
	// memory the header points at.
	results := len(held)
	for j, s := range held {
		if want := values[heldIdx[j]%len(values)]; s != string(want) {
			b.Fatalf("held result %d no longer holds the bytes it was read as after the burst, so the store reused memory a zero-copy result aliased", j)
		}
	}
	// The strings are dropped and the slice that held them is kept, so that
	// the difference between the two samples is what the results held and
	// not the slice's own headers, two words per result against a value of
	// the cell's length. The trace is kept for the same reason as in the
	// pinned cell.
	clear(held)
	after := layoutSampleHeap(b)
	runtime.KeepAlive(held)
	runtime.KeepAlive(trace)

	n64 := float64(p.Keys)
	pinnedBytes, passes := holding.live-after.live, float64(b.N)/n64
	b.ReportMetric(pinnedBytes, "pinned-B")
	b.ReportMetric(pinnedBytes/float64(results), "pinned-B/result")
	b.ReportMetric(float64(results), "results")
	b.ReportMetric(passes, "burst-passes")
	b.ReportMetric((after.live-before.live)/n64, "retained-B/entry")
	if aliased.present {
		b.ReportMetric(aliased.bytes, "aliased-arena-B")
	}
	layoutCheckHeldPinned(b, p, aliased, passes, pinnedBytes)
	// The superseding pass and the burst together are held to the payload
	// class on the engine that distinguishes the classes, because the pass
	// is a write of that class on every held key and the burst's first pass
	// writes every held key again.
	layoutCheckBurstClass(b, e, harness.Overwrite, layoutPublicationsOf(e).since(pub0), len(heldIdx)+b.N)
	layoutReportGC(b, cpu0, cpu1, float64(b.N))
	verify(b, e, keys, value)
}

// layoutHeldIndices returns the key indices the held cell takes its results
// for: one in every [layoutHeldStride] steps of the trace, in trace order, so
// that the results are spread over the key set the way the burst then walks
// it and the first of them is the first key the burst overwrites again.
func layoutHeldIndices(trace []int) []int {
	out := make([]int, 0, (len(trace)+layoutHeldStride-1)/layoutHeldStride)
	for i := 0; i < len(trace); i += layoutHeldStride {
		out = append(out, trace[i])
	}
	return out
}

// layoutFamilies returns every benchmark of this file with its cells, keyed by
// the benchmark's name as go test prints it, for the tests that enumerate
// them.
func layoutFamilies() map[string][]layoutParams {
	return map[string][]layoutParams{
		"BenchmarkLayoutFootprint":      layoutFootprintCells(),
		"BenchmarkLayoutGet":            layoutGetCells(),
		"BenchmarkLayoutZeroCopy":       layoutZeroCopyCells(),
		"BenchmarkLayoutChurn":          layoutChurnCells(),
		"BenchmarkLayoutReclaimBursts":  layoutBurstCells(),
		"BenchmarkLayoutReclaimReaders": layoutReaderCells(),
		"BenchmarkLayoutReclaimPinned":  layoutPinnedCells(),
		"BenchmarkLayoutReclaimHeld":    layoutHeldCells(),
	}
}

// layoutZeroCopyFamilies names the benchmarks of this file that measure a
// zero-copy read or what one holds, which are the ones that only mean
// something under the zero-copy build.
func layoutZeroCopyFamilies() map[string]bool {
	return map[string]bool{
		"BenchmarkLayoutZeroCopy":    true,
		"BenchmarkLayoutReclaimHeld": true,
	}
}

// layoutBothBuildFamilies names the benchmarks of this file that measure
// something the build changes on one engine and nothing on the others, which
// are the ones that run under both builds so that the table can show which:
// the copying read, which is two copies on the arena engine under the default
// build and one under the zero-copy build.
func layoutBothBuildFamilies() map[string]bool {
	return map[string]bool{"BenchmarkLayoutGet": true}
}

// layoutSuites names the suites this file's cells run under, with the build
// tag each must carry: the zero-copy suite builds under iqkvs_unsafe and the
// other two under the default build.
func layoutSuites() map[string]string {
	return map[string]string{"layout": "", "reclaim": "", "zerocopy": "iqkvs_unsafe"}
}

// TestLayoutCellNamesAreUnique fails if two cells of one benchmark would
// produce the same name, which is how a smoke scaling that collapsed two key
// counts onto one would first show.
func TestLayoutCellNamesAreUnique(t *testing.T) {
	for benchmark, cells := range layoutFamilies() {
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
			if _, ok := layoutLookup(p.Engine); !ok {
				t.Errorf("%s names an engine these cells do not have: %q", benchmark, p.Engine)
			}
		}
	}
}

// TestLayoutSuitesStateTheirCellCounts holds the three registrations to the
// cells this file would run: every cell path of every family, counted by the
// suite's own selection rule, must come to the count the registration states,
// so that the projection the runner admits the suite on is the projection of
// what runs.
func TestLayoutSuitesStateTheirCellCounts(t *testing.T) {
	for name := range layoutSuites() {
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
		for benchmark, cells := range layoutFamilies() {
			for _, p := range cells {
				if s.Selects(benchmark + "/" + p.Name()) {
					got++
				}
			}
		}
		if got != projection.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", name, projection.Cells, got)
		}
	}
}

// TestLayoutSuitesBuildWhatTheirCellsNeed holds each registration to the
// build its cells mean something under. The zero-copy suite must carry the
// tag under which the borrowed reads copy nothing, and the families that need
// it must be selected by it and by no untagged suite; the families the build
// changes on one engine must be selected by a tagged suite and an untagged
// one both, so that the table has the pair; and the families the build
// changes nothing in must be selected by untagged suites alone. A zero-copy
// row under the default build is the defect the second draft of these cells
// shipped, and a copying read row that carried a build cost under one build
// only is the defect the third shipped, and this is what stops either coming
// back through the registration.
func TestLayoutSuitesBuildWhatTheirCellsNeed(t *testing.T) {
	zeroCopy, both := layoutZeroCopyFamilies(), layoutBothBuildFamilies()
	tagged, untagged := map[string]bool{}, map[string]bool{}
	for name, tag := range layoutSuites() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Errorf("no suite is registered as %q", name)
			continue
		}
		switch {
		case tag == "" && len(s.BuildTags) != 0:
			t.Errorf("suite %s is built with tags %v, and its cells mean the same under any build", name, s.BuildTags)
		case tag != "" && (len(s.BuildTags) != 1 || s.BuildTags[0] != tag):
			t.Errorf("suite %s is built with tags %v, expected exactly %q", name, s.BuildTags, tag)
		}
		for benchmark, cells := range layoutFamilies() {
			for _, p := range cells {
				if !s.Selects(benchmark + "/" + p.Name()) {
					continue
				}
				switch tag {
				case "":
					untagged[benchmark] = true
				default:
					tagged[benchmark] = true
				}
				if zeroCopy[benchmark] && tag == "" {
					t.Errorf("suite %s runs %s under the default build, where its read path copies", name, benchmark)
				}
				if !zeroCopy[benchmark] && !both[benchmark] && tag != "" {
					t.Errorf("suite %s runs %s under %s, which changes nothing it measures", name, benchmark, tag)
				}
				break
			}
		}
	}
	for benchmark := range both {
		if !tagged[benchmark] || !untagged[benchmark] {
			t.Errorf("%s measures a read the build changes on one engine, and it is run under a tagged suite: %v, and an untagged one: %v; it needs both",
				benchmark, tagged[benchmark], untagged[benchmark])
		}
	}
}

// TestLayoutZeroCopyCellsRunEnginesThatOffer holds the zero-copy families to
// the engines whose factory says they offer the reads, because the cell fails
// on its first assertion otherwise, and the copying read family to every
// engine, because every engine has one.
func TestLayoutZeroCopyCellsRunEnginesThatOffer(t *testing.T) {
	for benchmark := range layoutZeroCopyFamilies() {
		for _, p := range layoutFamilies()[benchmark] {
			f, ok := engines.Lookup(p.Engine)
			if !ok || !f.ZeroCopy {
				t.Errorf("%s runs %s, which does not offer the zero-copy reads", benchmark, p.Engine)
			}
		}
	}
	if got, want := len(layoutGetCells()), len(layoutValueEngines(nil)); got != want {
		t.Errorf("the copying read runs on %d engines and the value layout cells have %d", got, want)
	}
}

// TestLayoutBuildCheckAgreesWithTheConversionPackage holds the label the
// zero-copy cells print to the constant the conversion package publishes,
// which is the same check the unsafe build cells make of their own label, so
// that the two families cannot print different lines for one build.
func TestLayoutBuildCheckAgreesWithTheConversionPackage(t *testing.T) {
	if got, want := layoutBuildLabel() == "on", unsafeutil.Unsafe; got != want {
		t.Errorf("the build label says unsafe=%v and the conversion package says %v", got, want)
	}
}

// TestLayoutReadersCellsRunOnTheCampaignsProcessors holds the readers cell to
// the campaign's bound: the number in its name is [harness.MaxProcs] and
// nothing else, and the goroutines it starts sum to it, so that no cell of
// this file can take more processors than the owner allows.
func TestLayoutReadersCellsRunOnTheCampaignsProcessors(t *testing.T) {
	for _, p := range layoutReaderCells() {
		if p.Procs != harness.MaxProcs {
			t.Errorf("%s runs on %d processors and the campaign allows %d", p.Name(), p.Procs, harness.MaxProcs)
		}
		if !strings.Contains(p.Name(), "/p="+strconv.Itoa(harness.MaxProcs)) {
			t.Errorf("%s does not carry the processor count in its name", p.Name())
		}
		if p.Writers >= p.Procs {
			t.Errorf("%s has %d writers, which leaves no processor for the timed reader", p.Name(), p.Writers)
		}
	}
}

// TestLayoutFactoriesSayWhatTheyOffer holds each factory's flags to the shape
// of the engine it builds, because the cell lists are built from the flags and
// a flag that lied would build a cell that fails on its first assertion, or
// leave out a row the engine could have had. An engine that offers the
// zero-copy reads is an iqkvs store and offers its statistics and its batch
// with them; an engine whose write copies its shard must offer the batch,
// because that is the only path that populates it in budget; an engine with a
// sharded constructor must build at the churn cell's count and hold a key,
// because the churn cell names that count on it; and the generic store offers
// its statistics, because the footprint cell sets the pointers per entry it
// claims beside what the collector scanned.
func TestLayoutFactoriesSayWhatTheyOffer(t *testing.T) {
	for _, f := range layoutValueEngines(nil) {
		if f.NewSharded != nil {
			s := f.NewSharded(64, layoutChurnCompactingShards)
			s.Set("k", make([]byte, engines.InlineValueLen))
			if _, ok := s.Get("k"); !ok {
				t.Errorf("%s built with %d shards lost the key it was given", f.Name, layoutChurnCompactingShards)
			}
			s.Close()
		}
		e := f.New(64)
		_, borrows := e.(layoutBorrower)
		if borrows != f.ZeroCopy {
			t.Errorf("%s says ZeroCopy=%v and the engine offers the borrowed reads: %v", f.Name, f.ZeroCopy, borrows)
		}
		pins := false
		if p, ok := e.(layoutPinner); ok {
			var release func()
			if release, pins = p.Pin(); pins {
				release()
			}
		}
		if pins != f.Snapshots {
			t.Errorf("%s says Snapshots=%v and the engine gives a pin: %v", f.Name, f.Snapshots, pins)
		}
		_, stats := e.(layoutStatser)
		_, bulk := e.(layoutBulkSetter)
		if f.ZeroCopy && (!stats || !bulk) {
			t.Errorf("%s offers statistics: %v and the batch: %v, and every store engine offers both", f.Name, stats, bulk)
		}
		if f.WriteCopiesShard && !bulk {
			t.Errorf("%s says its write copies its shard and offers no batch, so no layout cell can populate it in budget", f.Name)
		}
		e.Close()
	}
	for _, f := range engines.Generic() {
		e := f.New(64)
		if _, stats := e.(layoutStatser); !stats {
			t.Errorf("%s offers no statistics, and the footprint cell reports the pointers per entry it claims", f.Name)
		}
		e.Close()
	}
}

// TestLayoutPopulationWritesEveryKey proves the population leaves every key
// present with the value the ring gives its position, on every engine the
// cells run and through whichever path [layoutPopulate] takes for it, at a
// count that spans several batches on the engines it takes through the
// batch.
func TestLayoutPopulationWritesEveryKey(t *testing.T) {
	const keys = 3*layoutBulkBatch + 7
	p := layoutParams{Keys: keys, KeyLen: 16, ValueLen: 64}
	set := harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
	values := harness.Params{ValueLen: p.ValueLen}.Values()
	for _, f := range layoutValueEngines(nil) {
		e := f.New(keys)
		layoutPopulate(f, e, set, values)
		if n := e.Len(); n >= 0 && n != keys {
			t.Errorf("%s holds %d entries after a population of %d", f.Name, n, keys)
		}
		for i, k := range set {
			v, ok := e.Get(k)
			if !ok {
				t.Errorf("%s lost key %d in a population", f.Name, i)
				break
			}
			if string(v) != string(values[i%len(values)]) {
				t.Errorf("%s holds the wrong value for key %d after a population", f.Name, i)
				break
			}
		}
		e.Close()
	}
}

// TestLayoutBatchLeavesWhatSingleWritesLeave holds the population's one
// substitution to what it claims: on every engine [layoutPopulate] fills
// through the batch, the batch leaves the heap holding what a population of
// single writes leaves, so that the footprint the cells sample on those
// engines is the state a caller's writes leave and not the batch's residue.
//
// It populates two stores at a count small enough for the single-write
// population to be affordable on every one of them, the copying engine that
// copies its whole store included, and compares the live bytes the two leave
// behind, with the key set on both sides so that only the store differs; then
// it overwrites every key once more in each, one through the batch and one
// through single writes, and compares again, because the churn cell's passes
// and the held cell's superseding pass take the batch on the engines
// [layoutPassBulk] names. On the engine that recycles its generations the
// second comparison must fail, by more than the tolerance and in the
// direction of the batch, because the ring's older slots then hold a batch's
// worth of superseded values, which is the residue the churn passes avoid by
// taking single writes there; requiring it is what holds the recycling flag
// to the engine in both directions, so that a flag set on an engine whose
// batch leaves nothing behind, or cleared on this one, fails here.
// The tolerance is for the sampler's noise and a map's rounding of its
// capacity. It is a check on the engines that are flagged and not a detector
// for a flag set by mistake: the residue a layered engine's batch leaves is a
// function of the count and the batch as well as of the engine, and whether
// it falls outside the tolerance at this count is not something this test
// promises, so what the flag rests on is what a single write does on each
// engine, which the flag's own documentation states, and not this test alone.
func TestLayoutBatchLeavesWhatSingleWritesLeave(t *testing.T) {
	if cellsRaceDetector {
		// The detector keeps state of its own for every write it watches, so
		// single writes leave several percent more live bytes than one batch
		// under it: a copying engine failed the tolerance one run in three
		// here, on the detector's bytes and not the store's. make gates runs
		// this test in the plain build, where the comparison means something.
		t.Skip("the race detector's own allocations are counted as the store's; make gates runs this in the plain build")
	}
	const keys = 2048
	set := harness.Params{Keys: keys, KeyLen: 16}.KeySet()
	values := harness.Params{ValueLen: 64}.Values()
	// The median of three populations, each into a fresh store. What the test
	// detects is systematic and in every population; a single one read the
	// live heap once on each side, and on a busy machine the copying engine
	// came out at 6.8% against the tolerance on a run where nothing had
	// changed. The median takes one noisy sample out in either direction.
	footprint := func(f engines.Factory, populate func(engines.Engine)) float64 {
		var runs [3]float64
		for i := range runs {
			before := layoutSettledHeap(t)
			e := f.New(keys)
			populate(e)
			after := layoutSettledHeap(t)
			e.Close()
			runs[i] = after.live - before.live
		}
		slices.Sort(runs[:])
		return runs[1]
	}
	const tolerance = 1.0 / 16
	same := func(f engines.Factory, what string, batched, single float64) {
		if diff := math.Abs(batched-single) / single; diff > tolerance {
			t.Errorf("%s holds %.0f bytes after %s through the batch and %.0f after single writes, which differ by %.0f%%; the batch leaves a state single writes do not",
				f.Name, batched, what, single, diff*100)
		}
	}
	checked, recycling := 0, 0
	for _, f := range layoutValueEngines(func(f engines.Factory) bool { return f.WriteCopiesShard }) {
		same(f, "a population",
			footprint(f, func(e engines.Engine) { layoutPopulate(f, e, set, values) }),
			footprint(f, func(e engines.Engine) { layoutOverwrite(e, set, values, 0) }))
		bulk := func(e engines.Engine) {
			layoutPopulate(f, e, set, values)
			b, _ := layoutBulk(f, e)
			layoutWriteVia(b, e, set, nil, values, 1)
		}
		single := func(e engines.Engine) {
			layoutPopulate(f, e, set, values)
			layoutOverwrite(e, set, values, 1)
		}
		batched, singly := footprint(f, bulk), footprint(f, single)
		switch {
		case !f.RecyclesGenerations:
			same(f, "an overwrite pass", batched, singly)
		case (batched-singly)/singly <= tolerance:
			t.Errorf("%s holds %.0f bytes after an overwrite pass through the batch and %.0f after single writes; it is flagged as recycling its generations, and a batch there is expected to leave the ring holding a batch's worth of superseded values",
				f.Name, batched, singly)
		default:
			recycling++
		}
		if layoutPassBulk(f) == f.RecyclesGenerations {
			t.Errorf("%s recycles its generations: %v, and its overwrite passes take the batch: %v; the two must differ", f.Name, f.RecyclesGenerations, layoutPassBulk(f))
		}
		checked++
	}
	if recycling != 1 {
		t.Errorf("%d engines are flagged as recycling their generations, and one is", recycling)
	}
	if checked == 0 {
		t.Fatal("no engine is populated through the batch, and three are expected to be")
	}
}

// TestLayoutCellsWriteTheInlineEnginesValueLength holds every cell of this
// file to the one value length the generic inline engine can hold, because
// that engine refuses any other length by name and a cell that wrote one would
// fail on its first write rather than measure anything.
func TestLayoutCellsWriteTheInlineEnginesValueLength(t *testing.T) {
	for benchmark, cells := range layoutFamilies() {
		for _, p := range cells {
			if p.ValueLen != engines.InlineValueLen {
				t.Errorf("%s writes values of %d bytes, and the generic inline engine holds %d", benchmark, p.ValueLen, engines.InlineValueLen)
				break
			}
		}
	}
	if _, ok := layoutLookup("generic-inline"); !ok {
		t.Error("the generic inline engine is not among the engines these cells run")
	}
}

// TestLayoutTraceCoversEveryKey holds the read trace to what the read cells
// claim: every key once per cycle, in an order that is not the identity and
// is the same on every call.
func TestLayoutTraceCoversEveryKey(t *testing.T) {
	const keys = 4096
	trace := layoutTrace(keys)
	if len(trace) != keys {
		t.Fatalf("the trace has %d steps for %d keys", len(trace), keys)
	}
	seen := make([]bool, keys)
	inOrder := 0
	for i, k := range trace {
		if k < 0 || k >= keys || seen[k] {
			t.Fatalf("step %d of the trace is %d, which is out of range or repeated", i, k)
		}
		seen[k] = true
		if k == i {
			inOrder++
		}
	}
	if inOrder > keys/64 {
		t.Errorf("%d of %d steps visit the key at their own index, which is not a shuffle", inOrder, keys)
	}
	again := layoutTrace(keys)
	for i := range trace {
		if trace[i] != again[i] {
			t.Fatalf("two traces for one key count differ at step %d", i)
		}
	}
}

// TestLayoutCountMatchesTheHarness holds the count rendering of these cells
// to the harness's, so that thirty thousand is 3e4 in both and a table can
// filter on either.
func TestLayoutCountMatchesTheHarness(t *testing.T) {
	for n, want := range map[int]string{1_000_000: "1e6", 100_000: "1e5", 30_000: "3e4", 10_000: "1e4", 5_000: "5e3", 300: "300", 100: "100", 1234: "1234"} {
		if got := layoutCount(n); got != want {
			t.Errorf("layoutCount(%d) = %q, want %q", n, got, want)
		}
	}
}

// TestLayoutSamplerSeesPointers proves that the runtime figures the footprint
// cell derives from move when something scannable is allocated.
//
// A pointer-free layout is expected to score zero scanned words per entry,
// which is also what a sampler that reads a metric the runtime has stopped
// filling would report for every layout. Allocating a known number of
// pointers and a known number of objects, and requiring the sampler to see
// them, is what tells those two zeros apart.
func TestLayoutSamplerSeesPointers(t *testing.T) {
	const n = 1 << 16
	// The pointees are two words each and not one, because the runtime packs
	// pointer-free allocations smaller than sixteen bytes into shared blocks
	// and counts the block as one object. The cells' keys and values are
	// sixteen and sixty-four bytes, which the runtime allocates one object
	// each, and the test allocates what the cells allocate.
	const pointee = 2 * layoutWordBytes
	before := layoutSampleHeap(t)
	ptrs := make([]*[pointee]byte, n)
	for i := range ptrs {
		ptrs[i] = new([pointee]byte)
	}
	after := layoutSampleHeap(t)
	runtime.KeepAlive(ptrs)

	// The slice's backing array is n pointers, and every one of them is
	// scanned; the pointees hold no pointers and contribute nothing. The
	// bounds leave a sixteenth of slack for whatever else the process freed
	// or allocated between the samples, which is far from the zero a sampler
	// reading a metric the runtime no longer fills would report.
	const slack = 15.0 / 16
	if scan := after.scan - before.scan; scan < slack*n*layoutWordBytes || scan > 2*n*layoutWordBytes {
		t.Errorf("allocating %d pointers changed the scanned heap by %.0f bytes, expected about %d", n, scan, n*layoutWordBytes)
	}
	if objects := after.objects - before.objects; objects < slack*n {
		t.Errorf("allocating %d objects changed the live object count by %.0f", n, objects)
	}
	if live := after.live - before.live; live < slack*n*(layoutWordBytes+pointee) {
		t.Errorf("allocating %d bytes changed the live heap by %.0f", n*(layoutWordBytes+pointee), live)
	}
}

// TestLayoutChurnReachesTheArenasCompactionRule holds the two claims
// [layoutChurnCompactingShards] makes to the store, at the churn cell's own
// key count, passes and lengths and on whichever engine reports an arena: at
// the compacting count every shard compacts once per pass from the second,
// exactly, because a pass wastes a shard's live bytes and the rule fires on
// the first write that takes the dead bytes past them; and at the default
// count nothing compacts in these passes, because a shard of this key set is
// below the floor. The first is what makes the row the rule's steady state,
// and the cell holds it at full size too; the second is what the row at the
// default count records, and a floor that moved would fail here and send
// somebody to the doc that states it. The engines that report no arena are
// populated once each to find the one that does, and not churned.
func TestLayoutChurnReachesTheArenasCompactionRule(t *testing.T) {
	checked := 0
	for _, f := range layoutValueEngines(func(f engines.Factory) bool { return f.NewSharded != nil }) {
		p := layoutCell(f, layoutChurnKeys)
		keys := harness.Params{Keys: p.Keys, KeyLen: p.KeyLen}.KeySet()
		values := harness.Params{ValueLen: p.ValueLen}.Values()
		for _, shards := range layoutChurnShards() {
			e := f.NewSharded(p.Keys, shards)
			layoutPopulate(f, e, keys, values)
			if !layoutArenaOf(e).present {
				e.Close()
				break
			}
			for r := range layoutChurnRounds {
				layoutPass(f, e, keys, nil, values, r+1)
			}
			got := layoutArenaOf(e).compactions
			e.Close()
			checked++
			switch shards {
			case layoutChurnCompactingShards:
				if want := uint64(shards * (layoutChurnRounds - 1)); got != want {
					t.Errorf("%s compacted %d times over %d passes on %d shards, and the count is chosen so that every shard compacts once per pass from the second, %d in all",
						f.Name, got, layoutChurnRounds, shards, want)
				}
			case layoutDefaultShards:
				if got != 0 {
					t.Errorf("%s compacted %d times over %d passes on %d shards, and the churn cell's doc says a shard of this key set is below the floor there and compacts not at all",
						f.Name, got, layoutChurnRounds, shards)
				}
			default:
				t.Errorf("the churn cell sweeps %d shards, which this test makes no claim about", shards)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no engine reports an arena, and the churn cell's shard counts are chosen for the one that does")
	}
}

// TestLayoutChurnNamesTheShardCountWhereItReaches holds the churn cell list
// to the factories, under all three of the ways the count fails to reach what
// the cell measures: an engine with no sharded constructor has one row with
// no segment; an engine whose factory says the table drops the count, and an
// engine whose factory says the table honours it for the expiry sweeper's
// partition alone, have one row each whose segment carries the word for that
// declaration; and an engine the count reaches has a row at each count
// [layoutChurnShardsFor] gives it with the count in its name, which is the
// sweep on all but the recycling engine and the default alone on that one. No
// name then carries a parameter the store did not honour, and no engine is
// measured twice under two names for one state, which is what the first check
// of these suites found the sync.Map table run as and a later one found the
// bucket-locked table run as, when this test held the list to the first
// declaration alone.
func TestLayoutChurnNamesTheShardCountWhereItReaches(t *testing.T) {
	rows := map[string]map[int]bool{}
	for _, p := range layoutChurnCells() {
		f, ok := layoutLookup(p.Engine)
		if !ok {
			t.Errorf("the churn cell names an engine these cells do not have: %q", p.Engine)
			continue
		}
		name, unreached := p.Name(), layoutShardsUnreached(f)
		switch {
		case (f.NewSharded == nil || unreached != "") && p.Shards != 0:
			t.Errorf("%s names shards=%d and the count does not reach %s", name, p.Shards, f.Name)
		case f.NewSharded != nil && unreached == "" && p.Shards == 0:
			t.Errorf("%s names no shard count and the count reaches %s", name, f.Name)
		case p.ShardsUnreached != unreached:
			t.Errorf("%s says the shard count is unreached for %q, and the factory says %s: %q", name, p.ShardsUnreached, f.Name, unreached)
		case p.Shards != 0 && !strings.Contains(name, "/shards="+strconv.Itoa(p.Shards)+"/"):
			t.Errorf("%s does not carry its shard count as a segment", name)
		case unreached != "" && !strings.Contains(name, "/shards="+unreached+"/"):
			t.Errorf("%s does not say why the shard count does not reach %s", name, f.Name)
		case p.Shards == 0 && unreached == "" && strings.Contains(name, "shards="):
			t.Errorf("%s carries a shard count it did not set", name)
		}
		if rows[p.Engine] == nil {
			rows[p.Engine] = map[int]bool{}
		}
		rows[p.Engine][p.Shards] = true
	}
	sweep := layoutChurnShards()
	if len(sweep) < 2 || sweep[0] == sweep[1] {
		t.Errorf("the churn cell sweeps %v, and the sweep is two distinct counts so that both regimes of the arena's rule have a row", sweep)
	}
	recycling, declared := 0, map[string]int{}
	for _, f := range layoutValueEngines(nil) {
		counts := layoutChurnShardsFor(f)
		if got := len(rows[f.Name]); got != len(counts) {
			t.Errorf("%s has %d churn rows and should have %d", f.Name, got, len(counts))
		}
		for _, s := range counts {
			if !rows[f.Name][s] {
				t.Errorf("%s has no churn row at shards=%d", f.Name, s)
			}
		}
		switch {
		case f.IgnoresShards && f.ShardsPartitionOnlyTheSweeper:
			t.Errorf("%s is declared as dropping the shard count and as honouring it for the sweeper, and a table does one or the other", f.Name)
		case f.NewSharded == nil && (f.IgnoresShards || f.ShardsPartitionOnlyTheSweeper):
			t.Errorf("%s has no sharded constructor and a declaration about what its table does with the count, which describes a constructor it does not have", f.Name)
		case f.IgnoresShards, f.ShardsPartitionOnlyTheSweeper:
			word := layoutShardsUnreached(f)
			declared[word]++
			if len(counts) != 1 || counts[0] != 0 {
				t.Errorf("%s is declared %s and runs at %v; an engine the count does not reach runs once with no count", f.Name, word, counts)
			}
		case f.NewSharded != nil && len(counts) == 1:
			recycling++
			if counts[0] != layoutDefaultShards {
				t.Errorf("%s runs at one shard count, %d, and the one engine that runs at one count runs at the default", f.Name, counts[0])
			}
		}
	}
	if recycling != 1 {
		t.Errorf("%d sharded engines run at one shard count, and one does: the recycling copy-on-write map, whose passes are single writes that copy a shard", recycling)
	}
	for _, word := range []string{layoutShardsIgnored, layoutShardsSweeperOnly} {
		if declared[word] == 0 {
			t.Errorf("no engine is declared %s, and one is expected to be; the case this test holds the list to has nothing to hold", word)
		}
	}
}

// TestLayoutBurstCellsRunEachClass holds the bursts cell list to the classes:
// every engine of the reclamation cells has a row at each write class of
// [layoutBurstWrites], with the class in its name, and no cell of any other
// family names a class, because the overwrite class is the only one the
// others make and a segment that never varied would read as a parameter.
func TestLayoutBurstCellsRunEachClass(t *testing.T) {
	writes := layoutBurstWrites()
	if len(writes) < 2 || !slices.Contains(writes, harness.Overwrite) || !slices.Contains(writes, harness.Churn) {
		t.Fatalf("the bursts cell runs %v, and it runs the overwrite class and the churn class", writes)
	}
	rows := map[string]map[harness.WriteType]bool{}
	for _, p := range layoutBurstCells() {
		if p.Write == "" || !strings.Contains(p.Name(), "/write="+string(p.Write)) {
			t.Errorf("%s does not carry its write class as a segment", p.Name())
		}
		if rows[p.Engine] == nil {
			rows[p.Engine] = map[harness.WriteType]bool{}
		}
		rows[p.Engine][p.Write] = true
	}
	for _, f := range layoutEngines(nil) {
		for _, w := range writes {
			if !rows[f.Name][w] {
				t.Errorf("%s has no bursts row at write=%s", f.Name, w)
			}
		}
	}
	for benchmark, cells := range layoutFamilies() {
		if benchmark == "BenchmarkLayoutReclaimBursts" {
			continue
		}
		for _, p := range cells {
			if p.Write != "" {
				t.Errorf("%s names write=%s, and only the bursts cell varies the class", benchmark, p.Write)
				break
			}
		}
	}
}

// TestLayoutStreamsAreDrawnApart holds the streams a parallel cell walks to
// their shape and apart from one another: each is a permutation of the key
// set, stream nought is the trace a cell on one goroutine walks, and no two
// streams of a cell agree at more than a few positions, which is what tells a
// stream drawn for its goroutine from one walked from an offset.
func TestLayoutStreamsAreDrawnApart(t *testing.T) {
	const keys = 4096
	streams := layoutStreams(keys, harness.MaxProcs)
	if len(streams) != harness.MaxProcs {
		t.Fatalf("a cell on %d goroutines was given %d streams", harness.MaxProcs, len(streams))
	}
	trace := layoutTrace(keys)
	for s, stream := range streams {
		seen := make([]bool, keys)
		for i, k := range stream {
			if k < 0 || k >= keys || seen[k] {
				t.Fatalf("step %d of stream %d is %d, which is out of range or repeated", i, s, k)
			}
			seen[k] = true
		}
		if s == 0 && !slices.Equal(stream, trace) {
			t.Error("stream nought is not the trace a cell on one goroutine walks")
		}
		for r := range s {
			agree := 0
			for i := range stream {
				if stream[i] == streams[r][i] {
					agree++
				}
			}
			// Two independent permutations agree at one position in the key
			// count on average, so a bound of a sixty-fourth of the key set
			// is far from that and far from the whole set a stride would
			// give, shifted.
			if agree > keys/64 {
				t.Errorf("streams %d and %d agree at %d of %d positions, which is not two streams drawn apart", r, s, agree, keys)
			}
		}
	}
}

// TestLayoutChurnBurstInsertsAbsentAndDeletesPresent proves the structural
// burst's shape on every engine the bursts cell runs: after any number of
// writes the store holds exactly the keys the churner says it holds, an
// insert never finds its key and a delete never misses one, and the store's
// size is the populated count or one more. It runs the churner past a
// complete pass, so that the halves have swapped roles and swapped back, and
// checks at an odd count and an even one, because the pair in progress is
// what the churner's account has to get right.
func TestLayoutChurnBurstInsertsAbsentAndDeletesPresent(t *testing.T) {
	const keys = 512
	set := harness.Params{Keys: 2 * keys, KeyLen: 16}.KeySet()
	values := harness.Params{ValueLen: engines.InlineValueLen}.Values()
	trace := layoutTrace(keys)
	for _, f := range layoutEngines(nil) {
		e := f.New(keys)
		layoutPopulate(f, e, set[:keys], values)
		c := layoutNewChurner(set, values, trace)
		for _, stop := range []int{1, 2, keys, 2*keys - 1, 2 * keys, 3*keys + 1, 5 * keys} {
			for c.ops < stop {
				present, absent := c.sets()
				// The next write is an insert on an even count and a delete
				// on an odd one, and the key it touches has to be absent or
				// present accordingly before it is made.
				next := c.halves[1-c.from][c.trace[c.pos]]
				if c.ops&1 == 1 {
					next = c.halves[c.from][c.trace[c.pos]]
				}
				_, found := e.Get(next)
				if want := c.ops&1 == 1; found != want {
					t.Fatalf("%s: before write %d, key %q is present: %v, and the churner is about to %s it", f.Name, c.ops, next, found, map[bool]string{true: "delete", false: "insert"}[want])
				}
				if len(present)+len(absent) != 2*keys {
					t.Fatalf("%s: after %d writes the churner accounts for %d keys of %d", f.Name, c.ops, len(present)+len(absent), 2*keys)
				}
				c.step(e)
			}
			layoutCheckChurned(t, e, c, values[0])
		}
		e.Close()
	}
}

// TestLayoutBurstsAreTheirClassOnTheArena holds both bursts to their class on
// the engine that distinguishes the classes, through the store's own counters,
// at a size a test can afford: a burst of overwrites over more than one pass
// of the key set is counted as payload writes and nothing else, and a burst
// of churn over more than one pass as structural writes and nothing else. It
// is the check the cell makes, made here so that the value rule of
// [layoutValueFor] is held where a change to it is reviewed: a burst that
// took the ring value at the write's own count is counted as metadata writes
// on the keys whose first-pass value repeats the population's, and fails.
func TestLayoutBurstsAreTheirClassOnTheArena(t *testing.T) {
	const keys = 1024
	set := harness.Params{Keys: 2 * keys, KeyLen: 16}.KeySet()
	values := harness.Params{ValueLen: engines.InlineValueLen}.Values()
	trace := layoutTrace(keys)
	checked := 0
	for _, f := range layoutEngines(nil) {
		e := f.New(keys)
		layoutPopulate(f, e, set[:keys], values)
		if !layoutArenaOf(e).present {
			e.Close()
			continue
		}
		checked++
		// An overwrite burst of more than a pass, made the way layoutBurst
		// makes it, so that the second pass's values are held against the
		// first's as well as the first's against the population's.
		writes := keys + keys/2
		before := layoutPublicationsOf(e)
		for w := range writes {
			k := trace[w%keys]
			e.Set(set[k], layoutValueFor(values, k, w/keys))
		}
		layoutCheckBurstClass(t, e, harness.Overwrite, layoutPublicationsOf(e).since(before), writes)

		c := layoutNewChurner(set, values, trace)
		before = layoutPublicationsOf(e)
		for range writes {
			c.step(e)
		}
		layoutCheckBurstClass(t, e, harness.Churn, layoutPublicationsOf(e).since(before), writes)
		layoutCheckChurned(t, e, c, values[0])
		e.Close()
	}
	if checked == 0 {
		t.Fatal("no engine reports an arena, and the bursts cell's class check is written for the one that does")
	}
}

// TestLayoutNoEngineFillsTheRetentionTime holds the registration's record to
// the engines: the time a replaced table stays live, which the interface
// declares beside the count of replaced tables held and which the
// design's criterion for criterion 9 names, is filled by no
// engine, so no cell reports it and the registration says the record has to
// decide it without a figure. The test pins a snapshot where the engine
// offers one and a zero-copy result on every engine, overwrites every key
// under both, and reads the statistic while both are still held, so that an
// engine that started filling it would fail here, where the registration's
// record and the pinned and held cells are the things to change, rather than
// leave the record saying nothing measures what a cell then could.
func TestLayoutNoEngineFillsTheRetentionTime(t *testing.T) {
	const keys = 2048
	set := harness.Params{Keys: keys, KeyLen: 16}.KeySet()
	values := harness.Params{ValueLen: engines.InlineValueLen}.Values()
	checked := 0
	for _, f := range layoutEngines(nil) {
		e := f.New(keys)
		s, ok := e.(layoutStatser)
		if !ok {
			e.Close()
			continue
		}
		layoutPopulate(f, e, set, values)
		var (
			held    string
			release func()
		)
		if b, ok := e.(layoutBorrower); ok {
			held, _ = b.GetString(set[0])
		}
		if p, ok := e.(layoutPinner); ok {
			release, _ = p.Pin()
		}
		layoutOverwrite(e, set, values, 1)
		if got := s.Stats().SupersededRetainedNanosMax; got != 0 {
			t.Errorf("%s reports a superseded table retained for %d ns while a snapshot and a zero-copy result are held; "+
				"the registration says no engine fills the retention time, and the pinned and held cells should now report it", f.Name, got)
		}
		runtime.KeepAlive(held)
		if release != nil {
			release()
		}
		e.Close()
		checked++
	}
	if checked == 0 {
		t.Fatal("no engine offers statistics, and every store engine does")
	}
}

// TestLayoutHeldPassSupersedesEveryResult proves that the held cell's pass
// before its burst leaves every held key holding a value other than the one
// the result was read as, on every engine the cell runs and through whichever
// path [layoutPass] takes for it, and that the result still holds the bytes
// it was read as afterwards, so that what the cell then holds across the
// burst is a superseded value on every engine whatever the burst reaches. It
// proves as well that the burst's first pass changes every held key again,
// which is the rule [layoutHeldPassOffset] states: the value the pass leaves
// differs from the one the burst's first pass writes on every held key, and
// on the engine that distinguishes the write classes the pass and a burst of
// more than one pass over the key set are counted together as payload writes
// and nothing else, which is the check the cell makes at run time, made here
// so that the offset is held where a change to it is reviewed. A pass at one
// place on, which is where the third check of these suites found it, fails
// the value comparison on every held key and the counters on that engine.
func TestLayoutHeldPassSupersedesEveryResult(t *testing.T) {
	const keys = 2048
	set := harness.Params{Keys: keys, KeyLen: 16}.KeySet()
	values := harness.Params{ValueLen: engines.InlineValueLen}.Values()
	trace := layoutTrace(keys)
	idx := layoutHeldIndices(trace)
	if want := (keys + layoutHeldStride - 1) / layoutHeldStride; len(idx) != want {
		t.Fatalf("the held cell takes %d results from %d keys at a stride of %d, expected %d", len(idx), keys, layoutHeldStride, want)
	}
	arenas := 0
	for _, f := range layoutZeroCopyEngines() {
		e := f.New(keys)
		borrower, ok := e.(layoutBorrower)
		if !ok {
			t.Errorf("%s is registered as offering the zero-copy reads and the engine does not", f.Name)
			e.Close()
			continue
		}
		layoutPopulate(f, e, set, values)
		before := layoutPublicationsOf(e)
		held := make([]string, 0, len(idx))
		for _, k := range idx {
			s, found := borrower.GetString(set[k])
			if !found {
				t.Fatalf("%s: key %d was written and the string read did not find it", f.Name, k)
			}
			held = append(held, s)
		}
		layoutPass(f, e, set, idx, values, layoutHeldPassOffset)
		for j, k := range idx {
			now, found := e.Get(set[k])
			if !found {
				t.Errorf("%s lost key %d in the superseding pass", f.Name, k)
				break
			}
			if string(now) != string(values[(k+layoutHeldPassOffset)%len(values)]) {
				t.Errorf("%s holds the wrong value for key %d after the superseding pass", f.Name, k)
				break
			}
			if string(now) == held[j] {
				t.Errorf("%s: key %d still holds the value its result was read as after the superseding pass", f.Name, k)
				break
			}
			if held[j] != string(values[k%len(values)]) {
				t.Errorf("%s: the result for key %d no longer holds the bytes it was read as after the superseding pass", f.Name, k)
				break
			}
			if string(now) == string(layoutValueFor(values, k, 0)) {
				t.Errorf("%s: key %d holds after the superseding pass the value the burst's first pass writes, so that write would repeat what the key holds", f.Name, k)
				break
			}
		}
		// The burst as layoutBurst makes it, over more than one pass, so that
		// the first pass is held against the superseding pass on the held
		// keys and against the population on the rest, and the second against
		// the first.
		writes := keys + keys/2
		for w := range writes {
			k := trace[w%keys]
			e.Set(set[k], layoutValueFor(values, k, w/keys))
		}
		if layoutArenaOf(e).present {
			arenas++
			layoutCheckBurstClass(t, e, harness.Overwrite, layoutPublicationsOf(e).since(before), len(idx)+writes)
		}
		e.Close()
	}
	if arenas == 0 {
		t.Fatal("no engine the held cell runs reports an arena, and the offset of its superseding pass is chosen for the one that does")
	}
}

// TestLayoutBenchmarksRunThroughLayoutRun holds every benchmark of this file
// to [layoutRun], by reading the file: each is one call to it and nothing
// else, so that the build line precedes every row of every family and no
// family can print its rows without the key, which is the decision the fourth
// check of these suites asked for. It also holds [layoutFamilies] to the
// file's benchmarks in both directions, so that a family added to one and
// not the other is caught here rather than in a suite's count.
func TestLayoutBenchmarksRunThroughLayoutRun(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "layout_test.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	families := layoutFamilies()
	seen := map[string]bool{}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "Benchmark") {
			continue
		}
		name := fn.Name.Name
		seen[name] = true
		if _, ok := families[name]; !ok {
			t.Errorf("%s is a benchmark of this file and not among its families", name)
		}
		if fn.Body == nil || len(fn.Body.List) != 1 {
			t.Errorf("%s is not a single call to layoutRun", name)
			continue
		}
		stmt, ok := fn.Body.List[0].(*ast.ExprStmt)
		if !ok {
			t.Errorf("%s is not a single call to layoutRun", name)
			continue
		}
		call, ok := stmt.X.(*ast.CallExpr)
		if !ok {
			t.Errorf("%s is not a single call to layoutRun", name)
			continue
		}
		if ident, ok := call.Fun.(*ast.Ident); !ok || ident.Name != "layoutRun" {
			t.Errorf("%s calls something other than layoutRun, and every family prints the build line through it before its rows", name)
		}
	}
	for name := range families {
		if !seen[name] {
			t.Errorf("%s is a family and not a benchmark of this file", name)
		}
	}
}

// TestLayoutCollectorWindowsAreTheBurstsCells holds every cell that reports
// the collector's cost to one window, by reading the file. In each function
// that calls [layoutReportGC], the window opens at the first read of the
// collector's accounting and closes at the second; the read that opens it
// follows a forced collection, and between the two there is exactly one
// forced collection, the one that closes the window, and no heap sample,
// because a heap sample forces collections of its own. The bursts cell's
// window is that shape, and the pinned and held cells say their columns are
// read from the same window so that a reader sets them against the bursts
// cell's row; the third check of these suites found both closing their
// windows after their heap samples, so that the columns carried the sampler's
// cycles as well as the burst's. The calls are taken in source order, the
// setup closure's included, which is the order they run in, because every one
// of them is at the top level of its function or of that closure. The test
// counts calls as written and not as run, so a forced collection written once
// inside a loop would count once; no cell that reports the collector's cost
// writes one there, and the footprint cell, whose timed loop is a forced
// collection, reports the mark time and not the cost this test is about.
func TestLayoutCollectorWindowsAreTheBurstsCells(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "layout_test.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	const (
		collect = "runtime.GC"
		heap    = "layoutSampleHeap"
		cpu     = "layoutSampleCPU"
		report  = "layoutReportGC"
	)
	checked := 0
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		var calls []string
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				switch name := layoutCallee(call); name {
				case collect, heap, cpu, report:
					calls = append(calls, name)
				}
			}
			return true
		})
		if !slices.Contains(calls, report) {
			continue
		}
		checked++
		name := fn.Name.Name
		opens := slices.Index(calls, cpu)
		closes := -1
		if opens >= 0 {
			closes = slices.Index(calls[opens+1:], cpu)
		}
		if opens < 0 || closes < 0 {
			t.Errorf("%s reports the collector's cost and reads its accounting fewer than twice, so it has no window", name)
			continue
		}
		closes += opens + 1
		if slices.Contains(calls[closes+1:], cpu) {
			t.Errorf("%s reads the collector's accounting more than twice, and a window has one opening and one close", name)
		}
		if opens == 0 || (calls[opens-1] != collect && calls[opens-1] != heap) {
			t.Errorf("%s opens its window without a forced collection before it, so the window would hold what the setup left behind", name)
		}
		if inside := calls[opens+1 : closes]; !slices.Equal(inside, []string{collect}) {
			t.Errorf("%s closes its window over %v, and the bursts cell's window holds one forced collection and no heap sample", name, inside)
		}
	}
	if checked < 2 {
		t.Fatalf("%d functions of this file report the collector's cost, and the bursts cell and the cells read against it are at least two", checked)
	}
}

// layoutCallee names what a call expression calls, as the file spells it: a
// package-qualified function as package.Name and a function of this package
// as its name alone, and nothing for a call through anything else, which no
// call the window test looks for is.
func layoutCallee(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		if pkg, ok := fun.X.(*ast.Ident); ok {
			return pkg.Name + "." + fun.Sel.Name
		}
	}
	return ""
}

// TestLayoutHeldResultsSeeWhatTheyHold proves that a held string read result
// keeps its backing memory alive after the value is overwritten and that the
// sampler the held cell reads sees it, because a cell that reported a small
// figure for every engine could be reporting a hazard that is small or a
// sampler that cannot see it, and this is what tells the two apart.
//
// The store is the shipped read-mostly engine, whose string read aliases the
// store's own string under either build and whose values are their own
// allocations, so what a held result keeps is one value per result whichever
// build this runs under; the arena's difference between the builds is the
// cell's to measure and not this test's. The check is that the sampler sees
// the values after they are overwritten and stops seeing them once the
// results are dropped, at a count and value length whose product is what the
// bound below sets the difference against, less a sixteenth for whatever
// else the process allocated or freed between the samples.
func TestLayoutHeldResultsSeeWhatTheyHold(t *testing.T) {
	const (
		keys     = 4096
		valueLen = 1024
	)
	f, ok := engines.Lookup("readmostly")
	if !ok {
		t.Fatal("the shipped read-mostly engine is not registered")
	}
	e := f.New(keys)
	defer e.Close()
	borrower, ok := e.(layoutBorrower)
	if !ok {
		t.Fatal("the shipped read-mostly engine does not offer the string read")
	}
	set := harness.Params{Keys: keys, KeyLen: 16}.KeySet()
	values := harness.Params{ValueLen: valueLen}.Values()
	layoutPopulate(f, e, set, values)

	held := make([]string, 0, keys)
	for _, k := range set {
		s, found := borrower.GetString(k)
		if !found {
			t.Fatalf("key %q was written and the string read did not find it", k)
		}
		held = append(held, s)
	}
	layoutOverwrite(e, set, values, 1)
	holding := layoutSampleHeap(t)
	// The collector treats a local as a root only until its last use, so
	// without this the results would be unreachable at the sample above and
	// the test would measure nothing. The cell reads its results after its
	// sample for the same reason.
	runtime.KeepAlive(held)
	held = nil
	after := layoutSampleHeap(t)

	// The results kept a value each, and the values were their own objects
	// under both builds on this engine; the slack is for whatever else the
	// process allocated or freed between the samples.
	const slack = 15.0 / 16
	if kept := holding.live - after.live; kept < slack*keys*valueLen {
		t.Errorf("%d held results of %d bytes kept %.0f bytes alive across an overwrite, expected about %d", keys, valueLen, kept, keys*valueLen)
	}
}
