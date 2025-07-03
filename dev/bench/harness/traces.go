package harness

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs/memory"
)

// This file holds what the eviction cells of criterion 10 share and
// nothing else does: the traces the hit ratio is measured on, the columns the
// sweep runs, the parameters that name a cell, and the checks that hold each
// trace to the pattern its name claims. Every identifier here begins with
// Evict, which is the group key of B-EV-01.
//
// The traces are the part of that suite most likely to be wrong, and wrong in
// the worst way: a trace that does not produce the access pattern its name
// claims makes every number in the table meaningless while looking entirely
// healthy, because a hit ratio is a number between nought and one whatever
// the trace did. So each trace checks itself. [EvictTrace.Check] measures the
// statistics of the sequence it built and refuses one that is not the shape
// its name says, and the cells call it before they warm a store on it.
//
// What the traces are not is time. A hit ratio taken over one whole pass of
// a fixed trace, on one goroutine, from a store a fixed seed warmed, is the
// same number on every machine and under any load, because nothing in it is
// timed; what the bench time decides is how many passes the cell's loop goes
// on to make after the one its ratio is over, and the cells report that
// count beside the ratio rather than folding it in. That is why the
// hit-ratio half of this decision can be measured on a shared machine while
// the throughput half cannot. Every choice the bounded table makes by
// drawing a number, the victims the two sampling policies pick and the rows
// the admission sketch hashes under, comes from [memory.Config.EvictionSeed],
// and every bounded cell sets it to [Seed] and carries it in its name, so a
// cell on one goroutine makes the same choices on every run; a cell on
// sixteen repeats only as far as their interleaving does, and says so.
//
// A parallel cell does not walk one trace from sixteen places. Sixteen
// goroutines a fixed stride apart along one sequence give every key sixteen
// readers within a stride of one another, and a bounded store scores that as
// hits the distribution never offered; [EvictNewStreams] draws
// each goroutine a sequence of its own from the same distribution, so the
// aggregate has the distribution's locality and nothing else.
//
// A throwaway key is a key seen once, and it stays one only while the pool it
// comes from is longer than the loop that draws on it. The pool is sized here,
// by [EvictRotations], to outlast the loop the hit suite registers at the least
// an access is taken to cost, and [EvictHitWall] is the access at which it
// would come round; a hit cell fails on reaching it rather than handing a
// policy a key it has already counted, which is the same rule the write cell
// keeps for its pool of fresh keys.

// EvictZipfTheta is the exponent of the Zipf distribution every trace here
// draws its popular keys from. The design writes it as Zipf 0.99, which
// is the YCSB convention: the probability of rank k is proportional to one
// over k to this power. The standard library's generator refuses an exponent
// below one, so the sampler is built here from the cumulative distribution
// and is exact rather than approximate.
const EvictZipfTheta = 0.99

// EvictTraceLen is the length of one pass over a trace, and every trace is
// this long so that the passes of one cell can be counted against the passes
// of another. It is a power of two so that a cell indexes a pass with a mask
// and finds its pass number with a shift, and it is sixty-five thousand
// accesses because that is several times the footprint the hit cells run,
// enough that a pass on a Zipf trace visits the working set many times over.
// A hit cell replays a pass of it twice inside its setup, once on its probe
// and once on the store it keeps, and [Setup] holds that setup to the budget
// on every run; what a pass costs to replay is not a figure this file
// states.
const EvictTraceLen = 1 << 16

// EvictHitBenchTime is the target the hit-ratio suite registers for each
// cell's timed loop.
//
// It is a quarter of the budget's bench time because a hit ratio needs only
// as many iterations as cover one whole pass of the trace, which is the pass
// the ratio is taken over, after which more passes of the same sequence are
// not part of what the ratio is over; a loop of this length covers a pass if
// no access costs more than [EvictHitCeiling], and TestEvictHitLoopCoversAPass
// in the cells package holds the two to the pass's length. What bounds it
// from below is the slowest column: a cell that covers less than one pass
// has no whole pass to take a ratio over, which is why every hit cell reports
// the passes it covered and fails a measurement run that covered less than
// one. What bounds it from above is two things: the suite's projection,
// because the suite has hundreds of cells and every one is charged this and
// the setup allowance, and the throwaway pools, because [EvictRotations]
// grows with the loop and every pass of a pool is keys a cell builds inside
// its setup budget.
const EvictHitBenchTime = 50 * time.Millisecond

// EvictHitCeiling is the most one access of a hit cell is taken to cost, and
// it is what the loop's length is held against: a loop of [EvictHitBenchTime]
// covers the whole pass the ratio is taken over if no access costs more than
// this.
//
// It is an assumption the cell holds itself to and not a figure anybody
// measured, as [EvictHitFloor] is at the other end. An access is at most a
// read that misses and then a write that evicts through the policy and its
// filter, on one shard, and the ceiling is set above what those cost together
// on a machine the load gate admits. A run that finds otherwise fails the
// cell, naming this, rather than printing the ratio of a fragment of the
// pass.
const EvictHitCeiling = 500 * time.Nanosecond

// EvictHitFloor is the least one access of a hit cell is taken to cost, and it
// is what the throwaway pools are sized against: a pass of the pool for every
// pass a loop of [EvictHitBenchTime] could make if each access cost this and
// no more.
//
// It is an assumption the cell holds itself to and not a figure anybody
// measured, as [EvictWriteFloor] is for the write cell. An access is at least
// one read through the store's front end, which hashes the key, takes the
// shard's read lock, probes the table, copies the value out, counts the read
// exactly and records it with the policy, and the floor is set below what
// those cost together so that the pool has margin over the fastest column. A
// machine that beats it reaches the wall the cell asserts against, which
// names the floor, rather than seeing a throwaway key twice.
const EvictHitFloor = 50 * time.Nanosecond

// evictHitLoop is what a hit cell's timed loop is allowed to cost: what
// [LoopBudget] allows a loop of the budget's bench time, scaled to
// [EvictHitBenchTime], because the loop overshoots its target by the same
// factor at any target. It is the arithmetic [EvictWritePool] applies to the
// write loop.
const evictHitLoop = LoopBudget * EvictHitBenchTime / BenchTime

// EvictRotations is how many passes a trace's throwaway keys, the scan keys
// and the one-hit wonders, go before one is seen again.
//
// A pass is replayed, and a key that a pass touches once is a key the next
// pass touches again, which to a policy with a ghost queue or a sketch is a
// key seen twice: the pattern the trace exists to produce would have decayed
// into a slow loop. So the throwaway keys are drawn from a pool this many
// passes long and the pool advances with the pass number, which is what makes
// a one-hit wonder a key seen once for as long as a cell's loop runs. The
// count is the warm-up pass and then every pass a loop of [evictHitLoop]
// could make at [EvictHitFloor] an access, rounded up, so that the loop the
// suite registers cannot come round to a pool it has used, and
// [EvictTrace.Check] holds every pool to the count. The pool it sizes is
// built by the cell, one key per slot, so a longer loop or a lower floor is
// paid for in the cell's setup, and the one-hit trace, which takes half a
// pass of keys per pass, pays the most.
const EvictRotations = 1 + (int(evictHitLoop/EvictHitFloor)+EvictTraceLen-1)/EvictTraceLen

// EvictHitWall is the first access a hit cell must not make on a trace with a
// throwaway pool: the one at which the pool has come round, so that the
// throwaway keys of the pass beginning there are the warm-up pass's again. A
// cell checks it before every access of its timed loop and fails on reaching
// it, naming the floor the pool was sized on, because a run that got there
// was faster than the floor allows and its ratio from there on would be of a
// pattern the trace's name does not describe.
const EvictHitWall = EvictRotations * EvictTraceLen

// EvictWriteBenchTime is the target the write-path suite registers for each
// cell's timed loop.
//
// It is a quarter of the budget's bench time for a reason of the cell's own
// shape. A turnover inserts a key the store has never held, and a key is one
// the store has never held only while the pool it comes from is longer than
// the loop: a pool the loop laps hands the store keys it has held, which the
// ghost queue of one policy remembers and admits differently and which a
// policy may still hold, and the row's mix of inserts the policy answered and
// of writes that found their key resident, and its tail, then depend on how
// many laps the machine fitted into the loop, which no element of the name
// says. So the pool is sized to hold the whole loop with a
// margin, [EvictWritePool] is the arithmetic, and the pool is keys the cell
// builds inside its setup: one for every turnover the loop could make at
// [EvictWriteFloor], so its size grows with the loop's length, and at this
// length it is a quarter of what a loop of the budget's bench time would
// need. TestEvictCostSetupsFitTheSetupBudget in the cells package times the
// setup that builds it, at full size, against the setup budget. The cell
// asserts after every turnover that the pool has not been lapped, so a hand
// run at a longer loop fails rather than reporting a mix of two things.
const EvictWriteBenchTime = 50 * time.Millisecond

// EvictWriteFloor is the least a turnover is taken to cost, and it is what
// the write pool is sized against: a fresh key for every turnover a loop of
// [EvictWriteBenchTime] could make if each cost this and no more.
//
// It is an assumption the cell holds itself to and not a figure anybody
// measured. Two hashes, two shard locks and two table operations on a store
// doing nothing else is the least a turnover does, and the floor is set below
// what those cost together so that the pool has margin over the fastest
// control. A machine that beats it fails the cell's assertion, which names the
// pool, rather than lapping the pool quietly.
const EvictWriteFloor = 100 * time.Nanosecond

// EvictWriteFresh returns how many fresh keys the write-path cell's pool holds
// for its timed loop: one for every turnover a loop of [EvictWriteBenchTime]
// could make at [EvictWriteFloor] a turnover.
//
// The loop's length is what [LoopBudget] allows a loop of the budget's bench
// time, scaled to [EvictWriteBenchTime], because the loop overshoots its
// target by the same factor at any target. The arithmetic is here rather than
// in the cell so that the registration's bench time and the cell's pool cannot
// be changed apart.
func EvictWriteFresh() int {
	loop := time.Duration(int64(LoopBudget) * int64(EvictWriteBenchTime) / int64(BenchTime))
	return int(loop / EvictWriteFloor)
}

// EvictWritePool returns how many keys the write-path cell builds for a
// footprint: a footprint at the head of the pool, [EvictWriteFresh] fresh keys
// after it, and a footprint at the tail.
//
// The two footprints are the two populations, and a store takes one of them.
// A control is populated with the head, which is what the loop deletes first,
// so that every delete of its finds the entry inserted a footprint before and
// its size never changes. A bounded store is populated with the tail, which
// the loop never inserts and never deletes, so that no key its policy kept
// from the population is one the loop deletes: a policy that keeps the first
// keys it was given, or a sample of them, keeps them through any number of
// fresh inserts, a delete that found one would make room, and the insert
// after it would be stored into that room rather than answered by the policy,
// which would be the cell's doing and not the policy's. For the same reason a
// bounded store's deletes walk the head round rather than on: the loop is
// longer than a footprint, a delete that walked on a footprint behind the
// inserts would reach the loop's own keys, and a policy that keeps a sample
// of what it is given keeps some of them that long; the head is keys no
// bounded store has ever held, so a delete of one finds nothing however far
// the loop gets. The cell says which store takes which, asserts over its
// whole loop that no delete of a bounded store's found an entry, and a test
// in the cells package holds every store it builds to both.
func EvictWritePool(footprint int) int { return 2*footprint + EvictWriteFresh() }

// EvictKeys builds the first n keys of the harness's key space at one length,
// each the string [MakeKey] renders for its index.
//
// It exists because the write-path cell builds a pool of over a million keys
// inside its setup budget, and [MakeKey] renders one key through several
// allocations; this renders each into one buffer and allocates the string
// alone. TestEvictKeysAreTheHarnessKeys in the cells package holds it to
// [MakeKey] at every length the cells use and at a length a key overruns.
func EvictKeys(n, keyLen int) []string {
	keys := make([]string, n)
	buf := make([]byte, 0, max(keyLen, 21))
	for i := range keys {
		buf = append(buf[:0], 'k')
		buf = strconv.AppendInt(buf, int64(i), 10)
		if len(buf) >= keyLen {
			keys[i] = string(buf[:max(keyLen, 1)])
			continue
		}
		for len(buf) < keyLen {
			buf = append(buf, 'x')
		}
		keys[i] = string(buf)
	}
	return keys
}

// EvictHitKeys is the footprint the hit cells run: the number of distinct keys
// a pass wants back. The cache sizes are percentages of it.
//
// Ten thousand is the size the bounded table's own hit-ratio comparison runs
// and the size at which one per cent of the footprint is still a cache of a
// hundred entries, which is large enough for every policy here to keep its
// queues in proportion. A cell built on it warms its store with one pass of
// the trace inside its setup, which [Setup] holds to the setup budget on
// every run, and TestEvictCostSetupsFitTheSetupBudget in the cells package
// times the setup of the trace with the largest pool against that budget;
// the footprint is not scaled under -short, so the setup a smoke run times
// is the setup the campaign runs.
const EvictHitKeys = 10_000

// The traces, by name. Each is described on [EvictNewTrace].
const (
	// EvictTraceZipf is the head-heavy popular-key trace.
	EvictTraceZipf = "zipf"
	// EvictTraceScanZipf is the popular-key trace with a sequential scan of
	// throwaway keys through the middle of every pass.
	EvictTraceScanZipf = "scanzipf"
	// EvictTraceLoop is a cyclic sequential walk over a set a little larger
	// than the cache.
	EvictTraceLoop = "loop"
	// EvictTraceOneHit is the popular-key trace with every other access a key
	// that is never asked for again.
	EvictTraceOneHit = "onehit"
	// EvictTraceChurn is the popular-key trace whose popular keys move.
	EvictTraceChurn = "churn"
	// EvictTraceCostWeighted is the popular-key trace with a value size per
	// key, so that a hit is worth what it saved.
	EvictTraceCostWeighted = "costweighted"
)

// EvictTraceNames returns the traces the hit-ratio suite runs, in the order
// the design lists them. It is a function rather than a slice for the
// reason [memory.EvictionPolicies] is one.
func EvictTraceNames() []string {
	return []string{
		EvictTraceZipf, EvictTraceScanZipf, EvictTraceLoop,
		EvictTraceOneHit, EvictTraceChurn, EvictTraceCostWeighted,
	}
}

// EvictSizes returns the cache sizes the hit-ratio suite runs, as percentages
// of the footprint. They are the four the design names, and the
// ranking of the policies changes across them, which is why there are four
// and not one.
func EvictSizes() []int { return []int{1, 5, 10, 25} }

// The access shapes a hit cell can run.
const (
	// EvictAccessReadThrough is the shape of a cache in front of something
	// slower: a read, and on a miss a write of the key that missed. A key is
	// written once and read for the rest of its residency, which is the
	// shape that gives an admission filter the least to go on.
	EvictAccessReadThrough = "readthrough"
	// EvictAccessRewrite is the shape of a cache that is refreshed on every
	// access: a read, and then a write of the key whether it hit or missed.
	// Every access reaches an admission filter as a write, which is the shape
	// that gives it the most.
	EvictAccessRewrite = "rewrite"
)

// EvictValueLens returns the value lengths the cost-weighted trace assigns to
// its keys, smallest first. Every other trace writes one length, the second
// of these, which is the length the ratio sweeps write.
func EvictValueLens() []int { return []int{16, 64, 256, 1024} }

// EvictValueLenLabel renders the value lengths of the cost-weighted trace as
// a cell name carries them, as the range from the smallest to the largest.
func EvictValueLenLabel() string {
	lens := EvictValueLens()
	return strconv.Itoa(lens[0]) + "-" + strconv.Itoa(lens[len(lens)-1])
}

// EvictColumn is one store configuration the sweep ranks: an eviction policy
// and, optionally, an admission filter in front of it.
//
// The policies and the filters are ranked together and not as two sweeps,
// because a filter in front of one policy and another policy on its own are
// two ways of buying the same hit rate, and only a trace says which is worth
// what it keeps per entry.
type EvictColumn struct {
	// Policy is the eviction policy, from [memory.EvictionPolicies].
	Policy string
	// Filter is the admission filter, from [memory.AdmissionFilters], or
	// empty for none.
	Filter string
}

// EvictColumns returns every column the sweep runs: each policy the memory
// package accepts with no filter, and then with each filter the package
// accepts alongside that policy.
//
// Which pairs the package accepts is asked of [memory.Config.Validate] rather
// than written here, because the package refuses a filter beside the policy
// that never gives a slot up, and a list here would either repeat that rule
// or drift from it. The lists are read from the package for the reason the
// statistics sweep reads its shifts from it: a policy or a filter added there
// is swept here without anybody editing this file.
func EvictColumns() []EvictColumn {
	policies := memory.EvictionPolicies()
	filters := memory.AdmissionFilters()
	out := make([]EvictColumn, 0, len(policies)*(1+len(filters)))
	for _, policy := range policies {
		out = append(out, EvictColumn{Policy: policy})
		for _, filter := range filters {
			cfg := memory.Config{MaxEntries: 1, Eviction: policy, Admission: filter}
			if cfg.Validate(memory.EngineStriped) == nil {
				out = append(out, EvictColumn{Policy: policy, Filter: filter})
			}
		}
	}
	return out
}

// PolicyLabel renders the policy for a cell name.
func (c EvictColumn) PolicyLabel() string { return evictLabel(c.Policy) }

// FilterLabel renders the filter for a cell name, with "none" for no filter,
// so that the column without a filter has a name a table can print beside
// the columns with one.
func (c EvictColumn) FilterLabel() string { return evictLabel(c.Filter) }

// evictLabel renders an optional name, with "none" for the empty one.
func evictLabel(name string) string {
	if name == "" {
		return "none"
	}
	return name
}

// Accesses returns the access shapes a hit cell runs this column under.
//
// A column with a filter runs both shapes, because the filter counts writes
// and hears of reads only through a sample, so the two shapes give it
// different evidence and the design asks that both be priced. A column
// without a filter runs the read-through shape alone: a write of a key that
// is already resident updates the policy's cost for the entry and leaves its
// position alone, which is the contract every policy in memory/internal/evict
// keeps, so the rewrite shape would drive the policy through exactly the
// sequence the read-through shape does and print the same ratio under a
// second name. TestEvictRewriteChangesNothingWithoutAFilter in the cells
// package holds the policies to that.
func (c EvictColumn) Accesses() []string {
	if c.Filter == "" {
		return []string{EvictAccessReadThrough}
	}
	return []string{EvictAccessReadThrough, EvictAccessRewrite}
}

// EvictControlEngines returns the unbounded stores the cost cells run beside
// the bounded columns, by the names the engines package gives them.
//
// The shipped balanced store is the control the design names: the
// criterion allows the chosen policy a tenth of its throughput. The
// open-addressed table under read-write mutexes is the control that isolates
// the policy, because the bounded table is that table with a policy beside
// each shard, so the difference between the two rows is the policy and the
// bookkeeping around it and nothing else. Both are resolved through
// [ExpiryEngineOf], so the names here are the names the sweeps use.
func EvictControlEngines() []string { return []string{"balanced", "mem-swisslock"} }

// EvictBoundedEngine is the name the engines package gives the evicting
// table, and the name every bounded row here carries.
const EvictBoundedEngine = "mem-bounded"

// EvictParams describes one eviction cell.
//
// Every field that is set appears in the cell's name, for the reason [Params]
// gives. The fields are a union over the hit cells and the cost cells, and a
// cell leaves the ones it does not vary at their zero value so they do not
// appear.
type EvictParams struct {
	// Engine is the store, as the engines package names it: the bounded
	// table, or one of [EvictControlEngines].
	Engine string
	// Policy and Filter are the column, and are empty on a control.
	Policy string
	Filter string
	// Seed is what the column's policy and filter draw from, as
	// [memory.Config.EvictionSeed] takes it, and is zero on a control, which
	// has neither to seed.
	Seed uint64
	// Trace is the access pattern, from [EvictTraceNames].
	Trace string
	// Keys is the footprint: the distinct keys a pass wants back.
	Keys int
	// KeyLen is the length of a key in bytes.
	KeyLen int
	// ValueLen is the length of a value in bytes, on every trace but the
	// cost-weighted one, whose values are the lengths [EvictValueLens] names.
	ValueLen int
	// SizePct is the cache size as a percentage of the footprint, or zero
	// where the bound is not a percentage of it.
	SizePct int
	// Bound is the store's entry bound, or zero for an unbounded store.
	Bound int
	// Shards is the store's shard count, or zero for the store's default.
	Shards int
	// Access is the access shape, on a hit cell.
	Access string
	// Write names what a write cell's iteration does, or is empty.
	Write string
	// Parallel is the number of goroutines, or zero for a single one.
	Parallel int
}

// Name renders the parameters as a sub-benchmark path, in a fixed order so
// that benchstat can pair two runs of one cell.
func (p EvictParams) Name() string {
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
	add("policy", evictLabel(p.Policy))
	add("filter", evictLabel(p.Filter))
	// Always, with "none" on a control, for the reason the bound is always
	// printed: the elements after it have to sit at one depth on every row.
	add("seed", p.SeedLabel())
	if p.Trace != "" {
		add("trace", p.Trace)
	}
	if p.Write != "" {
		add("write", p.Write)
	}
	add("keys", compactCount(p.Keys))
	add("klen", strconv.Itoa(p.KeyLen))
	switch p.Trace {
	case EvictTraceCostWeighted:
		add("val", EvictValueLenLabel())
	default:
		add("val", strconv.Itoa(p.ValueLen))
	}
	if p.SizePct != 0 {
		add("size", strconv.Itoa(p.SizePct)+"pct")
	}
	// Always, with "none" for an unbounded store, because the bound is the
	// axis that separates a control from a column in every family, and a
	// suite that selects a family's rows by the element after it needs that
	// element at one depth on every row.
	add("bound", p.BoundLabel())
	if p.Shards != 0 {
		add("shards", strconv.Itoa(p.Shards))
	}
	if p.Access != "" {
		add("access", p.Access)
	}
	if p.Parallel > 0 {
		add("p", strconv.Itoa(p.Parallel))
	}
	return b.String()
}

// BoundLabel renders the bound for a cell name, with "none" for an unbounded
// store.
func (p EvictParams) BoundLabel() string {
	if p.Bound == 0 {
		return "none"
	}
	return compactCount(p.Bound)
}

// SeedLabel renders the seed for a cell name, in hexadecimal as the harness
// writes its own, with "none" for a store that has no policy to seed. It is
// printed so that a ratio in a table stands beside the seed that produced it,
// which is what the design asks of a seed.
func (p EvictParams) SeedLabel() string {
	if p.Seed == 0 {
		return "none"
	}
	return strconv.FormatUint(p.Seed, 16)
}

// Depth returns the depth of the named element in a cell's path, as go test
// counts depths when it splits a -bench pattern on slashes: the benchmark
// function is depth nought and the first element of [EvictParams.Name] is
// depth one. It is how a registration selects a family's rows by one element
// without writing the depth as a number that the name could drift from, and
// it reports an element the name of a cell built from p would not carry as an
// error, because a pattern at a depth the name does not have selects nothing.
func (p EvictParams) Depth(element string) (int, error) {
	for i, part := range strings.Split(p.Name(), "/") {
		if key, _, ok := strings.Cut(part, "="); ok && key == element {
			return i + 1, nil
		}
	}
	return 0, errors.New("harness: the cell name " + strconv.Quote(p.Name()) + " carries no element called " + strconv.Quote(element))
}

// EvictBoundFor returns the entry bound for a cache of the given percentage
// of a footprint. It is the one place that arithmetic lives, so that a cell's
// name and the store it builds cannot round it differently.
func EvictBoundFor(keys, sizePct int) int { return max(keys*sizePct/100, 1) }

// evictSlot is one access of a trace: a fixed key, or a slot of the rotating
// pool that a pass number resolves to a key.
type evictSlot struct {
	// key is the key index, when rot is negative.
	key int32
	// rot is the slot's position within a pass's share of the rotating pool,
	// or negative for a fixed key.
	rot int32
}

// EvictTrace is a precomputed access pattern over a footprint.
//
// A pass is [EvictTraceLen] accesses and repeats, except that the throwaway
// keys of the scan and one-hit traces advance through a pool with the pass
// number, so that the whole sequence repeats every [EvictRotations] passes.
// It is precomputed for the reason [Trace] is: a distribution sampled inside
// the timed region measures the sampler.
type EvictTrace struct {
	name      string
	footprint int
	bound     int
	slots     []evictSlot
	shift     uint
	// stream is which of streams sequences this is, as [EvictNewStreams]
	// numbers them; a trace built alone is stream nought of one.
	stream  int
	streams int
	// poolBase is the first key index of this stream's rotating pool, perPass
	// is how many pool keys one pass takes, and poolSize is perPass times
	// [EvictRotations]. All three are zero on a trace with no throwaway keys.
	poolBase int
	perPass  int
	poolSize int
	// class holds the value length class of every key of the cost-weighted
	// trace, as an index into [EvictValueLens], and is nil on every other.
	class []uint8
	// zipf is the sampler the popular keys were drawn from, kept so that the
	// check can compare what was drawn against what the distribution says.
	zipf evictZipf
	// churn is the drift per window of the churn trace, in keys, and the
	// number of accesses per window.
	churnStep   int
	churnWindow int
}

// EvictNewTrace builds the named trace over a footprint for a cache of the
// given bound. The bound is read by the loop trace alone, whose working set is
// sized from the cache it is meant to just exceed.
//
// What each trace is:
//
// zipf draws every access from Zipf [EvictZipfTheta] over the footprint, rank
// nought being key nought. It is the shape of production traffic and the
// baseline every other trace departs from.
//
// scanzipf is zipf with a sequential pass over half a footprint of throwaway
// keys starting a quarter of the way through every pass. The scan keys are
// never asked for again, and there are more of them than the largest cache the
// sweep runs, so a policy that admits on one sighting is emptied by it. This
// is the pattern that destroys a naive LRU.
//
// loop walks a working set of nine eighths of the bound in order, over and
// over. A policy that discards the oldest entry discards the one that is
// about to be asked for, on every access, and holds nothing; a policy that
// keeps a fixed subset keeps its share. This is the pattern that destroys a
// naive FIFO. The other keys of the footprint are never touched.
//
// onehit is zipf with every other access a throwaway key that is never asked
// for again, which is what the long tail of a real trace looks like. Each
// one-hit key a policy admits displaces a resident it would have hit.
//
// churn is zipf whose ranks move: every sixteenth of a pass the whole
// distribution shifts a sixteenth of the footprint along the key space, so
// the keys that were hottest are now warm and cold keys are hot. A policy
// that ranks on how often a key has been seen keeps yesterday's hot set; a
// policy that ranks on recency follows the shift.
//
// costweighted is zipf with a value length per key from [EvictValueLens], the
// popular keys mostly small and the rare keys mostly large. The cell reports
// the ratio weighted by those lengths beside the plain one, because a hit on
// a large value saved more than a hit on a small one. No policy in the tree
// receives a cost other than one for an entry, so what this row ranks is what
// an entry-count bound is worth on a byte-weighted question.
//
// Every trace is seeded from [Seed] and the trace's own index, so two traces
// draw different sequences and one trace draws the same sequence every time.
// It is stream nought of one, as [EvictNewStreams] numbers them.
func EvictNewTrace(name string, footprint, bound int) (*EvictTrace, error) {
	streams, err := EvictNewStreams(name, footprint, bound, 1)
	if err != nil {
		return nil, err
	}
	return streams[0], nil
}

// EvictNewStreams builds n streams of the named trace, one for each goroutine
// of a parallel cell.
//
// A stream is a trace of the same shape drawn independently: the same
// distribution over the same footprint on the same schedule, from a generator
// salted with the stream's number beside [Seed]. Sixteen goroutines walking
// one trace a fixed stride apart give every key sixteen readers within a
// stride of one another, which is a locality no distribution has and which a
// bounded store scores as hits; the aggregate of sixteen streams
// has the distribution's locality and nothing else. Stream nought is unsalted
// and is the trace [EvictNewTrace] builds, so a cell on one goroutine and the
// first goroutine of a parallel cell walk one sequence.
//
// A trace with throwaway keys gives each stream a pool of its own above the
// footprint, because a throwaway key is one seen once and a pool shared
// between streams would be seen once by each; [EvictTrace.Distinct] counts
// every stream's pool, so a cell that builds keys for one stream holds every
// key any stream can produce. The loop trace draws nothing, so a second
// stream of it would be the first again, and it is refused above one stream:
// sixteen goroutines walking one loop is not the pattern that trace is for.
//
// The sampler is built once and shared, because building it is a pass of
// powers over the footprint and every stream draws from one distribution.
func EvictNewStreams(name string, footprint, bound, n int) ([]*EvictTrace, error) {
	index := slices.Index(EvictTraceNames(), name)
	if index < 0 {
		return nil, errors.New("harness: no eviction trace called " + strconv.Quote(name))
	}
	if footprint < 16 {
		return nil, fmt.Errorf("harness: a footprint of %d keys is too small for a trace", footprint)
	}
	if n < 1 {
		return nil, fmt.Errorf("harness: a trace has at least one stream, not %d", n)
	}
	if n > 1 && name == EvictTraceLoop {
		return nil, fmt.Errorf("harness: the %s trace draws nothing, so a second stream of it would be the first again; it has one stream, not %d", name, n)
	}
	zipf := newEvictZipf(footprint, EvictZipfTheta)
	out := make([]*EvictTrace, n)
	for s := range n {
		t, err := newEvictTrace(name, index, footprint, bound, s, n, zipf)
		if err != nil {
			return nil, err
		}
		out[s] = t
	}
	return out, nil
}

// evictStreamSalt is what separates one stream's generator from the next.
// Stream nought is unsalted, so that a trace built alone is the first stream
// of a parallel cell's; the multiplier is the one the splitmix generators use
// to spread consecutive integers across the word.
func evictStreamSalt(stream int) uint64 { return uint64(stream) * 0x9E3779B97F4A7C15 }

// newEvictTrace builds one stream of a trace over a shared sampler; what each
// trace is, [EvictNewTrace] describes.
func newEvictTrace(name string, index, footprint, bound, stream, streams int, zipf evictZipf) (*EvictTrace, error) {
	t := &EvictTrace{
		name:      name,
		footprint: footprint,
		bound:     bound,
		slots:     make([]evictSlot, EvictTraceLen),
		stream:    stream,
		streams:   streams,
		zipf:      zipf,
	}
	t.shift = uint(bits.TrailingZeros(EvictTraceLen))
	r := rand.New(rand.NewPCG(Seed^evictStreamSalt(stream), uint64(footprint)<<8|uint64(index)))

	switch name {
	case EvictTraceZipf:
		t.fillZipf(r, 0, EvictTraceLen, 0)
	case EvictTraceScanZipf:
		scan := footprint / 2
		start := EvictTraceLen / 4
		t.rotating(footprint, scan)
		t.fillZipf(r, 0, start, 0)
		for j := range scan {
			t.slots[start+j] = evictSlot{key: -1, rot: int32(j)}
		}
		t.fillZipf(r, start+scan, EvictTraceLen, 0)
	case EvictTraceLoop:
		if bound <= 0 {
			return nil, errors.New("harness: the loop trace needs the bound of the cache it just exceeds")
		}
		set := max(bound+bound/8, bound+1)
		for i := range t.slots {
			t.slots[i] = evictSlot{key: int32(i % set), rot: -1}
		}
	case EvictTraceOneHit:
		t.rotating(footprint, EvictTraceLen/2)
		for i := range t.slots {
			if i%2 == 1 {
				t.slots[i] = evictSlot{key: -1, rot: int32(i / 2)}
				continue
			}
			t.slots[i] = evictSlot{key: int32(t.zipf.rank(r.Float64())), rot: -1}
		}
	case EvictTraceChurn:
		const windows = 16
		t.churnWindow = EvictTraceLen / windows
		t.churnStep = max(footprint/windows, 1)
		for w := range windows {
			t.fillZipf(r, w*t.churnWindow, (w+1)*t.churnWindow, w*t.churnStep)
		}
	case EvictTraceCostWeighted:
		t.fillZipf(r, 0, EvictTraceLen, 0)
		t.class = make([]uint8, footprint)
		classes := len(EvictValueLens())
		for k := range t.class {
			// Half the draw is the key's rank and half is chance, so that the
			// popular keys are mostly small and the rare keys mostly large
			// while every class occurs at every rank.
			pos := (r.Float64() + float64(k)/float64(footprint)) / 2
			t.class[k] = uint8(min(int(pos*float64(classes)), classes-1))
		}
	}
	return t, nil
}

// rotating gives the trace a pool of throwaway keys above the footprint, of
// which each pass takes perPass. The pools of a trace's streams sit one after
// another above the footprint, this stream's at its number.
func (t *EvictTrace) rotating(base, perPass int) {
	t.perPass = perPass
	t.poolSize = perPass * EvictRotations
	t.poolBase = base + t.stream*t.poolSize
}

// fillZipf fills the slots from lo to hi with keys drawn from the Zipf
// sampler, each rank shifted along the key space by drift.
func (t *EvictTrace) fillZipf(r *rand.Rand, lo, hi, drift int) {
	for i := lo; i < hi; i++ {
		t.slots[i] = evictSlot{key: int32((t.zipf.rank(r.Float64()) + drift) % t.footprint), rot: -1}
	}
}

// Name returns the trace's name.
func (t *EvictTrace) Name() string { return t.name }

// Len returns the length of one pass.
func (t *EvictTrace) Len() int { return len(t.slots) }

// Footprint returns the number of keys a pass wants back, which is what the
// cache sizes are percentages of. The throwaway keys are above it.
func (t *EvictTrace) Footprint() int { return t.footprint }

// Distinct returns how many key indices the trace and every other stream of it
// can produce over their whole period, which is the number of keys a cell has
// to build: the footprint, and every stream's rotating pool above it.
func (t *EvictTrace) Distinct() int { return t.footprint + t.streams*t.poolSize }

// Stream returns which stream of how many this trace is, as [EvictNewStreams]
// numbers them.
func (t *EvictTrace) Stream() (stream, streams int) { return t.stream, t.streams }

// Rotates reports whether the trace draws throwaway keys from a pool, and so
// has a wall at [EvictHitWall] that a cell's loop must not reach. The traces
// without a pool repeat exactly every pass and have no wall.
func (t *EvictTrace) Rotates() bool { return t.poolSize > 0 }

// At returns the key index for access i. Beyond one pass the fixed keys
// repeat and the throwaway keys advance through the pool.
func (t *EvictTrace) At(i int) int {
	s := t.slots[i&(len(t.slots)-1)]
	if s.rot < 0 {
		return int(s.key)
	}
	pass := (i >> t.shift) % EvictRotations
	return t.poolBase + pass*t.perPass + int(s.rot)
}

// ValueClass returns the index into [EvictValueLens] of the value length key
// k carries: its own class on the cost-weighted trace, and the class of the
// length every other trace writes otherwise.
func (t *EvictTrace) ValueClass(k int) int {
	if t.class != nil && k < len(t.class) {
		return int(t.class[k])
	}
	return 1
}

// Cost returns what a hit on key k is worth, which is the length of its value.
func (t *EvictTrace) Cost(k int) int { return EvictValueLens()[t.ValueClass(k)] }

// Check measures the sequence the trace built and reports the first way it
// fails to be the pattern its name claims.
//
// It is a measurement of the trace and not of any store, so it is the same on
// every machine, and every cell runs it before it warms a store, inside the
// setup that [Setup] holds to the budget: a pass of the slots and, for the
// traces with a pool, a pass of every rotation. What it holds each trace to
// is stated beside the check.
func (t *EvictTrace) Check() error {
	if len(t.slots) != EvictTraceLen {
		return fmt.Errorf("harness: the %s trace has %d slots and a pass is %d", t.name, len(t.slots), EvictTraceLen)
	}
	for i := range t.slots {
		if k := t.At(i); k < 0 || k >= t.Distinct() {
			return fmt.Errorf("harness: the %s trace produces key %d at %d, outside its %d keys", t.name, k, i, t.Distinct())
		}
	}
	switch t.name {
	case EvictTraceZipf:
		return t.checkZipf(0, EvictTraceLen)
	case EvictTraceScanZipf:
		return t.checkScan()
	case EvictTraceLoop:
		return t.checkLoop()
	case EvictTraceOneHit:
		return t.checkOneHit()
	case EvictTraceChurn:
		return t.checkChurn()
	case EvictTraceCostWeighted:
		return t.checkCostWeighted()
	}
	return errors.New("harness: no check for the trace called " + strconv.Quote(t.name))
}

// checkZipf holds the fixed keys in a range of slots to the distribution they
// were drawn from: the most popular key is key nought and its share is within
// a tenth of what the distribution gives it, the hundred most popular keys
// hold the share the distribution gives them within a twentieth, and no key
// of the range is a throwaway.
//
// The tolerances are set against the sample size. Key nought is one access in
// ten at this exponent over this footprint, so a range of the whole pass
// draws it thousands of times and its share is known to a fraction of a
// point; a tenth is many times that, so a trace that fails here was not drawn
// from the distribution rather than drawn unluckily.
func (t *EvictTrace) checkZipf(lo, hi int) error {
	counts := make([]int, t.footprint)
	n := 0
	for i := lo; i < hi; i++ {
		s := t.slots[i]
		if s.rot >= 0 {
			return fmt.Errorf("harness: the %s trace has a throwaway key at %d, inside its popular range", t.name, i)
		}
		counts[s.key]++
		n++
	}
	if n == 0 {
		return fmt.Errorf("harness: the %s trace has no popular range", t.name)
	}
	top := 0
	for k, c := range counts {
		if c > counts[top] {
			top = k
		}
	}
	if top != 0 {
		return fmt.Errorf("harness: the %s trace's most popular key is %d and rank nought should be key nought", t.name, top)
	}
	share := float64(counts[0]) / float64(n)
	if want := t.zipf.share(0); math.Abs(share-want) > want/10 {
		return fmt.Errorf("harness: the %s trace gives key nought %.4f of its accesses and the distribution gives it %.4f", t.name, share, want)
	}
	head := 0
	for _, c := range counts[:min(100, len(counts))] {
		head += c
	}
	headShare := float64(head) / float64(n)
	if want := t.zipf.share(min(100, len(counts)) - 1); math.Abs(headShare-want) > want/20 {
		return fmt.Errorf("harness: the %s trace gives its hundred most popular keys %.4f of its accesses and the distribution gives them %.4f", t.name, headShare, want)
	}
	return nil
}

// checkRotation holds the throwaway keys to their pool: over every rotation,
// no throwaway key is produced twice, every one is inside this stream's own
// pool above the footprint, and each pass takes exactly its share.
//
// The pool is walked with a slice indexed by position in the pool rather than
// a map keyed by index, because the check runs inside every hit cell's setup
// and the one-hit trace's pool is over a million keys: the slice is one
// allocation of four bytes a key, each written once, where a map of that
// many entries is a hash, a probe and a bucket for every one of them.
func (t *EvictTrace) checkRotation() error {
	// Each position holds the pass that took it plus one, so that zero means
	// never taken.
	seen := make([]int32, t.poolSize)
	for pass := range EvictRotations {
		took := 0
		for i := range t.slots {
			if t.slots[i].rot < 0 {
				continue
			}
			k := t.At(pass*EvictTraceLen + i)
			if k < t.footprint {
				return fmt.Errorf("harness: the %s trace's throwaway key %d is inside the footprint", t.name, k)
			}
			if k < t.poolBase || k >= t.poolBase+t.poolSize {
				return fmt.Errorf("harness: the %s trace's throwaway key %d is outside the pool of stream %d, which is %d to %d", t.name, k, t.stream, t.poolBase, t.poolBase+t.poolSize-1)
			}
			if at := seen[k-t.poolBase]; at != 0 {
				return fmt.Errorf("harness: the %s trace asks for throwaway key %d in pass %d and again in pass %d", t.name, k, at-1, pass)
			}
			seen[k-t.poolBase] = int32(pass + 1)
			took++
		}
		if took != t.perPass {
			return fmt.Errorf("harness: pass %d of the %s trace takes %d throwaway keys and each pass should take %d", pass, t.name, took, t.perPass)
		}
	}
	used := 0
	for _, at := range seen {
		if at != 0 {
			used++
		}
	}
	if used != t.poolSize {
		return fmt.Errorf("harness: the %s trace uses %d throwaway keys of a pool of %d", t.name, used, t.poolSize)
	}
	return nil
}

// checkScan holds the scan trace to one contiguous run of throwaway keys of
// half a footprint, longer than the largest cache the sweep runs, walked in
// order, with the popular keys drawn from the distribution on either side.
func (t *EvictTrace) checkScan() error {
	start, end := -1, -1
	for i, s := range t.slots {
		if s.rot < 0 {
			continue
		}
		switch {
		case start < 0:
			start = i
		default:
			if i != end {
				return fmt.Errorf("harness: the %s trace's scan is not contiguous: it breaks at %d", t.name, i)
			}
		}
		if int(s.rot) != i-start {
			return fmt.Errorf("harness: the %s trace's scan is not sequential at %d", t.name, i)
		}
		end = i + 1
	}
	if start < 0 {
		return fmt.Errorf("harness: the %s trace has no scan", t.name)
	}
	if got := end - start; got != t.footprint/2 || got != t.perPass {
		return fmt.Errorf("harness: the %s trace's scan is %d keys long and should be half the footprint, %d", t.name, got, t.footprint/2)
	}
	largest := EvictBoundFor(t.footprint, slices.Max(EvictSizes()))
	if t.perPass <= largest {
		return fmt.Errorf("harness: the %s trace's scan of %d keys does not exceed the largest cache the sweep runs, %d", t.name, t.perPass, largest)
	}
	if err := t.checkRotation(); err != nil {
		return err
	}
	if err := t.checkZipf(0, start); err != nil {
		return err
	}
	return t.checkZipf(end, EvictTraceLen)
}

// checkLoop holds the loop trace to a working set of nine eighths of the
// bound, every key of it walked in order and each visited the same number of
// times to within one, and nothing outside it touched.
func (t *EvictTrace) checkLoop() error {
	set := max(t.bound+t.bound/8, t.bound+1)
	if set <= t.bound {
		return fmt.Errorf("harness: the %s trace's working set of %d does not exceed the bound of %d", t.name, set, t.bound)
	}
	counts := make(map[int]int, set)
	prev := -1
	for i := range t.slots {
		k := t.At(i)
		if k >= set {
			return fmt.Errorf("harness: the %s trace touches key %d outside its working set of %d", t.name, k, set)
		}
		if prev >= 0 && k != (prev+1)%set {
			return fmt.Errorf("harness: the %s trace is not sequential at %d", t.name, i)
		}
		prev = k
		counts[k]++
	}
	if len(counts) != set {
		return fmt.Errorf("harness: the %s trace touches %d keys of a working set of %d", t.name, len(counts), set)
	}
	lo, hi := EvictTraceLen/set, EvictTraceLen/set+1
	for k, c := range counts {
		if c < lo || c > hi {
			return fmt.Errorf("harness: the %s trace visits key %d %d times and every key should be visited %d or %d", t.name, k, c, lo, hi)
		}
	}
	return nil
}

// checkOneHit holds the one-hit trace to a throwaway key at every other
// access, never repeated across the rotations, with the popular keys at the
// accesses between drawn from the distribution.
func (t *EvictTrace) checkOneHit() error {
	popular := make([]evictSlot, 0, EvictTraceLen/2)
	for i, s := range t.slots {
		if (s.rot >= 0) != (i%2 == 1) {
			return fmt.Errorf("harness: the %s trace has the wrong kind of access at %d", t.name, i)
		}
		if s.rot < 0 {
			popular = append(popular, s)
		}
	}
	if err := t.checkRotation(); err != nil {
		return err
	}
	// The popular accesses are checked as a trace of their own, so that the
	// share arithmetic sees the same sample size a whole pass gives it.
	head := &EvictTrace{name: t.name, footprint: t.footprint, slots: popular, zipf: t.zipf}
	return head.checkZipf(0, len(popular))
}

// checkChurn holds the churn trace to a hot set that moves: within every
// window the most popular key is rank nought shifted by that window's drift,
// so the modal key of each window is the modal key of the first shifted by
// the step, and the drift returns to nought after one pass.
func (t *EvictTrace) checkChurn() error {
	if t.churnWindow == 0 || t.churnStep == 0 {
		return fmt.Errorf("harness: the %s trace has no windows", t.name)
	}
	windows := EvictTraceLen / t.churnWindow
	if (windows*t.churnStep)%t.footprint != 0 {
		return fmt.Errorf("harness: the %s trace drifts %d keys over a pass and does not return to where it began", t.name, windows*t.churnStep)
	}
	for w := range windows {
		counts := make(map[int]int, t.footprint)
		for i := w * t.churnWindow; i < (w+1)*t.churnWindow; i++ {
			counts[t.At(i)]++
		}
		modal, best := -1, 0
		for k, c := range counts {
			if c > best {
				modal, best = k, c
			}
		}
		if want := (w * t.churnStep) % t.footprint; modal != want {
			return fmt.Errorf("harness: window %d of the %s trace is hottest at key %d and the drift puts rank nought at %d", w, t.name, modal, want)
		}
	}
	return nil
}

// checkCostWeighted holds the cost-weighted trace to the distribution and to
// its costs: every value length occurs, and the popular keys are cheaper on
// average than the rare ones.
func (t *EvictTrace) checkCostWeighted() error {
	if err := t.checkZipf(0, EvictTraceLen); err != nil {
		return err
	}
	if len(t.class) != t.footprint {
		return fmt.Errorf("harness: the %s trace has costs for %d of %d keys", t.name, len(t.class), t.footprint)
	}
	seen := make([]int, len(EvictValueLens()))
	for _, c := range t.class {
		seen[c]++
	}
	for class, n := range seen {
		if n == 0 {
			return fmt.Errorf("harness: no key of the %s trace has a value of %d bytes", t.name, EvictValueLens()[class])
		}
	}
	mean := func(lo, hi int) float64 {
		sum := 0
		for k := lo; k < hi; k++ {
			sum += t.Cost(k)
		}
		return float64(sum) / float64(hi-lo)
	}
	if head, tail := mean(0, 100), mean(t.footprint/2, t.footprint); head >= tail {
		return fmt.Errorf("harness: the %s trace's popular keys average %.0f bytes and its rare keys %.0f, and the popular ones should be the cheaper", t.name, head, tail)
	}
	return nil
}

// evictZipf samples ranks from a Zipf distribution with an exponent below
// one, which the standard library's generator refuses, by binary search over
// the cumulative distribution.
type evictZipf struct {
	cum []float64
}

// newEvictZipf builds the sampler over n ranks.
func newEvictZipf(n int, theta float64) evictZipf {
	cum := make([]float64, n)
	sum := 0.0
	for i := range n {
		sum += 1 / math.Pow(float64(i+1), theta)
		cum[i] = sum
	}
	for i := range cum {
		cum[i] /= sum
	}
	return evictZipf{cum: cum}
}

// rank returns the rank a uniform draw in [0, 1) falls on.
func (z evictZipf) rank(u float64) int {
	i, _ := slices.BinarySearch(z.cum, u)
	return min(i, len(z.cum)-1)
}

// share returns the probability mass of ranks nought to k inclusive.
func (z evictZipf) share(k int) float64 { return z.cum[k] }
