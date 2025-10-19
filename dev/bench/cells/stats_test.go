package cells

// This file holds the cells for two decisions about the memory engines that are
// not about which table to use: what counting a read costs (B-MEM-04, decision
// point 17) and what the unsafe build buys (B-MEM-05, criterion 1).
//
// Every package-level identifier here begins with "stats", which is this file's
// group key. The key keeps two files adding to this package from colliding; it
// is not a claim that every cell here is about statistics, and the unsafe build
// cell in particular is not.
//
// Both cells build their stores through the public constructors rather than
// through [engines.Factory], because a factory builds one fixed configuration
// and these cells exist to vary it: the statistics mode on one, and the read
// path on the other. The statistics cell also runs the two stores of
// memory/generic, which no factory builds, because they take the same field
// and build the same counters for the same mode, and a caller running one
// workload through both front ends expects one mode to cost one thing. The
// names the cells use for the byte engines are the names the sweeps use, the
// generic stores carry a prefix of this file's own, and
// TestStatsCellsNameTheEnginesTheTablesName holds all of it together.
//
// Both cells run at ten thousand keys rather than the hundred thousand of the
// headline shape, and populate the byte stores in atomic batches rather than
// one key at a time. The sweeps populate one key at a time, and on a
// copy-on-write engine every one of those writes clones the shard it lands in,
// so the copying grows with the square of the keys per shard. An atomic batch
// clones each shard it touches once, however many keys land in it, but the
// store resolves a key written twice in one batch by comparing it with every
// earlier key in the batch, so a batch costs comparisons that grow with the
// square of its size. Between the two there is no way through the public
// surface to populate a copy-on-write engine with a hundred thousand keys in a
// time the setup guard allows, let alone the several times the iteration ramp
// repeats a parallel cell's setup, and at ten thousand keys there is: batches
// sized as [statsPopulateBatch] says keep both the copying and the comparing
// small. The generic stores have no batch and are populated one write at a
// time. On the balanced store that is one locked insert per key and the
// population is a small part of its setup; on the read-mostly store every
// write clones the shard it lands in, so the population costs entry copies
// that grow with the square of the keys per shard, and it is most of that
// store's setup and the largest setup in the sweep. Both fit the guard at this
// key count with room, and the guard reports what each cost beside the row.
//
// The statistics sweep runs four columns per store and hit rate rather than
// three, because criterion 11 names the sampled candidate as a range,
// one read in a hundred and twenty-eight to one in two hundred and fifty-six,
// and a sweep that ran the package default alone would have been deciding a
// range from one end of it. The two ends are the two shifts
// [memory.StatsSampleShifts] returns, each a column of its own whose name
// carries the factor, and the sweep reads the range from the package so that a
// third point added there is run here without anybody editing this file.
//
// The decisions these cells inform are made within a row, one column against
// another or one build against the other on the same store populated the same
// way, so how the store was filled is not part of either comparison. The key
// count is, in one direction: a read at this size finds its key nearer the
// processor than a read at the headline count, so anything these cells show
// as a fraction of a read, the cost of counting it or the allocation the
// unsafe build removes from it, is larger here than it would be there. The
// registrations say what that does to each decision.

import (
	"context"
	"fmt"
	"maps"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
)

// statsProcessors is how many processors the parallel cells run on. It is the
// campaign's cap rather than a number of this suite's own: the design
// asked for thirty-two, and the owner of this repository bounds every
// benchmark at sixteen so that a run on a shared machine leaves the rest of it
// to whoever else is on it. The cell name carries the value so a row is
// attributable whatever the cap is when it runs.
const statsProcessors = harness.MaxProcs

// statsPopulateBatch is how many keys one atomic batch writes while a byte
// store is being populated.
//
// A population of K keys in batches of B costs about K times B over two of
// the comparisons the store makes to find a key written twice in one batch,
// and on a copy-on-write engine about K squared over twice B entry copies for
// the clones, so a larger batch buys fewer copies with more comparisons. At
// the ten thousand keys these cells run, this size puts both in the low
// hundreds of thousands, and a whole population is then a few dozen batches
// each of which an engine that merges an overlay or collapses a chain at a
// threshold can cross, as it would under the sweeps' one-at-a-time writes,
// rather than arriving at the timed loop with every key in its first layer.
const statsPopulateBatch = 256

// statsHitCheckReads is how many reads a parallel cell must have performed
// before the hit ratio it delivered is checked against the one in its name.
//
// Every goroutine walks its own contiguous range of the miss rule, so each is
// at most one period of it away from the named rate, and the sum over
// [statsProcessors] goroutines is within a fraction of a point once the reads
// number in the hundreds of thousands. Below that the check would fail a short
// ramp step for being short, which is not what it exists to catch.
const statsHitCheckReads = 100_000

// statsHitTolerance is how far, in percentage points, a cell's delivered hit
// ratio may sit from the one in its name once it has performed
// [statsHitCheckReads] reads. Half a point is several times what the
// goroutines' partial periods can produce, which is five misses per goroutine
// over a hundred thousand reads, and well below the one point the statistics mode judges
// a mode's accuracy by, so a cell that fails here is misnamed rather than
// noisy.
const statsHitTolerance = 0.5

// statsSampledCheckReads is how many reads a sampled cell must have performed
// before the estimate its store reports is compared with the truth at all.
//
// A sampled store counts one read in a power of two, and the sweep runs both
// ends of the range criterion 11 names, so a million reads is about eight
// thousand counted ones at the dense end and four thousand at the sparse end,
// and the standard error of a hit ratio estimated from either is a fraction of
// a point at the rates this file sweeps. Below a million the estimate is too
// coarse to say anything about, and the ramp's early steps are all below it.
const statsSampledCheckReads = 1_000_000

// statsSampledTolerance is how far, in percentage points, a sampled store's
// estimate may sit from the truth once the cell has performed
// [statsSampledCheckReads] reads.
//
// Three points is twelve standard errors at the dense end of the range and
// still eight at the sparse end, so a cell that fails it has a store counting
// the wrong thing rather than an estimate that came out unlucky. It is not the
// criterion. the statistics mode asks for one point over a soak, and one point over one
// two hundred millisecond sample would fail cells for being short; the
// registration says where the soak is.
const statsSampledTolerance = 3.0

// statsKeys is the key count both cells run at, for the reason the file
// comment gives. It is the smaller of the two counts the ratio sweeps run, so
// every byte engine has a row at it there too.
const statsKeys = 10_000

// statsGenericPrefix begins the name of every generic store the statistics
// cell sweeps. No sweep in the engines package names a generic store, so the
// prefix is this file's own, and TestStatsCellsNameTheEnginesTheTablesName
// holds it apart from the names that package does use.
const statsGenericPrefix = "generic-"

// statsCounted is what the statistics cell drives: the read it times, the
// write its ratio interleaves, the counters it checks, and Close. It is the
// shape a byte store already has, and [statsGenericStore] gives a generic
// store the same one.
type statsCounted interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Set(ctx context.Context, key string, value []byte) error
	Stats() iqkvs.Stats
	Close() error
}

// statsStore is what the unsafe build cell needs from a byte store: the reads
// and writes every store has, the batch write population uses, the counters,
// and the two reads that do not copy, which are where the unsafe build can
// show a difference.
type statsStore interface {
	iqkvs.ManagedStore
	iqkvs.AtomicBatcher
	iqkvs.Statser
	iqkvs.ImmutableReader
	iqkvs.Viewer
}

// statsGenericStore puts a generic store behind the calls the statistics cell
// makes, which are the byte store's: a context it does not take, and an error
// its reads never return.
//
// The adapter is one call on top of the store's own, and it is the same call
// in every mode, so the comparison a row makes, one mode against another on
// this store, does not see it. A comparison across rows would, and the
// registration says that is not one these cells support: a generic figure
// carries this call and a byte figure does not, and the two stores differ in
// far more than that, beginning with the copy a byte read makes and a generic
// read of a slice does not.
type statsGenericStore struct {
	s interface {
		generic.Store[string, []byte]
		iqkvs.Statser
		Descriptor() generic.Descriptor
	}
}

func (g *statsGenericStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	v, ok := g.s.Get(key)
	return v, ok, nil
}

func (g *statsGenericStore) Set(_ context.Context, key string, value []byte) error {
	return g.s.Set(key, value)
}

func (g *statsGenericStore) Stats() iqkvs.Stats { return g.s.Stats() }

func (g *statsGenericStore) Close() error { return g.s.Close() }

// statsEngine is one store the statistics cell sweeps: the name its rows carry
// and how to build it at a point of the sweep at a size.
type statsEngine struct {
	name string
	new  func(point statsPoint, expected int) statsCounted
}

// statsPoint is one column of the statistics sweep: a mode, and for the
// sampled mode the shift that sets how sparse the sample is, which is zero
// for the modes that do not sample because the store refuses a shift beside
// them.
//
// It is a pair rather than a mode because the sampled candidate is a range
// and the sweep has to run both ends of it under names that say which end;
// a column named for the mode alone would have been whichever end the
// package defaults to, unsaid.
type statsPoint struct {
	mode  memory.StatsMode
	shift int
}

// name returns the column's element of a cell's path: the mode, and for a
// sampled column the factor after it as an element of its own, so that the
// two sampled columns sit beside each other in a table under the mode they
// share and are told apart by the factor.
//
// The factor rather than the shift, because the factor is the number the
// decision names and the number a reader of the descriptor's note sees; the
// shift is how the option is set.
func (p statsPoint) name() string {
	s := "stats=" + p.mode.String()
	if p.mode == memory.StatsSampled {
		s += "/sample=" + strconv.Itoa(p.factor())
	}
	return s
}

// factor returns how many reads one counted read stands for at this column,
// which is one for the modes that do not sample.
func (p statsPoint) factor() int { return 1 << p.shift }

// config returns the configuration fields the column sets on a store, which
// are the mode and the shift and nothing else, so that the only thing varying
// between two columns of one row is the column.
func (p statsPoint) config(expected int) memory.Config {
	return memory.Config{ExpectedEntries: expected, Stats: p.mode, StatsSampleShift: p.shift}
}

// statsPoints returns the columns the sweep runs, in the order the
// registration lists them: nothing counted, then one read in a power of two at
// each shift the memory package accepts from the dense end to the sparse one,
// then every read.
//
// The shifts are read from [memory.StatsSampleShifts] rather than written
// here, so that the sweep runs the range the package accepts and not a copy
// of it; the registration reads the same list for its count.
// TestStatsSweepCoversEveryModeTheStoreAccepts fails the day the memory
// package accepts a mode or a shift this list does not run, so the sweep
// cannot quietly measure some of the columns under a suite that claims to
// decide between them, which is what it did while the sampled mode was not
// selectable and again while its shift was not.
func statsPoints() []statsPoint {
	shifts := memory.StatsSampleShifts()
	out := make([]statsPoint, 0, len(shifts)+2)
	out = append(out, statsPoint{mode: memory.StatsOff})
	for _, shift := range shifts {
		out = append(out, statsPoint{mode: memory.StatsSampled, shift: shift})
	}
	return append(out, statsPoint{mode: memory.StatsExact})
}

// statsHitRates returns the hit rates the statistics cell sweeps.
//
// A cell at a hundred per cent hits cannot tell an accurate hit ratio from a
// lucky one, because every mode that counts anything reports a hundred. The
// second rate is what gives the stathit% metric something to be wrong about:
// a mode that is fast because it counts the wrong thing shows up there, in one
// row, beside the throughput it bought.
func statsHitRates() []int { return []int{100, 95} }

// statsAPIs returns the read tiers the unsafe build cell measures, in the order
// of how much each copies.
//
// The portable read copies the value out by contract and never touches the
// unsafe package, so its row is the control: it is the read every other table
// measures, and a build tag that changed it would be changing something other
// than the conversion it exists for. The string read returns the stored value
// without copying it, so on an engine that keeps its values in an arena it is
// where the unsafe build removes the last allocation a read makes, and on
// every other engine it is the row that shows the two builds do not differ.
// The borrowed read goes through the conversion on every engine, so it is
// where the unsafe build shows a difference everywhere.
func statsAPIs() []string { return []string{"portable", "string", "view"} }

// statsKinds returns the byte engine kinds both cells sweep.
//
// The default kind is left out because it is one of the named kinds under
// another name, and a second column of the same numbers would invite a reader
// to look for a difference. The bounded kind is left out because it cannot be
// built without an eviction policy and a bound, both of which the engines
// package fixes in constants of its own and neither of which this file should
// restate; its read path is the same store code as every other kind's, so the
// statistics decision it needs is made by the kind it wraps.
//
// The single-map kind is included. It copies the whole store on every write,
// which is why the sweeps measure it only at their smaller key count, and
// these cells run at that count and populate in batches that clone it once
// per batch, so a row for it is a row like any other.
func statsKinds() []memory.EngineKind {
	all := memory.EngineKinds()
	out := make([]memory.EngineKind, 0, len(all))
	for _, kind := range all {
		if kind == memory.EngineDefault || kind == memory.EngineBounded {
			continue
		}
		out = append(out, kind)
	}
	return out
}

// statsEngineName returns the name the sweeps give a byte engine kind, so that
// a row from these cells lines up with the same engine's row everywhere else.
//
// The two role defaults keep the names the recorded results already use, for
// the reason the engines package gives: renaming them would orphan every
// number recorded before today.
func statsEngineName(kind memory.EngineKind) string {
	switch kind {
	case memory.EngineCOW:
		return "readmostly"
	case memory.EngineStriped:
		return "balanced"
	default:
		return "mem-" + kind.String()
	}
}

// statsModeEngines returns every store the statistics cell sweeps: the byte
// engines [statsKinds] names, under the sweeps' names for them, and then the
// two generic stores under names of this file's own.
//
// The generic stores are here because [memory.Config.Stats] is their field
// too, and they build the same counters for the same mode as the byte stores
// do; a default chosen for a mode has to hold on the read path of every store
// that honours the field, and theirs is a different read path, one map lookup
// with no copy out, on which counting is a larger fraction of the whole.
func statsModeEngines() []statsEngine {
	out := make([]statsEngine, 0, len(statsKinds())+2)
	for _, kind := range statsKinds() {
		out = append(out, statsEngine{
			name: statsEngineName(kind),
			new: func(point statsPoint, expected int) statsCounted {
				return statsNewStore(kind, point, expected)
			},
		})
	}
	return append(out,
		statsEngine{
			name: statsGenericPrefix + "readmostly",
			new: func(point statsPoint, expected int) statsCounted {
				return &statsGenericStore{s: generic.NewReadMostly[string, []byte](statsGenericConfig(point, expected))}
			},
		},
		statsEngine{
			name: statsGenericPrefix + "balanced",
			new: func(point statsPoint, expected int) statsCounted {
				return &statsGenericStore{s: generic.NewBalanced[string, []byte](statsGenericConfig(point, expected))}
			},
		},
	)
}

// statsGenericConfig is the configuration a generic store is built with: the
// column and the size, and nothing else, so that the only thing varying
// between two generic rows is the column.
func statsGenericConfig(point statsPoint, expected int) generic.Config[[]byte] {
	return generic.Config[[]byte]{Memory: point.config(expected)}
}

// statsModeParams returns the parameters of one statistics cell, and is the
// one place they are written so that the enumeration a test counts and the
// cell a run executes cannot differ. The column is not among them, because
// [harness.Params] carries statistics as on or off and the cell varies four
// columns; it is the tail of the cell's path instead, so that the rows for
// one store at one hit rate sit together in a table.
func statsModeParams(engine string, hit int) harness.Params {
	return harness.Params{
		Engine: engine, Ratio: 100_000, Write: harness.Overwrite,
		Keys: scaleKeys(statsKeys), KeyLen: 16, ValueLen: 64,
		Dist: harness.Uniform, HitRate: hit, Parallel: statsProcessors,
	}
}

// statsBuildParams returns the parameters of one unsafe build cell: the
// headline shape on a single goroutine, which is the shape the unsafe-code policy's
// criterion names, at the key count the file comment explains.
func statsBuildParams(kind memory.EngineKind) harness.Params {
	return harness.Params{
		Engine: statsEngineName(kind), Ratio: 100_000, Write: harness.Overwrite,
		Keys: scaleKeys(statsKeys), KeyLen: 16, ValueLen: 64,
		Dist: harness.Uniform, HitRate: 100,
	}
}

// statsModePath returns the full name of one statistics cell, as go test
// prints it before the processor suffix.
func statsModePath(engine string, hit int, point statsPoint) string {
	return "BenchmarkStatsModes/" + statsModeParams(engine, hit).Name() + "/" + point.name()
}

// statsModePaths returns the full name of every statistics cell, in the order
// the benchmark runs them.
func statsModePaths() []string {
	engines := statsModeEngines()
	out := make([]string, 0, len(engines)*len(statsHitRates())*len(statsPoints()))
	for _, e := range engines {
		for _, hit := range statsHitRates() {
			for _, point := range statsPoints() {
				out = append(out, statsModePath(e.name, hit, point))
			}
		}
	}
	return out
}

// statsBuildPaths returns the full name of every unsafe build cell. The names
// carry no build label, so this is the same list under either build, which
// is what lets benchstat pair a cell from one build with the same cell from
// the other.
func statsBuildPaths() []string {
	out := make([]string, 0, len(statsKinds())*len(statsAPIs()))
	for _, kind := range statsKinds() {
		for _, api := range statsAPIs() {
			out = append(out, "BenchmarkStatsUnsafeBuild/api="+api+"/"+statsBuildParams(kind).Name())
		}
	}
	return out
}

// statsLeafPaths returns the full name of every cell this file runs.
func statsLeafPaths() []string {
	return append(statsModePaths(), statsBuildPaths()...)
}

// statsNewStore builds a byte store of one kind at one column of the sweep,
// through whichever front end can serve the kind.
//
// Which front end that is comes from [memory.Config.Validate], which is the
// same question the engines package asks; a table without a snapshot cannot
// serve a read-mostly store, and the memory package is the one that knows
// which those are.
func statsNewStore(kind memory.EngineKind, point statsPoint, expected int) statsStore {
	cfg := point.config(expected)
	cfg.Engine = kind
	if err := cfg.Validate(memory.EngineCOW); err == nil {
		return memory.NewReadMostly(cfg)
	}
	return memory.NewBalanced(cfg)
}

// statsNotes returns what a store's descriptor says in prose, which is where
// the factor a sampled store was built with reaches the public surface.
//
// The two front ends describe themselves through two descriptor types, so this
// is a switch over the two rather than a method the interface asks for; a
// store of neither type is a store this file does not know how to read the
// factor of, and the check below fails on it rather than passing it through.
func statsNotes(s statsCounted) ([]string, bool) {
	switch d := s.(type) {
	case interface{ Descriptor() iqkvs.Descriptor }:
		return d.Descriptor().Notes, true
	case *statsGenericStore:
		return d.s.Descriptor().Notes, true
	}
	return nil, false
}

// statsFactorMismatch reports whether a store built for a sampled column was
// built at the factor the column names, and returns nil for a column that
// does not sample.
//
// The factor a store was built with reaches the public surface in one place,
// the sentence the descriptor carries about its estimates, which names the
// number so that two stores differing only in the shift do not describe their
// figures in the same words. Nothing in the library branches on that sentence
// and this does not either; it reads it the way a test reads a message, for
// the number, because the alternative is a column named for one end of the
// range while the store counts at the other, which the counters cannot tell
// apart: every figure a sampled store reports is a multiple of its factor,
// and a multiple of two hundred and fifty-six is a multiple of a hundred and
// twenty-eight. A descriptor that stopped naming the factor fails the cell,
// which is the right outcome for a name that could no longer be checked.
func statsFactorMismatch(s statsCounted, point statsPoint) error {
	if point.mode != memory.StatsSampled {
		return nil
	}
	notes, ok := statsNotes(s)
	if !ok {
		return fmt.Errorf("the store is a %T, whose descriptor this file does not know how to read the sampling factor from", s)
	}
	want := "one read in " + strconv.Itoa(point.factor()) + " is counted"
	for _, note := range notes {
		if strings.Contains(note, want) {
			return nil
		}
	}
	return fmt.Errorf("the column is named for one read in %d and the store's descriptor does not say it counts that way; its notes are %q",
		point.factor(), notes)
}

// statsPopulate writes every key with the value: through the atomic batch, in
// batches of [statsPopulateBatch], on a store that has one, for the reason the
// file comment gives, and one write at a time on a store that has not, which
// is the generic stores. It returns the first refusal rather than failing the
// cell itself, so that a test can drive it without a benchmark to fail.
func statsPopulate(s statsCounted, keys []string, value []byte) error {
	ctx := context.Background()
	batcher, ok := s.(iqkvs.AtomicBatcher)
	if !ok {
		for _, k := range keys {
			if err := s.Set(ctx, k, value); err != nil {
				return err
			}
		}
		return nil
	}
	items := make([]iqkvs.SetItem, 0, min(len(keys), statsPopulateBatch))
	for start := 0; start < len(keys); start += statsPopulateBatch {
		items = items[:0]
		for _, k := range keys[start:min(start+statsPopulateBatch, len(keys))] {
			items = append(items, iqkvs.SetItem{Key: k, Value: value})
		}
		if err := batcher.AtomicSetMany(ctx, items); err != nil {
			return err
		}
	}
	return nil
}

// statsSpareKeys returns keys from the range above the populated one, which
// are absent by construction rather than by luck, for the reads a cell wants
// to miss.
func statsSpareKeys(p harness.Params) []string {
	spare := make([]string, p.Keys)
	for i := range spare {
		spare[i] = harness.MakeKey(p.Keys+i, p.KeyLen)
	}
	return spare
}

// statsMisses reports whether read i of a cell whose name promises the given
// hit rate is one that misses.
//
// It is one modulus over a period of a hundred, so that a whole number of
// periods delivers the named percentage exactly: a cell named for
// ninety-five per cent hits misses on five reads in every hundred and not on
// four in every ninety-five, which is what a rule built on a division by the
// rate delivers, and is where the ninety-five and four fifths per cent an
// earlier draft of this file delivered came from. A name that promises a
// number the cell does not deliver is a name a reader cannot trust, and this
// file's parallel cell checks its own delivery against the name once it has
// read enough to know.
func statsMisses(i, hit int) bool { return hit < 100 && i%100 >= hit }

// statsBuildLabel names the build this binary was compiled as, from the
// constant the unsafe package publishes for exactly this purpose.
//
// It is read from the build rather than from a flag or an environment variable
// so that a cell cannot be told it is measuring one build while running
// another: the label in the raw output and the code on the read path come
// from the same build constraint.
func statsBuildLabel() string {
	if unsafeutil.Unsafe {
		return "on"
	}
	return "off"
}

// statsBuildTag returns the build tag this binary was compiled under that
// names a conversion build, or the empty string when none was given.
//
// It is read from the binary's own record of how it was built, which the go
// command writes at compile time, so it is as much a property of the build as
// the constant [statsBuildLabel] reads. The safe tag wins when both are
// present because that is how the unsafe package's build constraints resolve
// the pair.
func statsBuildTag() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, setting := range info.Settings {
		if setting.Key != "-tags" {
			continue
		}
		tags := strings.Split(setting.Value, ",")
		if slices.Contains(tags, "iqkvs_safe") {
			return "iqkvs_safe"
		}
		if slices.Contains(tags, "iqkvs_unsafe") {
			return "iqkvs_unsafe"
		}
	}
	return ""
}

// statsCheckBuildTag refuses to run the unsafe build cells in a binary whose
// build tags do not name the build it is, or, in a measurement run, name no
// build at all.
//
// The cells' names carry no build label, so that the same cell from the two
// builds pairs in benchstat, and the comparison therefore rests on each run
// having been the build its suite names. The suites pass the tag; this is what
// makes a run whose tag did not reach the compiler fail rather than file one
// build's numbers as the other's. A smoke run passes no tag and is allowed
// through, because it proves the cell executes rather than measuring
// anything, and the config line the benchmark prints says which build it was.
func statsCheckBuildTag(b *testing.B) {
	b.Helper()
	tag := statsBuildTag()
	switch {
	case tag == "" && !testing.Short():
		// A skip rather than a failure: an untagged run of the whole cells
		// package is a legitimate thing to do, and the only wrong thing here
		// would be to file its rows under a build they do not name. The safe
		// and unsafe suites carry the tag, and the smoke pass runs it under
		// -short to prove it executes.
		b.Skip("this binary was built with neither iqkvs_safe nor iqkvs_unsafe, and a measurement of the unsafe build cell " +
			"is only meaningful under a suite that names the build; run the safe or the unsafe suite, or pass -short to smoke it")
	case tag == "iqkvs_safe" && unsafeutil.Unsafe, tag == "iqkvs_unsafe" && !unsafeutil.Unsafe:
		b.Fatalf("this binary was built with -tags %s and its conversion package reports unsafe=%s; the tag did not select the build it names",
			tag, statsBuildLabel())
	}
}

// BenchmarkStatsModes measures what counting a read costs, per column of the
// sweep, per byte engine and per generic store, on [statsProcessors]
// processors (B-MEM-04).
//
// Counting a read means writing to shared memory on the path that exists not
// to, and the cost of that is a function of how many processors are reading.
// Every column runs against every store so that the default can be chosen per
// engine, as the statistics mode says it must be. The four rows for one store at one hit
// rate are adjacent, because the decision is made between them, and the two
// sampled rows are adjacent within them, because the range is decided between
// those two. Every cell reports the hit ratio the store claims beside the one
// the cell saw, so that a column which counts the wrong thing is visible in
// one row; what it cannot report is the accuracy over a soak, which the
// registration says.
func BenchmarkStatsModes(b *testing.B) {
	for _, e := range statsModeEngines() {
		for _, hit := range statsHitRates() {
			p := statsModeParams(e.name, hit)
			b.Run(p.Name(), func(b *testing.B) {
				for _, point := range statsPoints() {
					b.Run(point.name(), func(b *testing.B) { statsRunModeCell(b, e, point, p) })
				}
			})
		}
	}
}

// statsRunModeCell runs one statistics cell.
//
// The goroutines are held to the processor count in the name by setting
// GOMAXPROCS for the duration of the cell. Under the runner at its default
// that is what the runner already passed as -cpu, so it changes nothing; under
// a bare go test on a larger machine it is what stops the cell running more
// goroutines than its name says; and under a run given more with iqkvs-bench
// run -procs it lowers the runtime to the cell's count, while the suffix go
// test puts on the name, and the gomaxprocs parameter the summary takes from
// it, name the run's. The cell refuses a machine with fewer processors than
// the name rather than run the same goroutines time-shared over fewer cores
// and call the result a measurement at that count.
//
// The pin is the first thing the setup does and the store is built after it,
// because the store's counters take their stripe count from the runtime's
// processor count at construction: a store built before the pin on a machine
// with more processors than the cap is built with more stripes than the cell
// has readers, and its rows would say sixteen readers on a store laid out for
// sixty-four. The name's processor count is therefore what the store was
// built under as well as what the cell ran on, and the cell asserts both from
// the inside once the loop is over. On a run made without the runner the
// suffix go test adds to the name is the process's count at start rather than
// the cell's, so a row can end in a larger number than the count in its path;
// the count in the path is the cell's and the suffix is go test's.
//
// Everything before the timed loop is inside the setup guard, the pin
// included, because the guard is what resets the timer and anything after it
// is measured. The guard's budget is per setup and the iteration ramp repeats
// the setup on every step, which is why the population is batched and the
// spare keys are built only for a cell that will miss.
//
// Each goroutine keeps its own counts of what it read and what it found, and
// they are summed once each goroutine finishes, so that the truth the store's
// counters are checked against is not itself a shared counter on the read path.
func statsRunModeCell(b *testing.B, e statsEngine, point statsPoint, p harness.Params) {
	if n := runtime.NumCPU(); n < p.Parallel {
		b.Skipf("the cell needs %d processors and this machine has %d", p.Parallel, n)
	}

	ctx := context.Background()
	var (
		s      statsCounted
		keys   []string
		spare  []string
		values [][]byte
		trace  harness.Trace
		before iqkvs.Stats
		built  int
	)
	harness.Setup(b, func() {
		// First, for the reason the function comment gives. The restore is a
		// cleanup rather than a defer because the guard's own failure runs
		// after this closure and before any defer below, and a cleanup runs
		// on every way out of the cell, a failure inside this closure
		// included, so nothing below can leave the process pinned.
		prev := runtime.GOMAXPROCS(p.Parallel)
		b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
		built = runtime.GOMAXPROCS(0)
		s = e.new(point, p.Keys)
		if err := statsFactorMismatch(s, point); err != nil {
			b.Fatal(err)
		}
		keys = p.KeySet()
		values = p.Values()
		if err := statsPopulate(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		if p.HitRate < 100 {
			spare = statsSpareKeys(p)
		}
		trace = harness.NewTrace(p.Dist, p.Keys, 1<<16)
		statsVerify(b, s, keys, values[0])
		// The counters are checked as a difference across the timed region,
		// so that the population and the check above are not mistaken for
		// the cell's own reads.
		before = s.Stats()
	})
	defer s.Close()

	var (
		mu     sync.Mutex
		slot   int
		reads  uint64
		hits   uint64
		writes uint64
		total  int
	)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := slot
		slot++
		mu.Unlock()
		local := 0
		var r, h, w uint64
		i := mine * 977 // a prime offset, so goroutines do not walk in step
		for pb.Next() {
			k := trace.At(i)
			switch {
			case harness.IsWrite(i, mine, p.Ratio):
				if err := s.Set(ctx, keys[k], values[int(w)%len(values)]); err != nil {
					panic(err)
				}
				w++
			default:
				key := keys[k]
				if statsMisses(i, p.HitRate) {
					key = spare[k]
				}
				v, found, err := s.Get(ctx, key)
				if err != nil {
					panic(err)
				}
				if found {
					local += len(v)
					h++
				}
				r++
			}
			i++
		}
		mu.Lock()
		reads += r
		hits += h
		writes += w
		total += local
		mu.Unlock()
	})
	b.StopTimer()
	sink = total
	after := s.Stats()

	if n := reads + writes; n > 0 {
		b.ReportMetric(float64(reads)/float64(n), "reads/op")
		b.ReportMetric(float64(writes)/float64(n), "writes/op")
	}
	// The truth is what the cell saw come back from Get; the claim is what the
	// store's counters say over the same reads, taken as the difference across
	// the timed region so that the population and the check before it are not
	// part of either. A mode that counts nothing reports minus one, which is
	// the store's own way of saying unknown, and is printed rather than turned
	// into a zero that a table would read as no hits at all. The two are one
	// sample of a fifth of a second, and are reported as that: the accuracy
	// the statistics mode chooses a default on is over a soak, which this cell is not.
	if reads > 0 {
		b.ReportMetric(100*float64(hits)/float64(reads), "truehit%")
	}
	claim := -1.0
	if gets := after.Gets - before.Gets; after.ReadAccounting && gets > 0 {
		claim = 100 * float64(after.Hits-before.Hits) / float64(gets)
	}
	b.ReportMetric(claim, "stathit%")

	statsCheckProcessors(b, p.Parallel, built, slot)
	statsCheckHitRate(b, p.HitRate, reads, hits)
	statsCheckMode(b, point.mode, before, after, reads, hits)
	statsVerify(b, s, keys, values[0])
}

// statsCheckProcessors asserts, from inside the cell, that the processor count
// in the cell's name is the count the store was built under and the number of
// goroutines the loop ran.
//
// The first is what makes the count in the name a fact about the store, since
// its stripe count comes from the runtime's count at construction; the second
// is what makes it a fact about the load, since RunParallel starts one
// goroutine per processor the runtime reports. Each goroutine takes a slot as
// it starts, so the slot count is how many started, whatever the ramp let
// each of them do.
func statsCheckProcessors(b *testing.B, named, built, started int) {
	b.Helper()
	if built != named {
		b.Fatalf("the cell is named for %d processors and the store was built under %d", named, built)
	}
	if started != named {
		b.Fatalf("the cell is named for %d processors and the loop ran %d goroutines", named, started)
	}
}

// statsCheckHitRate asserts, from inside the cell, that the hit ratio the cell
// delivered is the one its name promises.
//
// A cell that promises every read a hit must have found every key it read,
// because every key it read it had written. A cell that promises a lower rate
// is held to it within [statsHitTolerance] once it has performed
// [statsHitCheckReads] reads, for the reason given there.
func statsCheckHitRate(b *testing.B, hit int, reads, hits uint64) {
	b.Helper()
	if reads == 0 {
		return
	}
	if hit == 100 {
		if hits != reads {
			b.Fatalf("the cell promises every read a hit and %d of %d reads missed", reads-hits, reads)
		}
		return
	}
	if reads < statsHitCheckReads {
		return
	}
	got := 100 * float64(hits) / float64(reads)
	if math.Abs(got-float64(hit)) > statsHitTolerance {
		b.Fatalf("the cell is named for %d%% hits and delivered %.2f%% over %d reads", hit, got, reads)
	}
}

// statsCheckMode asserts, from inside the cell, that the store counted the way
// the mode in the cell's name says it counts.
//
// A cell named for a mode it did not run would sit in the table beside the
// cells that did and be read as one of them, so the check is on the counters
// themselves rather than on the configuration, through the two flags the
// snapshot sets from whichever counters it came from and the figures beside
// them. Off must report no read accounting and have counted nothing. Exact
// must report accounting that is not sampled and have counted every read the
// cell performed and not one more, so its ratio is the truth by construction
// and there is nothing further to compare. Sampled must report accounting
// that is sampled, and once the cell has read enough for the estimate to mean
// anything it must have counted something and be within
// [statsSampledTolerance] of the truth, which is the band that separates a
// store counting the wrong thing from an estimate that is merely an estimate;
// the one point the statistics mode asks for is over a soak, and a soak is not a cell.
func statsCheckMode(tb testing.TB, mode memory.StatsMode, before, after iqkvs.Stats, reads, hits uint64) {
	tb.Helper()
	gets := after.Gets - before.Gets
	counted := after.Hits - before.Hits

	switch mode {
	case memory.StatsOff:
		if after.ReadAccounting || after.Sampled || gets != 0 || counted != 0 {
			tb.Fatalf("stats=off reports accounting=%v sampled=%v and counted %d reads and %d hits; the store was not counting nothing",
				after.ReadAccounting, after.Sampled, gets, counted)
		}
	case memory.StatsExact:
		if !after.ReadAccounting || after.Sampled {
			tb.Fatalf("stats=exact reports accounting=%v sampled=%v; the store was not counting exactly",
				after.ReadAccounting, after.Sampled)
		}
		if gets != reads || counted != hits {
			tb.Fatalf("stats=exact counted %d reads and %d hits where the cell performed %d and %d; exact is not exact",
				gets, counted, reads, hits)
		}
	case memory.StatsSampled:
		if !after.ReadAccounting || !after.Sampled {
			tb.Fatalf("stats=sampled reports accounting=%v sampled=%v; the store was not sampling",
				after.ReadAccounting, after.Sampled)
		}
		if reads < statsSampledCheckReads {
			return
		}
		if gets == 0 {
			tb.Fatalf("stats=sampled counted nothing across %d reads", reads)
		}
		want := 100 * float64(hits) / float64(reads)
		have := 100 * float64(counted) / float64(gets)
		if math.Abs(have-want) > statsSampledTolerance {
			tb.Fatalf("stats=sampled estimates a hit ratio of %.2f%% and the cell observed %.2f%% over %d reads, "+
				"which is outside the %.0f points a store counting the right thing can miss by",
				have, want, reads, statsSampledTolerance)
		}
	default:
		tb.Fatalf("stats=%s is a mode this file does not know how to check", mode)
	}
}

// BenchmarkStatsUnsafeBuild measures what the unsafe build buys, per byte
// engine, at the headline shape but for its key count, on each read tier
// (B-MEM-05).
//
// One binary holds one build, so this is one side of a pair: the safe and
// unsafe suites run the same cells under each tag, and the decision is
// benchstat over the two raw files, which pairs a cell from one with the same
// cell from the other by name. The names therefore carry no build label. What
// says which build a raw file came from is the config line printed here, in
// the form the benchmark format reserves for exactly that; the registration
// gives the benchstat command that reads the two files as one comparison
// rather than splitting them on it. What stops a run from being filed under
// the wrong build is [statsCheckBuildTag], which refuses a binary whose tags
// do not name the build it is.
func BenchmarkStatsUnsafeBuild(b *testing.B) {
	statsCheckBuildTag(b)
	fmt.Printf("unsafe: %s\n", statsBuildLabel())
	for _, kind := range statsKinds() {
		for _, api := range statsAPIs() {
			p := statsBuildParams(kind)
			b.Run("api="+api+"/"+p.Name(), func(b *testing.B) { statsRunBuildCell(b, kind, api, p) })
		}
	}
}

// statsRunBuildCell runs one unsafe build cell on a single goroutine, which is
// the shape of the headline table the decision's criterion refers to, at the
// key count the file comment explains.
func statsRunBuildCell(b *testing.B, kind memory.EngineKind, api string, p harness.Params) {
	if _, ok := engines.Lookup(p.Engine); !ok {
		b.Fatalf("no engine is registered under the name %q", p.Engine)
	}

	ctx := context.Background()
	var (
		s      statsStore
		keys   []string
		values [][]byte
		trace  harness.Trace
	)
	harness.Setup(b, func() {
		s = statsNewStore(kind, statsPoint{mode: memory.StatsOff}, p.Keys)
		keys = p.KeySet()
		values = p.Values()
		if err := statsPopulate(s, keys, values[0]); err != nil {
			b.Fatal(err)
		}
		trace = harness.NewTrace(p.Dist, p.Keys, 1<<16)
		statsVerify(b, s, keys, values[0])
		statsCheckBuild(b, s, keys[0])
	})
	defer s.Close()

	local := 0
	// The borrowed read hands the value to this function for the duration of
	// the call. It is built once, outside the loop, so that the loop measures
	// the read and not the construction of a closure per read.
	view := func(v []byte) error {
		local += len(v)
		return nil
	}

	borrowed, immutable := api == "view", api == "string"
	reads, writes := 0, 0
	i := 0
	b.ReportAllocs()
	// Evaluate the workload's write choice before dispatch so every operation
	// uses one classification for this iteration.
	for b.Loop() {
		k := trace.At(i)
		write := harness.IsWrite(i, 0, p.Ratio)
		switch {
		case write:
			if err := s.Set(ctx, keys[k], values[writes%len(values)]); err != nil {
				b.Fatal(err)
			}
			writes++
		case borrowed:
			if _, err := s.View(ctx, keys[k], view); err != nil {
				b.Fatal(err)
			}
			reads++
		case immutable:
			v, found, err := s.GetString(ctx, keys[k])
			if err != nil {
				b.Fatal(err)
			}
			if found {
				local += len(v)
			}
			reads++
		default:
			v, found, err := s.Get(ctx, keys[k])
			if err != nil {
				b.Fatal(err)
			}
			if found {
				local += len(v)
			}
			reads++
		}
		i++
	}
	b.StopTimer()
	sink = local

	report(b, reads, writes, p.Ratio)
	statsVerify(b, s, keys, values[0])
}

// statsCheckBuild asserts, from inside the cell, that the build is the one the
// binary's constant claims, by observing what the build changes rather than
// by reading the constant alone.
//
// What the unsafe build changes is that a conversion between a string and a
// byte slice no longer copies. The borrowed read goes through that conversion
// on every engine, so on the unsafe build it must allocate less than the
// portable read, which copies by contract on both builds, and on the safe
// build the two must allocate alike. The string read never converts on its
// way out, so it must allocate less than the portable read on both builds,
// and on the unsafe build it must allocate nothing at all: the one engine
// whose values live in an arena resolves them through the conversion, and
// that is the allocation the unsafe build removes. A cell whose read path
// behaved like the other build would fail here rather than sit in the table
// as the other build's number.
func statsCheckBuild(b *testing.B, s statsStore, key string) {
	b.Helper()
	ctx := context.Background()
	consume := func(v []byte) error {
		sink = len(v)
		return nil
	}
	get := testing.AllocsPerRun(64, func() {
		v, _, err := s.Get(ctx, key)
		if err != nil {
			panic(err)
		}
		sink = len(v)
	})
	str := testing.AllocsPerRun(64, func() {
		v, _, err := s.GetString(ctx, key)
		if err != nil {
			panic(err)
		}
		sink = len(v)
	})
	view := testing.AllocsPerRun(64, func() {
		if _, err := s.View(ctx, key, consume); err != nil {
			panic(err)
		}
	})
	if str >= get {
		b.Fatalf("a string read allocates %.0f times against a copying read's %.0f; the string read is copying", str, get)
	}
	switch {
	case unsafeutil.Unsafe && view >= get:
		b.Fatalf("unsafe=on, and a borrowed read allocates %.0f times against a copying read's %.0f; the read path is not the zero-copy one", view, get)
	case unsafeutil.Unsafe && str != 0:
		b.Fatalf("unsafe=on, and a string read allocates %.0f times; the read path is not the zero-copy one", str)
	case !unsafeutil.Unsafe && view != get:
		b.Fatalf("unsafe=off, and a borrowed read allocates %.0f times against a copying read's %.0f; the read path is not the copying one", view, get)
	}
}

// statsVerify samples the store before and after the timed region.
//
// It is the same check the other cells make, against a store reached through
// its own package rather than through an engine adapter: a cell against a
// store that returns the wrong answer quickly measures nothing, and a store
// that has been optimised into doing no work fails here rather than producing
// a remarkable number. Only the length is checked, because the writes cycle
// through a ring of distinct values and which one a key last received depends
// on the interleaving.
func statsVerify(b *testing.B, s statsCounted, keys []string, value []byte) {
	b.Helper()
	ctx := context.Background()
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, found, err := s.Get(ctx, keys[i])
		if err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
		if err := harness.Verify(value, v, found); err != nil {
			b.Fatalf("key %d: %v", i, err)
		}
	}
}

// TestStatsSweepCoversEveryModeTheStoreAccepts fails when the memory package
// accepts a statistics mode, or a sampling shift, this file does not sweep, or
// this file sweeps one it refuses, or sweeps the sampled mode at a shift it
// did not name.
//
// While the sampled mode was built and not selectable, the sweep ran two of
// three modes under a suite that claims to decide between them, and this is
// the test that said so the day the third became selectable; while its shift
// was not selectable, the sweep ran one end of a range the decision names
// both ends of. It stays, because a fourth mode or a third shift would be the
// same failure again.
func TestStatsSweepCoversEveryModeTheStoreAccepts(t *testing.T) {
	sweptModes := map[memory.StatsMode]bool{}
	sweptShifts := map[int]bool{}
	for _, point := range statsPoints() {
		sweptModes[point.mode] = true
		switch point.mode {
		case memory.StatsSampled:
			if point.shift == 0 {
				t.Error("the sweep runs the sampled mode at the package default rather than at a shift it names")
			}
			sweptShifts[point.shift] = true
		default:
			if point.shift != 0 {
				t.Errorf("the sweep sets a shift of %d beside %s, which the store refuses", point.shift, point.mode)
			}
		}
		if err := point.config(1).ValidateShared(); err != nil {
			t.Errorf("the sweep runs %s and the store refuses it: %v", point.name(), err)
		}
	}
	// Well past any mode the package could plausibly add; the first refusal
	// after the last accepted mode is where the enumeration ends.
	for i := range 16 {
		mode := memory.StatsMode(i)
		cfg := memory.Config{Stats: mode}
		if err := cfg.ValidateShared(); err != nil {
			continue
		}
		if !sweptModes[mode] {
			t.Errorf("the store accepts statistics mode %s and the sweep does not run it", mode)
		}
	}
	// The same enumeration over the shift, beside the one mode that reads it:
	// every shift the store accepts is one the sweep has to run, because the
	// range is what the decision names and a point of it left out is a point
	// the decision would be made without.
	for shift := 1; shift < 64; shift++ {
		cfg := memory.Config{Stats: memory.StatsSampled, StatsSampleShift: shift}
		if err := cfg.ValidateShared(); err != nil {
			continue
		}
		if !sweptShifts[shift] {
			t.Errorf("the store accepts a sampling shift of %d and the sweep does not run it", shift)
		}
	}
	if !slices.Equal(slices.Sorted(maps.Keys(sweptShifts)), memory.StatsSampleShifts()) {
		t.Errorf("the sweep runs the sampled mode at shifts %v and the package names %v",
			slices.Sorted(maps.Keys(sweptShifts)), memory.StatsSampleShifts())
	}
}

// TestStatsFactorCheckTellsTheEndsApart builds every store the sweep runs at
// each end of the sampled range and holds the factor check to accepting the
// end the store was built at and refusing the other, on both front ends.
//
// The check reads a sentence rather than a field, for the reason it gives, so
// this is what says the sentence still carries the number: a descriptor that
// stopped naming the factor would fail here as well as in the cell, and one
// that named it in words this check no longer matched would fail here first.
func TestStatsFactorCheckTellsTheEndsApart(t *testing.T) {
	shifts := memory.StatsSampleShifts()
	if len(shifts) < 2 {
		t.Fatalf("the package names %d sampling shifts, and a range has two ends", len(shifts))
	}
	for _, e := range statsModeEngines() {
		for _, shift := range shifts {
			built := statsPoint{mode: memory.StatsSampled, shift: shift}
			t.Run(e.name+"/"+built.name(), func(t *testing.T) {
				s := e.new(built, 16)
				defer s.Close()
				if err := statsFactorMismatch(s, built); err != nil {
					t.Errorf("a store built at the named end was refused: %v", err)
				}
				for _, other := range shifts {
					if other == shift {
						continue
					}
					named := statsPoint{mode: memory.StatsSampled, shift: other}
					if err := statsFactorMismatch(s, named); err == nil {
						t.Errorf("a store built for %s was accepted under %s", built.name(), named.name())
					}
				}
				if err := statsFactorMismatch(s, statsPoint{mode: memory.StatsExact}); err != nil {
					t.Errorf("a column that does not sample was refused: %v", err)
				}
			})
		}
	}
}

// TestStatsCellsNameTheEnginesTheTablesName holds this file's store names to
// the names every other sweep uses, so that a row from these cells lines up
// with the same engine's row elsewhere, and holds the generic stores' names
// apart from them, so that a generic row cannot be read as a byte engine's.
//
// It also holds the sweep to the engines it should cover: every engine the
// ratio sweeps rank as a map, except the two raw baselines, which take no
// configuration and so have no statistics mode and no unsafe build to vary.
func TestStatsCellsNameTheEnginesTheTablesName(t *testing.T) {
	swept := map[string]bool{}
	for _, kind := range statsKinds() {
		name := statsEngineName(kind)
		f, ok := engines.Lookup(name)
		if !ok {
			t.Errorf("engine kind %s is swept under the name %q, which no sweep uses", kind, name)
			continue
		}
		if f.Class != engines.ClassMap {
			t.Errorf("%s is in class %q, and these cells sweep only the maps", name, f.Class)
		}
		swept[name] = true
	}
	raw := map[string]bool{"syncmap": true, "rwmutexmap": true}
	for _, f := range engines.OfClass(engines.ClassMap) {
		if raw[f.Name] {
			continue
		}
		if !swept[f.Name] {
			t.Errorf("%s is ranked as a map and these cells do not sweep it", f.Name)
		}
	}

	generic := 0
	for _, e := range statsModeEngines() {
		if swept[e.name] {
			continue
		}
		generic++
		if !strings.HasPrefix(e.name, statsGenericPrefix) {
			t.Errorf("%s is neither a byte engine the sweeps name nor a generic store under the %q prefix", e.name, statsGenericPrefix)
		}
		if _, ok := engines.Lookup(e.name); ok {
			t.Errorf("%s is a generic store and also the name of a registered engine, so its rows would be read as that engine's", e.name)
		}
	}
	if generic != 2 {
		t.Errorf("the statistics cell sweeps %d generic stores, and memory/generic has two", generic)
	}
}

// TestStatsCellNamesAreUnique fails if two of this file's cells would share a
// name, for the reason TestCellNamesAreUnique gives: benchstat would pair them
// and a table would render whichever came last.
func TestStatsCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range statsLeafPaths() {
		if seen[name] {
			t.Errorf("two cells share the name %q", name)
		}
		seen[name] = true
	}
	if len(seen) == 0 {
		t.Fatal("no cell names were generated")
	}
}

// TestStatsSuitesStateTheCellsTheyRun holds each of this file's three suites to
// the cell count its registration states, by enumerating every cell this file
// would run and counting those the suite's match selects, which is the
// handshake the budget rests on. The stats suite must select every statistics
// cell and no build cell, and the pair must each select every build cell and
// no statistics cell, so that no cell is counted by two suites and none by
// none.
func TestStatsSuitesStateTheCellsTheyRun(t *testing.T) {
	modes, builds := statsModePaths(), statsBuildPaths()
	cases := []struct {
		suite string
		want  []string
		other []string
	}{
		{"stats", modes, builds},
		{"safe", builds, modes},
		{"unsafe", builds, modes},
	}
	for _, c := range cases {
		s, ok := suites.Lookup(c.suite)
		if !ok {
			t.Errorf("no suite is registered as %q", c.suite)
			continue
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Error(err)
			continue
		}
		got := 0
		for _, path := range c.want {
			if s.Selects(path) {
				got++
			}
		}
		if got != len(c.want) {
			t.Errorf("suite %s selects %d of the %d cells it exists to run", c.suite, got, len(c.want))
		}
		for _, path := range c.other {
			if s.Selects(path) {
				t.Errorf("suite %s selects %s, which belongs to another suite", c.suite, path)
			}
		}
		if got != p.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", c.suite, p.Cells, got)
		}
	}
}

// TestStatsBuildSuitesSelectTheBuildTheyName checks the pair of suites that
// make up B-MEM-05 against the cell they run.
//
// The pair only decides anything if each suite is built under the tag its
// name promises and both select exactly the same cells, because the decision
// is benchstat over the two raw files and benchstat pairs by name. A suite
// that selected a different set from its twin would leave unpaired rows, and
// a cell name that carried the build would leave no pairs at all, which is
// what the first draft of this file did. The build each run was is checked in
// the cell, by [statsCheckBuildTag] against the binary and by
// [statsCheckBuild] against the read path, and the config line the benchmark
// prints records it in the raw file.
func TestStatsBuildSuitesSelectTheBuildTheyName(t *testing.T) {
	pair := []struct {
		suite, tag string
	}{
		{"safe", "iqkvs_safe"},
		{"unsafe", "iqkvs_unsafe"},
	}
	var matches []string
	for _, want := range pair {
		s, ok := suites.Lookup(want.suite)
		if !ok {
			t.Errorf("no suite is registered as %q", want.suite)
			continue
		}
		if len(s.BuildTags) != 1 || s.BuildTags[0] != want.tag {
			t.Errorf("suite %s is built with tags %v, expected exactly %q", want.suite, s.BuildTags, want.tag)
		}
		matches = append(matches, s.Match)
		for _, path := range statsBuildPaths() {
			if !s.Selects(path) {
				t.Errorf("suite %s does not select %s", want.suite, path)
			}
		}
	}
	if len(matches) == 2 && matches[0] != matches[1] {
		t.Errorf("the safe suite matches %q and the unsafe suite %q; the pair must run the same cells for benchstat to pair them", matches[0], matches[1])
	}
	for _, path := range statsBuildPaths() {
		if strings.Contains(path, "unsafe=") {
			t.Errorf("cell %s carries a build label, which would stop benchstat pairing it with its twin", path)
		}
	}
}

// TestStatsBuildTagAgreesWithTheConversionPackage checks, in this binary, the
// two readings of the build that the unsafe build cell reconciles: the tag the
// go command recorded and the constant the unsafe package compiled. It skips
// in an untagged binary, where there is nothing to reconcile.
func TestStatsBuildTagAgreesWithTheConversionPackage(t *testing.T) {
	switch tag := statsBuildTag(); {
	case tag == "":
		t.Skip("built with neither iqkvs_safe nor iqkvs_unsafe")
	case tag == "iqkvs_safe" && unsafeutil.Unsafe, tag == "iqkvs_unsafe" && !unsafeutil.Unsafe:
		t.Errorf("built with -tags %s and the conversion package reports unsafe=%s", tag, statsBuildLabel())
	}
}

// TestStatsMissesDeliverTheNamedRate drives the miss rule over whole periods
// at every hit rate the sweep uses and at the rates the other sweeps use, and
// requires the delivered rate to be the named one exactly, which is the
// property a cell name rests on.
//
// The comparison is in whole hits rather than in a percentage rounded to an
// integer, because an integer percentage is what let the earlier rule's
// ninety-five and four fifths pass as ninety-five.
func TestStatsMissesDeliverTheNamedRate(t *testing.T) {
	for _, hit := range []int{100, 95, 50, 0} {
		const reads = 100_000
		hits := 0
		for i := range reads {
			if !statsMisses(i, hit) {
				hits++
			}
		}
		if hits*100 != hit*reads {
			t.Errorf("a cell named for %d%% hits delivers %.2f%%", hit, 100*float64(hits)/reads)
		}
	}
	// A goroutine that starts part way through a period is at most one
	// period's misses away from the rate, which is what the tolerance the
	// parallel cell applies is derived from.
	for _, start := range []int{0, 977, 977 * (statsProcessors - 1)} {
		misses := 0
		for i := start; i < start+statsHitCheckReads/statsProcessors; i++ {
			if statsMisses(i, 95) {
				misses++
			}
		}
		if d := math.Abs(float64(misses) - 0.05*statsHitCheckReads/statsProcessors); d > 5 {
			t.Errorf("a goroutine starting at %d is %.0f misses from the rate over its share of the reads", start, d)
		}
	}
}

// TestStatsPopulateFillsEveryEngine populates every store the statistics cell
// sweeps across several batches, at a size that spans more than one and ends
// part way through the last, and reads every key back, because the cells'
// verification samples sixteen keys and a batch that dropped a key between
// two of them would not be noticed there. The generic stores take the
// one-at-a-time path, so this is also what checks that path fills them.
func TestStatsPopulateFillsEveryEngine(t *testing.T) {
	const keys = 8*statsPopulateBatch + 1
	ctx := context.Background()
	names := make([]string, keys)
	for i := range names {
		names[i] = harness.MakeKey(i, 16)
	}
	value := []byte("value")
	for _, e := range statsModeEngines() {
		t.Run(e.name, func(t *testing.T) {
			s := e.new(statsPoint{mode: memory.StatsOff}, keys)
			defer s.Close()
			if err := statsPopulate(s, names, value); err != nil {
				t.Fatal(err)
			}
			for i, k := range names {
				v, found, err := s.Get(ctx, k)
				if err != nil {
					t.Fatalf("key %d: %v", i, err)
				}
				if err := harness.Verify(value, v, found); err != nil {
					t.Fatalf("key %d: %v", i, err)
				}
			}
		})
	}
}

// TestStatsCheckModeSeesWhatTheCellWouldSee drives the mode assertion at a
// scale the smoke run cannot reach, on one byte store and one generic store.
//
// Under -benchtime=1x a parallel cell performs one operation in total, so the
// assertion that exact counted every read is exercised there over one read
// and the sampled arm's comparison with the truth is never reached. This runs
// the same assertion over as many reads as the sampled arm waits for, with
// misses, against stores built the way the cell builds them at every column
// of the sweep, both ends of the sampled range included, so that the check
// the cell relies on is known to hold at the size the cell runs at, and so
// that the tolerance the sampled arm applies is known to pass an estimate
// that is right at the sparse end as well as the dense one.
func TestStatsCheckModeSeesWhatTheCellWouldSee(t *testing.T) {
	const keys, reads = 512, statsSampledCheckReads
	ctx := context.Background()
	stores := []statsEngine{}
	for _, e := range statsModeEngines() {
		if e.name == "readmostly" || e.name == statsGenericPrefix+"readmostly" {
			stores = append(stores, e)
		}
	}
	if len(stores) != 2 {
		t.Fatalf("expected the byte and the generic read-mostly stores, found %d", len(stores))
	}
	names := make([]string, 2*keys)
	for i := range names {
		names[i] = harness.MakeKey(i, 16)
	}
	for _, e := range stores {
		for _, point := range statsPoints() {
			t.Run(e.name+"/"+point.name(), func(t *testing.T) {
				s := e.new(point, keys)
				defer s.Close()
				for _, k := range names[:keys] {
					if err := s.Set(ctx, k, []byte("v")); err != nil {
						t.Fatal(err)
					}
				}
				before := s.Stats()
				var hits uint64
				for i := range reads {
					// Every twentieth read misses, so the ratio is not trivially
					// a hundred and the comparison has something to compare.
					n := i % keys
					if i%20 == 0 {
						n += keys
					}
					_, found, err := s.Get(ctx, names[n])
					if err != nil {
						t.Fatal(err)
					}
					if found {
						hits++
					}
				}
				statsCheckMode(t, point.mode, before, s.Stats(), reads, hits)
			})
		}
	}
}
