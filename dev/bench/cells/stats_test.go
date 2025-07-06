package cells

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/internal/unsafeutil"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
	"maps"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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

// evictKeyLen and evictValueLen are the headline key and value lengths, the
// ones the ratio sweeps run, so that a row here is the same shape as a row
// there wherever the value length is not the axis.
const (
	evictKeyLen   = 16
	evictValueLen = 64
)

// evictHitShards is the shard count the hit cells run, and it is one for the
// reason the file comment gives: the bound is divided across the shards, and
// on one shard it is exact.
const evictHitShards = 1

// evictCostShards is the shard count the cost cells run, and it is the count
// a caller who configures nothing gets today, restated here because the
// memory package resolves a count of nought to it inside an unexported step
// and reports it nowhere. Every cost row names it rather than leaving the
// count to the default, because the bound is divided across the shards and
// the admission filter in front of each shard's policy is sized from that
// shard's share, so a row taken at this count cannot be read as a row taken
// at the value the shard sweeps of criteria 5 and 24 will put in its
// place. TestEvictCostShardsAreTheStoresDefault holds it to the default
// through the one thing the count decides that a test can see, the resident
// set a bounded store keeps.
const evictCostShards = 64

// evictSeed is the eviction seed every bounded store here is built with, and
// it is the harness's seed so that one number, printed in every bounded
// cell's name, reproduces the trace, the hasher and the policy's draws
// together.
const evictSeed = harness.Seed

// evictCostKeys is the footprint the cost cells run, which is the headline
// key count of the ratio sweeps. The read-path cells populate it in one write
// per key, which on the striped tables these cells run is a locked insert per
// key; TestEvictCostSetupsFitTheSetupBudget times that population at full
// size against the setup budget, and the guard reports what it cost beside
// each row. It is scaled under -short as the sweeps' key counts are.
const evictCostKeys = 100_000

// evictReadHeadroom is how many times the footprint the read-path cell's
// bound is, so that every key it populates stays resident and every read
// hits. It is the headroom the engines package gives the evicting candidate
// in the ratio sweeps, for the reason given there: the bound is divided
// across the shards and the busiest shard of a random key set holds
// appreciably more than the mean. The cell checks that every read hit rather
// than trusting the arithmetic.
const evictReadHeadroom = 3

// evictWriteSizePct is the write-path cell's bound as a percentage of its
// footprint. Half, so that a store populated with the footprint is full when
// the timed writes begin and a key inserted a footprint ago is one the
// policy has long discarded, which makes the deletion half of a turnover a
// deletion of nothing on the bounded store and of one entry on the
// unbounded control.
const evictWriteSizePct = 50

// evictMixedSizePct is the mixed cell's bound as a percentage of its
// footprint. A tenth is the working point the bounded table's own hit-ratio
// comparison runs and the middle of the sizes the hit sweep runs.
const evictMixedSizePct = 10

// evictProcessors is how many processors the parallel cells run on, which is
// the campaign's cap and not a number of this file's own; the name carries
// it so a row says what it ran on.
const evictProcessors = harness.MaxProcs

// evictLatencySample is the write-tail sample: one write in this many is
// timed. A timed write pays two clock reads beside the write and the other
// seven pay the write alone, so the clock is in the loop on one write in
// eight and the tail is taken over a sample of the writes rather than all of
// them; the row says how many samples it kept.
//
// Every goroutine of the mixed cell times a sample of its own writes into a
// ring of its own and the row's tail is those rings pooled once the loop is
// over, so that no goroutine is the one that carries the clock and the tail
// is the family's rather than one goroutine's. The alternative, one goroutine
// timing on behalf of the rest, divides the samples the floor is counted from
// by the goroutine count, and the samples are what the floor was short of:
// [evictOpsForTailFloor] counts what the floor asks of a run either way.
const evictLatencySample = 8

// evictLatencyRing is how many timed writes the tail is taken over. The ring
// keeps the most recent, so a run longer than this reports the tail of its
// last sixteen thousand samples and says how many it kept.
const evictLatencyRing = 1 << 14

// evictLatencyMinSamples is the fewest timed writes a tail is reported over,
// and the count the run whose figures stand has to reach. A percentile over n
// samples is the sample at that fraction of the sorted n, so over a hundred
// samples the ninety-ninth is the largest of them, which is a maximum under a
// percentile's name; a thousand puts ten samples above it.
//
// What too few costs a row depends on how its family counts iterations,
// because that is what decides how many times the framework executes the
// cell, and the two families here count differently. The write-path cell
// counts with b.Loop, which ramps inside the one call the framework makes, so
// its only run is the run whose figures stand and a measurement run that
// timed fewer fails there and then. The mixed cell counts with b.N and is
// executed again for each larger count, the first time at a single iteration
// whose one access times a write if it misses and nothing if it hits, so that
// run is under this floor whichever it did; it reports the count it kept on
// every run, prints percentiles only over this floor, and fails on the run
// that ends the ramp alone, which [evictReportTail] says how it tells apart
// and [evictFiguresStand] decides. A smoke run under -short or a fixed count,
// whose loop covers nothing by design, is exempt in both families, as it is
// from the hit cell's pass.
const evictLatencyMinSamples = 1000

// evictMixedMissEvery is the most reads a mixed cell may take for one of them
// to miss: one read in this many has to miss, and so write, or the row is not
// the working point the family is named for.
//
// It is an assumption the cell holds itself to and not a figure anybody
// measured, as [harness.EvictHitCeiling] is for the hit family. A bounded
// mixed row keeps [evictMixedSizePct] of its footprint and reads that
// footprint through a Zipf trace, whose tail is asked for often enough that a
// store answering all but a few reads from a bound that size would be holding
// more than the bound; the share is set well under what a policy that ranked
// perfectly could reach, so that what it catches is a store that stopped
// evicting or a trace that stopped asking, and not a good policy. Two things
// rest on it: a row that missed more seldom says so beside its counts, by
// [evictCheckMissed], which names this and leaves the row standing because
// the share is a working point and not a fault; and [evictOpsForTailFloor]
// counts the operations the write tail's floor asks of a run from it, which
// is the check that does fail a row.
const evictMixedMissEvery = 10

// evictMixedCeiling is the most one operation of a mixed cell is taken to
// cost in wall time across [evictProcessors] goroutines, and it is what the
// registered loop is held against: a loop of [harness.BenchTime] makes the
// operations [evictOpsForTailFloor] asks for if no operation costs more than
// this.
//
// It is an assumption the family's constants are held to and not a figure
// anybody measured, as [harness.EvictHitCeiling] is for the hit family. An
// operation is a read of a sharded store and, on the reads that miss, a write
// that goes through the policy and its filter and evicts, with every
// goroutine contending for the shards, and the ceiling is set above what
// those come to on a machine the load gate admits. It is a ceiling and not a
// bound: no
// row fails for passing it, because the thing that goes wrong when an
// operation costs more is that the run makes too few of them for the write
// tail's floor, which the row already fails on and names.
const evictMixedCeiling = time.Microsecond

// evictHotKeys is how many of the most popular keys a parallel cell samples
// after its loop to prove the store still answers: at least one of them has
// to be resident, and every one that is has to carry a value of the right
// length. It is a sample rather than one key because a bounded store may be
// between evicting the hottest key and being asked for it again.
const evictHotKeys = 16

// evictFingerprint is what a replay of some of a cell's accesses came to: the
// counts two stores built from one configuration and given one sequence on
// one goroutine have to agree on, the fold over every access's outcome that
// makes the agreement hit for hit and refusal for refusal rather than total
// for total, and the set of keys the replay left resident.
type evictFingerprint struct {
	hits, inserted, overwritten, refused, rejected, evicted uint64
	entries                                                 int64
	// outcomes is [evictFold] over every access of the replay in the order
	// it happened, so that the counts above agreeing is not enough: the two
	// stores have to have answered each access alike.
	outcomes uint64
	// residents is [evictStore.residents] at the end of the replay, so that
	// the outcomes agreeing is not enough either: a population of fresh keys
	// is stored write for write whichever victim made room, and the two
	// stores have to have kept the same keys.
	residents uint64
}

// evictOutcome is what one access came to: whether the read hit, whether a
// write followed it, and how the store answered the write. A probe folds
// every access's outcome into its fingerprint by [evictFold], because two
// stores whose totals match can still have answered different accesses
// differently: two sketches hashed under different seeds can admit different
// keys and refuse the same number, and a probe that compared totals alone
// would call them the same store.
type evictOutcome struct {
	found, wrote bool
	write        evictWriteOutcome
}

// code renders the outcome as a small integer for the fold: the read's
// answer in the lowest bit, whether a write followed in the next, and the
// write's answer above them.
func (o evictOutcome) code() uint64 {
	c := uint64(o.write) << 2
	if o.wrote {
		c |= 2
	}
	if o.found {
		c |= 1
	}
	return c
}

// evictOutcomeMix is the multiplier [evictFold] spreads each outcome across
// the word with. It is the constant the splitmix generators use to spread
// consecutive integers, and any odd constant with its bits spread would do.
const evictOutcomeMix = 0x9E3779B97F4A7C15

// evictFold folds one access's outcome into a running fingerprint of the
// accesses before it. Mixing the outcome in before the multiply makes the
// result depend on the order as well as on the outcomes, which is what lets
// it tell apart two replays that answered the same accesses at different
// points.
func evictFold(h uint64, o evictOutcome) uint64 { return (h ^ o.code()) * evictOutcomeMix }

// reachedBound reports whether the accesses the fingerprint covers reached
// the state the seed decides: the store filled and its policy evicted or
// rejected, and where a filter stands in front of the policy the filter
// refused. A replay that got no further than filling the store is decided by
// which keys it asked for and nothing else, would agree under any seed and
// any hasher, and proves nothing about either, so a setup that compares two
// stores over such a replay fails on this rather than passing on it.
func (f evictFingerprint) reachedBound(filtered bool) error {
	if f.evicted == 0 && f.rejected == 0 {
		return errors.New("the replay never filled the store, so nothing the seed decides was reached")
	}
	if filtered && f.refused == 0 {
		return errors.New("the replay filled the store and the filter never refused a write, so nothing the sketch decides was reached")
	}
	return nil
}

// evictTurnover names what one iteration of the write-path cell does: it
// inserts a key the store has never held and deletes one. On the unbounded
// control the delete is of the key inserted a footprint of turnovers before,
// so the insert grows the store and the delete shrinks it and it stays at one
// size. On a bounded store the insert is answered by the policy, which evicts
// to make room or, on the policy that never discards an entry, turns the
// write away, and the delete is of a key of the pool's head, which no bounded
// store has ever held, so it finds nothing and makes no room for the insert
// after it; the population is the pool's tail, keys the loop never deletes,
// for the reason [harness.EvictWritePool] gives, and the cell asserts after
// its loop that no delete of a bounded store's found an entry, over every
// turnover the loop made. Both kinds of row make one insert and one delete
// per iteration and neither grows, which is what makes the two comparable.
const evictTurnover = "turnover"

// evictStore is a store of the memory package with the counters and the key
// scan resolved once, so that a cell's loop pays an interface call and not a
// feature lookup.
type evictStore struct {
	store iqkvs.ManagedStore
	stats iqkvs.Statser
	scan  iqkvs.Scanner
	ctx   context.Context
}

// evictNewStore builds the store a cell names: the bounded table at the
// column's policy and filter under the cell's seed, or one of the unbounded
// controls, at the statistics mode the cell asks for, with its hasher seeded
// from the harness's seed.
func evictNewStore(p harness.EvictParams, stats memory.StatsMode) (*evictStore, error) {
	return evictNewStoreHashed(p, stats, harness.Seed)
}

// evictNewStoreHashed is [evictNewStore] with the hasher's seed as a
// parameter, so that a test can show that a probe's fingerprint moves with
// the hasher; every cell hashes under the harness's seed.
//
// The bounded table is built through the constructor a caller uses for a
// cache, which resolves to the same table under either front end. The
// controls are resolved through the harness's engine table so that their
// names are the names the sweeps use. Every store takes the seeded hasher in
// place of the maphash it would build for itself, for the reason the file
// comment gives, and the seed reaches the bounded table alone because the
// memory package refuses it beside a store that builds nothing for it to
// seed. A configuration the package refuses is returned as an error rather
// than a panic so that a test can ask about a configuration without a
// benchmark to fail.
func evictNewStoreHashed(p harness.EvictParams, stats memory.StatsMode, hashSeed uint64) (*evictStore, error) {
	cfg := memory.Config{
		ExpectedEntries: p.Keys,
		Shards:          p.Shards,
		Hasher:          ihash.NewWyHashSeeded(hashSeed),
		Stats:           stats,
	}
	var store iqkvs.ManagedStore
	switch p.Engine {
	case harness.EvictBoundedEngine:
		cfg.MaxEntries = int64(p.Bound)
		cfg.Eviction = p.Policy
		cfg.Admission = p.Filter
		cfg.EvictionSeed = p.Seed
		if err := cfg.Validate(memory.EngineStriped); err != nil {
			return nil, err
		}
		store = memory.NewBalancedCache(cfg)
	default:
		if p.Seed != 0 {
			return nil, errors.New("the control " + p.Engine + " has no policy to seed and the cell names a seed")
		}
		e, err := harness.ExpiryEngineOf(p.Engine)
		if err != nil {
			return nil, err
		}
		cfg.Engine = e.Kind
		front := memory.EngineStriped
		if e.ReadMostly {
			front = memory.EngineCOW
		}
		if err := cfg.Validate(front); err != nil {
			return nil, err
		}
		switch {
		case e.ReadMostly:
			store = memory.NewReadMostly(cfg)
		default:
			store = memory.NewBalanced(cfg)
		}
	}
	features := iqkvs.FeaturesOf(store)
	st, ok := features.Statser()
	if !ok {
		_ = store.Close()
		return nil, errors.New("the store reports no statistics")
	}
	scan, ok := features.Scanner()
	if !ok {
		_ = store.Close()
		return nil, errors.New("the store offers no key scan")
	}
	return &evictStore{store: store, stats: st, scan: scan, ctx: context.Background()}, nil
}

// residents returns a fingerprint of the set of keys the store holds, the
// same whatever order the keys come in, taken through the store's key scan.
// The scan walks each shard under its read lock and records nothing with the
// policy, in the table's own words, so it can be taken of the store a cell
// keeps without changing the state its loop starts from; a read of each key
// would be recorded as a hit and promote it. The keys are hashed here and
// not by the store's hasher, so that two stores holding one set fingerprint
// alike under different hashers.
func (s *evictStore) residents() uint64 {
	var h uint64
	for key, err := range s.scan.Keys(s.ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			panic(err)
		}
		h += evictKeyMix(key)
	}
	return h
}

// entries returns how many keys the store holds, counted through the key
// scan. It is what a cell holds a bounded store's bound to, for the reason
// [evictBoundHeld] gives, and it is taken through the same scan
// [evictStore.residents] is taken through and so under the same terms: each
// shard under its read lock, with nothing recorded against the policy.
func (s *evictStore) entries() int {
	n := 0
	for _, err := range s.scan.Keys(s.ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			panic(err)
		}
		n++
	}
	return n
}

// evictKeyMix hashes a key for [evictStore.residents], by the multiply and
// exclusive-or over the bytes that FNV-1a uses, with its offset and prime.
func evictKeyMix(key string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(key) {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return h
}

// get reads a key, panicking on an error because no store here returns one.
func (s *evictStore) get(key string) ([]byte, bool) {
	v, found, err := s.store.Get(s.ctx, key)
	if err != nil {
		panic(err)
	}
	return v, found
}

// close releases the store. It is safe on a nil store, because a cell defers
// it before its setup has built one and a setup that fails runs the defer.
func (s *evictStore) close() {
	if s != nil {
		_ = s.store.Close()
	}
}

// evictWriteOutcome is what a write to a bounded store can come to.
type evictWriteOutcome uint8

// The outcomes: stored, turned away by the admission filter, or turned away
// by a policy that will not make room.
const (
	evictStored evictWriteOutcome = iota
	evictRefused
	evictRejected
)

// set writes a key and classifies the outcome. A refusal is an outcome and
// not an error, because a filtered store refusing a key it judges not worth
// a resident is the filter working, and a reject policy turning a write away
// is that policy working; anything else is a failure of the cell.
func (s *evictStore) set(key string, value []byte) evictWriteOutcome {
	err := s.store.Set(s.ctx, key, value)
	switch {
	case err == nil:
		return evictStored
	case errors.Is(err, memory.ErrNotAdmitted):
		return evictRefused
	case errors.Is(err, iqkvs.ErrCapacity):
		return evictRejected
	default:
		panic(err)
	}
}

// evictValueRings returns one ring of distinct values per value length the
// traces write, indexed as [harness.EvictTrace.ValueClass] indexes them, so
// that consecutive writes to a key differ for the reason [harness.Params.Values]
// gives.
func evictValueRings() [][][]byte {
	lens := harness.EvictValueLens()
	out := make([][][]byte, len(lens))
	for i, n := range lens {
		out[i] = harness.Params{ValueLen: n}.Values()
	}
	return out
}

// evictHitParams returns the parameters of one hit cell, and is the one place
// they are written so that the enumeration a test counts and the cell a run
// executes cannot differ.
func evictHitParams(trace string, size int, c harness.EvictColumn, access string) harness.EvictParams {
	return harness.EvictParams{
		Engine: harness.EvictBoundedEngine, Policy: c.Policy, Filter: c.Filter, Seed: evictSeed,
		Trace: trace, Keys: harness.EvictHitKeys, KeyLen: evictKeyLen, ValueLen: evictValueLen,
		SizePct: size, Bound: harness.EvictBoundFor(harness.EvictHitKeys, size),
		Shards: evictHitShards, Access: access,
	}
}

// evictHitCells returns every hit cell, in the order the benchmark runs them:
// trace, then size, then column, then access shape, so that the rows a
// decision compares, every column at one trace and one size, sit together.
func evictHitCells() []harness.EvictParams {
	var out []harness.EvictParams
	for _, trace := range harness.EvictTraceNames() {
		for _, size := range harness.EvictSizes() {
			for _, c := range harness.EvictColumns() {
				for _, access := range c.Accesses() {
					out = append(out, evictHitParams(trace, size, c, access))
				}
			}
		}
	}
	return out
}

// evictHitPaths returns the full name of every hit cell, as go test prints
// it.
func evictHitPaths() []string {
	cells := evictHitCells()
	out := make([]string, 0, len(cells))
	for _, p := range cells {
		out = append(out, "BenchmarkEvictHitRatio/"+p.Name())
	}
	return out
}

// BenchmarkEvictHitRatio measures the hit ratio of every column on every
// trace at every cache size (B-EV-01).
//
// A cell warms its store with one whole pass of the trace before the timer
// starts, so that the timed region measures the steady state and not the
// cold start, and then runs the trace on, one access per iteration, from
// where the warm-up left it. What it reports is the hit ratio over the first
// whole pass after the warm-up and nothing later, so that the ratio is the
// pattern's and not a fragment's and does not move with how far the loop
// got: the loop runs on past that pass for as long as the bench time asks,
// the row reports how many passes it covered in all, and a measurement run
// that covered less than one pass has no ratio to report and fails instead.
// The store counts its reads exactly for this family, so that the cell's own
// count of what came back can be checked against the store's after the
// loop; the counting is a word written per read and the cell's time is not
// what this family measures.
//
// The store is empty when the warm-up begins and is populated by nothing but
// the trace, so its resident set is the one its policy built from the
// pattern and no order the cell chose reaches the policy.
func BenchmarkEvictHitRatio(b *testing.B) {
	for _, p := range evictHitCells() {
		b.Run(p.Name(), func(b *testing.B) { evictRunHitCell(b, p) })
	}
}

// evictHitWorker drives one hit cell: the store, the trace, the keys and the
// values, and the counts of what happened.
type evictHitWorker struct {
	p       harness.EvictParams
	store   *evictStore
	trace   *harness.EvictTrace
	keys    []string
	values  [][][]byte
	rewrite bool

	reads, hits           uint64
	costRead, costHit     uint64
	inserted, overwritten uint64
	refused, rejected     uint64
	writes                int
	last                  int
	local                 int
	before                iqkvs.Stats
	next                  int
	// outcomes is the fold over every access a replay made since the last
	// reset, as the fingerprint carries it; the timed loop leaves it alone.
	outcomes uint64
	// passEnd is the first access after the pass the ratio is taken over,
	// which is the first whole pass after the warm-up, and pass is what the
	// counts came to when the loop reached it; taken reports whether it did.
	passEnd int
	pass    evictHitCounts
	taken   bool
	// wall is the access the timed loop must not reach on a trace with a
	// throwaway pool, [harness.EvictHitWall], and is negative on a trace
	// without one, which no access index equals.
	wall int
}

// evictHitCounts is what a hit cell's accesses came to over a region: the
// reads and the hits, plain and weighted by what a hit saved, the writes by
// outcome, and what the store evicted. It is what the row reports, taken at
// the end of the pass the ratio is over rather than at the end of the loop,
// so that every number in the row is that pass's.
type evictHitCounts struct {
	reads, hits           uint64
	costRead, costHit     uint64
	inserted, overwritten uint64
	refused, rejected     uint64
	evicted               uint64
}

// evictHitSetup builds the cell's store and warms it with one pass of the
// trace. It takes a testing.TB so that a test can build what a cell builds
// and ask about it.
//
// It builds the store twice. The first is a probe: it replays the whole
// warm-up pass and is closed, and the store the cell keeps replays the same
// pass and has to come to the same counts, hit for hit and refusal for
// refusal, and hold the same keys, before the loop begins. Two stores built
// from one configuration
// on one goroutine agree at every step when the seed reaches the policy and
// the filter and the hasher is the same, which is the memory package's own
// statement of what its seed decides, so a cell whose two stores disagree is
// a cell whose ratio would be a draw, and it fails here rather than printing
// one. The probe is the whole pass rather than an opening of it because a
// replay that stops short of filling the store is decided by key identity
// alone and agrees under any seed, and the setup fails unless the pass got
// past the bound, by [evictFingerprint.reachedBound], so that a size or a
// trace on which it did not would fail loudly rather than pass a probe that
// proves nothing. TestEvictProbesSeeTheSeed and TestEvictProbesSeeTheHasher
// hold the probe to having teeth.
func evictHitSetup(tb testing.TB, p harness.EvictParams) *evictHitWorker {
	tb.Helper()
	trace, err := harness.EvictNewTrace(p.Trace, p.Keys, p.Bound)
	if err != nil {
		tb.Fatal(err)
	}
	if err := trace.Check(); err != nil {
		tb.Fatal(err)
	}
	keys := harness.EvictKeys(trace.Distinct(), p.KeyLen)
	values := evictValueRings()
	probe := evictNewHitWorker(tb, p, trace, keys, values)
	probe.replay(0, trace.Len())
	want := probe.fingerprint()
	probe.close()
	if err := want.reachedBound(p.Filter != ""); err != nil {
		tb.Fatalf("the warm-up pass of the %s trace against a bound of %d came to %+v: %v; the probe cannot see the seed and the cell proves nothing",
			p.Trace, p.Bound, want, err)
	}
	w := evictNewHitWorker(tb, p, trace, keys, values)
	w.replay(0, trace.Len())
	if got := w.fingerprint(); got != want {
		tb.Fatalf("two stores built from the cell's configuration disagree over the warm-up pass of the %s trace, %+v and then %+v; "+
			"the seed or the hasher does not reach the store, and a ratio it printed would be a draw", p.Trace, want, got)
	}
	w.next = trace.Len()
	w.passEnd = 2 * trace.Len()
	w.verify(tb)
	w.reset()
	return w
}

// evictNewHitWorker builds a worker over a fresh store of the cell's
// configuration, with the trace, the keys and the values it shares with its
// probe.
func evictNewHitWorker(tb testing.TB, p harness.EvictParams, trace *harness.EvictTrace, keys []string, values [][][]byte) *evictHitWorker {
	tb.Helper()
	return evictNewHitWorkerHashed(tb, p, trace, keys, values, harness.Seed)
}

// evictNewHitWorkerHashed is [evictNewHitWorker] with the hasher's seed as a
// parameter, for the reason [evictNewStoreHashed] takes one.
func evictNewHitWorkerHashed(tb testing.TB, p harness.EvictParams, trace *harness.EvictTrace, keys []string, values [][][]byte, hashSeed uint64) *evictHitWorker {
	tb.Helper()
	store, err := evictNewStoreHashed(p, memory.StatsExact, hashSeed)
	if err != nil {
		tb.Fatal(err)
	}
	w := &evictHitWorker{
		p: p, store: store, trace: trace, keys: keys, values: values,
		rewrite: p.Access == harness.EvictAccessRewrite,
		last:    -1,
		wall:    -1,
	}
	if trace.Rotates() {
		w.wall = harness.EvictHitWall
	}
	w.before = store.stats.Stats()
	return w
}

// replay performs the accesses from lo up to hi of the trace and folds what
// each came to into the fingerprint. The fold is here and not in step so
// that the timed loop, which calls step directly, does no work of the cell's
// own beside the access.
func (w *evictHitWorker) replay(lo, hi int) {
	for i := lo; i < hi; i++ {
		w.outcomes = evictFold(w.outcomes, w.step(i))
	}
}

// fingerprint returns what the worker's accesses since its last reset came
// to, as the counts two stores built alike have to agree on.
func (w *evictHitWorker) fingerprint() evictFingerprint {
	st := w.store.stats.Stats()
	return evictFingerprint{
		hits: w.hits, inserted: w.inserted, overwritten: w.overwritten,
		refused: w.refused, rejected: w.rejected,
		entries: st.Entries, evicted: st.Evicted - w.before.Evicted,
		outcomes: w.outcomes, residents: w.store.residents(),
	}
}

// counts returns what the worker's accesses since its last reset came to, as
// the row reports them.
func (w *evictHitWorker) counts() evictHitCounts {
	return evictHitCounts{
		reads: w.reads, hits: w.hits, costRead: w.costRead, costHit: w.costHit,
		inserted: w.inserted, overwritten: w.overwritten, refused: w.refused, rejected: w.rejected,
		evicted: w.store.stats.Stats().Evicted - w.before.Evicted,
	}
}

// step performs access i of the trace: a read, and then a write of the key
// on a miss, or on every access under the rewrite shape. It returns what the
// access came to, which a replay folds into the fingerprint and the timed
// loop discards.
func (w *evictHitWorker) step(i int) evictOutcome {
	k := w.trace.At(i)
	v, found := w.store.get(w.keys[k])
	cost := uint64(w.trace.Cost(k))
	w.reads++
	w.costRead += cost
	if found {
		w.hits++
		w.costHit += cost
		w.local += len(v)
	}
	o := evictOutcome{found: found}
	if !found || w.rewrite {
		o.wrote, o.write = true, w.write(k, found)
	}
	return o
}

// write stores key k with the next value of its length's ring, counts the
// outcome and returns it. A key that was resident is an overwrite, which
// changes no entry count; a key that was not is an insertion, which is what
// the bound's arithmetic in [evictHitWorker.verify] counts.
func (w *evictHitWorker) write(k int, resident bool) evictWriteOutcome {
	ring := w.values[w.trace.ValueClass(k)]
	outcome := w.store.set(w.keys[k], ring[w.writes%len(ring)])
	switch outcome {
	case evictStored:
		switch {
		case resident:
			w.overwritten++
		default:
			w.inserted++
		}
		w.last = k
	case evictRefused:
		w.refused++
	case evictRejected:
		w.rejected++
	}
	w.writes++
	return outcome
}

// close releases the worker's store, and is safe on a nil worker for the
// reason [evictStore.close] is.
func (w *evictHitWorker) close() {
	if w != nil {
		w.store.close()
	}
}

// reset zeroes the counts and takes the statistics the timed region is
// measured against, so that the warm-up is not part of what is reported.
func (w *evictHitWorker) reset() {
	w.reads, w.hits, w.costRead, w.costHit = 0, 0, 0, 0
	w.inserted, w.overwritten, w.refused, w.rejected = 0, 0, 0, 0
	w.pass, w.taken = evictHitCounts{}, false
	w.outcomes = 0
	w.before = w.store.stats.Stats()
}

// verify checks the store against what the cell did since the last reset.
//
// Three things are held. The last key the cell stored is still there with a
// value of its length, which is the sampled result the design asks
// for and, on a single goroutine, a key nothing else could have displaced.
// The store holds no more entries than its bound. And the store's own count
// of reads and hits over the region agrees with the cell's, and what the
// cell inserted less what the store grew by is what the store says it
// evicted, so a cell whose hit ratio came from reads that did not happen, or
// a store that lost an entry it did not count, fails here rather than
// printing a ratio.
func (w *evictHitWorker) verify(tb testing.TB) {
	tb.Helper()
	st := w.store.stats.Stats()
	if w.last >= 0 {
		v, found := w.store.get(w.keys[w.last])
		want := harness.EvictValueLens()[w.trace.ValueClass(w.last)]
		if err := harness.Verify(make([]byte, want), v, found); err != nil {
			tb.Fatalf("the last key the cell stored, %d: %v", w.last, err)
		}
	}
	if st.Entries > int64(w.p.Bound) {
		tb.Fatalf("the store holds %d entries against a bound of %d", st.Entries, w.p.Bound)
	}
	if gets, hits := st.Gets-w.before.Gets, st.Hits-w.before.Hits; gets != w.reads || hits != w.hits {
		tb.Fatalf("the cell counted %d reads of which %d hit and the store counted %d and %d", w.reads, w.hits, gets, hits)
	}
	evicted := st.Evicted - w.before.Evicted
	grew := st.Entries - w.before.Entries
	if int64(w.inserted)-grew != int64(evicted) {
		tb.Fatalf("the cell inserted %d entries, the store grew by %d and reports %d evictions; the bound's arithmetic does not add up",
			w.inserted, grew, evicted)
	}
}

// report records what the timed region did: the passes it covered and the
// share of the throwaway pool it used, over the whole region, and every
// ratio over the first whole pass alone, which is one number on every run
// that reached the end of it and is absent from a run that did not. A
// measurement run that did not reach it fails, naming the ceiling the loop's
// length was held against, because a loop of the registered length covers a
// pass unless an access cost more than [harness.EvictHitCeiling].
func (w *evictHitWorker) report(b *testing.B) {
	b.Helper()
	if w.reads == 0 {
		return
	}
	reads := float64(w.reads)
	passes := reads / float64(w.trace.Len())
	b.ReportMetric(passes, "passes")
	if w.wall > 0 {
		// What fraction of the throwaway pool's passes after the warm-up the
		// loop used, so that the margin the wall leaves is visible in the row.
		b.ReportMetric(reads/float64(w.wall-w.trace.Len()), "poolused")
	}
	if !w.taken {
		if evictMeasurementRun() {
			b.Errorf("the timed region covered %.3f of a pass of the %s trace, and the hit ratio is the ratio over the first whole pass; "+
				"a loop of %v covers a pass only if an access costs no more than %v, so run the family at the registered loop on a machine the gate admits; "+
				"a smoke run passes -short or a fixed count and is exempt", passes, w.p.Trace, harness.EvictHitBenchTime, harness.EvictHitCeiling)
		}
		return
	}
	c := w.pass
	n := float64(c.reads)
	b.ReportMetric(100*float64(c.hits)/n, "hit%")
	if w.p.Trace == harness.EvictTraceCostWeighted {
		b.ReportMetric(100*float64(c.costHit)/float64(c.costRead), "costhit%")
	}
	b.ReportMetric(float64(c.inserted)/n, "insert/op")
	b.ReportMetric(float64(c.refused)/n, "refused/op")
	b.ReportMetric(float64(c.rejected)/n, "rejected/op")
	b.ReportMetric(float64(c.evicted)/n, "evict/op")
}

// evictFixedCount reports whether this run's loops were given an iteration
// count rather than a time, which is what -benchtime=1x does. Such a run
// proves a cell runs and times its setup, and its loop covers nothing a ratio
// could be taken over, so the check that a measurement covered a whole pass
// does not apply to it any more than it applies to a -short run.
func evictFixedCount() bool {
	f := flag.Lookup("test.benchtime")
	return f != nil && strings.HasSuffix(f.Value.String(), "x")
}

// evictMeasurementRun reports whether this run's loops are meant to cover
// what a row's ratio or tail is taken over: a run that is neither a -short
// smoke pass nor one at a fixed count. The checks that a loop covered a whole
// pass or timed enough writes for a percentile apply to such a run and to no
// other.
func evictMeasurementRun() bool { return !testing.Short() && !evictFixedCount() }

// evictRunHitCell runs one hit cell.
//
// Two compares sit in the timed loop, on the same footing as the write
// cell's one. The first, that the next access is short of the wall, is the
// assertion the throwaway pools' sizing rests on: a loop that reached the
// wall fails here, naming the floor the pool was sized on, rather than
// reading the warm-up's throwaway keys a second time. The second, that the
// next access is not the first after the pass the ratio is over, takes the
// counts once at that point, so that the row's ratios are the pass's however
// far the loop then runs.
func evictRunHitCell(b *testing.B, p harness.EvictParams) {
	var w *evictHitWorker
	harness.Setup(b, func() { w = evictHitSetup(b, p) })
	defer w.close()

	i := w.next
	b.ReportAllocs()
	for b.Loop() {
		if i == w.wall {
			b.Fatalf("the loop reached access %d, where the %s trace's throwaway pool of %d passes comes round and the next throwaway key is one the store has seen; "+
				"the pool holds a loop of %v at %v an access, so run the family at the registered loop or lower the floor",
				i, p.Trace, harness.EvictRotations, harness.EvictHitBenchTime, harness.EvictHitFloor)
		}
		if i == w.passEnd {
			w.pass, w.taken = w.counts(), true
		}
		w.step(i)
		i++
	}
	b.StopTimer()
	sink = w.local
	w.report(b)
	w.verify(b)
}

// evictCostStore is one store the cost cells run: a bounded column, or an
// unbounded control.
type evictCostStore struct {
	engine string
	column harness.EvictColumn
}

// evictCostStores returns every store the cost families run: the two
// controls first, so that they head a table, and then every column.
func evictCostStores() []evictCostStore {
	columns := harness.EvictColumns()
	controls := harness.EvictControlEngines()
	out := make([]evictCostStore, 0, len(controls)+len(columns))
	for _, e := range controls {
		out = append(out, evictCostStore{engine: e})
	}
	for _, c := range columns {
		out = append(out, evictCostStore{engine: harness.EvictBoundedEngine, column: c})
	}
	return out
}

// evictWriteStores returns every store the write-path family runs: the two
// controls and every column without a filter, in the order [evictCostStores]
// lists them. No filtered column is among them, for the reason
// BenchmarkEvictWritePath gives.
func evictWriteStores() []evictCostStore {
	var out []evictCostStore
	for _, s := range evictCostStores() {
		if s.column.Filter == "" {
			out = append(out, s)
		}
	}
	return out
}

// evictLastFilteredStore returns the last column with a filter the cost
// families run, for the tests that time or build a store with a filter beside
// every shard's policy, and fails the test if the memory package accepts no
// filter, because a test that quietly timed an unfiltered store under a
// filtered one's name would be the coverage claim the third check refuted.
func evictLastFilteredStore(tb testing.TB) evictCostStore {
	tb.Helper()
	for _, s := range slices.Backward(evictCostStores()) {
		if s.column.Filter != "" {
			return s
		}
	}
	tb.Fatal("no column has a filter")
	return evictCostStore{}
}

// evictParallelisms returns the processor counts the read-path family runs
// at: one, and the campaign's cap.
func evictParallelisms() []int { return []int{1, evictProcessors} }

// evictCostParams returns the parameters every cost cell shares: the store,
// the headline key and value lengths, the footprint, the shard count, and on
// a bounded store the seed. The bound is the family's to set, because each
// family bounds the store differently.
func evictCostParams(s evictCostStore) harness.EvictParams {
	p := harness.EvictParams{
		Engine: s.engine, Policy: s.column.Policy, Filter: s.column.Filter,
		Trace: harness.EvictTraceZipf, Keys: scaleKeys(evictCostKeys),
		KeyLen: evictKeyLen, ValueLen: evictValueLen, Shards: evictCostShards,
	}
	if s.engine == harness.EvictBoundedEngine {
		p.Seed = evictSeed
	}
	return p
}

// evictReadPathParams returns the parameters of one read-path cell.
func evictReadPathParams(s evictCostStore, parallel int) harness.EvictParams {
	p := evictCostParams(s)
	p.Parallel = parallel
	if s.engine == harness.EvictBoundedEngine {
		p.Bound = evictReadHeadroom * p.Keys
	}
	return p
}

// evictWritePathParams returns the parameters of one write-path cell.
func evictWritePathParams(s evictCostStore) harness.EvictParams {
	p := evictCostParams(s)
	p.Trace = ""
	p.Write = evictTurnover
	if s.engine == harness.EvictBoundedEngine {
		p.SizePct = evictWriteSizePct
		p.Bound = harness.EvictBoundFor(p.Keys, evictWriteSizePct)
	}
	return p
}

// evictMixedParams returns the parameters of one mixed cell.
func evictMixedParams(s evictCostStore) harness.EvictParams {
	p := evictCostParams(s)
	p.Parallel = evictProcessors
	p.Access = harness.EvictAccessReadThrough
	if s.engine == harness.EvictBoundedEngine {
		p.SizePct = evictMixedSizePct
		p.Bound = harness.EvictBoundFor(p.Keys, evictMixedSizePct)
	}
	return p
}

// The benchmark functions of the cost families, as their paths begin.
const (
	evictReadPathFamily  = "BenchmarkEvictReadPath"
	evictWritePathFamily = "BenchmarkEvictWritePath"
	evictMixedFamily     = "BenchmarkEvictMixed"
)

// evictCostCell is one cell of a cost family: the family it belongs to and
// its parameters.
type evictCostCell struct {
	family string
	params harness.EvictParams
}

// path returns the cell's full name, as go test prints it before the
// processor suffix.
func (c evictCostCell) path() string { return c.family + "/" + c.params.Name() }

// evictCostCells returns every cost cell, in the order the families run
// them.
func evictCostCells() []evictCostCell {
	stores := evictCostStores()
	out := make([]evictCostCell, 0, len(stores)*(len(evictParallelisms())+2))
	for _, s := range stores {
		for _, parallel := range evictParallelisms() {
			out = append(out, evictCostCell{evictReadPathFamily, evictReadPathParams(s, parallel)})
		}
	}
	for _, s := range evictWriteStores() {
		out = append(out, evictCostCell{evictWritePathFamily, evictWritePathParams(s)})
	}
	for _, s := range stores {
		out = append(out, evictCostCell{evictMixedFamily, evictMixedParams(s)})
	}
	return out
}

// evictCostPaths returns the full name of every cost cell.
func evictCostPaths() []string {
	cells := evictCostCells()
	out := make([]string, 0, len(cells))
	for _, c := range cells {
		out = append(out, c.path())
	}
	return out
}

// evictPin holds the goroutines of a cell to the processor count in its name,
// for the reason the statistics cell gives. Under the runner at its default a
// row at [evictProcessors] is already at what was passed as -cpu, so this
// changes nothing, and a one-processor row is lowered to one; under a bare go
// test on a larger machine it is what stops the cell running more goroutines
// than its name says; and under a run given more with -procs it lowers every
// row to the count in its name. The suffix go test puts on the name says the
// -cpu count whichever it is. It returns what the runtime was pinned to, which
// the cell checks against the name once the loop is over.
func evictPin(b *testing.B, parallel int) int {
	b.Helper()
	prev := runtime.GOMAXPROCS(parallel)
	b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	return runtime.GOMAXPROCS(0)
}

// evictSkipUnlessProcessors ends a parallel cell on a machine with fewer
// processors than its name, rather than time-sharing the same goroutines
// over fewer cores and calling the result a measurement at that count.
func evictSkipUnlessProcessors(b *testing.B, parallel int) {
	b.Helper()
	if n := runtime.NumCPU(); n < parallel {
		b.Skipf("the cell needs %d processors and this machine has %d", parallel, n)
	}
}

// evictCheckProcessors asserts, from inside a parallel cell, that the store
// ran under the processor count its name carries and that the loop ran that
// many goroutines.
func evictCheckProcessors(b *testing.B, named, built, started int) {
	b.Helper()
	if built != named {
		b.Fatalf("the cell is named for %d processors and the runtime was pinned to %d", named, built)
	}
	if started != named {
		b.Fatalf("the cell is named for %d processors and the loop ran %d goroutines", named, started)
	}
}

// evictVerifyHot samples the most popular keys after a parallel cell's loop:
// at least one of the first [evictHotKeys] has to be resident, and every one
// that is has to carry a value of the cell's length. On the controls every
// one is resident; on a bounded store the sample is what proves the cache
// still answers for its working set.
func evictVerifyHot(tb testing.TB, s *evictStore, keys []string, valueLen int) {
	tb.Helper()
	found := 0
	for _, k := range keys[:min(evictHotKeys, len(keys))] {
		v, ok := s.get(k)
		if !ok {
			continue
		}
		if err := harness.Verify(make([]byte, valueLen), v, ok); err != nil {
			tb.Fatalf("key %q: %v", k, err)
		}
		found++
	}
	if found == 0 {
		tb.Fatalf("none of the %d most popular keys is resident, so the store is not answering for its working set", evictHotKeys)
	}
}

// evictPopulate writes every key once, cycling through the value ring so that
// no two keys of one ring position share a value, and returns what the writes
// came to. It writes them in index order, so a caller populating a store that
// ranks its entries has to say why the order reaches nothing.
func evictPopulate(s *evictStore, keys []string, values [][]byte) evictFingerprint {
	var f evictFingerprint
	for i, k := range keys {
		o := evictOutcome{wrote: true, write: s.set(k, values[i%len(values)])}
		switch o.write {
		case evictStored:
			f.inserted++
		case evictRefused:
			f.refused++
		case evictRejected:
			f.rejected++
		}
		f.outcomes = evictFold(f.outcomes, o)
	}
	st := s.stats.Stats()
	f.entries, f.evicted, f.residents = st.Entries, st.Evicted, s.residents()
	return f
}

// evictParallelCell is what the goroutines of a parallel cost cell share: the
// store, one stream per goroutine, and the keys and values every stream's
// indices resolve to.
type evictParallelCell struct {
	store   *evictStore
	streams []*harness.EvictTrace
	keys    []string
	values  [][]byte
	// start is the position in its own stream each goroutine begins at,
	// which is where the setup's warm-up left every stream.
	start int
	// lats is one write-tail ring per goroutine slot of the mixed cell, built
	// here rather than inside RunParallel because a ring allocated there is
	// allocated inside the timed region on every run of the ramp and counted
	// in the row's allocation column. It is nil on a read-path cell, which
	// makes no write, and on an unbounded control, whose reads all hit and
	// whose row reports no tail.
	lats []*harness.ExpiryLatencies
}

// ring returns the ring goroutine g times its sample of writes into, and nil
// when the cell times none. A goroutine past the rings the cell built gets
// nil rather than a neighbour's ring, because a loop started with more
// goroutines than the cell is named for is a cell [evictCheckProcessors]
// fails by name, and a tail pooled from a ring two goroutines shared would be
// the wrong tail reported under the right name.
func (c *evictParallelCell) ring(g int) *harness.ExpiryLatencies {
	if g < 0 || g >= len(c.lats) {
		return nil
	}
	return c.lats[g]
}

// evictSamples reads every sample a ring holds back, sorted.
//
// The harness exposes a ring through its percentiles alone, and a percentile
// at the middle of each sample's own share of the distribution is that sample
// exactly, so asking for as many percentiles as the ring holds hands the
// sorted samples back; TestEvictSamplesAreRecoveredExactly holds the
// arithmetic. It is how this file pools the per-goroutine rings of a parallel
// cell without a second ring type.
//
// The sweep family in this package holds the same arithmetic under a name of
// its own, and the two are one function written twice. Both files are in one
// package, so nothing but the writing stops either calling the other, and the
// reason the copy was made, that a family reaching into another family's
// helpers stops compiling when that family is rewritten, is a reason about
// packages and not about two files of one. What the tree wants is a reader of
// a ring, or a merge of two, on the harness that owns the ring type; until it
// has one this is a known gap with a test on each side rather than a design.
func evictSamples(l *harness.ExpiryLatencies) []int64 {
	n := l.Kept()
	if n == 0 {
		return nil
	}
	ps := make([]float64, n)
	for i := range ps {
		ps[i] = 100 * (float64(i) + 0.5) / float64(n)
	}
	return l.Percentiles(ps...)
}

// tail returns the cell's rings pooled into one, which is what a row's write
// tail is taken over: a percentile is then over every goroutine's sampled
// write and not over whichever goroutine held slot nought. It is called after
// the timer is stopped, so the sorting it does is not what the row measured.
func (c *evictParallelCell) tail() *harness.ExpiryLatencies {
	kept := 0
	for _, r := range c.lats {
		kept += r.Kept()
	}
	pool := harness.ExpiryLatencyRing(max(kept, 1))
	for _, r := range c.lats {
		for _, ns := range evictSamples(r) {
			pool.Add(ns)
		}
	}
	return pool
}

// evictLatencyRings builds one write-tail ring per goroutine slot, in the
// setup, for the reason [evictParallelCell.lats] gives.
func evictLatencyRings(n int) []*harness.ExpiryLatencies {
	out := make([]*harness.ExpiryLatencies, n)
	for i := range out {
		out[i] = harness.ExpiryLatencyRing(evictLatencyRing)
	}
	return out
}

// close releases the cell's store, and is safe on a nil cell for the reason
// [evictStore.close] is.
func (c *evictParallelCell) close() {
	if c != nil {
		c.store.close()
	}
}

// stream returns the stream goroutine g walks. It wraps rather than panics
// on a goroutine past the count, so that a loop started with more goroutines
// than the cell is named for reaches [evictCheckProcessors], which fails the
// cell naming both counts, rather than dying in a goroutine that cannot.
func (c *evictParallelCell) stream(g int) *harness.EvictTrace {
	return c.streams[g%len(c.streams)]
}

// evictStreams builds and checks one stream per goroutine of a parallel
// cell.
func evictStreams(tb testing.TB, p harness.EvictParams) []*harness.EvictTrace {
	tb.Helper()
	streams, err := harness.EvictNewStreams(p.Trace, p.Keys, p.Bound, max(p.Parallel, 1))
	if err != nil {
		tb.Fatal(err)
	}
	for _, t := range streams {
		if err := t.Check(); err != nil {
			tb.Fatal(err)
		}
	}
	return streams
}

// BenchmarkEvictReadPath measures what each column's bookkeeping adds to a
// read that hits, on one processor and on [evictProcessors], with no write in
// the timed region (B-EV-01).
//
// The store holds every key the streams can ask for, at a bound with headroom
// on the bounded columns, so every read hits and the only work in the loop
// is the read and whatever the policy does to record it. The cell checks that
// every read did hit, because a row on which some reads missed would be
// measuring the miss path under the read path's name. The two rows of one
// column read against the two rows of the unbounded controls are the
// read-side write traffic, as the file comment says.
func BenchmarkEvictReadPath(b *testing.B) {
	for _, s := range evictCostStores() {
		for _, parallel := range evictParallelisms() {
			p := evictReadPathParams(s, parallel)
			b.Run(p.Name(), func(b *testing.B) { evictRunReadPath(b, p) })
		}
	}
}

// evictReadSetup builds the read-path cell: a store holding every key, and a
// stream per goroutine.
//
// The keys are written in index order, and the order reaches no policy's
// ranking: the bound has headroom over every key, so nothing is ever chosen
// for eviction, and what a read costs is what recording it costs, which is
// the same for a key inserted first and one inserted last. The cell holds the
// store to that by checking that no read missed.
func evictReadSetup(tb testing.TB, p harness.EvictParams) *evictParallelCell {
	tb.Helper()
	streams := evictStreams(tb, p)
	s, err := evictNewStore(p, memory.StatsOff)
	if err != nil {
		tb.Fatal(err)
	}
	c := &evictParallelCell{
		store: s, streams: streams,
		keys:   harness.EvictKeys(streams[0].Distinct(), p.KeyLen),
		values: harness.Params{ValueLen: p.ValueLen}.Values(),
	}
	evictPopulate(s, c.keys, c.values)
	evictVerifyHot(tb, s, c.keys, p.ValueLen)
	return c
}

// evictRunReadPath runs one read-path cell.
//
// Each goroutine owns its own counters and its own stream, so that no shared
// counter and no shared sequence is measured by accident; the counts are
// summed once each goroutine finishes.
func evictRunReadPath(b *testing.B, p harness.EvictParams) {
	evictSkipUnlessProcessors(b, p.Parallel)
	var (
		c     *evictParallelCell
		built int
	)
	harness.Setup(b, func() {
		built = evictPin(b, p.Parallel)
		c = evictReadSetup(b, p)
	})
	defer c.close()

	var (
		mu    sync.Mutex
		slot  int
		reads uint64
		hits  uint64
		total int
	)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := slot
		slot++
		mu.Unlock()
		stream := c.stream(mine)
		var r, h uint64
		local := 0
		i := c.start
		for pb.Next() {
			if v, found := c.store.get(c.keys[stream.At(i)]); found {
				h++
				local += len(v)
			}
			r++
			i++
		}
		mu.Lock()
		reads += r
		hits += h
		total += local
		mu.Unlock()
	})
	b.StopTimer()
	sink = total

	evictCheckProcessors(b, p.Parallel, built, slot)
	if reads > 0 {
		b.ReportMetric(100*float64(hits)/float64(reads), "hit%")
	}
	if hits != reads {
		b.Errorf("%d of %d reads missed, and a read-path row on which reads miss is measuring the miss path under the read path's name", reads-hits, reads)
	}
	evictVerifyHot(b, c.store, c.keys, p.ValueLen)
}

// BenchmarkEvictWritePath measures what a write at the bound costs on each
// policy without a filter, and the write tail, on one goroutine, against the
// unbounded controls (B-EV-01).
//
// Every iteration is one turnover, which [evictTurnover] describes: the
// bounded store is full from the first iteration and holds nothing the loop
// deletes, so every insert is answered by the policy, which evicts through it
// or, on the policy that never discards an entry, rejects it, and every
// delete is of a key of the pool's head, which no bounded store has ever
// held, so it finds nothing and makes no room. That is a claim about every
// turnover of the loop and not about its first, and the cell holds itself to
// it over the whole loop from the store's own counters: what a bounded store
// stored less what it grew by is what it evicted, with nothing left over for
// a delete to have found, or the row fails; a control's every delete found
// the entry inserted a footprint before, or the row fails. The tail is the
// insert's alone, sampled one in [evictLatencySample], because the insert is
// where the policy is.
//
// The head is walked round rather than on, because the loop is longer than a
// footprint and a delete that walked on would reach the loop's own inserts.
// The fourth round's cell deleted the key inserted a footprint before on
// every store, and on a bounded store that is a key the store has never held
// for the first footprint of turnovers and the loop's own key after it, and
// a policy that keeps a sample of what it is given keeps some of them that
// long, so the check found the deletes making room and the inserts after
// them stored into it rather than answered by the policy; a one-pass run
// proved the first turnover and nothing later.
// TestEvictWriteLoopMakesNoRoom drives every store past that point.
//
// No filtered column is run. A filter is asked about a write that would
// displace a resident, and weighs the candidate against the shard's last
// victim by how often each has been seen, a tie going to the incumbent. A
// fresh key has been seen once, and the filter refuses it while the
// doorkeeper in front of its sketch, a bloom filter of two bits a key sized
// from the shard's share of the bound, has room; every fresh key sets two of
// its bits, and once most are set a fresh key's two are found set already,
// it is counted in the sketch as a key seen before, and from then on which
// fresh keys are admitted is decided by the sketch's collisions, in a
// proportion that moves as the sketch fills and is halved. A row of fresh
// inserts on a filtered store is therefore neither the cost of an eviction
// nor the cost of a refusal but a mix of the two whose proportion depends on
// how far the loop got, which no element of the name says; the third round
// of these cells built such rows and the check found them printing exactly
// that. A filtered store's writes are measured by the mixed family, whose
// misses are keys with a history, and the registration says what that leaves
// unmeasured.
//
// A fresh key is fresh only while the pool has not come round: a key the
// loop inserted a lap ago is one the store has held, which one policy's
// ghost queue remembers and admits differently, and the row's mix would then
// depend on how many laps the machine fitted in. The pool is sized by
// [harness.EvictWritePool] to outlast the loop the suite registers, the cell
// fails the moment a turnover would reuse a key, and the row reports what
// fraction of the pool the loop used so that the margin is visible.
func BenchmarkEvictWritePath(b *testing.B) {
	for _, s := range evictWriteStores() {
		p := evictWritePathParams(s)
		b.Run(p.Name(), func(b *testing.B) { evictRunWritePath(b, p) })
	}
}

// evictWriteWorker drives one write-path cell.
type evictWriteWorker struct {
	p      harness.EvictParams
	store  *evictStore
	keys   []string
	values [][]byte
	lat    *harness.ExpiryLatencies
	// end is the first index of the pool the loop must not insert: the end of
	// the fresh keys, where a bounded store's population begins.
	end int
	// del is the index of the next key the loop deletes and delWrap is where
	// the cursor comes round to nought. On a control the cursor walks the pool
	// from its head a footprint behind the inserts, so every delete finds the
	// entry inserted a footprint before, and delWrap is past the pool, which
	// the loop never reaches; on a bounded store it walks the head alone,
	// which no bounded store has ever held, and comes round at the footprint,
	// so that a loop longer than a footprint never reaches its own inserts.
	del, delWrap int

	stored, refused, rejected uint64
	last                      int
	before                    iqkvs.Stats
}

// evictWritePopulation returns the footprint of the pool a store is populated
// with: the head on a control and the tail on a bounded store, for the reason
// [harness.EvictWritePool] gives.
func evictWritePopulation(keys []string, p harness.EvictParams) []string {
	if p.Bound > 0 {
		return keys[len(keys)-p.Keys:]
	}
	return keys[:p.Keys]
}

// evictWriteSetup builds the store full to its bound with a footprint of the
// pool, so that the timed turnovers walk into keys the store has never held.
//
// Which footprint depends on the store, as [evictWritePopulation] resolves
// it: a control takes the head of the pool, which the loop deletes first, so
// that every delete of its finds the entry inserted a footprint before and
// its size never changes; a bounded store takes the tail, which the loop never
// inserts and never deletes, so that whatever its policy kept from the
// population stays out of the loop's reach, and its deletes walk the head
// round, which it has never held, so that every insert is answered by the
// policy rather than stored into room a delete made, however long the loop.
// TestEvictWriteSetupHoldsNoKeyTheLoopDeletes holds every store to it. The
// footprint is written in index order and the order carries nothing: no trace
// ranks these keys, every one is written exactly once, and what the policy
// holds after the population, the last bound's worth of them, the first, or a
// sample, is what that policy does to any sequence of fresh keys and is not a
// key the loop reaches.
//
// A bounded store is populated twice, the first time as a probe that is then
// closed, and the two populations have to come to the same counts of stores,
// rejections and evictions and leave the same keys resident, for the reason
// [evictHitSetup] gives: the population is where this cell's policy draws its
// victims, and the row's tail is theirs. Every fresh key is stored whichever
// victim made room, so it is the resident set and nothing else that the probe
// sees the seed in here. A footprint written into a bound of half of it fills
// the store by construction, and the setup checks that the population
// evicted or rejected, by [evictFingerprint.reachedBound], rather than
// trusting the arithmetic. A control is populated once, because it has no
// seed to check and a second population of the footprint would be work
// spent on nothing.
func evictWriteSetup(tb testing.TB, p harness.EvictParams) *evictWriteWorker {
	tb.Helper()
	keys := harness.EvictKeys(harness.EvictWritePool(p.Keys), p.KeyLen)
	values := harness.Params{ValueLen: p.ValueLen}.Values()
	population := evictWritePopulation(keys, p)
	var want evictFingerprint
	if p.Bound > 0 {
		probe, err := evictNewStore(p, memory.StatsOff)
		if err != nil {
			tb.Fatal(err)
		}
		want = evictPopulate(probe, population, values)
		probe.close()
	}
	store, err := evictNewStore(p, memory.StatsOff)
	if err != nil {
		tb.Fatal(err)
	}
	got := evictPopulate(store, population, values)
	if p.Bound > 0 {
		if got != want {
			tb.Fatalf("two stores built from the cell's configuration disagree over a population of %d keys, %+v and then %+v; "+
				"the seed or the hasher does not reach the store, and the row's tail would be a draw", p.Keys, want, got)
		}
		if err := want.reachedBound(p.Filter != ""); err != nil {
			tb.Fatalf("a population of %d keys against a bound of %d came to %+v: %v; the probe cannot see the seed and the row's tail would be a draw",
				p.Keys, p.Bound, want, err)
		}
	}
	w := &evictWriteWorker{
		p: p, store: store, keys: keys, values: values,
		lat:     harness.ExpiryLatencyRing(evictLatencyRing),
		end:     p.Keys + harness.EvictWriteFresh(),
		delWrap: len(keys),
		last:    -1,
	}
	if p.Bound > 0 {
		w.delWrap = p.Keys
	}
	w.before = store.stats.Stats()
	if w.before.Entries != int64(p.Keys) && p.Bound == 0 {
		tb.Fatalf("the unbounded store holds %d entries after %d inserts", w.before.Entries, p.Keys)
	}
	return w
}

// close releases the worker's store, and is safe on a nil worker for the
// reason [evictStore.close] is.
func (w *evictWriteWorker) close() {
	if w != nil {
		w.store.close()
	}
}

// fresh returns how many keys of the pool the loop can insert before it
// would reach one a store has held.
func (w *evictWriteWorker) fresh() int { return w.end - w.p.Keys }

// turn performs turnover i: an insert of the key at i in the pool, timed on
// the sample, and a delete of the key the cursor is at, which on a control is
// the key inserted a footprint ago and on a bounded store a key of the head.
// The caller has checked that i is inside the pool.
func (w *evictWriteWorker) turn(i int) {
	key := w.keys[i]
	value := w.values[i%len(w.values)]
	var outcome evictWriteOutcome
	switch i % evictLatencySample {
	case 0:
		start := time.Now()
		outcome = w.store.set(key, value)
		w.lat.Add(time.Since(start).Nanoseconds())
	default:
		outcome = w.store.set(key, value)
	}
	switch outcome {
	case evictStored:
		w.stored++
		w.last = i
	case evictRefused:
		w.refused++
	case evictRejected:
		w.rejected++
	}
	if err := w.store.store.Delete(w.store.ctx, w.keys[w.del]); err != nil {
		panic(err)
	}
	w.del++
	if w.del == w.delWrap {
		w.del = 0
	}
}

// evictWriteTally is what a run of turnovers came to, from the cell's counts
// and the store's: the writes by outcome, what the store evicted and grew by
// over the run, and how many deletes found an entry, which is the one number
// nothing counts directly and the arithmetic below recovers.
type evictWriteTally struct {
	turns                     int
	stored, refused, rejected uint64
	evicted                   uint64
	grew, deleted, entries    int64
}

// tally takes the store's statistics against those the setup left and works
// out what the turnovers did. What a store stored is what it grew by, plus
// what its policy evicted to make room, plus what its deletes removed; the
// first two the store counts and the third is the remainder.
func (w *evictWriteWorker) tally(turns int) evictWriteTally {
	after := w.store.stats.Stats()
	t := evictWriteTally{
		turns: turns, stored: w.stored, refused: w.refused, rejected: w.rejected,
		evicted: after.Evicted - w.before.Evicted,
		grew:    after.Entries - w.before.Entries,
		entries: after.Entries,
	}
	t.deleted = int64(t.stored) - t.grew - int64(t.evicted)
	return t
}

// verify holds the store to what [evictTurnover] claims of every turnover of
// the run, and returns the tally it held it to.
//
// The bounded store holds no more than its bound, and no delete of its found
// an entry, because every one was of a key it has never held; the unbounded
// control holds exactly the footprint, and every delete of its found the
// entry inserted a footprint before. At the registered footprint a bounded
// store is full from the first turnover, so every insert was answered by the
// policy and the store grew by nothing; a smoke run's footprint is a
// hundredth, a shard's share of which need not fill that shard's share of
// the bound, so that check is of the full footprint alone. The last key
// stored is there with a value of its length. The checks are here rather
// than in report so that a test can drive a run longer than a footprint and
// hold it to the same claim.
func (w *evictWriteWorker) verify(tb testing.TB, turns int) evictWriteTally {
	tb.Helper()
	t := w.tally(turns)
	switch {
	case w.p.Bound > 0 && t.entries > int64(w.p.Bound):
		tb.Fatalf("the store holds %d entries against a bound of %d", t.entries, w.p.Bound)
	case w.p.Bound == 0 && t.entries != int64(w.p.Keys):
		tb.Fatalf("the unbounded store holds %d entries after %d turnovers of a footprint of %d", t.entries, turns, w.p.Keys)
	case t.deleted < 0:
		tb.Fatalf("the store stored %d, grew by %d and evicted %d, which is more than was stored", t.stored, t.grew, t.evicted)
	case w.p.Bound > 0 && t.deleted != 0:
		tb.Fatalf("%d of %d deletes found an entry on a bounded store whose deletes are of keys it has never held; "+
			"the insert after each was stored into the room the delete made and not answered by the policy", t.deleted, turns)
	case w.p.Bound == 0 && t.deleted != int64(turns):
		tb.Fatalf("%d of %d deletes found an entry on the unbounded control, and every one is of a key inserted a footprint before", t.deleted, turns)
	}
	if w.p.Bound > 0 && !testing.Short() && t.grew != 0 {
		tb.Fatalf("the store grew by %d over %d turnovers, evicting %d and rejecting %d; at the registered footprint it is full from the first turnover "+
			"and every insert is answered by the policy, so the rest were stored into room", t.grew, turns, t.evicted, t.rejected)
	}
	if w.last >= 0 {
		v, found := w.store.get(w.keys[w.last])
		if err := harness.Verify(make([]byte, w.p.ValueLen), v, found); err != nil {
			tb.Fatalf("the last key the cell stored: %v", err)
		}
	}
	return t
}

// report records what the turnovers did and holds the store to it by
// [evictWriteWorker.verify].
//
// The deletes that found an entry are reported beside the assertion, so that
// the row says what it measured: nought on a bounded store and one per
// turnover on a control, or the row has failed. A measurement run whose tail
// is over fewer than [evictLatencyMinSamples] timed writes fails, for the
// reason given there.
func (w *evictWriteWorker) report(b *testing.B, turns int) {
	b.Helper()
	if turns == 0 {
		return
	}
	n := float64(turns)
	t := w.verify(b, turns)
	b.ReportMetric(float64(t.stored)/n, "stored/op")
	b.ReportMetric(float64(t.refused)/n, "refused/op")
	b.ReportMetric(float64(t.rejected)/n, "rejected/op")
	b.ReportMetric(float64(t.evicted)/n, "evict/op")
	b.ReportMetric(float64(t.deleted)/n, "deletehit/op")
	b.ReportMetric(n/float64(w.fresh()), "poolused")
	ps := w.lat.Percentiles(50, 99)
	b.ReportMetric(float64(ps[0]), "p50-ns")
	b.ReportMetric(float64(ps[1]), "p99-ns")
	b.ReportMetric(float64(w.lat.Kept()), "lat-samples")
	if kept := w.lat.Kept(); kept < evictLatencyMinSamples && evictMeasurementRun() {
		b.Errorf("the tail is over %d timed writes and a percentile is one over at least %d; "+
			"one turnover in %d is timed, so run the family at the registered loop of %v on a machine the gate admits; "+
			"a smoke run passes -short or a fixed count and is exempt", kept, evictLatencyMinSamples, evictLatencySample, harness.EvictWriteBenchTime)
	}
}

// evictRunWritePath runs one write-path cell.
//
// Two compares sit in the timed loop beside two store operations. The check
// that the next key is inside the pool is the assertion the pool's sizing
// rests on: a loop that outran the pool fails here, naming the pool and the
// loop it was sized for, rather than reusing a key. The other is the delete
// cursor coming round, inside [evictWriteWorker.turn], which is what keeps a
// bounded store's deletes inside the head for a loop of any length.
func evictRunWritePath(b *testing.B, p harness.EvictParams) {
	var w *evictWriteWorker
	harness.Setup(b, func() { w = evictWriteSetup(b, p) })
	defer w.close()

	i := p.Keys
	b.ReportAllocs()
	for b.Loop() {
		if i == w.end {
			b.Fatalf("the loop made %d turnovers and exhausted the %d fresh keys the pool holds for a loop of %v; "+
				"the next key is one a store has held, so run the family at the registered loop or widen the pool",
				i-p.Keys, w.fresh(), harness.EvictWriteBenchTime)
		}
		w.turn(i)
		i++
	}
	b.StopTimer()
	w.report(b, i-p.Keys)
}

// BenchmarkEvictMixed measures each store under the mix a cache sees, on
// [evictProcessors]: a read of a popular key, and on a miss a write of it
// (B-EV-01).
//
// The bounded columns run at a tenth of the footprint, so their reads miss,
// their writes evict and their filters refuse, and the row reports how much
// of each beside its time; the controls hold every key and their reads all
// hit, which is what a store that never evicts costs on the same streams.
// This is the throughput half of the criterion at one working point, with
// the store's own hit ratio beside it, and the write tail is sampled on one
// of the goroutines because the goroutines are symmetric and a ring shared
// between them would be a write on the path the cell is timing. The controls
// hold every key the streams ask for, so their rows make no write and report
// no tail; a bounded row says how many timed writes its tail was taken over,
// reports the percentiles only over [evictLatencyMinSamples] of them, and
// fails when the run that ends its ramp has fewer, for the reason
// [evictReportTail] gives.
//
// The hit ratio on this row is the sixteen goroutines' and repeats only as
// far as their interleaving does: the seed fixes what the policy draws, and
// the order the goroutines reach the store is the machine's. The hit family
// is where a ratio is one number.
func BenchmarkEvictMixed(b *testing.B) {
	for _, s := range evictCostStores() {
		p := evictMixedParams(s)
		b.Run(p.Name(), func(b *testing.B) { evictRunMixed(b, p) })
	}
}

// evictMixedSetup builds the mixed cell's store and the stream each goroutine
// walks, and warms the store with one pass's worth of accesses taken from the
// streams in turn.
//
// The controls are populated with the whole footprint, in index order, so
// that every read of theirs hits; the order reaches nothing, because a
// control ranks no entry and discards none. The bounded columns are
// populated through the streams alone. Index is Zipf rank, and a policy that
// never replaces an entry, handed the footprint in that order, would start
// holding exactly the hottest keys and score as the oracle, while every
// other policy would start from the coldest bound's worth of the footprint
// and spend the loop's opening recovering; populated by their own misses on
// the interleaved streams, each holds what its policy chose from the pattern
// and nothing the cell chose. The warm-up takes the streams in turn, one
// access from each, because that is the shape the loop's interleaving has,
// and every goroutine then starts its stream where the warm-up left it.
//
// The warm-up runs on one goroutine and so has one right answer, and a
// bounded store is held to it the way the hit cell's is: a probe store
// replays the whole warm-up and is closed, and the store the cell keeps has
// to come to the same counts over the same accesses, access by access, and
// hold the same keys. It is the whole warm-up
// and not an opening of it because the bound is a tenth of a footprint that
// an opening does not fill: over a replay that never fills the store nothing
// evicts and nothing is refused, the counts are decided by which keys were
// asked for, and two stores agree under any seed and any hasher, so the
// setup fails as well unless the warm-up got past the bound, by
// [evictFingerprint.reachedBound]. The loop's ratio is still the goroutines'
// interleaving's; what the probe proves is that the store the loop starts
// from is the configuration's and not a draw. TestEvictProbesSeeTheSeed and
// TestEvictProbesSeeTheHasher hold the probe to having teeth.
func evictMixedSetup(tb testing.TB, p harness.EvictParams) *evictParallelCell {
	tb.Helper()
	streams := evictStreams(tb, p)
	s, err := evictNewStore(p, memory.StatsOff)
	if err != nil {
		tb.Fatal(err)
	}
	c := &evictParallelCell{
		store: s, streams: streams,
		keys:   harness.EvictKeys(streams[0].Distinct(), p.KeyLen),
		values: harness.Params{ValueLen: p.ValueLen}.Values(),
	}
	switch p.Bound {
	case 0:
		evictPopulate(s, c.keys, c.values)
		c.warm(s, 0, harness.EvictTraceLen)
	default:
		probe, err := evictNewStore(p, memory.StatsOff)
		if err != nil {
			tb.Fatal(err)
		}
		want := c.warm(probe, 0, harness.EvictTraceLen)
		probe.close()
		if err := want.reachedBound(p.Filter != ""); err != nil {
			tb.Fatalf("the warm-up of %d accesses against a bound of %d came to %+v: %v; the probe cannot see the seed and the cell proves nothing",
				harness.EvictTraceLen, p.Bound, want, err)
		}
		if got := c.warm(s, 0, harness.EvictTraceLen); got != want {
			tb.Fatalf("two stores built from the cell's configuration disagree over the warm-up of %d accesses, %+v and then %+v; "+
				"the seed or the hasher does not reach the store", harness.EvictTraceLen, want, got)
		}
	}
	if p.Bound > 0 {
		c.lats = evictLatencyRings(max(p.Parallel, 1))
	}
	c.start = harness.EvictTraceLen / len(streams)
	evictVerifyHot(tb, s, c.keys, p.ValueLen)
	return c
}

// warm replays the accesses from lo up to hi of the warm-up on a store, the
// streams in turn and each access read through, and returns what they came
// to.
func (c *evictParallelCell) warm(s *evictStore, lo, hi int) evictFingerprint {
	var f evictFingerprint
	n := len(c.streams)
	for i := lo; i < hi; i++ {
		k := c.streams[i%n].At(i / n)
		var o evictOutcome
		switch _, o.found = s.get(c.keys[k]); {
		case o.found:
			f.hits++
		default:
			o.wrote, o.write = true, s.set(c.keys[k], c.values[i%len(c.values)])
			switch o.write {
			case evictStored:
				f.inserted++
			case evictRefused:
				f.refused++
			case evictRejected:
				f.rejected++
			}
		}
		f.outcomes = evictFold(f.outcomes, o)
	}
	st := s.stats.Stats()
	f.entries, f.evicted, f.residents = st.Entries, st.Evicted, s.residents()
	return f
}

// evictRunMixed runs one mixed cell.
func evictRunMixed(b *testing.B, p harness.EvictParams) {
	evictSkipUnlessProcessors(b, p.Parallel)
	var (
		c      *evictParallelCell
		before iqkvs.Stats
		built  int
	)
	harness.Setup(b, func() {
		built = evictPin(b, p.Parallel)
		c = evictMixedSetup(b, p)
		before = c.store.stats.Stats()
	})
	defer c.close()

	var (
		mu                        sync.Mutex
		slot                      int
		reads, hits               uint64
		stored, refused, rejected uint64
		total                     int
	)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := slot
		slot++
		mu.Unlock()
		stream := c.stream(mine)
		var r, h, st, rf, rj uint64
		// Each goroutine times a sample of its own writes into the ring the
		// setup built it; the ring is the setup's, so nothing is allocated
		// here, and it is this goroutine's alone, so nothing is shared.
		ring := c.ring(mine)
		local := 0
		w := 0
		i := c.start
		for pb.Next() {
			k := stream.At(i)
			v, found := c.store.get(c.keys[k])
			r++
			switch {
			case found:
				h++
				local += len(v)
			default:
				var outcome evictWriteOutcome
				switch {
				case ring != nil && w%evictLatencySample == 0:
					start := time.Now()
					outcome = c.store.set(c.keys[k], c.values[w%len(c.values)])
					ring.Add(time.Since(start).Nanoseconds())
				default:
					outcome = c.store.set(c.keys[k], c.values[w%len(c.values)])
				}
				switch outcome {
				case evictStored:
					st++
				case evictRefused:
					rf++
				case evictRejected:
					rj++
				}
				w++
			}
			i++
		}
		mu.Lock()
		reads += r
		hits += h
		stored += st
		refused += rf
		rejected += rj
		total += local
		mu.Unlock()
	})
	b.StopTimer()
	sink = total

	// Whether a check of what the loop covered may fail this row is settled
	// once, here: the mix's miss share and the write tail's floor are both
	// checks of what the loop covered, the opening runs of the ramp cover
	// neither, and reading the loop from the registration on every run rather
	// than on a failing one is what makes a renamed suite a failure of every
	// mixed row rather than of none.
	stands := evictFiguresStand(b.Elapsed(), evictCostLoop(b), evictMeasurementRun())
	evictCheckProcessors(b, p.Parallel, built, slot)
	after := c.store.stats.Stats()
	if reads > 0 {
		n := float64(reads)
		writes := stored + refused + rejected
		b.ReportMetric(100*float64(hits)/n, "hit%")
		b.ReportMetric(float64(writes)/n, "writes/op")
		b.ReportMetric(float64(stored)/n, "stored/op")
		b.ReportMetric(float64(refused)/n, "refused/op")
		b.ReportMetric(float64(rejected)/n, "rejected/op")
		b.ReportMetric(float64(after.Evicted-before.Evicted)/n, "evict/op")
		evictCheckMissed(b, p, reads, writes, stands)
	}
	evictReportTail(b, p, c.tail(), stands)
	if p.Bound > 0 {
		if err := evictBoundHeld(c.store, after, p.Bound); err != nil {
			b.Fatal(err)
		}
	}
	evictVerifyHot(b, c.store, c.keys, p.ValueLen)
}

// evictCostLoop returns the loop the cost suite is registered at, which is
// what the framework's iteration ramp aims at and so what says which run of
// that ramp is the run whose figures stand. It is read from the registration
// rather than written here, so that the loop a cell holds itself to and the
// loop the campaign runs it at cannot be changed apart.
func evictCostLoop(tb testing.TB) time.Duration {
	tb.Helper()
	s, ok := suites.Lookup(evictCostSuite)
	if !ok {
		tb.Fatalf("no suite is registered as %q, and the mixed family's rows are that suite's", evictCostSuite)
		return 0
	}
	return s.BenchTime
}

// evictFiguresStand reports whether this run of a cell that counts its
// iterations with b.N is the run the framework keeps the figures of, which is
// the only run a check of what the loop covered may fail.
//
// It is the placement the first campaign's rows turned on. Such a cell is
// executed again for each larger count, the first time at a single iteration,
// where the whole loop is one access of one goroutine: that access times a
// write if it misses, because a goroutine's first write is one the sampling
// takes, so such a run holds one sample or none and is under the floor
// either way; the framework keeps the figures of the run that has lasted
// the registered loop and discards the rest. The cell cannot ask which run it
// is on, but it can read its own timed duration once its timer is stopped,
// and a run that has lasted the loop is the run the ramp ends on. Holding
// every run to what the loop covered failed each bounded mixed row inside the
// framework's first run of it, and a benchmark that fails prints no row, so
// the first campaign's file carries no mixed figure for any bounded column
// and the mixed rows it does carry are the unbounded controls'. A smoke run
// under -short or a fixed count covers nothing by design and stands for
// nothing, whatever it lasted, which is why the caller passes what
// [evictMeasurementRun] said rather than this reading it: the reading is then
// a function of its arguments alone and
// TestEvictFiguresStandOnlyOnTheRunThatEndsTheRamp can hold the placement
// apart from a benchmark that has to be run to see it.
func evictFiguresStand(elapsed, loop time.Duration, measurement bool) bool {
	return measurement && elapsed >= loop
}

// evictOpsForTailFloor returns the fewest operations a mixed cell has to make
// for its pooled write tail to reach [evictLatencyMinSamples], where one read
// in missEvery misses and so writes, and one write in [evictLatencySample] is
// timed.
//
// It counts operations and nothing else, so what an operation costs, how far
// a ramp gets and which column is under it do not enter. That is what makes
// it the one place the floor, the sampling density and the mix's miss share
// meet: TestEvictMixedLoopReachesTheTailFloor holds the registered loop to it
// at the family's stated ceiling, and the failure a row prints names it, so a
// constant that moves is caught by a test rather than by a campaign whose
// bounded rows all print nothing.
func evictOpsForTailFloor(missEvery int) int {
	return evictLatencyMinSamples * evictLatencySample * missEvery
}

// evictMissShareHolds reports whether a row's reads missed as often as
// [evictMixedMissEvery] assumes, which is one read in missEvery or more
// often. A row that took no read holds, because a share of nothing says
// nothing.
//
// It is a function of its counts alone so that
// TestEvictMissShareHoldsAtTheWorkingPointAndNotBelowIt can hold the
// inequality to pointing the way the constant's own words say, which running
// the family is otherwise the only way to see and which no run of it has ever
// crossed.
func evictMissShareHolds(reads, writes uint64, missEvery int) bool {
	return writes*uint64(missEvery) >= reads
}

// evictCheckMissed says, in a bounded mixed row, that the row's reads missed
// more seldom than [evictMixedMissEvery] assumes, and leaves the row standing.
//
// It says it rather than failing on it, and the reason is what crossing it
// would mean. The share is the family's working point and not a property the
// store is obliged to have: a store holding more than its bound is failed by
// [evictBoundHeld], a loop too short for the write tail is failed by
// [evictReportTail], and what is left over, an admission filter that answers
// more of the trace than the share assumes, is a result this table exists to
// find rather than a fault in the apparatus. A benchmark that fails prints no
// row, which is how the first campaign lost every bounded row of this family,
// and a check that is the thinnest margin in the family is the last place to
// put that outcome back. The counts are in the row already, as writes/op,
// which is the miss share exactly; this names the condition beside them and
// says which of the two the tail's own failure would have been.
func evictCheckMissed(b *testing.B, p harness.EvictParams, reads, writes uint64, stands bool) {
	b.Helper()
	if p.Bound == 0 || !stands || evictMissShareHolds(reads, writes, evictMixedMissEvery) {
		return
	}
	b.Logf("the mix took %d reads and made %d writes, so fewer than one read in %d missed and this row sits off the working point the family is "+
		"named for: a store bounded at %d per cent of its footprint reading that footprint through a Zipf trace answers that many only if it is "+
		"filtering better than the share assumes, which is a result, or reading a pattern this family does not describe; the row stands and its "+
		"figures are printed, and the write tail is sampled from the misses, so a row that misses this seldom is the row to read a short tail on",
		reads, writes, evictMixedMissEvery, p.SizePct)
}

// evictReportTail reports a mixed row's write tail and holds it to
// [evictLatencyMinSamples] on the run whose figures stand.
//
// A bounded row reports how many timed writes its tail was taken over
// whatever that count is, and reports the percentiles only over the floor,
// because a percentile over fewer samples than the floor is a maximum under
// a percentile's name and a row that printed one would be read as though it
// were not. Whether too few fails the cell depends on which run of the ramp
// this is, which is [evictFiguresStand]'s to decide. The tail is the cell's
// rings pooled, so it is the tail of every goroutine's sample and not of one
// goroutine's. The controls report no tail here at all, because they hold
// every key their streams ask for and their loops make no write.
func evictReportTail(b *testing.B, p harness.EvictParams, lat *harness.ExpiryLatencies, stands bool) {
	b.Helper()
	if p.Bound == 0 {
		return
	}
	kept := lat.Kept()
	b.ReportMetric(float64(kept), "lat-samples")
	if kept >= evictLatencyMinSamples {
		ps := lat.Percentiles(50, 99)
		b.ReportMetric(float64(ps[0]), "p50-ns")
		b.ReportMetric(float64(ps[1]), "p99-ns")
	}
	if err := evictTailShort(kept, b.Elapsed(), evictCostLoop(b), stands); err != nil {
		b.Error(err)
	}
}

// evictTailShort returns why a mixed row's pooled tail fails, or nil when it
// does not.
//
// It is a value rather than a call on the benchmark, for the reason
// [evictBoundHeld] is one: an assertion that can only be reached by running
// the family is an assertion nobody has seen fire, and this is the assertion
// that failed every bounded row of the first campaign. Here it is a function
// of the count, the run's own duration, the registered loop and whether this
// run is the one whose figures stand, and
// TestEvictTailFailsOnlyOnTheRunThatEndsTheRampAndOnlyBelowTheFloor holds all
// four.
func evictTailShort(kept int, elapsed, loop time.Duration, stands bool) error {
	if !stands || kept >= evictLatencyMinSamples {
		return nil
	}
	return fmt.Errorf("the run's loop lasted %v, which ends a ramp towards the %v this family is registered at, and its pooled tail is over %d timed "+
		"writes where a percentile is one over at least %d; one write in %d is timed and one read in %d is taken to miss, so the floor is "+
		"reached in %d operations and this run made too few: either an operation cost more than the %v this family allows one, or the reads "+
		"missed more seldom than the family assumes and the row above says which; a smoke run passes -short or a fixed count and is exempt",
		elapsed, loop, kept, evictLatencyMinSamples, evictLatencySample, evictMixedMissEvery,
		evictOpsForTailFloor(evictMixedMissEvery), evictMixedCeiling)
}

// evictBoundHeld reports whether a bounded store came out of a cell's loop
// holding its bound, taking what it holds from its key scan and then holding
// the count it reports to that.
//
// The scan and not the reported count, because the store keeps its bound
// against the count it reports, in that field's own words, so a cell that
// compares the two asks the store's arithmetic about itself: what such a
// check cannot see is a table holding entries the count does not know about,
// which is the way a bound is lost. The scan walks the shards and yields what
// is in them whatever the statistics mode the store was built with, and it
// records nothing with the policy, so it can be taken of the store the cell
// keeps. The reported count is then held to the scan, so that the figures the
// row prints from the same statistics stand beside a count that was checked
// rather than assumed. Nothing in this family sets a deadline, so every entry
// the store holds is one the scan reaches and one the count includes.
func evictBoundHeld(s *evictStore, st iqkvs.Stats, bound int) error {
	held := s.entries()
	if held > bound {
		return fmt.Errorf("the store's key scan walks %d entries against a bound of %d", held, bound)
	}
	if st.Entries != int64(held) {
		return fmt.Errorf("the store reports %d entries and its key scan walks %d, so the count the row's figures are taken from is not the table they stand for",
			st.Entries, held)
	}
	return nil
}

// TestEvictCellNamesAreUnique fails if two eviction cells would produce one
// name, for the reason TestCellNamesAreUnique gives.
func TestEvictCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	paths := append(evictHitPaths(), evictCostPaths()...)
	for _, path := range paths {
		if seen[path] {
			t.Errorf("two cells share the name %q", path)
		}
		seen[path] = true
	}
	if len(seen) == 0 {
		t.Fatal("no cell names were generated")
	}
}

// The suites this file's cells are registered under, by name, and which cost
// cells each owns: the write family is the write suite's, the read-path rows
// on the campaign's cap and every mixed row are the cost suite's, and the
// read-path rows on one processor are the read suite's, which is registered
// and which a campaign does not run. Those rows belonged to no suite for two
// rounds, which is a measurement nothing projected, nothing budgeted and
// nothing could say had gone missing.
const (
	evictHitSuite   = "evicthit"
	evictCostSuite  = "evictcost"
	evictReadSuite  = "evictread"
	evictWriteSuite = "evictwrite"
)

// evictSuiteOf returns the name of the suite a cost cell is registered under.
// Every cost cell has one now, on both parallelisms, which is what makes the
// count each registration states a count of every cell this file builds.
// Whether a campaign runs a given suite is the registration's to say.
func evictSuiteOf(c evictCostCell) string {
	switch {
	case c.family == evictWritePathFamily:
		return evictWriteSuite
	case c.family == evictReadPathFamily && c.params.Parallel != evictProcessors:
		return evictReadSuite
	default:
		return evictCostSuite
	}
}

// TestEvictSuitesStateTheCellsTheyRun holds the three registrations to the
// cells this file builds.
func TestEvictSuitesStateTheCellsTheyRun(t *testing.T) {
	lookup := func(name string) (suites.Suite, int) {
		t.Helper()
		s, ok := suites.Lookup(name)
		if !ok {
			t.Fatalf("no suite is registered as %q", name)
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Fatal(err)
		}
		return s, p.Cells
	}
	registered := map[string]int{}
	all := map[string]suites.Suite{}
	for _, name := range []string{evictHitSuite, evictCostSuite, evictReadSuite, evictWriteSuite} {
		all[name], registered[name] = lookup(name)
	}

	perSize := 0
	for _, c := range harness.EvictColumns() {
		perSize += len(c.Accesses())
	}
	perSize *= len(harness.EvictTraceNames())
	sizes := map[int]int{}
	selected := map[string]int{}
	for _, p := range evictHitCells() {
		path := "BenchmarkEvictHitRatio/" + p.Name()
		for name, s := range all {
			if name != evictHitSuite && s.Selects(path) {
				t.Errorf("suite %s selects %s, which belongs to the hit suite", name, path)
			}
		}
		if all[evictHitSuite].Selects(path) {
			selected[evictHitSuite]++
			sizes[p.SizePct]++
		}
	}
	if len(sizes) != 1 {
		t.Errorf("suite evicthit selects rows at %d sizes, and the campaign runs one whole size", len(sizes))
	}
	for size, n := range sizes {
		if n != perSize {
			t.Errorf("suite evicthit selects %d of the %d rows at %d%%", n, perSize, size)
		}
		t.Logf("suite evicthit runs the %d%% size, %d cells; the whole family is %d", size, n, len(evictHitCells()))
	}

	byFamily := map[string]map[string]bool{}
	for _, c := range evictCostCells() {
		path := c.path()
		owner := evictSuiteOf(c)
		for name, s := range all {
			switch got := s.Selects(path); {
			case got && name != owner:
				t.Errorf("suite %s selects %s, which belongs to %q", name, path, owner)
			case !got && name == owner:
				t.Errorf("suite %s leaves out %s", name, path)
			}
		}
		selected[owner]++
		if byFamily[c.family] == nil {
			byFamily[c.family] = map[string]bool{}
		}
		byFamily[c.family][c.params.Engine+"/"+c.params.Policy+"/"+c.params.Filter] = true
	}
	stores := map[string][]evictCostStore{
		evictReadPathFamily:  evictCostStores(),
		evictWritePathFamily: evictWriteStores(),
		evictMixedFamily:     evictCostStores(),
	}
	for family, want := range stores {
		if got := len(byFamily[family]); got != len(want) {
			t.Errorf("the campaign selects %d stores of %s and every one of the %d the family runs should have a row", got, family, len(want))
		}
	}
	for name, n := range registered {
		if selected[name] != n {
			t.Errorf("suite %s is registered with %d cells and selects %d", name, n, selected[name])
		}
	}
}

// TestEvictColumnsCoverEveryPolicyAndFilter fails the day the memory package
// accepts a policy or a filter the sweep does not run, or the sweep runs a
// pair the package refuses: every policy is a column, every pair the package
// accepts is a column, and no other pair is.
func TestEvictColumnsCoverEveryPolicyAndFilter(t *testing.T) {
	columns := map[harness.EvictColumn]bool{}
	for _, c := range harness.EvictColumns() {
		if columns[c] {
			t.Errorf("the column %s/%s is listed twice", c.PolicyLabel(), c.FilterLabel())
		}
		columns[c] = true
	}
	for _, policy := range memory.EvictionPolicies() {
		if !columns[harness.EvictColumn{Policy: policy}] {
			t.Errorf("the policy %s has no column without a filter", policy)
		}
		for _, filter := range memory.AdmissionFilters() {
			cfg := memory.Config{MaxEntries: 1, Eviction: policy, Admission: filter}
			accepted := cfg.Validate(memory.EngineStriped) == nil
			if listed := columns[harness.EvictColumn{Policy: policy, Filter: filter}]; listed != accepted {
				t.Errorf("the memory package accepts %s behind %s: %v; the sweep lists the pair: %v", policy, filter, accepted, listed)
			}
		}
	}
	for c := range columns {
		if c.Filter != "" && len(c.Accesses()) != 2 {
			t.Errorf("the column %s/%s has a filter and runs %d access shapes; a filter is priced under both", c.PolicyLabel(), c.FilterLabel(), len(c.Accesses()))
		}
		if c.Filter == "" && len(c.Accesses()) != 1 {
			t.Errorf("the column %s/%s has no filter and runs %d access shapes; without a filter the shapes are one measurement", c.PolicyLabel(), c.FilterLabel(), len(c.Accesses()))
		}
	}
}

// TestEvictEnginesAreNamedAsTheTablesNameThem checks that every engine name
// a cell here carries is a name the engines package registers, so that a row
// from these cells lines up with the same engine's row everywhere else.
func TestEvictEnginesAreNamedAsTheTablesNameThem(t *testing.T) {
	names := map[string]bool{}
	for _, f := range engines.All() {
		names[f.Name] = true
	}
	for _, s := range evictCostStores() {
		if !names[s.engine] {
			t.Errorf("the cells name the engine %q and the engines package registers no such engine", s.engine)
		}
	}
	if !names[harness.EvictBoundedEngine] {
		t.Errorf("the bounded engine is named %q here and the engines package registers no such engine", harness.EvictBoundedEngine)
	}
}

// TestEvictEveryBoundedCellNamesTheSeed holds every cell to the seed rule:
// a bounded cell carries the harness's seed and a control carries none,
// because the memory package refuses a seed beside a store with nothing to
// seed and a bounded store without one draws afresh on every run.
func TestEvictEveryBoundedCellNamesTheSeed(t *testing.T) {
	check := func(family string, p harness.EvictParams) {
		t.Helper()
		bounded := p.Engine == harness.EvictBoundedEngine
		switch {
		case bounded && p.Seed != harness.Seed:
			t.Errorf("%s/%s is bounded and its seed is %#x, not the harness's", family, p.Name(), p.Seed)
		case !bounded && p.Seed != 0:
			t.Errorf("%s/%s is a control and names a seed", family, p.Name())
		}
		if _, err := p.Depth("seed"); err != nil {
			t.Errorf("%s/%s: %v", family, p.Name(), err)
		}
	}
	for _, p := range evictHitCells() {
		check("BenchmarkEvictHitRatio", p)
	}
	for _, c := range evictCostCells() {
		check(c.family, c.params)
	}
}

// TestEvictKeysAreTheHarnessKeys holds this file's key builder to [harness.MakeKey]
// at the lengths the cells use and at a length a key overruns, index by
// index, because a pool of keys that differed from the harness's would be a
// key space of this file's own under the harness's name.
func TestEvictKeysAreTheHarnessKeys(t *testing.T) {
	const n = 12_000
	for _, keyLen := range []int{evictKeyLen, 4, 1, 0} {
		keys := harness.EvictKeys(n, keyLen)
		if len(keys) != n {
			t.Fatalf("at length %d the builder returned %d keys for %d", keyLen, len(keys), n)
		}
		for i, k := range keys {
			if want := harness.MakeKey(i, keyLen); k != want {
				t.Fatalf("at length %d key %d is %q and the harness renders %q", keyLen, i, k, want)
			}
		}
	}
}

// TestEvictStreamsAreDrawnApart holds the streams a parallel cell walks to
// what makes them streams: each passes the check its trace's name demands,
// stream nought is the trace a cell on one goroutine walks, no two streams
// are the same sequence, every stream's keys fit inside the count the first
// reports, and the loop trace has one stream and no more.
func TestEvictStreamsAreDrawnApart(t *testing.T) {
	const streams = 4
	size := harness.EvictSizes()[len(harness.EvictSizes())/2]
	bound := harness.EvictBoundFor(harness.EvictHitKeys, size)
	for _, name := range harness.EvictTraceNames() {
		if name == harness.EvictTraceLoop {
			if _, err := harness.EvictNewStreams(name, harness.EvictHitKeys, bound, 2); err == nil {
				t.Errorf("the %s trace draws nothing and should refuse a second stream", name)
			}
			continue
		}
		got, err := harness.EvictNewStreams(name, harness.EvictHitKeys, bound, streams)
		if err != nil {
			t.Fatal(err)
		}
		alone, err := harness.EvictNewTrace(name, harness.EvictHitKeys, bound)
		if err != nil {
			t.Fatal(err)
		}
		distinct := got[0].Distinct()
		for s, tr := range got {
			if err := tr.Check(); err != nil {
				t.Errorf("%s stream %d: %v", name, s, err)
			}
			if i, n := tr.Stream(); i != s || n != streams {
				t.Errorf("%s stream %d reports itself as %d of %d", name, s, i, n)
			}
			if tr.Distinct() != distinct {
				t.Errorf("%s stream %d can produce %d keys and stream nought %d; a cell builds keys for one stream", name, s, tr.Distinct(), distinct)
			}
			for i := range streams * harness.EvictTraceLen {
				if k := tr.At(i); k < 0 || k >= distinct {
					t.Fatalf("%s stream %d produces key %d at %d, outside %d keys", name, s, k, i, distinct)
				}
			}
		}
		same := 0
		for i := range harness.EvictTraceLen {
			if got[0].At(i) != alone.At(i) {
				t.Fatalf("%s stream nought differs from the trace built alone at %d", name, i)
			}
			if got[0].At(i) == got[1].At(i) {
				same++
			}
		}
		// Two independent draws from a head-heavy distribution agree often,
		// because both draw the hottest keys often; they cannot agree on
		// most of a pass unless they are one sequence.
		if same*2 > harness.EvictTraceLen {
			t.Errorf("%s streams nought and one agree at %d of %d positions, so they are not drawn apart", name, same, harness.EvictTraceLen)
		}
	}
}

// TestEvictTracesProduceWhatTheyClaim builds every trace at every size the
// sweep runs, at the hit cells' footprint and at the cost cells', and holds
// each to its own check, which is the measurement of the trace the harness
// describes. It logs what each pass touches, so that a reader of the test's
// output sees the shape and not only that the shape passed.
func TestEvictTracesProduceWhatTheyClaim(t *testing.T) {
	for _, name := range harness.EvictTraceNames() {
		for _, size := range harness.EvictSizes() {
			bound := harness.EvictBoundFor(harness.EvictHitKeys, size)
			trace, err := harness.EvictNewTrace(name, harness.EvictHitKeys, bound)
			if err != nil {
				t.Fatal(err)
			}
			if err := trace.Check(); err != nil {
				t.Errorf("%s at %d%%: %v", name, size, err)
				continue
			}
			distinct := map[int]bool{}
			first := 0
			for i := range trace.Len() {
				k := trace.At(i)
				distinct[k] = true
				if k == 0 {
					first++
				}
			}
			t.Logf("%-13s size=%2d%% bound=%5d: a pass touches %6d of %6d keys, key nought %.4f of its accesses",
				name, size, bound, len(distinct), trace.Distinct(), float64(first)/float64(trace.Len()))
		}
	}
	trace, err := harness.EvictNewTrace(harness.EvictTraceZipf, evictCostKeys, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := trace.Check(); err != nil {
		t.Errorf("zipf at the cost cells' footprint: %v", err)
	}
}

// TestEvictRewriteChangesNothingWithoutAFilter holds the policies to the
// claim [harness.EvictColumn.Accesses] rests on: on a column without a
// filter, the rewrite shape reaches exactly the hit ratio the read-through
// shape reaches, because a write of a resident key leaves the policy's
// ordering alone.
//
// It holds every policy to it, the two that sample included, because the
// seed every bounded cell sets fixes their draws: the read-through shape is
// run twice first and a policy whose two runs disagree fails here, because a
// seed that does not reach the policy is the memory package's defect and
// not a reason to skip the comparison.
func TestEvictRewriteChangesNothingWithoutAFilter(t *testing.T) {
	hits := func(p harness.EvictParams) uint64 {
		w := evictHitSetup(t, p)
		defer w.store.close()
		for i := range w.trace.Len() {
			w.step(w.next + i)
		}
		w.verify(t)
		return w.hits
	}
	for _, c := range harness.EvictColumns() {
		if c.Filter != "" {
			continue
		}
		size := harness.EvictSizes()[len(harness.EvictSizes())/2]
		read := evictHitParams(harness.EvictTraceZipf, size, c, harness.EvictAccessReadThrough)
		first, second := hits(read), hits(read)
		if first != second {
			t.Errorf("%s reached %d hits and then %d on one trace under one seed; the seed does not reach it", c.Policy, first, second)
			continue
		}
		rewrite := evictHitParams(harness.EvictTraceZipf, size, c, harness.EvictAccessRewrite)
		if got := hits(rewrite); got != first {
			t.Errorf("%s reaches %d hits under read-through and %d under rewrite; a write of a resident key is meant to leave the policy alone", c.Policy, first, got)
		}
	}
}

// TestEvictSeedReachesTheFilter holds the filtered columns to the same
// repeatability on the shape that gives the filter the most to do: two runs
// of one rewrite cell under one seed refuse the same number of writes, which
// is false the moment the sketch's rows are hashed under a seed of the
// store's own.
func TestEvictSeedReachesTheFilter(t *testing.T) {
	size := harness.EvictSizes()[0]
	for _, c := range harness.EvictColumns() {
		if c.Filter == "" {
			continue
		}
		p := evictHitParams(harness.EvictTraceOneHit, size, c, harness.EvictAccessRewrite)
		var refused [2]uint64
		var hits [2]uint64
		for run := range refused {
			w := evictHitSetup(t, p)
			for i := range w.trace.Len() {
				w.step(w.next + i)
			}
			w.verify(t)
			refused[run], hits[run] = w.refused, w.hits
			w.store.close()
		}
		if refused[0] != refused[1] || hits[0] != hits[1] {
			t.Errorf("%s/%s refused %d writes and hit %d, then %d and %d, on one trace under one seed; the seed does not reach the filter",
				c.PolicyLabel(), c.FilterLabel(), refused[0], hits[0], refused[1], hits[1])
		}
	}
}

// TestEvictMixedSetupHandsNoPolicyTheRankOrder holds the mixed cell's setup
// to what the file comment says of it: a bounded store's resident set is the
// one its policy built and not the footprint's rank order. It builds the
// cell for the policy that never replaces an entry, whose resident set is
// exactly the first bound's worth of keys it was handed, and checks that
// set is not the hottest bound's worth of the footprint: some of the hottest
// keys are absent and some colder keys are present, which is what a set
// drawn by a stream's misses looks like and what a population in rank order
// could never leave.
func TestEvictMixedSetupHandsNoPolicyTheRankOrder(t *testing.T) {
	// The policy that never replaces an entry is found by the package's own
	// rule rather than by name: it is the one the package refuses every
	// filter beside, because a filter weighs a candidate against a victim
	// and that policy never names one.
	var reject evictCostStore
	found := false
	for _, s := range evictCostStores() {
		if s.engine != harness.EvictBoundedEngine || s.column.Filter != "" {
			continue
		}
		cfg := memory.Config{MaxEntries: 1, Eviction: s.column.Policy, Admission: memory.AdmissionFilters()[0]}
		if cfg.Validate(memory.EngineStriped) != nil {
			reject, found = s, true
			break
		}
	}
	if !found {
		t.Fatal("no policy is refused a filter, so none never replaces an entry")
	}
	p := evictMixedParams(reject)
	c := evictMixedSetup(t, p)
	defer c.close()
	hottest, colder := 0, 0
	for k := range p.Bound {
		if _, found := c.store.get(c.keys[k]); found {
			hottest++
		}
	}
	for k := p.Bound; k < len(c.keys); k++ {
		if _, found := c.store.get(c.keys[k]); found {
			colder++
		}
	}
	t.Logf("the reject column holds %d of the %d hottest keys and %d colder ones after the mixed setup", hottest, p.Bound, colder)
	if hottest == p.Bound || colder == 0 {
		t.Errorf("the reject column holds %d of the %d hottest keys and %d colder ones, which is the oracle's set and not one a stream's misses built", hottest, p.Bound, colder)
	}
}

// evictBoundCheckKeys is the footprint TestEvictBoundCheckSeesTheTable
// populates. It is its own and not the family's because what the test holds
// is the check and not a measurement: the store has only to be filled past
// the bound a tenth of the footprint gives it, and a test that runs beside
// every other builds and fills it in the time a test may take.
const evictBoundCheckKeys = 20_000

// TestEvictBoundCheckSeesTheTable holds [evictBoundHeld] to being a check
// that can fail, on every bounded column the mixed family runs and at the
// statistics mode the family builds a store with.
//
// The bound is the one thing a mixed row asserts about the store it timed, so
// the question is whether that assertion can fail at all. The cells build
// with the read-side accounting off, and a check that read a figure the mode
// turned off would pass whatever the store held; the memory package counts
// the write-side figures whatever the mode is set to, which is why the count
// beside the check is a count, and the population here holds the package to
// that by failing unless the store's own counters saw it reach the bound. The
// three arms are held apart, because each is a way the check could be hollow
// and any one of them passing alone would leave the row asserting nothing: a
// store filled past its bound is passed, a bound below what the scan walks is
// refused, and a count of no entries beside a scan that walks some is refused
// as well, which is what the check would be handed the day the statistics
// stop counting what the cell reads.
func TestEvictBoundCheckSeesTheTable(t *testing.T) {
	for _, c := range evictCostStores() {
		if c.engine != harness.EvictBoundedEngine {
			continue
		}
		p := evictMixedParams(c)
		p.Keys = evictBoundCheckKeys
		p.Bound = harness.EvictBoundFor(p.Keys, evictMixedSizePct)
		t.Run(c.column.PolicyLabel()+"/"+c.column.FilterLabel(), func(t *testing.T) {
			s, err := evictNewStore(p, memory.StatsOff)
			if err != nil {
				t.Fatal(err)
			}
			defer s.close()
			keys := harness.EvictKeys(p.Keys, p.KeyLen)
			f := evictPopulate(s, keys, harness.Params{ValueLen: p.ValueLen}.Values())
			if err := f.reachedBound(p.Filter != ""); err != nil {
				t.Fatalf("a population of %d keys into a store bounded at %d came to %+v: %v; the counters the check stands beside are not counting",
					p.Keys, p.Bound, f, err)
			}
			held := s.entries()
			st := s.stats.Stats()
			t.Logf("the store's scan walks %d entries against a bound of %d and it reports %d", held, p.Bound, st.Entries)
			if held == 0 {
				t.Fatal("the store's key scan walks nothing at all after a population past its bound")
			}
			if err := evictBoundHeld(s, st, p.Bound); err != nil {
				t.Errorf("the check refused a store that came out of a population holding %d entries against a bound of %d: %v", held, p.Bound, err)
			}
			if err := evictBoundHeld(s, st, held-1); err == nil {
				t.Errorf("the check passed a store whose scan walks %d entries against a bound of %d", held, held-1)
			}
			if err := evictBoundHeld(s, iqkvs.Stats{}, p.Bound); err == nil {
				t.Errorf("the check passed a store reporting no entries at all beside a scan that walks %d", held)
			}
		})
	}
}

// evictSamplingPolicies returns the policies that choose a victim by drawing
// a number, which are the policies the seed reaches. The memory package's
// documentation of its eviction seed names them and says every other policy
// chooses the same victims whatever the seed holds, and it exposes no way to
// ask, so the names are written here and TestEvictSamplingPoliciesAreThePackages
// fails the day the package stops accepting one.
func evictSamplingPolicies() []string { return []string{"approxlru", "sampledlfu"} }

// TestEvictSamplingPoliciesAreThePackages fails the day the memory package
// stops accepting a policy this file lists as one that draws on the seed, so
// that the list cannot outlive the names it was written from.
func TestEvictSamplingPoliciesAreThePackages(t *testing.T) {
	for _, name := range evictSamplingPolicies() {
		if !slices.Contains(memory.EvictionPolicies(), name) {
			t.Errorf("the memory package accepts no policy called %q, which this file lists as one that draws on the seed", name)
		}
	}
}

// evictSeedShows is what a second seed has to do to a replay's fingerprint on
// a column: change it, leave it alone, or either.
type evictSeedShows uint8

// The three answers. The seed reaches a policy that samples through every
// victim it draws, so a replay that evicted shows it in the keys left
// resident; it reaches a filter only through the hashes the sketch's rows
// are laid out under, because the doorkeeper in front of the sketch hashes
// under nothing, so it shows only where a collision in the sketch decided a
// write, which a replay may or may not have had; and it reaches nothing
// else.
const (
	evictSeedMustShow evictSeedShows = iota
	evictSeedMustNotShow
	evictSeedMayShow
)

// evictProbeReplay is one of the replays a bounded cell's probe compares two
// stores over, as a function of the cell's column and the hasher's seed. The
// three cells that draw on the seed each have one: the hit cell's warm-up
// pass, the mixed cell's warm-up and the write cell's population.
type evictProbeReplay struct {
	name string
	// columns are the bounded columns the cell this replay belongs to runs,
	// which for the write cell is the columns without a filter.
	columns []harness.EvictColumn
	// sketchCollides says whether the replay hands a filter's sketch enough
	// keys for a collision to decide a write, which is what decides whether
	// a second seed has to show on a column whose only draw is the filter's.
	sketchCollides bool
	// sampleDraws says whether the replay's stores hold more entries in a
	// shard than a sampling policy draws for a victim, which is what makes
	// the victim a draw the seed decides rather than the worst entry
	// outright: the memory package's sampled LFU takes the coldest of the
	// whole shard when the shard holds no more than it would draw, and says
	// so, and it does not export how many it draws. The mixed replay's
	// smoke-run footprint divides a bound of a hundred across the store's
	// sixty-four shards, one or two entries each, so it states this as false
	// under -short and true at the registered footprint, where a shard's
	// share of the bound is in the hundreds; the other replays give every
	// shard more than a handful at either footprint.
	sampleDraws bool
	params      func(c harness.EvictColumn) harness.EvictParams
	replay      func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint
}

// expect returns what a second seed has to do to this replay's fingerprint on
// a column, from the memory package's statement of what the seed reaches and
// from whether the replay gives a sampling policy a draw to make and the
// filter's sketch anything to collide on.
func (r evictProbeReplay) expect(c harness.EvictColumn) evictSeedShows {
	switch {
	case slices.Contains(evictSamplingPolicies(), c.Policy) && r.sampleDraws:
		return evictSeedMustShow
	case slices.Contains(evictSamplingPolicies(), c.Policy):
		return evictSeedMayShow
	case c.Filter == "":
		return evictSeedMustNotShow
	case r.sketchCollides:
		return evictSeedMustShow
	default:
		return evictSeedMayShow
	}
}

// evictProbeReplays returns the replays every probe in this file compares
// over, each building its trace or streams once and sharing them across the
// columns and seeds it is asked about, and each naming the columns the cell
// it belongs to runs.
//
// The hit cell's replay is taken at the smallest size, where the bound bites
// hardest, and at the largest, where a pass fills the store latest and the
// probe has the least to see. Its one shard's sketch is sized to the bound
// and sees the whole pass, which touches more keys than the sketch has
// counters, so its collisions decide writes and a second seed has to show on
// every filtered column. The mixed cell's replay runs the store's default
// shards, each of whose filters sees only that shard's share of the keys the
// warm-up touches, so a collision in its sketch may never decide a write;
// there a filter's seed shows only if one did, and the test logs whether it
// did rather than demanding it, and under -short, where a shard's share of
// the bound is one or two entries and a sampling policy has no draw to make,
// the same is true of the sampling policies' seed, for the reason
// [evictProbeReplay.sampleDraws] gives. The write cell's population runs no
// filtered column, for the reason BenchmarkEvictWritePath gives, so on it
// the seed has to show on the sampling policies and on nothing else, and it
// is taken over the keys the cell populates a bounded store with, the tail
// of its pool.
func evictProbeReplays(t *testing.T) []evictProbeReplay {
	t.Helper()
	var out []evictProbeReplay
	sizes := harness.EvictSizes()
	for _, size := range []int{sizes[0], sizes[len(sizes)-1]} {
		var trace *harness.EvictTrace
		var keys []string
		values := evictValueRings()
		out = append(out, evictProbeReplay{
			name:           fmt.Sprintf("the hit warm-up at %d%%", size),
			columns:        evictBoundedColumns(),
			sketchCollides: true,
			sampleDraws:    true,
			params: func(c harness.EvictColumn) harness.EvictParams {
				return evictHitParams(harness.EvictTraceZipf, size, c, harness.EvictAccessReadThrough)
			},
			replay: func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint {
				t.Helper()
				if trace == nil {
					var err error
					if trace, err = harness.EvictNewTrace(p.Trace, p.Keys, p.Bound); err != nil {
						t.Fatal(err)
					}
					keys = harness.EvictKeys(trace.Distinct(), p.KeyLen)
				}
				w := evictNewHitWorkerHashed(t, p, trace, keys, values, hashSeed)
				defer w.close()
				w.replay(0, trace.Len())
				return w.fingerprint()
			},
		})
	}
	var cell *evictParallelCell
	out = append(out, evictProbeReplay{
		name:        "the mixed warm-up",
		columns:     evictBoundedColumns(),
		sampleDraws: !testing.Short(),
		params: func(c harness.EvictColumn) harness.EvictParams {
			return evictMixedParams(evictCostStore{engine: harness.EvictBoundedEngine, column: c})
		},
		replay: func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint {
			t.Helper()
			if cell == nil {
				streams := evictStreams(t, p)
				cell = &evictParallelCell{
					streams: streams,
					keys:    harness.EvictKeys(streams[0].Distinct(), p.KeyLen),
					values:  harness.Params{ValueLen: p.ValueLen}.Values(),
				}
			}
			store, err := evictNewStoreHashed(p, memory.StatsOff, hashSeed)
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			return cell.warm(store, 0, harness.EvictTraceLen)
		},
	})
	var keys []string
	out = append(out, evictProbeReplay{
		name:        "the write population",
		columns:     evictWriteColumns(),
		sampleDraws: true,
		params: func(c harness.EvictColumn) harness.EvictParams {
			return evictWritePathParams(evictCostStore{engine: harness.EvictBoundedEngine, column: c})
		},
		replay: func(t *testing.T, p harness.EvictParams, hashSeed uint64) evictFingerprint {
			t.Helper()
			if keys == nil {
				keys = evictWritePopulation(harness.EvictKeys(harness.EvictWritePool(p.Keys), p.KeyLen), p)
			}
			store, err := evictNewStoreHashed(p, memory.StatsOff, hashSeed)
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			return evictPopulate(store, keys, harness.Params{ValueLen: p.ValueLen}.Values())
		},
	})
	return out
}

// evictBoundedColumns returns every column, which is every bounded store the
// cost families run, in the order the families run them.
func evictBoundedColumns() []harness.EvictColumn {
	var out []harness.EvictColumn
	for _, s := range evictCostStores() {
		if s.engine == harness.EvictBoundedEngine {
			out = append(out, s.column)
		}
	}
	return out
}

// evictWriteColumns returns every column the write family runs, which is
// every bounded store of [evictWriteStores], in the order it runs them.
func evictWriteColumns() []harness.EvictColumn {
	var out []harness.EvictColumn
	for _, s := range evictWriteStores() {
		if s.engine == harness.EvictBoundedEngine {
			out = append(out, s.column)
		}
	}
	return out
}

// TestEvictProbesSeeTheSeed holds every probe in this file to having teeth on
// the seed. A fingerprint that no change to the configuration could alter
// would pass every cell and prove nothing, so over every column of every
// replay a probe compares two stores on, the fingerprint under a second seed
// is held against the one under the harness's by what
// [evictProbeReplay.expect] says the seed reaches there: different on a
// column whose policy samples, where the shard holds more than it draws, and
// on a filtered column where the sketch collides; the same on a column
// nothing in which draws, because on such a column the fingerprint is a
// function of the trace and the hasher alone and a difference would be
// something other than the seed deciding what the store does; and logged
// where a filter's seed may or may not have decided a write, or a sampling
// policy's shard holds no more than it draws. Every replay has to have got past the bound as well, because one
// that had not would fingerprint alike under every seed. What gives the
// fingerprint its teeth here is the resident set: on the write population a
// sampling policy stores every fresh key under either seed while keeping
// different ones, so the counts and the fold are the same under both and
// only the set differs, and with the set left out of the fingerprint this
// test fails there and TestEvictProbesSeeTheHasher fails on every column of
// that replay. With the fold left out neither test fails anywhere, so the
// fold is not what either rests on; the file comment says what it is for.
func TestEvictProbesSeeTheSeed(t *testing.T) {
	for _, r := range evictProbeReplays(t) {
		for _, c := range r.columns {
			p := r.params(c)
			under := r.replay(t, p, harness.Seed)
			if err := under.reachedBound(c.Filter != ""); err != nil {
				t.Errorf("%s, %s/%s: %v", r.name, c.PolicyLabel(), c.FilterLabel(), err)
			}
			p.Seed = evictSeed + 1
			other := r.replay(t, p, harness.Seed)
			differs := under != other
			switch r.expect(c) {
			case evictSeedMustShow:
				if !differs {
					t.Errorf("%s, %s/%s: the seed decides what this column does and its fingerprint is the same under a second seed, %+v, so the probe cannot see whether the seed reaches the store",
						r.name, c.PolicyLabel(), c.FilterLabel(), under)
				}
			case evictSeedMustNotShow:
				if differs {
					t.Errorf("%s, %s/%s: nothing in this column draws on the seed and its fingerprint changes with it, %+v and then %+v; something other than the seed and the hasher decides what the store does",
						r.name, c.PolicyLabel(), c.FilterLabel(), under, other)
				}
			case evictSeedMayShow:
				// A draw the replay may not have given the seed: a filter's
				// sketch that may not have collided, or a sampling policy's
				// shard that holds no more than it draws. Whether the seed
				// showed is logged below and nothing is demanded of it.
			}
			t.Logf("%-25s %-10s/%-7s: a second seed changes the fingerprint: %v", r.name, c.PolicyLabel(), c.FilterLabel(), differs)
		}
	}
}

// TestEvictProbesSeeTheHasher holds every probe to having teeth on the
// hasher, which is what the probe is for on a column the seed reaches
// nothing in, or reaches nothing that a replay exercises: the hash is what
// puts a key in a shard and what a policy knows an entry by, and the store's
// default hasher is seeded afresh for every store, so a probe that could not
// tell two hashers apart could not tell a cell that took the default from
// one that did not. Over every column of the replays that run the store's
// default shards, the fingerprint under a second hasher seed has to differ,
// because the shard a key lands in moves and with it which keys each shard's
// policy keeps. On the hit cells' one shard nothing moves a key, and a
// policy that ranks its entries by order of arrival, or by a sample drawn by
// position, behaves the same under any labelling of them, so there the
// difference is demanded of the filtered columns alone, whose sketch is laid
// out by the identifiers, and logged for the rest.
func TestEvictProbesSeeTheHasher(t *testing.T) {
	for _, r := range evictProbeReplays(t) {
		for _, c := range r.columns {
			p := r.params(c)
			under := r.replay(t, p, harness.Seed)
			other := r.replay(t, p, harness.Seed+1)
			differs := under != other
			must := p.Shards != evictHitShards || c.Filter != ""
			if must && !differs {
				t.Errorf("%s, %s/%s: the fingerprint is the same under a second hasher, %+v, so the probe could not tell a store hashing under the runtime's own seed from one hashing under the harness's",
					r.name, c.PolicyLabel(), c.FilterLabel(), under)
			}
			t.Logf("%-25s %-10s/%-7s: a second hasher changes the fingerprint: %v", r.name, c.PolicyLabel(), c.FilterLabel(), differs)
		}
	}
}

// TestEvictHitLoopCoversAPass holds the hit suite's loop to the pass its ratio
// is taken over by the arithmetic the harness states rather than by anything
// measured: a loop of [harness.EvictHitBenchTime] covers [harness.EvictTraceLen]
// accesses if none costs more than [harness.EvictHitCeiling], and a cell fails
// a measurement run that found otherwise rather than printing a fragment's
// ratio.
func TestEvictHitLoopCoversAPass(t *testing.T) {
	covered := int(harness.EvictHitBenchTime / harness.EvictHitCeiling)
	if covered < harness.EvictTraceLen {
		t.Errorf("a loop of %v at %v an access covers %d accesses and a pass is %d", harness.EvictHitBenchTime, harness.EvictHitCeiling, covered, harness.EvictTraceLen)
	}
	t.Logf("a loop of %v at %v an access covers %.2f passes", harness.EvictHitBenchTime, harness.EvictHitCeiling, float64(covered)/float64(harness.EvictTraceLen))
}

// TestEvictMixedLoopReachesTheTailFloor holds the mixed family's registered
// loop, its write-tail floor, its sampling density and the miss share it
// assumes together, which nothing held before: a loop of [harness.BenchTime]
// at [evictMixedCeiling] an operation makes at least the operations
// [evictOpsForTailFloor] asks for at [evictMixedMissEvery].
//
// It is the assertion that fails when one of those constants moves, or when a
// machine slower than the ceiling is planned for, rather than a campaign
// failing every bounded row of the family and printing no figure for any of
// them. The first campaign had no such assertion and that is how it found out.
func TestEvictMixedLoopReachesTheTailFloor(t *testing.T) {
	made := int(harness.BenchTime / evictMixedCeiling)
	need := evictOpsForTailFloor(evictMixedMissEvery)
	if made < need {
		t.Errorf("a loop of %v at %v an operation makes %d operations, and a tail of %d samples taken one write in %d from one read in %d that misses asks for %d",
			harness.BenchTime, evictMixedCeiling, made, evictLatencyMinSamples, evictLatencySample, evictMixedMissEvery, need)
	}
	t.Logf("a loop of %v at %v an operation makes %.2f times the operations the write tail's floor asks for",
		harness.BenchTime, evictMixedCeiling, float64(made)/float64(need))
}

// TestEvictFiguresStandOnlyOnTheRunThatEndsTheRamp holds the placement the
// mixed family's checks rest on, which the first campaign's rows turned on and
// which running the family is otherwise the only way to see.
//
// A run of the ramp that has not lasted the registered loop is a run the
// framework will repeat at a larger count and whose figures it discards, and
// nothing the loop failed to cover may fail such a run; a run that has lasted
// it is the run whose figures stand. Moving either check back to every run,
// which is the defect this round corrected, means saying the opening runs
// stand, and this is what says so.
func TestEvictFiguresStandOnlyOnTheRunThatEndsTheRamp(t *testing.T) {
	loop := harness.BenchTime
	for _, c := range []struct {
		name        string
		elapsed     time.Duration
		measurement bool
		want        bool
	}{
		{"the ramp's first run, at one iteration", 0, true, false},
		{"a run of the ramp short of the loop", loop - time.Nanosecond, true, false},
		{"the run that reaches the loop", loop, true, true},
		{"a run that overshoots the loop", 2 * loop, true, true},
		{"a smoke run that reaches the loop", loop, false, false},
	} {
		if got := evictFiguresStand(c.elapsed, loop, c.measurement); got != c.want {
			t.Errorf("%s: a run of %v against a loop of %v stands %v and should stand %v", c.name, c.elapsed, loop, got, c.want)
		}
	}
}

// TestEvictMissShareHoldsAtTheWorkingPointAndNotBelowIt holds the inequality
// [evictMissShareHolds] is to the working point [evictMixedMissEvery] states
// in words, which no run of the family has ever crossed.
//
// An inequality of this shape is wrong by one in either direction without
// anything noticing, and the row it decides is the one the family is named
// for: a row exactly at the share would be called off the working point, or a
// row at half of it would be called on it, and the note the row prints would
// then say the opposite of what the constant says.
func TestEvictMissShareHoldsAtTheWorkingPointAndNotBelowIt(t *testing.T) {
	const every = evictMixedMissEvery
	for _, c := range []struct {
		name          string
		reads, writes uint64
		want          bool
	}{
		{"a row that took no read", 0, 0, true},
		{"a row that missed every read", 100, 100, true},
		{"a row exactly at one read in the share", every * 10, 10, true},
		{"a row one read past the share", every*10 + 1, 10, false},
		{"a row that missed half as often as the share", every * 20, 10, false},
		{"a row that missed nothing at all", 100, 0, false},
	} {
		if got := evictMissShareHolds(c.reads, c.writes, every); got != c.want {
			t.Errorf("%s: %d reads and %d writes against one read in %d holds %v and should hold %v",
				c.name, c.reads, c.writes, every, got, c.want)
		}
	}
}

// TestEvictTailFailsOnlyOnTheRunThatEndsTheRampAndOnlyBelowTheFloor holds
// [evictTailShort] to firing where it should and nowhere else.
//
// It is the assertion that failed every bounded row of the first campaign,
// and running the family was until now the only way to see it fire at all.
// Both of its conditions carry a row: a run that has not ended the ramp has
// covered nothing by design and must not fail whatever it timed, and a run
// that ended the ramp with a tail under the floor must fail rather than print
// a maximum under a percentile's name. The failure has to name the floor as
// well, because the person reading it has one line of a run and not this file.
func TestEvictTailFailsOnlyOnTheRunThatEndsTheRampAndOnlyBelowTheFloor(t *testing.T) {
	loop := harness.BenchTime
	for _, c := range []struct {
		name   string
		kept   int
		stands bool
		fails  bool
	}{
		{"the ramp's first run, which timed nothing", 0, false, false},
		{"a run of the ramp that timed one sample", 1, false, false},
		{"a run of the ramp that reached the floor", evictLatencyMinSamples, false, false},
		{"the run that ends the ramp at the floor", evictLatencyMinSamples, true, false},
		{"the run that ends the ramp one sample short", evictLatencyMinSamples - 1, true, true},
		{"the run that ends the ramp having timed nothing", 0, true, true},
	} {
		err := evictTailShort(c.kept, loop, loop, c.stands)
		switch {
		case (err != nil) != c.fails:
			t.Errorf("%s: a tail of %d samples on a run that stands %v gave %v", c.name, c.kept, c.stands, err)
		case err != nil && !strings.Contains(err.Error(), strconv.Itoa(evictLatencyMinSamples)):
			t.Errorf("%s: the failure does not name the floor it is about: %v", c.name, err)
		}
	}
}

// evictSuiteSetups says how many times one execution of a cell of each of
// this file's suites runs that cell's setup, which is what the registration
// of that suite has to charge for.
//
// It is [harness.RampRuns] for a family that fans out with the framework's
// parallel loop, because such a cell counts its iterations with b.N and the
// framework calls it again for every larger count with the whole setup inside
// it, and one for a family whose cell counts with b.Loop, which ramps inside
// the one call the framework makes. This stands in the file the loops are in,
// which is the nearest a test can stand to what it is about: a family that
// changed how it counts is changed a few hundred lines from here, and
// [TestEvictSuitesDeclareTheSetupsTheirCellsRun] then fails until the
// registration is changed with it.
func evictSuiteSetups() map[string]int {
	return map[string]int{
		evictHitSuite:   1,
		evictCostSuite:  harness.RampRuns,
		evictReadSuite:  harness.RampRuns,
		evictWriteSuite: 1,
	}
}

// TestEvictSuitesDeclareTheSetupsTheirCellsRun holds each of this file's four
// registrations to how the cells it selects count their iterations.
//
// This is the arithmetic the campaign's total rests on and for one round
// nothing compared it with anything. The cost family fans out with the
// framework's parallel loop, so the ramp ran its setup again for every larger
// count; the registration said nothing about that, so the projection charged
// it one setup an execution, the suite was admitted at a fraction of what it
// runs in, and every budget test stayed green. A registration is believed, so
// a declaration nothing holds to the cells is a number the owner's ceiling
// rests on and nobody checks.
func TestEvictSuitesDeclareTheSetupsTheirCellsRun(t *testing.T) {
	for name, setups := range evictSuiteSetups() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Fatalf("no suite is registered as %q, and this file's cells are that suite's", name)
		}
		shaped := 0
		for _, sh := range s.Shapes {
			shaped += sh.Cells
			if got := max(sh.Setups, 1); got != setups {
				t.Errorf("suite %s shapes %d cells at %d setup(s) an execution and a cell of it runs %d", name, sh.Cells, got, setups)
			}
		}
		if shaped < s.Cells && setups != 1 {
			t.Errorf("suite %s shapes %d of the %d cells it runs and the rest are charged one setup an execution, where a cell of it runs %d",
				name, shaped, s.Cells, setups)
		}
	}
}

// TestEvictSamplesAreRecoveredExactly holds the reading of a ring through its
// percentiles to the samples that went in, because it is arithmetic that
// looks right and can be wrong by one at either end: a rank taken at the edge
// of a sample's share rather than at its middle repeats the first sample or
// drops the last, and the pooled tail a row prints would then be a tail of
// the wrong samples under the right name.
func TestEvictSamplesAreRecoveredExactly(t *testing.T) {
	for _, n := range []int{1, 2, 3, 7, 64, evictLatencyMinSamples + 1} {
		ring := harness.ExpiryLatencyRing(n)
		want := make([]int64, n)
		for i := range want {
			// Descending, so that a reader that returned the ring's order
			// rather than the sorted order fails here.
			want[i] = int64(n - i)
			ring.Add(want[i])
		}
		slices.Sort(want)
		if got := evictSamples(ring); !slices.Equal(got, want) {
			t.Errorf("a ring of %d samples read back as %v and holds %v", n, got, want)
		}
	}
	if got := evictSamples(harness.ExpiryLatencyRing(4)); got != nil {
		t.Errorf("an empty ring read back as %v", got)
	}
}

// TestEvictPooledTailIsEveryGoroutinesSamples holds the mixed cell's pooling
// to what a row's tail claims to be over.
//
// The tail is the one figure of the row that says how many writes it was
// taken over, the floor is checked against that count, and the count is the
// rings of every goroutine together; a pool that dropped a ring, or read one
// twice, would move both the count and the percentiles while the row still
// printed. The first campaign's bounded mixed rows printed nothing at all
// because the samples of fifteen goroutines in sixteen were never in the tail
// to begin with, so what the pool covers is the defect's own ground.
func TestEvictPooledTailIsEveryGoroutinesSamples(t *testing.T) {
	const goroutines, each = 4, 50
	c := &evictParallelCell{lats: evictLatencyRings(goroutines)}
	want := make([]int64, 0, goroutines*each)
	for g := range goroutines {
		for i := range each {
			ns := int64(1 + g*each + i)
			c.ring(g).Add(ns)
			want = append(want, ns)
		}
	}
	slices.Sort(want)
	pooled := c.tail()
	if pooled.Kept() != len(want) {
		t.Fatalf("the pooled tail kept %d samples of the %d the goroutines timed", pooled.Kept(), len(want))
	}
	if got := evictSamples(pooled); !slices.Equal(got, want) {
		t.Errorf("the pooled tail holds %v and the goroutines timed %v", got, want)
	}
	if empty := (&evictParallelCell{}).tail(); empty.Kept() != 0 {
		t.Errorf("a cell that timed nothing pooled %d samples", empty.Kept())
	}
}

// TestEvictHitProbesReachTheBoundOnEveryTrace holds the hit probe to the
// state it has to reach on every trace at the largest size, where a pass
// fills the store latest: the warm-up pass of every column under the
// read-through shape, which reaches a filter with the fewest writes, has to
// have evicted or rejected and, behind a filter, refused. The setup asserts
// the same of every cell it builds; this is the assertion over the shape of
// every trace at once, so that a trace whose pass stopped short of the bound
// fails here rather than in one cell of a campaign.
func TestEvictHitProbesReachTheBoundOnEveryTrace(t *testing.T) {
	sizes := harness.EvictSizes()
	size := sizes[len(sizes)-1]
	values := evictValueRings()
	for _, name := range harness.EvictTraceNames() {
		var trace *harness.EvictTrace
		var keys []string
		for _, c := range harness.EvictColumns() {
			p := evictHitParams(name, size, c, harness.EvictAccessReadThrough)
			if trace == nil {
				var err error
				if trace, err = harness.EvictNewTrace(p.Trace, p.Keys, p.Bound); err != nil {
					t.Fatal(err)
				}
				keys = harness.EvictKeys(trace.Distinct(), p.KeyLen)
			}
			w := evictNewHitWorker(t, p, trace, keys, values)
			w.replay(0, trace.Len())
			f := w.fingerprint()
			w.close()
			if err := f.reachedBound(c.Filter != ""); err != nil {
				t.Errorf("%s at %d%%, %s/%s: %v", name, size, c.PolicyLabel(), c.FilterLabel(), err)
			}
		}
	}
}

// TestEvictHitPoolOutlastsTheLoop holds the throwaway pools to the loop they
// are sized for by the benchmark framework's own overshoot rule, independently
// of the harness's loop budget, as TestEvictWritePoolOutlastsTheLoop holds the
// write pool: the framework plans a fifth more accesses than its target needs,
// so the passes after the warm-up have to cover at least that many at the
// floor.
func TestEvictHitPoolOutlastsTheLoop(t *testing.T) {
	planned := int(harness.EvictHitBenchTime * 6 / 5 / harness.EvictHitFloor)
	timed := (harness.EvictRotations - 1) * harness.EvictTraceLen
	if timed < planned {
		t.Errorf("the pools cover %d accesses after the warm-up and a loop of %v at %v an access plans %d", timed, harness.EvictHitBenchTime, harness.EvictHitFloor, planned)
	}
	t.Logf("the pools cover %d passes after the warm-up, %.1f times what the framework plans for the registered loop at the floor", harness.EvictRotations-1, float64(timed)/float64(planned))
}

// TestEvictWritePoolOutlastsTheLoop holds the write pool to the loop it is
// sized for by the benchmark framework's own overshoot rule, independently of
// the harness's loop budget: the framework plans a fifth more iterations than
// its target needs, so the pool's fresh part has to cover at least that many
// turnovers at the floor, and it has to leave the footprint's worth of keys
// the population takes.
func TestEvictWritePoolOutlastsTheLoop(t *testing.T) {
	const footprint = evictCostKeys
	pool := harness.EvictWritePool(footprint)
	fresh := harness.EvictWriteFresh()
	if pool != 2*footprint+fresh {
		t.Errorf("the pool holds %d keys and should hold a footprint, %d fresh keys and a footprint, %d", pool, fresh, 2*footprint+fresh)
	}
	planned := int(harness.EvictWriteBenchTime * 6 / 5 / harness.EvictWriteFloor)
	if fresh < planned {
		t.Errorf("the pool holds %d fresh keys and a loop of %v at %v a turnover plans %d", fresh, harness.EvictWriteBenchTime, harness.EvictWriteFloor, planned)
	}
	t.Logf("the pool holds %d fresh keys between two footprints of %d, %.1f times what the framework plans for the registered loop at the floor", fresh, footprint, float64(fresh)/float64(planned))
}

// TestEvictWriteSetupHoldsNoKeyTheLoopDeletes holds the write setup of every
// store the family runs to what [harness.EvictWritePool] says of it: after
// the setup a bounded store holds keys of the pool's tail alone, which the
// loop never deletes, its delete cursor walks the head and comes round at the
// footprint, and a control holds the whole head, which the loop deletes
// first, with a cursor that never comes round. It is the assertion the
// family's shape rests on. A policy that keeps the first keys it was given
// rather than the last, or a sample of them, keeps them through any number of
// fresh inserts, and had the population been keys the loop deletes, the
// loop's deletes would have found them and made room, and its inserts would
// have been stored into that room rather than answered by the policy; the
// third round populated every store with the head, and its rows on such
// policies printed a mix that moved with the loop's length.
// TestEvictWriteLoopMakesNoRoom is the same assertion made by running the
// loop rather than by inspecting what the setup left.
func TestEvictWriteSetupHoldsNoKeyTheLoopDeletes(t *testing.T) {
	for _, s := range evictWriteStores() {
		p := evictWritePathParams(s)
		w := evictWriteSetup(t, p)
		population := map[string]bool{}
		for _, k := range evictWritePopulation(w.keys, p) {
			population[k] = true
		}
		held := 0
		for key, err := range w.store.scan.Keys(w.store.ctx, iqkvs.ScanOptions{Unbounded: true}) {
			if err != nil {
				t.Fatal(err)
			}
			if !population[key] {
				t.Errorf("%s holds %q after its setup, which is not a key of its population and is one the loop reaches", p.Name(), key)
			}
			held++
		}
		switch {
		case p.Bound == 0 && held != p.Keys:
			t.Errorf("%s holds %d keys after its setup and a control holds its whole population of %d", p.Name(), held, p.Keys)
		case p.Bound > 0 && (held == 0 || held > p.Bound):
			t.Errorf("%s holds %d keys after its setup against a bound of %d", p.Name(), held, p.Bound)
		case p.Bound > 0 && w.delWrap != p.Keys:
			t.Errorf("%s deletes come round at %d and a bounded store's walk the head of %d keys", p.Name(), w.delWrap, p.Keys)
		case p.Bound == 0 && w.delWrap <= w.end:
			t.Errorf("%s deletes come round at %d, inside the %d keys the loop can reach, and a control's never come round", p.Name(), w.delWrap, w.end)
		}
		t.Logf("%-60s holds %6d keys of its population of %d after the setup", p.Name(), held, p.Keys)
		w.close()
	}
}

// TestEvictWriteLoopMakesNoRoom drives the write cell of every store the
// family runs for two footprints and a half of turnovers, which is past the
// first footprint, where the fourth round's cell stopped holding its claim,
// and round the head twice, and holds each to the claim by
// [evictWriteWorker.verify] over the whole run: on a bounded store no delete
// found an entry and, at the registered footprint, every insert was answered
// by the policy, and on a control every delete found the entry inserted a
// footprint before. The cell asserts the same over its own loop on every run;
// this is the assertion over a run longer than a footprint, which a one-pass
// smoke run cannot make and which the fourth round's check had to make by
// hand.
func TestEvictWriteLoopMakesNoRoom(t *testing.T) {
	for _, s := range evictWriteStores() {
		p := evictWritePathParams(s)
		w := evictWriteSetup(t, p)
		turns := 2*p.Keys + p.Keys/2
		if turns > w.fresh() {
			t.Fatalf("%s: the run makes %d turnovers and the pool holds %d fresh keys", p.Name(), turns, w.fresh())
		}
		for i := p.Keys; i < p.Keys+turns; i++ {
			w.turn(i)
		}
		tally := w.verify(t, turns)
		t.Logf("%-60s over %d turnovers stored %d, evicted %d, rejected %d, grew by %d; %d deletes found an entry",
			p.Name(), turns, tally.stored, tally.evicted, tally.rejected, tally.grew, tally.deleted)
		w.close()
	}
}

// TestEvictCostShardsAreTheStoresDefault holds [evictCostShards] to the count
// a caller who configures nothing gets, which the memory package resolves
// inside an unexported step and reports nowhere a test can read. The bound
// is divided across the shards and the hash puts a key in one, so two
// bounded stores fed one population keep one resident set only if their
// shard counts agree: the write population on a store built at the default
// has to come to the fingerprint it comes to at [evictCostShards], and to a
// different one at twice that, so that the agreement is the count's and not
// one any two counts would reach.
func TestEvictCostShardsAreTheStoresDefault(t *testing.T) {
	column := evictWriteColumns()[0]
	p := evictWritePathParams(evictCostStore{engine: harness.EvictBoundedEngine, column: column})
	keys := evictWritePopulation(harness.EvictKeys(harness.EvictWritePool(p.Keys), p.KeyLen), p)
	values := harness.Params{ValueLen: p.ValueLen}.Values()
	populate := func(shards int) evictFingerprint {
		t.Helper()
		q := p
		q.Shards = shards
		store, err := evictNewStore(q, memory.StatsOff)
		if err != nil {
			t.Fatal(err)
		}
		defer store.close()
		return evictPopulate(store, keys, values)
	}
	named, defaulted, other := populate(evictCostShards), populate(0), populate(2*evictCostShards)
	if err := named.reachedBound(false); err != nil {
		t.Fatalf("the population never reached the bound, so the shard count decided nothing: %v", err)
	}
	if named == other {
		t.Fatalf("the population fingerprints alike at %d shards and at %d, %+v, so the fingerprint cannot see the shard count", evictCostShards, 2*evictCostShards, named)
	}
	if named != defaulted {
		t.Errorf("the population fingerprints %+v at %d shards and %+v at the store's default; the default has moved and the cost cells name the wrong count",
			named, evictCostShards, defaulted)
	}
}

// TestEvictHitCellsHoldTheirBound builds one hit cell per column at the
// smallest size, where the bound bites hardest, and runs its verification:
// the store holds no more than its bound, its counters agree with the cell's,
// and the last key stored is there.
func TestEvictHitCellsHoldTheirBound(t *testing.T) {
	size := harness.EvictSizes()[0]
	for _, c := range harness.EvictColumns() {
		for _, access := range c.Accesses() {
			p := evictHitParams(harness.EvictTraceOneHit, size, c, access)
			w := evictHitSetup(t, p)
			for i := range w.trace.Len() / 4 {
				w.step(w.next + i)
			}
			w.verify(t)
			if w.reads == 0 {
				t.Errorf("%s: the cell read nothing", p.Name())
			}
			w.store.close()
		}
	}
}

// TestEvictCostSetupsFitTheSetupBudget times one setup of each shape the
// cost families build, at the registered footprint and on the campaign's
// processor count where the family runs in parallel, against the guard's
// budget, because a smoke pass scales the footprint by a hundredth and cannot
// see what the guard sees. The store timed at each shape is chosen for what
// its setup does and not for anything measured: the mixed and read-path
// setups on a filtered column, whose store builds a filter beside every
// shard's policy and which the mixed setup warms twice; the mixed setup on
// each control, whose population is the whole footprint rather than the
// bound's share of it, so that the shape with the largest population is
// timed as well as the shape with the most work per key; the write setup on
// the first control, which builds the pool and populates the footprint once,
// and on every bounded store the write family runs, each of which populates
// twice and answers half of each population through its own policy; and the
// hit setup of the trace with the largest pool on a filtered column under the
// rewrite shape, which that column runs and which reaches the filter on every
// access, because the pool is keys the setup builds and the hit family is not
// scaled under -short.
func TestEvictCostSetupsFitTheSetupBudget(t *testing.T) {
	if cellsRaceDetector || testing.CoverMode() != "" {
		t.Skip("the setup budget is a statement about the plain build the campaign runs; the race detector and a coverage build instrument every operation the population makes, and the guard in harness.Setup holds the budget at run time")
	}
	stores := evictCostStores()
	unscale := func(p harness.EvictParams, sizePct int) harness.EvictParams {
		p.Keys = evictCostKeys
		if p.Bound != 0 {
			switch {
			case sizePct != 0:
				p.Bound = harness.EvictBoundFor(p.Keys, sizePct)
			default:
				p.Bound = evictReadHeadroom * p.Keys
			}
		}
		return p
	}
	timeSetup := func(name string, keys int, build func() func()) {
		t.Helper()
		start := time.Now()
		release := build()
		took := time.Since(start)
		release()
		t.Logf("the %s cell's setup at %d keys took %v", name, keys, took.Round(time.Millisecond))
		if took > harness.SetupBudget {
			t.Errorf("the %s cell's setup at %d keys took %v, over the %v budget", name, keys, took, harness.SetupBudget)
		}
	}
	filtered, first := evictLastFilteredStore(t), stores[0]
	timeSetup("mixed "+filtered.column.PolicyLabel()+"/"+filtered.column.FilterLabel(), evictCostKeys, func() func() {
		c := evictMixedSetup(t, unscale(evictMixedParams(filtered), evictMixedSizePct))
		return c.close
	})
	for _, s := range stores {
		if s.engine == harness.EvictBoundedEngine {
			continue
		}
		timeSetup("mixed "+s.engine, evictCostKeys, func() func() {
			c := evictMixedSetup(t, unscale(evictMixedParams(s), evictMixedSizePct))
			return c.close
		})
	}
	timeSetup("read-path "+filtered.column.PolicyLabel()+"/"+filtered.column.FilterLabel(), evictCostKeys, func() func() {
		c := evictReadSetup(t, unscale(evictReadPathParams(filtered, evictProcessors), 0))
		return c.close
	})
	timeSetup("write-path "+first.engine, evictCostKeys, func() func() {
		w := evictWriteSetup(t, unscale(evictWritePathParams(first), evictWriteSizePct))
		return w.close
	})
	for _, s := range evictWriteStores() {
		if s.engine != harness.EvictBoundedEngine {
			continue
		}
		timeSetup("write-path "+s.column.PolicyLabel()+"/"+s.column.FilterLabel(), evictCostKeys, func() func() {
			w := evictWriteSetup(t, unscale(evictWritePathParams(s), evictWriteSizePct))
			return w.close
		})
	}
	timeSetup("one-hit trace hit "+filtered.column.PolicyLabel()+"/"+filtered.column.FilterLabel(), harness.EvictHitKeys, func() func() {
		w := evictHitSetup(t, evictHitParams(harness.EvictTraceOneHit, harness.EvictSizes()[0], filtered.column, harness.EvictAccessRewrite))
		return w.close
	})
}

// The expiry cells: B-MEM-02, which decides the clock (criterion 2), and
// B-MEM-03, which decides how an expired entry is reclaimed (criterion
// 14). Both are about time, and what makes them different from the ratio
// sweeps is that some of what they measure is not a per-operation cost at all:
// how long after a key's deadline the space it held is actually free is a
// wall-clock measurement of a background goroutine, and it is taken by
// watching rather than by timing an operation.
//
// Every cell here runs its setup under the harness's guard, so a setup that
// outgrows the budget fails the cell by name rather than running for minutes,
// and the cells that watch the wall clock are sized so that one execution of
// one of them, setup, loop and watch together, fits the cell budget; a test
// below holds the arithmetic. The keyspaces are what a pass at the registered
// size showed fits the guard, and that is the only evidence that counts: the
// smoke pass scales the keyspace by a hundredth and cannot see a setup that
// is over. Every package-level identifier starts with "expiry", because
// several agents add cells to this package and a bare name would be a
// collision waiting to happen.

// expiryClockOption is one clock a cell can build a store with.
type expiryClockOption struct {
	label      string
	resolution time.Duration
	// consulted says the read path reaches this clock. It is false for the
	// one cell whose store has never held a deadline, and true for every cell
	// that names a resolution: at a tenth and at all of the keys the populated
	// deadlines see to that, and at none of them the cell holds one deadline
	// and lets it go before timing, so that the resolution it names is one
	// the read actually pays for.
	consulted bool
}

// expiryClocks returns the clocks the clock cell sweeps: the precise clock,
// which is a clock read per operation, and the coarse clock at the store's
// default tick, which is a relaxed load of a word a ticker refreshes.
//
// Two and not more, because the decision is between those two and a coarser
// tick measures nothing the default does not. The coarse clock is one atomic
// load on a read whatever its resolution; the resolution sets how often the
// ticker refreshes that word and how far up a deadline is rounded, and
// neither reaches a read of a key whose deadline is an hour away. The two
// coarser ticks this sweep used to carry were ninety cells confirming that,
// which is a null the code fixes and not a measurement, and they are gone.
// The one coarse tick that remains is the store's default, so the row is the
// shipped configuration and not a control chosen for the purpose.
func expiryClocks() []expiryClockOption {
	resolutions := []time.Duration{harness.ExpiryClockPrecise, time.Millisecond}
	out := make([]expiryClockOption, 0, len(resolutions))
	for _, r := range resolutions {
		out = append(out, expiryClockOption{label: harness.ExpiryClockLabel(r), resolution: r, consulted: true})
	}
	return out
}

// expiryClockNamed returns the clock option with the given label, so that a
// cell which needs one particular clock asks for it by the name it will print
// rather than by its position in the sweep.
func expiryClockNamed(tb testing.TB, label string) expiryClockOption {
	tb.Helper()
	for _, c := range expiryClocks() {
		if c.label == label {
			return c
		}
	}
	tb.Fatalf("no clock in the sweep is called %q", label)
	return expiryClockOption{}
}

// expiryClockUnused is the clock cell's floor: a store with expiry enabled
// that has never held a deadline, whose reads never consult a clock at all.
// It is the one cell at no keys that names no resolution, for the reason
// [harness.ExpiryClockUnused] gives.
func expiryClockUnused() expiryClockOption {
	return expiryClockOption{label: harness.ExpiryClockUnused}
}

// expiryLongTTL is the deadline the clock cell writes. It is long enough that
// nothing expires while the cell runs, because the cell measures what a read
// pays to consult the clock and not what a miss costs.
const expiryLongTTL = time.Hour

// expiryClockKeys is the clock cell's keyspace, the smaller of the two the
// ratio sweeps use.
//
// It was the larger, on the argument that a batched population is cheap, and
// the argument was wrong: at the larger size the population outran the setup
// budget on nearly every engine, and the smoke pass, which scales the
// keyspace by a hundredth, could not see it. The guard sees it, and a
// keyspace that outgrows the guard fails every cell before it runs. This size
// is the one a pass at the registered size showed fits the guard on every
// engine, and its working set still leaves the first level of cache on the
// reference machine, which is what a read cell needs and all it needs.
const expiryClockKeys = 10_000

// expiryStoreEngines returns the engines of the map class that are stores of
// the memory package, which is every engine that has an expiry to measure.
//
// The two bare structures in that class are left out here and their names are
// logged, so a reader of a verbose run can see which engines a cell did not
// run rather than infer it. A "mem-" name that resolves to no kind is fatal,
// because that is a candidate the cells would otherwise measure nowhere.
func expiryStoreEngines(tb testing.TB) []harness.ExpiryEngine {
	tb.Helper()
	var out []harness.ExpiryEngine
	for _, f := range engines.OfClass(engines.ClassMap) {
		e, err := harness.ExpiryEngineOf(f.Name)
		if errors.As(err, new(*harness.ExpiryNotAStoreError)) {
			tb.Logf("%s is a bare structure with no expiry and is not measured here", f.Name)
			continue
		}
		if err != nil {
			tb.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// expiryClockCase is one cell of the clock sweep.
type expiryClockCase struct {
	params harness.ExpiryParams
	engine harness.ExpiryEngine
	clock  expiryClockOption
}

// expiryClockGrid returns every cell BenchmarkExpiryClock runs, so that the
// benchmark and the tests that check its names and count walk one list.
func expiryClockGrid(tb testing.TB) []expiryClockCase {
	tb.Helper()
	stores := expiryStoreEngines(tb)
	out := make([]expiryClockCase, 0, len(stores)*(3*len(expiryClocks())+1))
	for _, e := range stores {
		for _, pct := range []int{0, 10, 100} {
			clocks := expiryClocks()
			if pct == 0 {
				clocks = append([]expiryClockOption{expiryClockUnused()}, clocks...)
			}
			for _, c := range clocks {
				p := harness.ExpiryParams{
					Engine: e.Name, Keys: scaleKeys(expiryClockKeys), KeyLen: 16, ValueLen: 64,
					TTLKeysPercent: pct, Clock: c.label,
				}
				if pct > 0 {
					p.TTL = expiryLongTTL
				}
				out = append(out, expiryClockCase{params: p, engine: e, clock: c})
			}
		}
	}
	return out
}

// BenchmarkExpiryClock is B-MEM-02: what a read pays for the clock, per
// engine, per clock, with none, a tenth and all of the keys carrying a
// deadline.
//
// The row at no keys is in two parts. One cell, "unused", is a store that has
// never held a deadline: its reads pass the table a zero instant and consult
// no clock, and it is the floor for what the feature costs by existing. A
// store built with expiry switched off takes exactly that read path, so it is
// not a second cell. The other cells at no keys name a clock, and in each the
// store has held one deadline and let it go before timing, because a store
// that has ever held a deadline consults its clock on every read from then
// on: those cells are what the clock costs a read apart from any deadline
// check, which is the comparison criterion 2 is about. The rows at a
// tenth and at all of the keys then separate two of the design's
// candidates from each other: a store that consults the clock once it has
// ever held a deadline pays the same at a tenth as at all, and one that
// branches on the entry's own deadline first pays a tenth of it.
//
// Reads only, uniform over every key, and every read hits: nothing expires
// during the cell, so a read that misses is a defect the cell reports rather
// than a number it prints.
//
// Every store engine runs, the single-shard copy-on-write candidate included:
// the limit that skips it elsewhere is for population key by key, which
// clones the whole store per key, and this cell populates in atomic batches,
// which clone it once per batch.
func BenchmarkExpiryClock(b *testing.B) {
	for _, c := range expiryClockGrid(b) {
		b.Run(c.params.Name(), func(b *testing.B) { expiryClockCell(b, c) })
	}
}

// expiryClockCell runs one cell of BenchmarkExpiryClock.
func expiryClockCell(b *testing.B, c expiryClockCase) {
	ctx := context.Background()
	p := c.params
	withTTL := expiryEveryNth(p.TTLKeysPercent)

	var (
		s     *harness.ExpiryStore
		keys  []string
		value []byte
		trace harness.Trace
	)
	harness.Setup(b, func() {
		var err error
		s, err = harness.ExpiryStoreFor(harness.ExpiryStoreConfig{
			Engine:          c.engine,
			ExpectedEntries: p.Keys,
			Expiration:      memory.ExpirationConfig{ClockResolution: c.clock.resolution},
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { expiryClose(b, s) })
		keys = p.KeySet()
		value = p.Value()
		if err := s.Populate(ctx, keys, value, p.TTL, withTTL); err != nil {
			b.Fatal(err)
		}
		if c.clock.consulted && p.TTLKeysPercent == 0 {
			expiryPrime(b, s, p, value, c.clock)
		}
		expiryVerifyDeadlines(b, s, keys, withTTL, c.clock)
		expiryVerifyReads(b, s.Store, keys, value)
		trace = harness.NewTrace(harness.Uniform, p.Keys, 1<<16)
	})

	local, reads, found := 0, 0, 0
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Store.Get(ctx, keys[trace.At(i)])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			local += len(v)
			found++
		}
		reads++
		i++
	}
	sink = local

	if found != reads {
		b.Errorf("%d of %d reads missed, and nothing in this cell expires", reads-found, reads)
	}
	b.ReportMetric(float64(found)/float64(max(reads, 1)), "found/op")
	expiryVerifyReads(b, s.Store, keys, value)
}

// expiryClose releases a cell's store once the cell is over.
func expiryClose(tb testing.TB, s *harness.ExpiryStore) {
	tb.Helper()
	if err := s.Close(); err != nil {
		tb.Error(err)
	}
}

// expiryPrime makes a store whose keys carry no deadline consult its clock on
// every read, by writing one key outside the set with a deadline and deleting
// it again.
//
// A store of the memory package begins consulting its clock on the first
// write that carries a deadline and never stops, whatever later becomes of
// that entry; that is the store's own documented behaviour, and it is what
// makes a resolution at no keys a resolution the read pays for. The deadline
// is checked while it is held, at the precision the cell claims, so a cell
// whose clock knob did not take fails here rather than printing a number under
// the wrong name.
func expiryPrime(b *testing.B, s *harness.ExpiryStore, p harness.ExpiryParams, value []byte, c expiryClockOption) {
	b.Helper()
	ctx := context.Background()
	key := harness.MakeKey(p.Keys, p.KeyLen)
	if err := s.TTL.SetTTL(ctx, key, value, expiryLongTTL); err != nil {
		b.Fatal(err)
	}
	info, err := s.Expiration.Expiration(ctx, key)
	if err != nil {
		b.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		b.Fatalf("the priming key was written with a deadline and reports state %v", info.State)
	}
	if want := max(c.resolution, 0); info.Precision != want {
		b.Fatalf("the priming key reports a clock precision of %v and the cell claims %v", info.Precision, want)
	}
	if err := s.Store.Delete(ctx, key); err != nil {
		b.Fatal(err)
	}
	if _, ok, err := s.Store.Get(ctx, key); err != nil || ok {
		b.Fatalf("the priming key is still readable after its delete (found %v, error %v)", ok, err)
	}
}

// expiryEveryNth returns which key indices carry a deadline for a percentage
// of keys: none, every tenth, or all. Only those three are asked for, and
// anything in between would be a percentage the name could not render
// exactly.
func expiryEveryNth(pct int) func(i int) bool {
	switch {
	case pct <= 0:
		return func(int) bool { return false }
	case pct >= 100:
		return func(int) bool { return true }
	default:
		n := 100 / pct
		return func(i int) bool { return i%n == 0 }
	}
}

// expiryVerifyDeadlines checks a sample of keys against what the cell name
// claims: a key written with a deadline reports one at the clock's own
// precision, and a key written without reports none.
//
// It is what catches a cell whose clock knob did not take. A store that was
// asked for a precise clock and built a coarse one would report a precision
// of a millisecond here and fail, rather than printing a number under the
// wrong name.
func expiryVerifyDeadlines(tb testing.TB, s *harness.ExpiryStore, keys []string, withTTL func(int) bool, c expiryClockOption) {
	tb.Helper()
	ctx := context.Background()
	want := max(c.resolution, 0)
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		info, err := s.Expiration.Expiration(ctx, keys[i])
		if err != nil {
			tb.Fatal(err)
		}
		switch {
		case withTTL(i) && info.State != iqkvs.ExpirationScheduled:
			tb.Fatalf("key %d was written with a deadline and reports state %v", i, info.State)
		case withTTL(i) && info.Precision != want:
			tb.Fatalf("key %d reports a clock precision of %v and the cell claims %v", i, info.Precision, want)
		case !withTTL(i) && info.State != iqkvs.ExpirationPersistent:
			tb.Fatalf("key %d was written without a deadline and reports state %v", i, info.State)
		}
	}
}

// expiryVerifyReads samples the store the way verify does for an engine, so a
// store that returns the wrong shape fails here rather than producing a
// remarkable number.
func expiryVerifyReads(tb testing.TB, store iqkvs.Store, keys []string, value []byte) {
	tb.Helper()
	ctx := context.Background()
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, ok, err := store.Get(ctx, keys[i])
		if err != nil {
			tb.Fatal(err)
		}
		if err := harness.Verify(value, v, ok); err != nil {
			tb.Fatalf("key %d: %v", i, err)
		}
	}
}

// expirySweeperEngines returns the engines the sweeper cell runs.
//
// The two shipped front ends and not the fourteen candidates, because a
// reclamation strategy lives in the front end and what differs between the
// tables is how a shard gives an entry back: a copy-on-write shard clones to
// reclaim where a striped one removes in place. Those are the two paths, and
// each of the shipped engines is one of them. The candidates would multiply
// the cells by seven for a comparison the decision does not turn on.
func expirySweeperEngines(tb testing.TB) []harness.ExpiryEngine {
	tb.Helper()
	out := make([]harness.ExpiryEngine, 0, 2)
	for _, name := range []string{"balanced", "readmostly"} {
		e, err := harness.ExpiryEngineOf(name)
		if err != nil {
			tb.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// The sweeper cell's fixed configuration. The keyspace, the shard count, the
// pass interval and the budget together fix how long the cell has to watch,
// and [expirySweeperWindow] is the arithmetic; see BenchmarkExpirySweeper for
// why each is what it is.
const (
	// expirySweeperKeys is the keyspace. Ten thousand rather than the
	// design's million, because the cell budget bounds one execution
	// at three seconds and the watch has to hold the slowest strategy's
	// coverage of the store: two passes at this size, and over a hundred at
	// a million.
	expirySweeperKeys = 10_000
	// expirySweeperShards is the store's shard count, set rather than left
	// to the default because the watch is derived from it.
	expirySweeperShards = 64
	// expirySweeperTTL is the deadline every key carries, from the
	// design.
	expirySweeperTTL = time.Second
	// expirySweepInterval is the pass interval, and it is what fixes the
	// phase of the shard walk's ticker against the sample's deadline. The
	// sample is the first deadline the store holds, and the first deadline is
	// what starts the ticker, so the deadline falls the time to live after
	// the ticker started; an interval that divides the time to live with half
	// an interval left over puts the deadline halfway between two passes. The
	// walk's lag is then half an interval by construction, plus what the pass
	// and its scheduling cost, where it used to be one draw from anywhere in
	// the interval that the cell neither controlled nor reported. A test
	// holds the arithmetic. It is also short enough that the passes the
	// slowest strategy needs fit inside the watch; expirySweepBudget is the
	// store's default.
	expirySweepInterval = 400 * time.Millisecond
	expirySweepBudget   = 128
	// expiryLagSample is how many keys are left to expire so that their
	// reclamation can be watched. It is a sample rather than the whole store
	// because ten thousand keys expiring at once is a burst the budget
	// throttles, and what the cell asks is how long the space of an expired
	// key is held while the rest of the store is being refreshed around it.
	expiryLagSample = 256
	// expiryLatencyEvery is how often a refresh write is timed individually:
	// one in this many. Timing every write would add two clock reads to an
	// operation that costs a few hundred nanoseconds, so the tail is taken
	// from a sample and the sample size is reported.
	expiryLatencyEvery = 16
	// expiryLatencyRing is how many timed writes the tail is computed over.
	expiryLatencyRing = 1 << 18
	// expiryObserverPoll is how often the observer reads the physical entry
	// count, and so the resolution of every lag the cell reports.
	expiryObserverPoll = 2 * time.Millisecond
	// expirySweeperMargin is what the cell budget has to leave over for the
	// resource readings and the report once the watch closes, which the fit
	// test charges beside the setup budget, the deadline and the watch.
	expirySweeperMargin = 100 * time.Millisecond
)

// expirySweeperCase is one cell of the sweeper sweep.
type expirySweeperCase struct {
	params  harness.ExpiryParams
	engine  harness.ExpiryEngine
	sweeper string
}

// expirySweeperParams builds the parameters of one sweeper cell at a given
// keyspace, so that the grid and the test that checks the cell fits its budget
// describe one configuration.
//
// Every strategy's name carries the interval and the budget, the one that
// reclaims nothing included. "lazy" never reads either: it starts no
// goroutine to run a pass at the interval and files nothing a budget could
// bound. They are in its name because they are the suite's constants, the
// same on every row, and a row that dropped them would not pair with the
// rows it is the floor for; the cell says so again under -v when it runs
// that strategy. That strategy is also only the on-access half of the
// record's lazy candidate, and the registration says which half it is not.
func expirySweeperParams(engine, sweeper string, keys int) harness.ExpiryParams {
	return harness.ExpiryParams{
		Engine: engine, Keys: keys, KeyLen: 16, ValueLen: 64, Shards: expirySweeperShards,
		TTLKeysPercent: 100, TTL: expirySweeperTTL, Sweeper: harness.ExpirySweeperLabel(sweeper),
		SweepInterval: expirySweepInterval, SweepBudget: expirySweepBudget,
	}
}

// expirySweeperGrid returns every cell BenchmarkExpirySweeper runs.
func expirySweeperGrid(tb testing.TB) []expirySweeperCase {
	tb.Helper()
	stores := expirySweeperEngines(tb)
	out := make([]expirySweeperCase, 0, len(stores)*len(harness.ExpirySweepers()))
	for _, e := range stores {
		for _, sw := range harness.ExpirySweepers() {
			out = append(out, expirySweeperCase{
				params:  expirySweeperParams(e.Name, sw, scaleKeys(expirySweeperKeys)),
				engine:  e,
				sweeper: sw,
			})
		}
	}
	return out
}

// expirySweeperWindow returns how many passes the slowest strategy needs to
// cover the store, and how long past the sample's deadline the cell watches
// for its reclamation.
//
// The strategy that walks its own list examines a budget of entries per shard
// per pass, so it reaches every entry once in as many passes as a shard holds
// budgets of entries, and the shard walk that is the control reclaims within
// one pass. The watch is that many passes at the pass interval, and half an
// interval more, because a pass timer that fired just before the deadline
// fires again a whole interval later and a loaded machine can hold the
// goroutine past that. A strategy that knows its deadlines reclaims well
// inside the first interval, and one that reclaims nothing in the background
// lets the whole watch elapse; both are what the cell reports, as a lag or as
// a fraction reclaimed of zero.
func expirySweeperWindow(p harness.ExpiryParams) (passes int, window time.Duration) {
	perShard := (p.Keys + p.Shards - 1) / p.Shards
	passes = max((perShard+p.SweepBudget-1)/p.SweepBudget, 1)
	window = time.Duration(passes)*p.SweepInterval + p.SweepInterval/2
	return passes, window
}

// expirySweeperPhase returns how far past a pass of the shard walk's fixed
// ticker the sample's deadline falls, which is the part of the walk's lag the
// cell fixes by construction; see expirySweepInterval.
func expirySweeperPhase(p harness.ExpiryParams) time.Duration {
	return p.TTL % p.SweepInterval
}

// BenchmarkExpirySweeper is B-MEM-03: ten thousand keys at a one second
// deadline under continuous refresh, for each reclamation strategy and the
// shard walk that is its control.
//
// One goroutine refreshes every key in turn, over and over, so every key is
// rewritten well inside its deadline and the strategy is told a new deadline
// for it every time. That is the write side of the trade: filing a deadline
// costs the write something, and the mean, the sampled tail and the
// allocations of a refresh are what it costs. It is one goroutine and nothing
// contends with it for a shard, so the tail is the tail of an uncontended
// write and says nothing about what a writer pays while a pass holds its
// shard; the registration records that under what is not measured.
//
// A sample of the keys is never refreshed. They expire one second after they
// are written, and an observer watching the store's physical entry count
// records when the space they held was given back. That is reclamation lag,
// and it is the measurement criterion 14 has been waiting for: how long
// after a deadline the memory is actually free, under the strategy that
// decides it. It is a sampled measurement, taken at the observer's poll
// interval over the sample's size, and both are reported beside it.
//
// The sample is written first, before the rest of the store, and that order
// is what makes the shard walk's lag a number rather than a draw. The walk
// runs on a fixed ticker that starts at the first deadline the store holds,
// so writing the sample first makes the sample's own write the ticker's
// start, and the deadline then falls the time to live after it whatever the
// population goes on to cost; the interval is chosen so that the deadline
// falls halfway between two passes, which the cell reports as the tick phase.
// The walk's lag is that phase plus what the pass and its scheduling cost. A
// strategy that knows its deadlines wakes for the earliest one it holds and
// is not bound by the phase, and the one that walks its own list reaches the
// sample when its cursor does, which the same order fixes too: the sample
// heads every shard's list. Every other key's deadline is later than the
// sample's and is pushed later still by the refresh before it falls due, so
// what the observer sees leave the count is the sample, and the fraction of
// the refreshed keys still live at the end says whether anything else went.
//
// The watch is sized from the configuration rather than fixed, by
// [expirySweeperWindow], so that the strategy the decision defaults to, which
// walks its own list a budget of entries per shard per pass, is given the
// passes it needs to reach the sample and its lag is a number rather than an
// absence. That is also why the keyspace is ten thousand and not the
// design's million: one execution of one cell has three seconds, the
// deadline is one of them, and the watch has to hold the slowest strategy's
// coverage of the store, which at a million keys would be minutes. The store
// is populated in atomic batches and the setup runs under the guard, so a
// keyspace that outgrew the setup budget would fail the cell rather than run.
//
// The refresh keeps going, untimed, until the sample is reclaimed or the
// watch closes, so that the store is under the same load while the
// reclamation is watched as it was while the writes were timed.
//
// Processor time is the runtime's own estimate over the timed loop and the
// watch together, as processors kept busy: the refresh goroutine is one of
// them, and what is above one is the sweeper, the observer and the collector.
// Memory is the heap in use after a forced collection, per key, with the
// store loaded and again at the end, so that a strategy that grows with every
// refresh shows as growth rather than hiding in a total.
//
// An engine whose refresh cannot keep up lets keys expire that the cell meant
// to keep, and the cell reports the fraction of the refreshed keys still live
// at the end so that the reader can see when that happened rather than being
// handed a lag that measured a flood.
func BenchmarkExpirySweeper(b *testing.B) {
	for _, c := range expirySweeperGrid(b) {
		b.Run(c.params.Name(), func(b *testing.B) { expirySweeperCell(b, c) })
	}
}

// expirySweeperCell runs one cell of BenchmarkExpirySweeper.
func expirySweeperCell(b *testing.B, c expirySweeperCase) {
	began := time.Now()
	ctx := context.Background()
	p := c.params
	passes, window := expirySweeperWindow(p)

	var (
		s                   *harness.ExpiryStore
		keys                []string
		values              [][]byte
		order, sample       []int
		lat                 *harness.ExpiryLatencies
		observer            *harness.ExpiryObserver
		deadline            time.Time
		entries0            int64
		base, loaded, start harness.ExpiryResources
	)
	harness.Setup(b, func() {
		keys = p.KeySet()
		values = p.Values()
		value := values[0]

		// The keys left to expire, and the order the rest are refreshed in.
		// Both are built before the baseline reading so that the cell's own
		// buffers are not counted as the store's memory. The stride is at
		// least two so that a smoke run's hundred keys still leave some to
		// refresh.
		stride := max(p.Keys/expiryLagSample, 2)
		for i := range p.Keys {
			switch i % stride {
			case 0:
				sample = append(sample, i)
			default:
				order = append(order, i)
			}
		}
		// The keys the population writes, which is every key but the
		// sample's, in a list of their own so that the population is one
		// batched write over exactly those.
		rest := make([]string, 0, len(order))
		for _, i := range order {
			rest = append(rest, keys[i])
		}
		lat = harness.ExpiryLatencyRing(expiryLatencyRing)

		base = harness.ExpiryResourcesNow()
		var err error
		s, err = harness.ExpiryStoreFor(harness.ExpiryStoreConfig{
			Engine:          c.engine,
			ExpectedEntries: p.Keys,
			Shards:          p.Shards,
			Expiration: memory.ExpirationConfig{
				Sweeper:       c.sweeper,
				SweepInterval: p.SweepInterval,
				SweepBudget:   p.SweepBudget,
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { expiryClose(b, s) })

		// The sample first, one key at a time. Its first write is the first
		// deadline the store holds, which is what starts the store's ticker,
		// so the ticker's phase against the sample's deadline is the time to
		// live and not whatever the population happens to take; see
		// expirySweepInterval. One at a time rather than in a batch so that
		// the deadlines are the sample's own writes and nothing else.
		for _, i := range sample {
			if err := s.TTL.SetTTL(ctx, keys[i], value, p.TTL); err != nil {
				b.Fatal(err)
			}
		}
		for _, i := range sample {
			info, err := s.Expiration.Expiration(ctx, keys[i])
			if err != nil {
				b.Fatal(err)
			}
			if info.State != iqkvs.ExpirationScheduled {
				b.Fatalf("sample key %d was written with a deadline and reports state %v", i, info.State)
			}
			if info.ExpiresAt.After(deadline) {
				deadline = info.ExpiresAt
			}
		}
		if err := s.Populate(ctx, rest, value, p.TTL, func(int) bool { return true }); err != nil {
			b.Fatal(err)
		}
		expiryVerifyReads(b, s.Store, keys, value)
		loaded = harness.ExpiryResourcesNow()

		entries0 = s.Stats().Entries
		if entries0 != int64(p.Keys) {
			b.Fatalf("the store holds %d entries and the cell wrote %d", entries0, p.Keys)
		}
		target := entries0 - int64(len(sample))
		observer = harness.ExpiryObserve(expiryObserverPoll,
			func() int64 { return s.Stats().Entries },
			func(v int64) bool { return v <= target })
		b.Cleanup(observer.Stop)
		start = harness.ExpiryResourcesNow()
	})
	if c.sweeper == "lazy" {
		b.Logf("%s reclaims nothing of its own accord, so the interval and the budget its name carries never reach it; they are the suite's constants", p.Name())
	}

	refresh := func(i, n int) {
		k := keys[order[i]]
		v := values[n%len(values)]
		if n%expiryLatencyEvery == 0 {
			t := time.Now()
			err := s.TTL.SetTTL(ctx, k, v, p.TTL)
			lat.Add(int64(time.Since(t)))
			if err != nil {
				b.Fatal(err)
			}
			return
		}
		if err := s.TTL.SetTTL(ctx, k, v, p.TTL); err != nil {
			b.Fatal(err)
		}
	}
	writes, i := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		refresh(i, writes)
		writes++
		i++
		if i == len(order) {
			i = 0
		}
	}
	timed := writes

	// Keep refreshing, untimed, until the sample has been reclaimed or the
	// watch closes.
	limit := deadline.Add(window)
	for !observer.Done() && time.Now().Before(limit) {
		for range 256 {
			refresh(i, writes)
			writes++
			i++
			if i == len(order) {
				i = 0
			}
		}
	}
	observer.Stop()
	end := harness.ExpiryResourcesNow()

	expiryReportSweeper(b, s, p, expirySweeperResult{
		keys: keys, order: order, sample: sample,
		deadline: deadline, entries0: entries0, observer: observer, lat: lat,
		base: base, loaded: loaded, start: start, end: end,
		passes: passes, window: window, timed: timed, writes: writes,
	})
	// This is the one family whose execution is bound by the wall clock and
	// not by the loop, so its whole time is reported where the guard reports
	// the setup's: it is the number the cell budget bounds, and a results
	// file should show it without anybody adding up the parts.
	b.ReportMetric(float64(time.Since(began))/float64(time.Millisecond), "cell-ms")
}

// expirySweeperResult is everything the sweeper cell hands to its reporter.
type expirySweeperResult struct {
	keys     []string
	order    []int
	sample   []int
	deadline time.Time
	entries0 int64
	observer *harness.ExpiryObserver
	lat      *harness.ExpiryLatencies

	base, loaded, start, end harness.ExpiryResources
	passes                   int
	window                   time.Duration
	timed, writes            int
}

// expiryReportSweeper turns the sweeper cell's observations into metrics and
// checks what the cell claims.
func expiryReportSweeper(b *testing.B, s *harness.ExpiryStore, p harness.ExpiryParams, r expirySweeperResult) {
	b.Helper()
	ctx := context.Background()

	// The sample must have expired, whatever reclaimed it or did not: an
	// expired entry is invisible from the moment it expires, so a sample key
	// still visible is a deadline that did not take.
	for _, i := range r.sample {
		info, err := s.Expiration.Expiration(ctx, r.keys[i])
		if err != nil {
			b.Fatal(err)
		}
		if info.State != iqkvs.ExpirationMissing {
			b.Fatalf("sample key %d is past its deadline and reports state %v", i, info.State)
		}
	}

	// The refreshed keys should still be there. A fraction below one is not a
	// defect of the cell but of the engine's ability to keep up, and it is
	// reported so the lag beside it can be read in that light.
	live := 0
	checked := 0
	for j := 0; j < len(r.order); j += max(len(r.order)/64, 1) {
		_, ok, err := s.Store.Get(ctx, r.keys[r.order[j]])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			live++
		}
		checked++
	}
	b.ReportMetric(float64(live)/float64(max(checked, 1)), "live-frac")

	sampleN := int64(len(r.sample))
	last := r.observer.Last().Value
	reclaimed := r.entries0 - last
	b.ReportMetric(float64(sampleN), "sample")
	b.ReportMetric(float64(reclaimed)/float64(sampleN), "reclaimed-frac")
	b.ReportMetric(float64(r.observer.Poll())/float64(time.Millisecond), "poll-ms")
	b.ReportMetric(float64(r.passes), "cover-passes")
	b.ReportMetric(float64(r.window)/float64(time.Millisecond), "window-ms")
	// The part of the shard walk's lag the cell fixed rather than measured:
	// how far past a pass of its fixed ticker the deadline was placed. It is
	// a constant of the configuration, reported so that a lag in the same
	// row can be read against it without consulting the source.
	b.ReportMetric(float64(expirySweeperPhase(p))/float64(time.Millisecond), "tick-phase-ms")
	lagAt := func(name string, freed int64) {
		at, ok := r.observer.FirstAt(func(v int64) bool { return r.entries0-v >= freed })
		if !ok {
			return
		}
		// The sample's deadlines span the time it took to write them, and the
		// latest is the one used, so the first of them can go a moment before
		// it; that reads as no lag rather than a negative one.
		lag := max(at.Sub(r.deadline), 0)
		b.ReportMetric(float64(lag)/float64(time.Millisecond), name)
	}
	lagAt("lag-first-ms", 1)
	lagAt("lag-half-ms", (sampleN+1)/2)
	lagAt("lag-all-ms", sampleN)

	ps := r.lat.Percentiles(50, 99, 99.9)
	b.ReportMetric(float64(ps[0]), "p50-ns")
	b.ReportMetric(float64(ps[1]), "p99-ns")
	b.ReportMetric(float64(ps[2]), "p999-ns")
	b.ReportMetric(float64(r.lat.Kept()), "lat-samples")

	user, gc := r.end.CoresSince(r.start)
	b.ReportMetric(user, "cpu-user")
	b.ReportMetric(gc, "cpu-gc")
	n := float64(p.Keys)
	b.ReportMetric(float64(int64(r.loaded.HeapInuse)-int64(r.base.HeapInuse))/n, "heap-B/entry")
	b.ReportMetric(float64(int64(r.end.HeapInuse)-int64(r.loaded.HeapInuse))/n, "heap-growth-B/entry")
	if rss, ok := harness.ExpiryResidentBytes(); ok {
		b.ReportMetric(float64(rss)/(1<<20), "rss-MB")
	}
	b.ReportMetric(float64(r.writes), "refreshes")
	b.Logf("%d timed refreshes of %d keys; %d in all; %d entries at the start and %d at the end; watched %v past the deadline at most",
		r.timed, len(r.order), r.writes, r.entries0, last, r.window)
}

// expiryRefusalKeys is the refusal cell's keyspace and its bound: the store is
// populated exactly to it, so that every write in the loop finds it full.
//
// It was ten times this, and at that size the population outran the setup
// budget on the balanced table, which the smoke pass at a hundredth of the
// keyspace could not see; this size is what a pass at the registered size
// showed fits the guard. The size reaches the measurement in one place. A
// refusal that finds nothing due answers a comparison per shard whatever the
// shards hold, and a strategy that names its keys reclaims one key however
// many it holds, but the shard walk finds the entry a refusal reclaims by
// walking the shard, and the shard is the keyspace over
// [expiryRefusalShards]. Both are in the name.
const expiryRefusalKeys = 10_000

// expiryRefusalShards is the refusal cell's shard count, set rather than left
// to the store's default for the reason [expiryRefusalKeys] gives: the walk
// that finds the entry a refusal reclaims is a walk of one shard, so the
// shard's size is part of what that arm measures, and a size that is part of
// a measurement is carried in the name. It is the sweeper cell's count, so
// that a shard holds the same number of keys in both families and a reader
// can set the two against each other.
const expiryRefusalShards = expirySweeperShards

// expiryRefusalBudget is the sweep budget of the arm in which the entries
// come due, and it is one so that every write is the write the arm is named
// for.
//
// A refused write reclaims up to the budget from the shard it is aimed at and
// is then admitted, and the writes behind it are admitted into the room it
// made until that is used up. At the store's default budget that is one
// reclaiming write in well over a hundred, and the mean of the arm was the
// admitted writes, which the ratio suites already price. At a budget of one
// every write finds the store full and asks the strategy for the one entry it
// needs, so the number is the refusal and nothing else, and the cell asserts
// from the inside that every write it admitted reclaimed exactly one entry.
//
// What the strategies do with a budget of one is not the same thing, and the
// arm reports the difference rather than hiding it. For the shard walk, the
// heap and the wheel the budget bounds what a look removes, and a look that
// has anything due to find finds it: the walk examines the whole shard
// whatever the budget, and the other two hold their deadlines in order. For
// the strategy that walks its own list the budget bounds what a look examines,
// one entry from its cursor, and a removal moves the newest entry in the list,
// which is never due, into the slot the cursor is on; so its look finds due
// and not-due entries turn about, and a write whose look finds nothing in any
// shard is refused with room in the store. That is a few writes per pass, and
// it is what that strategy costs on a refusal at this budget, so the arm
// reports it as refused/op and a test holds it to that strategy alone.
//
// What the number is not is the store's cost at its default budget: there the
// shard walk finds a budget's worth in one walk and spreads the walk over
// them, where a strategy that names its keys pays per key either way, so the
// default amortises the walk and not the strategies. This arm prices the
// refusal per entry it asks for, and says so.
const expiryRefusalBudget = 1

// expiryRefusalCase is one cell of the refusal sweep.
type expiryRefusalCase struct {
	params  harness.ExpiryParams
	engine  harness.ExpiryEngine
	sweeper string
	clock   expiryClockOption
}

// expiryRefusalRow is one row of the refusal cell's grid: which arm, the
// clock's era, the clock and the strategy.
type expiryRefusalRow struct {
	due, era string
	clock    expiryClockOption
	sweeper  string
}

// expiryRefusalSweepers returns the strategies the refusal cell runs, which
// are the ones that differ from one another on a refusal; see
// [harness.ExpiryRefusalSweepers] for how that is decided and a test below
// for the fact it rests on. The strategy that reclaims nothing of its own
// accord is told nothing and can name nothing, so on a refusal the store walks
// the shard for it exactly as it does with no strategy named, and a row for
// it would be the shard walk's row under a second name.
func expiryRefusalSweepers(tb testing.TB) []string {
	tb.Helper()
	out, err := harness.ExpiryRefusalSweepers()
	if err != nil {
		tb.Fatal(err)
	}
	return out
}

// expiryRefusalRows returns the rows BenchmarkExpiryRefusal runs.
//
// It is a list rather than a product of its axes, because most of the product
// measures nothing: each axis reaches the code on some rows and not on
// others, and a row on which an axis does not reach the code is another row's
// measurement printed under a second name. Each group below says which axes
// reach it and why the others are held where they are.
func expiryRefusalRows(tb testing.TB) []expiryRefusalRow {
	tb.Helper()
	precise := expiryClockNamed(tb, harness.ExpiryClockLabel(harness.ExpiryClockPrecise))
	coarse := expiryClockNamed(tb, harness.ExpiryClockLabel(time.Millisecond))
	sweepers := expiryRefusalSweepers(tb)
	rows := make([]expiryRefusalRow, 0, 2+2*len(sweepers))

	// The gated refusal. Nothing is ever due, the first look over the shards
	// finds that and closes the gate, and every refusal behind it is spared
	// its look for as long as the gate holds. The clock decides how long that
	// is, one tick on the coarse clock and until the earliest deadline the
	// look saw on the precise one, so both clocks run; and the cell's clock
	// runs with the wall clock so that the tick passes, because a clock that
	// stood still held the coarse gate for the whole cell exactly as the
	// precise gate is held, and printed one measurement under both names.
	// The coarse row is therefore the refusal plus a look per tick of wall
	// time, and it reports the ticks the loop spanned; the precise row is the
	// refusal and no look at all, and it holds the clock's advance under the
	// deadline the gate is at. The strategy is consulted only by the look,
	// once a tick at most, which is not a share of a refusal a table can
	// print, so these rows run the shard walk alone.
	for _, c := range []expiryClockOption{coarse, precise} {
		rows = append(rows, expiryRefusalRow{due: "never", era: "now", clock: c})
	}
	// The ungated refusal. A clock before the epoch leaves the store no gate,
	// because the instant a look would write down cannot be told from a
	// look's mark, and that is so on either clock; every refusal looks, and
	// the look is one answer per shard from the strategy. That is the row the
	// strategies differ on, and it runs on the store's default clock, since
	// the precise clock would change the look's clock read and nothing about
	// the look.
	for _, sw := range sweepers {
		rows = append(rows, expiryRefusalRow{due: "never", era: "1900", clock: coarse, sweeper: sw})
	}
	// The refusal that reclaims. Every write finds the store full and asks
	// the strategy for the one entry it needs, and a write that is given one
	// reclaims exactly it and is admitted, so the strategy is on every write
	// and the gate is on none: a look that gave something back closes no
	// gate, and a look that found nothing on this arm closes it at a deadline
	// already past, which is why the era, which reaches the code only through
	// the gate, is held at the one every real clock has.
	// It runs on the precise clock, which sees the step of the cell's clock
	// that makes a pass's entries due the instant it is made; the coarse
	// clock sees it a tick later, and the writes made in that tick find
	// nothing due and are refused, which is the never-due arm's measurement
	// inside this one's. The clock's own cost on a write is the clock suite's
	// measurement and is not this arm's.
	for _, sw := range sweepers {
		rows = append(rows, expiryRefusalRow{due: "perpass", era: "now", clock: precise, sweeper: sw})
	}
	return rows
}

// expiryRefusalCaseFor builds the cell for one row at a keyspace.
//
// The entries of the arm in which nothing comes due carry a deadline an hour
// away, and those of the arm in which every write reclaims carry the sweeper
// cell's one second, which the cell's own clock is stepped past. The
// background pass is set an hour apart so that nothing but the write path
// reclaims, and the balanced engine alone, because the bound and the escape
// from it are the front end's and the plan's own measurement was taken there.
func expiryRefusalCaseFor(tb testing.TB, r expiryRefusalRow, keys int) expiryRefusalCase {
	tb.Helper()
	e, err := harness.ExpiryEngineOf("balanced")
	if err != nil {
		tb.Fatal(err)
	}
	p := harness.ExpiryParams{
		Engine: e.Name, Keys: keys, KeyLen: 16, ValueLen: 64, Shards: expiryRefusalShards,
		TTLKeysPercent: 100, TTL: expiryLongTTL, Clock: r.clock.label, Sweeper: harness.ExpirySweeperLabel(r.sweeper),
		SweepInterval: time.Hour, Era: r.era, Bound: keys, Due: r.due,
	}
	if r.due == "perpass" {
		p.TTL = expirySweeperTTL
		p.SweepBudget = expiryRefusalBudget
	}
	return expiryRefusalCase{params: p, engine: e, sweeper: r.sweeper, clock: r.clock}
}

// expiryRefusalGrid returns every cell BenchmarkExpiryRefusal runs.
func expiryRefusalGrid(tb testing.TB) []expiryRefusalCase {
	tb.Helper()
	rows := expiryRefusalRows(tb)
	out := make([]expiryRefusalCase, 0, len(rows))
	for _, r := range rows {
		out = append(out, expiryRefusalCaseFor(tb, r, scaleKeys(expiryRefusalKeys)))
	}
	return out
}

// BenchmarkExpiryRefusal is the rest of B-MEM-03: what a bounded store pays on
// the write it has no room for, which is the second place a reclamation
// strategy is paid for.
//
// A store at its bound gives back whatever has expired before it refuses a
// write, and how it finds out whether anything has is the strategy's doing: one
// that was told the deadlines answers from what it holds, and the walk asks
// each shard for its earliest. A look that found nothing due closes a gate
// that spares the refusals behind it, and the plan records that a store whose
// clock reads an instant before the epoch cannot keep that gate, so the era of
// the clock is an axis here and not a footnote. The clock is the cell's own,
// so that the era can be chosen and so that entries come due when the cell
// says rather than when the wall clock does; it runs at the wall clock's rate
// from the era it was given, because the gate on the coarse clock holds for
// one tick of wall time and a clock that stood still held it for the whole
// cell; see [harness.ExpiryClock].
//
// Two arms, and [expiryRefusalRows] says which rows each runs and why. With
// nothing ever due, every write is refused and the cell prices the refusal
// alone: the gate, or the look it replaces. With the entries due once per
// pass, the clock is stepped past the populated entries' deadline before the
// loop and again each time the writer has been round the bound, so from the
// very first write the entries of the previous pass are due while the current
// one runs; every write finds the store full and asks the strategy for the one
// entry it needs, from the shard it is aimed at or the next shard that offers
// one, and a write that is given an entry reclaims exactly it and is admitted,
// which is what a budget of one makes of it; see expiryRefusalBudget. That arm
// asserts from the inside that every admitted write reclaimed exactly one
// entry and that the store is exactly full when the loop is over, so a number
// printed under its name is the refusal and never a plain admission, and it
// reports the writes whose look was given nothing as refused/op, which for
// one strategy is a few per pass and for the others none. The step before
// the loop is what makes the arm independent of how long the loop runs:
// without it the first pass is pure refusal, and a loop too short to finish
// that pass reports the never-due arm's measurement under the churn arm's
// name. The pass boundary itself, where the clock is stepped inside the loop,
// is past the reach of any smoke pass, so a test drives the same writer
// through whole passes at a keyspace a test can afford.
func BenchmarkExpiryRefusal(b *testing.B) {
	for _, c := range expiryRefusalGrid(b) {
		b.Run(c.params.Name(), func(b *testing.B) { expiryRefusalCell(b, c) })
	}
}

// expiryRefusalCell runs one cell of BenchmarkExpiryRefusal.
func expiryRefusalCell(b *testing.B, c expiryRefusalCase) {
	ctx := context.Background()
	var w *expiryRefusalWriter
	harness.Setup(b, func() { w = expiryRefusalSetup(b, c) })

	before := w.s.Stats()
	from := w.clock.Now()
	b.ReportAllocs()
	for b.Loop() {
		if err := w.write(ctx); err != nil {
			b.Fatal(err)
		}
	}
	advance := w.clock.Now().Sub(from)
	after := w.s.Stats()

	expiryRefusalCheck(b, c, w, before, after)
	ops := float64(max(w.admitted+w.refused, 1))
	reclaimed := after.SweepReclaimed - before.SweepReclaimed
	b.ReportMetric(float64(w.refused)/ops, "refused/op")
	b.ReportMetric(float64(w.admitted)/ops, "admitted/op")
	b.ReportMetric(float64(reclaimed)/ops, "reclaimed/op")
	if c.params.Due == "never" && c.params.Era == "now" {
		expiryReportGate(b, c, advance)
	}
	b.Logf("%d refused, %d admitted, %d reclaimed, %d entries at the end",
		w.refused, w.admitted, reclaimed, after.Entries)
}

// expiryReportGate reports what the gated rows need beside their number: how
// far the store's clock moved while the loop ran, which is what decides how
// often the gate lifted.
//
// The store keeps no count of its looks, and says why: a bounded store under
// pressure refuses continuously, and a counter that took a look for a pass
// came to count refusals. So the cell reports the thing the looks follow from
// instead. On the coarse clock the gate holds for one tick and lifts on the
// next, so the ticks the loop spanned are the looks it paid for, at most one
// each; on the precise clock the gate is at the earliest deadline the first
// look saw, an hour away, and the cell holds the clock's advance under that
// deadline, because a loop that outran it would have looked again under a
// name that promises it did not.
func expiryReportGate(b *testing.B, c expiryRefusalCase, advance time.Duration) {
	b.Helper()
	b.ReportMetric(float64(advance)/float64(time.Millisecond), "clock-ms")
	if c.clock.resolution > 0 {
		ticks := advance / c.clock.resolution
		b.ReportMetric(float64(ticks), "gate-ticks")
		b.Logf("the store's clock moved %v over the loop, %d ticks at %v, so the gate lifted and a look was paid for at most %d times",
			advance, ticks, c.clock.resolution, ticks)
		return
	}
	if advance >= c.params.TTL {
		b.Fatalf("the store's clock moved %v over the loop, past the %v deadline the gate is at, so the refusals were not all spared their look",
			advance, c.params.TTL)
	}
	b.Logf("the store's clock moved %v over the loop, inside the %v deadline the gate is at, so no refusal after the first looked",
		advance, c.params.TTL)
}

// expiryRefusalWriter makes the refusal cell's writes and keeps the tallies.
//
// It is a type rather than the loop body so that a test can drive it through
// whole passes at a keyspace a test can afford. The pass boundary, where the
// clock is stepped and the entries of the pass just written come due for the
// next, is the one branch of the cell that no smoke pass reaches, because it
// comes after a bound's worth of writes, and a branch nothing reaches is one
// nobody can show was taken.
type expiryRefusalWriter struct {
	s       *harness.ExpiryStore
	clock   *harness.ExpiryClock
	spare   []string
	values  [][]byte
	ttl     time.Duration
	step    time.Duration
	perPass bool
	pass    int

	n, j              int
	admitted, refused int
	lastErr           error
}

// write makes one write and tallies what it came back as, stepping the clock
// first when a pass is complete.
//
// It returns an error that is not the bound's, checked on one refusal in
// sixty-four so that the check is not on every write; the last error is kept
// and checked once the loop is over, so a refusal for the wrong reason on the
// final writes is not lost between samples.
func (w *expiryRefusalWriter) write(ctx context.Context) error {
	if w.perPass && w.n == w.pass {
		w.clock.Advance(w.step)
		w.n = 0
	}
	err := w.s.TTL.SetTTL(ctx, w.spare[w.j], w.values[w.j%len(w.values)], w.ttl)
	switch {
	case err != nil:
		w.refused++
		w.lastErr = err
		if w.refused&63 == 0 && !errors.Is(err, iqkvs.ErrCapacity) {
			return err
		}
	default:
		w.admitted++
	}
	w.n++
	w.j++
	if w.j == len(w.spare) {
		w.j = 0
	}
	return nil
}

// expiryRefusalSetup builds the store a refusal cell measures, populates it
// exactly to its bound, checks that it is the store the cell names, and
// returns the writer that drives it. The benchmark runs it under the guard
// and the test runs it as it is.
func expiryRefusalSetup(tb testing.TB, c expiryRefusalCase) *expiryRefusalWriter {
	tb.Helper()
	ctx := context.Background()
	p := c.params
	w := &expiryRefusalWriter{
		ttl:     p.TTL,
		perPass: p.Due == "perpass",
		pass:    p.Keys,
		// The step that makes the previous pass's entries due: a deadline is
		// the clock reading plus the time to live, rounded up to the
		// resolution, and one nanosecond past that is past it.
		step: p.TTL + max(c.clock.resolution, 0) + time.Nanosecond,
	}

	clock, err := harness.ExpiryClockInEra(p.Era)
	if err != nil {
		tb.Fatal(err)
	}
	w.clock = clock
	w.s, err = harness.ExpiryStoreFor(harness.ExpiryStoreConfig{
		Engine:          c.engine,
		ExpectedEntries: p.Keys,
		Shards:          p.Shards,
		Clock:           clock,
		MaxEntries:      int64(p.Bound),
		Expiration: memory.ExpirationConfig{
			Sweeper:         c.sweeper,
			ClockResolution: c.clock.resolution,
			SweepInterval:   p.SweepInterval,
			SweepBudget:     p.SweepBudget,
		},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { expiryClose(tb, w.s) })

	keys := p.KeySet()
	w.values = p.Values()
	if err := w.s.Populate(ctx, keys, w.values[0], p.TTL, func(int) bool { return true }); err != nil {
		tb.Fatal(err)
	}
	expiryVerifyDeadlines(tb, w.s, keys, func(int) bool { return true }, c.clock)
	expiryVerifyEra(tb, w.s, keys[0], p.Era)
	if got := w.s.Stats().Entries; got != int64(p.Bound) {
		tb.Fatalf("the store holds %d entries and the cell needs it full at %d", got, p.Bound)
	}

	// Three passes of spare keys, so that a key admitted in one pass is not
	// written again while its slot is still physically held: the previous
	// pass's entries are reclaimed during the pass after it, and a write to a
	// key whose expired entry is still there reuses the slot rather than
	// being refused, which is the other write path and not this one.
	w.spare = make([]string, 3*p.Keys)
	for i := range w.spare {
		w.spare[i] = harness.MakeKey(p.Keys+i, p.KeyLen)
	}
	if w.perPass {
		clock.Advance(w.step)
		expiryVerifyDue(tb, w.s, keys[0])
	}
	return w
}

// expiryRefusalCheck holds a refusal cell, once its writes are over, to what
// its arm's name promises: with nothing due, every write was refused at the
// bound and nothing was reclaimed; with a pass due, the store reclaimed
// exactly one entry for every write it admitted, and admitted at least one.
// Both arms hold the store to exactly its bound, because a refused write
// changes nothing and an admitted one refills the slot it reclaimed, so a
// count that is anything else is a write that did something other than what
// the arm says.
func expiryRefusalCheck(tb testing.TB, c expiryRefusalCase, w *expiryRefusalWriter, before, after iqkvs.Stats) {
	tb.Helper()
	if w.lastErr != nil && !errors.Is(w.lastErr, iqkvs.ErrCapacity) {
		tb.Fatalf("a write failed with something other than the bound: %v", w.lastErr)
	}
	reclaimed := after.SweepReclaimed - before.SweepReclaimed
	switch {
	case !w.perPass && w.admitted > 0:
		tb.Fatalf("the store admitted %d writes it had no room for, so this is not a refusal", w.admitted)
	case !w.perPass && reclaimed > 0:
		tb.Fatalf("the store reclaimed %d entries with nothing ever due", reclaimed)
	case w.perPass && w.admitted == 0:
		tb.Fatalf("the store admitted none of %d writes with a pass of entries due, so nothing reclaimed", w.refused)
	case w.perPass && reclaimed != uint64(w.admitted):
		tb.Fatalf("the store reclaimed %d entries for %d admitted writes, and the arm promises one per write", reclaimed, w.admitted)
	}
	if after.Entries != int64(c.params.Bound) {
		tb.Fatalf("the store holds %d entries at the end against a bound of %d it was full at", after.Entries, c.params.Bound)
	}
}

// expiryVerifyDue checks that the store sees a populated entry as expired the
// moment the cell has stepped its clock, and fails if it does not.
//
// The arm that steps its clock runs on the precise clock, which reads the
// cell's clock on every operation and so sees the step at once. A store that
// needed a tick to see it would be one on the coarse clock, and the writes it
// made in that tick would find nothing due under a name that promises every
// write reclaims; failing here is what keeps that name honest.
func expiryVerifyDue(tb testing.TB, s *harness.ExpiryStore, key string) {
	tb.Helper()
	info, err := s.Expiration.Expiration(context.Background(), key)
	if err != nil {
		tb.Fatal(err)
	}
	if info.State != iqkvs.ExpirationMissing {
		tb.Fatalf("the store did not see the step of its clock at once; the key reports state %v", info.State)
	}
}

// expiryVerifyEra checks that the store's clock reads the era the cell claims,
// by asking for a deadline and looking at its year. A cell whose injected
// clock did not reach the store would otherwise measure the system clock's
// era under the other one's name.
func expiryVerifyEra(tb testing.TB, s *harness.ExpiryStore, key, era string) {
	tb.Helper()
	info, err := s.Expiration.Expiration(context.Background(), key)
	if err != nil {
		tb.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		tb.Fatalf("the key reports state %v and the era check needs a deadline", info.State)
	}
	before := info.ExpiresAt.UnixNano() < 0
	if want := era == "1900"; before != want {
		tb.Fatalf("the store's deadlines fall in %d and the cell claims the era %q", info.ExpiresAt.Year(), era)
	}
}

// expiryCellPaths returns the full path of every expiry cell as go test would
// print it, which is what a suite's match is applied to.
func expiryCellPaths(tb testing.TB) []string {
	tb.Helper()
	clock, sweeper, refusal := expiryClockGrid(tb), expirySweeperGrid(tb), expiryRefusalGrid(tb)
	out := make([]string, 0, len(clock)+len(sweeper)+len(refusal))
	for _, c := range clock {
		out = append(out, "BenchmarkExpiryClock/"+c.params.Name())
	}
	for _, c := range sweeper {
		out = append(out, "BenchmarkExpirySweeper/"+c.params.Name())
	}
	for _, c := range refusal {
		out = append(out, "BenchmarkExpiryRefusal/"+c.params.Name())
	}
	return out
}

// expirySuites names the suites that run the expiry cells, each of which
// states a cell count the tests here hold true.
func expirySuites() []string { return []string{"clock", "sweeper"} }

// TestExpirySuitesStateTheirCellCounts holds the clock and sweeper
// registrations to the cells: each suite's stated count is the number of
// expiry cell paths its match selects, and every expiry cell is run by
// exactly one of them, so that the projection the runner admits a suite on is
// the suite that runs and the campaign runs each cell once.
func TestExpirySuitesStateTheirCellCounts(t *testing.T) {
	paths := expiryCellPaths(t)
	runBy := make(map[string]int, len(paths))
	for _, name := range expirySuites() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Errorf("no suite called %s is registered", name)
			continue
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Error(err)
			continue
		}
		got := 0
		for _, path := range paths {
			if s.Selects(path) {
				got++
				runBy[path]++
			}
		}
		if got != p.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", s.Name, p.Cells, got)
		}
	}
	for _, path := range paths {
		if runBy[path] != 1 {
			t.Errorf("%s is run by %d of the expiry suites", path, runBy[path])
		}
	}
}

// TestExpirySweeperCellFitsTheCellBudget holds the sweeper cell's arithmetic
// to the cell budget at the registered keyspace, not the smoke run's: the most
// the guard allows a setup, the deadline the sample waits for, the watch past
// it and the margin for the readings and the report must fit one execution.
// The keyspace, the shard count, the interval and the budget are what the
// watch is derived from, and a change to any of them fails here before a cell
// runs for longer than it may. It also holds the interval to the phase the
// cell claims: the deadline falls halfway between two passes of the shard
// walk's ticker, or the walk's lag is a draw again.
func TestExpirySweeperCellFitsTheCellBudget(t *testing.T) {
	for _, e := range expirySweeperEngines(t) {
		for _, sw := range harness.ExpirySweepers() {
			p := expirySweeperParams(e.Name, sw, expirySweeperKeys)
			passes, window := expirySweeperWindow(p)
			worst := harness.SetupBudget + p.TTL + window + expirySweeperMargin
			if worst > harness.CellBudget {
				t.Errorf("%s at %d keys needs %d passes and a watch of %v, and one execution could take %v of the %v cell budget",
					p.Name(), p.Keys, passes, window, worst, harness.CellBudget)
			}
			if phase := expirySweeperPhase(p); phase != p.SweepInterval/2 {
				t.Errorf("%s puts the deadline %v past a pass of the shard walk's ticker, and the cell claims halfway, which is %v",
					p.Name(), phase, p.SweepInterval/2)
			}
		}
	}
	if _, window := expirySweeperWindow(expirySweeperParams("balanced", "", expirySweeperKeys)); window <= expirySweepInterval {
		t.Errorf("the watch is %v, no longer than one pass interval, so the shard walk could miss it", window)
	}
}

// TestExpiryRefusalArmsDoWhatTheyClaim drives every row of the refusal grid
// through the cell's own writer at a keyspace a test can afford, for three
// whole passes, and holds each to what its arm's name promises: the never-due
// arm refuses every write at the bound, and the per-pass arm reclaims exactly
// one entry for every write it admits, across the pass boundaries where the
// clock is stepped inside the loop, which is the branch a smoke pass at a
// handful of writes never reaches. More than two passes' worth admitted is
// what shows the steps were seen, because a step that was not would leave
// every write after the first pass refused.
//
// A write refused on the per-pass arm is one whose look was given nothing in
// any shard while the store held due entries, and only the strategy whose
// budget bounds what its look examines rather than what it removes can be
// given nothing at a budget of one; see expiryRefusalBudget. Every other
// strategy is held to refusing none, so that a refusal on this arm is never
// taken as that strategy's property when it is a defect of the cell.
func TestExpiryRefusalArmsDoWhatTheyClaim(t *testing.T) {
	const keys = 256
	ctx := context.Background()
	for _, r := range expiryRefusalRows(t) {
		c := expiryRefusalCaseFor(t, r, keys)
		t.Run(c.params.Name(), func(t *testing.T) {
			w := expiryRefusalSetup(t, c)
			before := w.s.Stats()
			for range 3 * keys {
				if err := w.write(ctx); err != nil {
					t.Fatal(err)
				}
			}
			after := w.s.Stats()
			expiryRefusalCheck(t, c, w, before, after)
			switch {
			case w.perPass && w.admitted <= 2*keys:
				t.Errorf("%d of %d writes were admitted across three passes, so a step of the clock was not seen", w.admitted, 3*keys)
			case w.perPass && w.refused > 0 && c.sweeper != "incremental":
				t.Errorf("%d of %d writes were refused with a pass of entries due, and only a look bounded in what it examines can be given nothing", w.refused, 3*keys)
			case !w.perPass && w.refused != 3*keys:
				t.Errorf("%d of %d writes were refused with nothing ever due", w.refused, 3*keys)
			}
		})
	}
}

// TestExpiryRefusalSweepersAreTheOnesThatDiffer holds the refusal grid's
// strategy list to the fact it rests on: a strategy left out is one whose
// store reports that it reclaims nothing of its own accord, which is what
// makes a refusal walk the shard for it as it does with no strategy, and
// every strategy the memory package has is either in the list or reports
// that. The list must keep the shard walk, which is the control, and must
// leave out "lazy", which is the strategy the reasoning was written about.
func TestExpiryRefusalSweepersAreTheOnesThatDiffer(t *testing.T) {
	in := map[string]bool{}
	for _, sw := range expiryRefusalSweepers(t) {
		in[sw] = true
	}
	if !in[""] {
		t.Error("the refusal grid leaves out the shard walk, which is its control")
	}
	if in["lazy"] {
		t.Error("the refusal grid runs lazy, which is the shard walk under a second name on a refusal")
	}
	for _, sw := range harness.ExpirySweepers() {
		cfg := memory.Config{ExpectedEntries: 1, Shards: 1, Expiration: memory.ExpirationConfig{Sweeper: sw}}
		if err := cfg.Validate(memory.EngineStriped); err != nil {
			t.Fatal(err)
		}
		store := memory.NewBalanced(cfg)
		model := store.Descriptor().Expiration
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		logical := model == iqkvs.LogicallyEnforced
		if in[sw] == logical {
			t.Errorf("a store running %s reports the expiration model %v, and the refusal grid runs the strategy: %v",
				harness.ExpirySweeperLabel(sw), model, in[sw])
		}
	}
}

// TestExpiryCellNamesAreUnique fails if two expiry cells would share a name,
// for the reason TestCellNamesAreUnique gives: benchstat would pair them and a
// table would print whichever came last.
func TestExpiryCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, path := range expiryCellPaths(t) {
		if seen[path] {
			t.Errorf("two cells share the name %q", path)
		}
		seen[path] = true
	}
	if len(seen) == 0 {
		t.Fatal("no expiry cell names were generated")
	}
}

// TestExpiryCellNamesCarryTheirAxes checks that every axis a cell varies
// appears in its name, because a cell whose name does not carry the
// parameter that changed is the defect these suites are most likely to ship:
// it looks exactly like a working cell in every table. For the refusal cell
// it also checks the other direction, that the budget is named on the arm it
// reaches and on no other, because a parameter in a name that the code never
// reads is the same defect the other way round.
func TestExpiryCellNamesCarryTheirAxes(t *testing.T) {
	for _, c := range expiryClockGrid(t) {
		name := c.params.Name()
		for _, want := range []string{"engine=" + c.engine.Name, "clock=" + c.clock.label, "ttlkeys="} {
			if !strings.Contains(name, want) {
				t.Errorf("clock cell %q does not name %q", name, want)
			}
		}
		if unused := c.clock.label == harness.ExpiryClockUnused; unused != !c.clock.consulted {
			t.Errorf("clock cell %q is labelled unused=%v and its read consults the clock=%v", name, unused, c.clock.consulted)
		}
		if c.clock.label == harness.ExpiryClockUnused && c.params.TTLKeysPercent != 0 {
			t.Errorf("clock cell %q leaves the clock unused while writing deadlines", name)
		}
	}
	for _, c := range expirySweeperGrid(t) {
		name := c.params.Name()
		for _, want := range []string{"engine=" + c.engine.Name, "keys=", "shards=", "sweeper=" + harness.ExpirySweeperLabel(c.sweeper), "ttlkeys=100pct", "ttl=1s", "interval=400ms", "budget="} {
			if !strings.Contains(name, want) {
				t.Errorf("sweeper cell %q does not name %q", name, want)
			}
		}
	}
	for _, c := range expiryRefusalGrid(t) {
		name := c.params.Name()
		for _, want := range []string{"sweeper=" + harness.ExpirySweeperLabel(c.sweeper), "shards=", "ttlkeys=100pct", "clock=" + c.clock.label, "era=" + c.params.Era, "interval=1h", "bound=", "due=" + c.params.Due} {
			if !strings.Contains(name, want) {
				t.Errorf("refusal cell %q does not name %q", name, want)
			}
		}
		if budgeted := strings.Contains(name, "/budget="); budgeted != (c.params.Due == "perpass") {
			t.Errorf("refusal cell %q names a budget=%v, and the budget reaches the code only on the arm that reclaims", name, budgeted)
		}
		if c.sweeper == "lazy" {
			t.Errorf("refusal cell %q runs lazy, which is the shard walk under a second name on a refusal", name)
		}
	}
}

// TestExpiryEveryStoreEngineIsMeasured protects the clock sweep against a
// candidate that is registered and resolves to nothing here: every engine in
// the map class must either be a store the sweep runs or a bare structure the
// sweep names as such.
func TestExpiryEveryStoreEngineIsMeasured(t *testing.T) {
	measured := map[string]bool{}
	for _, e := range expiryStoreEngines(t) {
		measured[e.Name] = true
	}
	for _, f := range engines.OfClass(engines.ClassMap) {
		_, err := harness.ExpiryEngineOf(f.Name)
		notStore := errors.As(err, new(*harness.ExpiryNotAStoreError))
		switch {
		case notStore:
			if measured[f.Name] {
				t.Errorf("%s is a bare structure and is measured as a store", f.Name)
			}
		case err != nil:
			t.Errorf("%s: %v", f.Name, err)
		case !measured[f.Name]:
			t.Errorf("%s is a store and the clock sweep does not run it", f.Name)
		}
	}
	if len(measured) < 2 {
		t.Fatalf("only %d store engines resolve, and the two shipped ones alone would be that many", len(measured))
	}
	for _, sw := range harness.ExpirySweepers() {
		if sw == "" {
			continue
		}
		found := false
		for _, known := range memory.SweeperStrategies() {
			found = found || known == sw
		}
		if !found {
			t.Errorf("the sweep names a strategy %q the memory package has not got", sw)
		}
	}
}

// TestExpiryClockErasReadWhereTheyClaim checks the cell's own clock: the era
// before the epoch is negative and the one after is not, the clock runs with
// the wall clock rather than standing still, and a step moves it by what was
// asked on top of that.
//
// The step is held to at least a second and to less than a second more,
// because the two readings around it are a moment of wall time apart and that
// moment is the clock running, which is what the test is checking it does; a
// machine on which two adjacent readings are a second apart is one no test
// here can say anything on.
func TestExpiryClockErasReadWhereTheyClaim(t *testing.T) {
	early, err := harness.ExpiryClockInEra("1900")
	if err != nil {
		t.Fatal(err)
	}
	if early.Now().UnixNano() >= 0 {
		t.Errorf("the 1900 clock reads %v, which is not before the epoch", early.Now())
	}
	if early.Now().Year() != 1900 {
		t.Errorf("the 1900 clock reads %v, which is not in 1900", early.Now())
	}
	now, err := harness.ExpiryClockInEra("now")
	if err != nil {
		t.Fatal(err)
	}
	if now.Now().UnixNano() <= 0 {
		t.Errorf("the now clock reads %v, which is not after the epoch", now.Now())
	}
	if wall := time.Now(); now.Now().Before(wall) {
		t.Errorf("the now clock reads %v, before the wall clock's %v, so it is not running with it", now.Now(), wall)
	}
	first := early.Now()
	deadline := time.Now().Add(2 * time.Second)
	for !early.Now().After(first) {
		if time.Now().After(deadline) {
			t.Fatal("the clock did not move on its own in two seconds, so it is standing still")
		}
		time.Sleep(time.Millisecond)
	}
	was := now.Now()
	now.Advance(time.Second)
	if got := now.Now().Sub(was); got < time.Second || got >= 2*time.Second {
		t.Errorf("advancing by a second moved the clock by %v", got)
	}
	if _, err := harness.ExpiryClockInEra("1066"); err == nil {
		t.Error("an era the harness does not define was accepted")
	}
}

// TestExpiryLatenciesReportTheTail checks the sampler the sweeper cell's tail
// comes from: percentiles are taken from what was kept, and the ring keeps
// the most recent samples once it wraps.
func TestExpiryLatenciesReportTheTail(t *testing.T) {
	l := harness.ExpiryLatencyRing(100)
	for i := range 100 {
		l.Add(int64(i))
	}
	ps := l.Percentiles(50, 99)
	if ps[0] != 50 || ps[1] != 99 {
		t.Errorf("percentiles of 0..99 are %v", ps)
	}
	for i := range 50 {
		l.Add(int64(1000 + i))
	}
	if l.Kept() != 100 || l.Total() != 150 {
		t.Errorf("the ring kept %d of %d", l.Kept(), l.Total())
	}
	if got := l.Percentiles(99)[0]; got < 1000 {
		t.Errorf("after wrapping, the 99th percentile is %d, which is from the samples that should have gone", got)
	}
}

// TestExpiryObserverSeesAChange checks that the observer records the moment a
// count moves and stops when told the value it was waiting for.
func TestExpiryObserverSeesAChange(t *testing.T) {
	// Atomic because the observer reads it from its own goroutine while this
	// one writes it, which is exactly the shape the observer exists to watch
	// and exactly the shape the race detector exists to catch.
	var v atomic.Int64
	read := v.Load
	o := harness.ExpiryObserve(time.Millisecond, read, func(x int64) bool { return x <= -2 })
	defer o.Stop()
	if _, ok := o.FirstAt(func(x int64) bool { return x < 0 }); ok {
		t.Fatal("a change was recorded before any happened")
	}
	moved := time.Now()
	v.Store(-1)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if at, ok := o.FirstAt(func(x int64) bool { return x <= -1 }); ok {
			if at.Before(moved) {
				t.Errorf("the change was seen at %v, before it was made at %v", at, moved)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the observer never saw the count move")
		}
		time.Sleep(time.Millisecond)
	}
	v.Store(-2)
	for !o.Done() {
		if time.Now().After(deadline) {
			t.Fatal("the observer never stopped on the value it was waiting for")
		}
		time.Sleep(time.Millisecond)
	}
}
