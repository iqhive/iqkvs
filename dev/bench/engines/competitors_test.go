package engines_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file is what stops the competitor comparison from shipping as an
// assertion. Every claim in dev/bench/competitors.lock that a running program
// can settle is settled here, against the pinned version, before any suite
// measures anything: an adapter that does not store and read back, a lock file
// that describes a library it no longer pins, and a claim about copying or
// allocating that the library stopped honouring are each a failure in this
// package rather than a column in a published table.
//
// Two of the lock file's four semantics fields are checked rather than
// trusted, and they are the two that decide whether a comparison is fair at
// all. Whether a read allocates is counted. Whether a read hands back a copy
// is decided by writing through the slice a read returned and looking for the
// change on the next read. The other two, whether a read writes to shared
// memory and how many pointers the collector traces per entry, are read out of
// the library's source and recorded with the derivation beside them, because
// no test in this process can see either.

// lockRelPath is where the lock file sits relative to this package.
const lockRelPath = "../competitors.lock"

// competitorLock mirrors the parts of the lock file this package checks. It is
// deliberately not the whole schema: dev/tools/cmd/depstable owns the
// rendering and would be the place a new field is read, and a second full
// copy of the schema here would be a second thing to keep in step.
type competitorLock struct {
	Competitors []struct {
		Name      string `json:"name"`
		Module    string `json:"module"`
		Adapter   string `json:"adapter"`
		Excluded  string `json:"excluded"`
		Structure string `json:"structure"`
		Semantics *struct {
			ReadSideSharedWrites *bool `json:"read_side_shared_writes"`
			AllocOnGet           *bool `json:"alloc_on_get"`
			CopyOnRead           *bool `json:"copy_on_read"`
			GCPointersPerEntry   *int  `json:"gc_pointers_per_entry"`
		} `json:"semantics"`
	} `json:"competitors"`
}

func readLock(t *testing.T) competitorLock {
	t.Helper()
	b, err := os.ReadFile(filepath.Clean(lockRelPath))
	if err != nil {
		t.Fatalf("reading the competitor lock file: %v", err)
	}
	var lock competitorLock
	if uerr := json.Unmarshal(b, &lock); uerr != nil {
		t.Fatalf("parsing the competitor lock file: %v", uerr)
	}
	return lock
}

// competitorKeys is the key count the adapter checks populate.
//
// It is the count the evicting engines test uses and for the same reason: the
// caches here divide their bound across shards or segments, and a few hundred
// keys over sixty-four of them leaves a mean in single figures while the
// busiest holds several times it. Such a store would evict during the
// population and every later read would be a miss on a key the test believes
// it wrote, which reads as a lost write rather than as a cache doing its job.
const competitorKeys = 4096

// TestEveryCompetitorStoresAndReadsBack is the smallest proof that a cell
// driving one of these adapters is driving a working store rather than
// measuring a panic that has not happened yet.
//
// It is also what disqualifies a library whose write is asynchronous. A store
// that buffers a write and applies it on a goroutine of its own passes every
// compilation check and fails here, which is the outcome the lock file records
// for ristretto: section 9 requires synchronous visibility of everything in
// a comparison, and this is where that requirement is enforced rather than
// described.
func TestEveryCompetitorStoresAndReadsBack(t *testing.T) {
	for _, f := range engines.Competitors() {
		t.Run(f.Name, func(t *testing.T) {
			e := f.New(competitorKeys)
			defer e.Close()

			for i := range competitorKeys {
				e.Set(competitorKey(i), []byte{byte(i), 'v'})
				// Read back immediately rather than after the whole set,
				// because the property this test is named for is that a write
				// is visible to the read that follows it. A store that buffers
				// the write and applies it on a goroutine of its own passes a
				// read-back done at the end of the loop, since the buffer
				// drains while the rest of the keys are written; the exclusion
				// of such a store from the comparison is published in
				// dev/bench/competitors.lock and names this test, so this test
				// has to be the one that would fail on it.
				if _, ok := e.Get(competitorKey(i)); !ok {
					t.Fatalf("key %d is not there on the read that follows its write, so this store's write is not synchronous and a comparison including it would be measuring a buffer", i)
				}
			}
			for i := range competitorKeys {
				v, ok := e.Get(competitorKey(i))
				if !ok {
					t.Fatalf("key %d was written and is not there", i)
				}
				if len(v) != 2 || v[0] != byte(i) {
					t.Fatalf("key %d read back %v", i, v)
				}
			}
			if n := e.Len(); n >= 0 && n != competitorKeys {
				t.Errorf("Len is %d after %d writes", n, competitorKeys)
			}
			e.Delete(competitorKey(0))
			if _, ok := e.Get(competitorKey(0)); ok {
				t.Error("a deleted key is still there")
			}
		})
	}
}

// TestTheCompetitorCachesSurviveTheirBudget protects the headroom the
// byte-budgeted caches are given.
//
// Three of these take a budget in bytes rather than in entries, so the
// headroom is computed from an assumed entry size instead of counted. Get that
// arithmetic wrong and the cache evicts during the population: the cell still
// produces numbers, and they are the miss path of a cache nobody asked for.
// The population must survive, and so must the spare range that an insert or
// churn cell writes on top of it, which is why the budget covers three times
// the key count and this writes two.
func TestTheCompetitorCachesSurviveTheirBudget(t *testing.T) {
	const keys = 10_000
	for _, f := range engines.CompetitorsOfClass(engines.ClassEvicting) {
		t.Run(f.Name, func(t *testing.T) {
			e := f.New(keys)
			defer e.Close()

			value := make([]byte, engines.CompetitorValueLen)
			for i := range value {
				value[i] = byte('a' + i%26)
			}
			for i := range 2 * keys {
				e.Set(competitorKey(i), value)
			}
			missing := 0
			for i := range 2 * keys {
				if _, ok := e.Get(competitorKey(i)); !ok {
					missing++
				}
			}
			if missing != 0 {
				t.Errorf("%d of the %d keys a cell would write were discarded at the budget this engine is given",
					missing, 2*keys)
			}
			if n := e.Len(); n >= 0 && n != 2*keys {
				t.Errorf("after %d writes the store holds %d entries", 2*keys, n)
			}
		})
	}
}

// TestEveryCompetitorSaysWhatItGivesUp holds the competitors to the standard
// the engines inside this library are held to.
//
// A number in a table is a comparison, and a comparison between engines that
// promise different things is a conclusion nobody can act on. It matters more
// here than it does for the library's own engines: every one of these hands
// back the caller's own slice or a copy of it where an iqkvs read always
// copies, and several of them may discard an entry nobody deleted. An adapter
// without a note is a column a reader will misread.
func TestEveryCompetitorSaysWhatItGivesUp(t *testing.T) {
	for _, f := range engines.Competitors() {
		e := f.New(64)
		notes := e.Notes()
		e.Close()
		if len(notes) < 2 {
			t.Errorf("%s carries %d notes; a competitor states at least what it does with the value and how it differs from a map here",
				f.Name, len(notes))
			continue
		}
		for i, n := range notes {
			if !strings.HasSuffix(strings.TrimSpace(n), ".") {
				t.Errorf("%s note %d is not a complete sentence: %q", f.Name, i, n)
			}
		}
	}
}

// TestCompetitorsAreRankedByWhetherTheyDiscard checks the one distinction a
// class is allowed to make, which is the same rule the library's own engines
// are held to: a class says the engine answers a different question, not that
// it is slower.
//
// It also fixes which side each competitor is on, because that is the decision
// a reader is most likely to disagree with silently. ttlcache is with the maps
// because the adapter gives it no capacity and no time to live, so it discards
// nothing; given either it would have to move, and the list here is what would
// have to be changed to move it.
func TestCompetitorsAreRankedByWhetherTheyDiscard(t *testing.T) {
	wantEvicting := map[string]bool{
		"otter": true, "freecache": true, "bigcache": true, "fastcache": true,
	}
	for _, f := range engines.Competitors() {
		switch f.Class {
		case engines.ClassMap:
			if wantEvicting[f.Name] {
				t.Errorf("%s may discard an entry nobody deleted and is ranked with the maps", f.Name)
			}
		case engines.ClassEvicting:
			if !wantEvicting[f.Name] {
				t.Errorf("%s is ranked apart from the maps; either it discards, and this list should say so, or it belongs with them", f.Name)
			}
		default:
			t.Errorf("%s is in class %q, which is neither %q nor %q",
				f.Name, f.Class, engines.ClassMap, engines.ClassEvicting)
		}
	}
	if n := len(engines.CompetitorsOfClass(engines.ClassEvicting)); n != len(wantEvicting) {
		t.Errorf("%d competitors are ranked apart and %d are expected to be", n, len(wantEvicting))
	}
	if len(engines.CompetitorsOfClass("")) != len(engines.Competitors()) {
		t.Error("the empty class does not select every competitor")
	}
}

// TestNoCompetitorSharesANameWithAnEngine keeps a combined table readable.
//
// The competitors are deliberately not in [engines.All], so nothing stops the
// two lists from using one name twice; a table that rendered both would then
// have two rows under it and no way to say which engine either belonged to,
// and a decision citing that name would be citing neither.
func TestNoCompetitorSharesANameWithAnEngine(t *testing.T) {
	seen := map[string]bool{}
	for _, f := range engines.All() {
		seen[f.Name] = true
	}
	for _, f := range engines.Competitors() {
		if seen[f.Name] {
			t.Errorf("%q is both an engine inside this library and a competitor", f.Name)
		}
	}
	names := map[string]bool{}
	for _, f := range engines.Competitors() {
		if names[f.Name] {
			t.Errorf("two competitor factories are named %q", f.Name)
		}
		names[f.Name] = true
	}
}

// TestTheLockFileAndTheAdaptersAgree is what keeps the published table honest
// about what is actually run.
//
// The lock file is the document; the adapters are the measurement. A lock
// entry naming an adapter that does not exist publishes a column nobody
// produces, and an adapter with no lock entry publishes a number with no
// version beside it, which the design forbids outright.
func TestTheLockFileAndTheAdaptersAgree(t *testing.T) {
	lock := readLock(t)

	inLock := map[string]bool{}
	for _, c := range lock.Competitors {
		if c.Adapter == "" {
			if c.Excluded == "" {
				t.Errorf("%s is in the lock file with no adapter and no reason for having none", c.Name)
			}
			continue
		}
		inLock[c.Adapter] = true
		_, isCompetitor := engines.LookupCompetitor(c.Adapter)
		_, isEngine := engines.Lookup(c.Adapter)
		if !isCompetitor && !isEngine {
			t.Errorf("the lock file says %s is measured by the %q adapter, and there is no such adapter",
				c.Name, c.Adapter)
		}
		if c.Structure == "" {
			t.Errorf("%s is measured and the lock file does not say what structure it is", c.Name)
		}
	}

	for _, f := range engines.Competitors() {
		if !inLock[f.Name] {
			t.Errorf("the %q competitor is measured and nothing in the lock file pins its version", f.Name)
		}
	}
}

// TestTheLockFileDescribesWhatTheAdaptersDo settles the two semantics claims a
// running program can settle.
//
// These are the columns that decide whether a comparison is fair, so they are
// the ones a reader is entitled to have checked rather than asserted. A
// library that started copying on read, or stopped, would otherwise be
// published under the old description for as long as it took somebody to read
// its source again.
func TestTheLockFileDescribesWhatTheAdaptersDo(t *testing.T) {
	lock := readLock(t)
	for _, c := range lock.Competitors {
		if c.Adapter == "" || c.Semantics == nil {
			continue
		}
		f, ok := engines.LookupCompetitor(c.Adapter)
		if !ok {
			// An adapter in engines.go rather than in competitors.go, which
			// the test above has already checked exists. Its semantics are
			// that file's to describe.
			continue
		}
		t.Run(c.Adapter, func(t *testing.T) {
			if c.Semantics.CopyOnRead != nil {
				checkCopyOnRead(t, f, *c.Semantics.CopyOnRead)
			}
			if c.Semantics.AllocOnGet != nil {
				checkAllocOnGet(t, f, *c.Semantics.AllocOnGet)
			}
		})
	}
}

// checkCopyOnRead decides whether a read hands back a copy by writing through
// the slice it returned and reading again.
//
// A store that hands back a reference into itself shows the change; one that
// copies does not. That is the whole of the difference, and it is a difference
// in what the caller gets rather than in how fast they get it: a caller of a
// referencing store who keeps the slice and writes to it has corrupted the
// store, and a caller of a copying store has not.
func checkCopyOnRead(t *testing.T, f engines.Factory, want bool) {
	t.Helper()
	e := f.New(competitorKeys)
	defer e.Close()

	const key = "copy-on-read"
	original := []byte("the original value")
	stored := make([]byte, len(original))
	copy(stored, original)
	e.Set(key, stored)

	first, ok := e.Get(key)
	if !ok {
		t.Fatal("the key written for this check is not there")
	}
	if len(first) == 0 {
		t.Fatal("the read returned an empty value")
	}
	first[0] ^= 0xff

	second, ok := e.Get(key)
	if !ok {
		t.Fatal("the key disappeared between two reads")
	}
	copies := second[0] == original[0]
	if copies != want {
		t.Errorf("the lock file says copy_on_read is %v and writing through the returned slice %s the stored value; "+
			"either the library changed or the lock file is wrong, and a published table is about to say the wrong one",
			want, changed(!copies))
	}
}

// checkAllocOnGet counts what one read of a key that is there allocates.
//
// It is a count rather than a timing, so it is a structural fact and belongs
// in the table: an allocation per read is a figure a reader uses to interpret
// a number rather than a number itself. The threshold is half an allocation
// because the average is taken over many reads and a library that allocates
// occasionally, to grow a buffer or to drain a queue, is not a library that
// allocates on read.
func checkAllocOnGet(t *testing.T, f engines.Factory, want bool) {
	t.Helper()
	e := f.New(competitorKeys)
	defer e.Close()

	// The keys are built before the count starts and not inside it. Building
	// one allocates a string, which would be counted against the library and
	// would put every adapter here at one allocation per read whatever it
	// does; the first run of this check did exactly that and reported that
	// xsync allocates on read.
	keys := make([]string, competitorKeys)
	for i := range keys {
		keys[i] = competitorKey(i)
	}

	value := make([]byte, engines.CompetitorValueLen)
	for _, k := range keys {
		e.Set(k, value)
	}
	// Warm whatever the first read builds, so that the average is of a read
	// rather than of a read and a one-off.
	for _, k := range keys {
		e.Get(k)
	}

	i := 0
	got := testingAllocsPerRun(256, func() {
		v, ok := e.Get(keys[i&(competitorKeys-1)])
		i++
		if !ok || len(v) != engines.CompetitorValueLen {
			t.Fatal("a key written for this check is not there")
		}
	})
	// The figure is reported and not only compared, because the column is a
	// boolean and the count is what a reader needs when one adapter allocates
	// once and another twice. The adapters over the byte-slice APIs are the
	// reason: theirs convert the key on every call, and a second allocation
	// here would mean that conversion reached the heap and that their note,
	// which says it does not, is wrong.
	t.Logf("a read of %s averages %.2f allocations", f.Name, got)
	if allocates := got >= 0.5; allocates != want {
		t.Errorf("the lock file says alloc_on_get is %v and a read averages %.2f allocations", want, got)
	}
}

// testingAllocsPerRun is testing.AllocsPerRun under a name that says the
// figure is the test's and not a benchmark's.
//
// It matters because this repository forbids running benchmarks outside one
// verification pass, and a reader seeing an allocation count in a test file
// should be able to tell at a glance that nothing here is timing anything.
func testingAllocsPerRun(runs int, fn func()) float64 { return testing.AllocsPerRun(runs, fn) }

// changed renders what the second read saw, for the failure message.
func changed(did bool) string {
	if did {
		return "changed"
	}
	return "did not change"
}

// competitorKey is the key generator the checks above use. It is the one the
// engines checks use, kept separate so that changing either does not silently
// change the other's key distribution.
func competitorKey(i int) string {
	var b [8]byte
	n := 0
	for v := i; ; v /= 10 {
		b[n] = byte('0' + v%10)
		n++
		if v < 10 {
			break
		}
	}
	return "k" + string(b[:n])
}

// The comparison cells live here rather than in the cells package, and the
// reason is ownership rather than taste: the cells package and the suite
// registry belong to the sweeps, and a competitor column arriving in
// [engines.All] would change what every registered suite costs. These drive
// the competitors and the library's own role defaults through the same
// interface, at the two ratios the design designates as
// primary, so that a suite registering them has the comparison ready rather
// than a list of adapters and an instruction to write one.
//
// They are not registered. The campaign was within two minutes of the owner's
// forty-minute ceiling when these were built, and a comparison that squeezed
// into the last of that headroom would have refused the next suite anybody
// wrote. A suite over these belongs on demand, and the report that accompanied
// this work says so.

// competitorRatios are the ratios the comparison runs, which are the two the
// design designates primary: the read-heavy one the ReadMostly role is
// scored on and the write-heavy one the Balanced role is scored on.
//
// Two rather than the whole sweep, because a comparison is read across engines
// at one ratio rather than along one engine across ratios, and because every
// ratio added is a pass over the whole field. The crossover between the two
// roles is a question about this library's own engines, and the sweeps that
// answer it run every ratio over every engine already.
var competitorRatios = []int{100_000, 10}

// competitorFieldFor returns the engines the comparison runs in one class: the
// competitors of that class and the library's own engines a reader would rank
// them against.
//
// The library is represented by its role defaults and not by all sixteen of
// its candidates. A table of twenty rows ranks nothing; what a reader wants
// from a bake-off against other libraries is what they would get by calling
// the constructor, which is what these two are, and the candidates behind them
// are ranked against each other by the sweeps.
func competitorFieldFor(class string) []engines.Factory {
	var mine []string
	switch class {
	case engines.ClassEvicting:
		mine = []string{"mem-bounded"}
	default:
		mine = []string{"readmostly", "balanced"}
	}
	out := make([]engines.Factory, 0, len(mine)+len(engines.CompetitorsOfClass(class)))
	for _, name := range mine {
		if f, ok := engines.Lookup(name); ok {
			out = append(out, f)
		}
	}
	return append(out, engines.CompetitorsOfClass(class)...)
}

// competitorKeyspace is the key count the comparison populates, shrunk for a
// smoke pass the way the cells package shrinks its own.
//
// It is the count the ratio sweeps use, so that a competitor's row and an
// iqkvs engine's row in those sweeps are rows about the same amount of work. A
// smoke run divides it by a hundred, because populating a hundred thousand
// keys before each of twenty-two cells is what a verification pass does not
// need and the setup guard would not pay for.
func competitorKeyspace() int {
	if testing.Short() {
		return 1_000
	}
	return 100_000
}

// competitorBulkBatch is how many keys one atomic batch of a population
// carries, which is the size the cells package uses for the same population on
// the same engines.
//
// A population that used a different size would put the store in a state no
// other cell of this repository puts it in, and two cells measuring one engine
// from two different states is the comparison this apparatus exists to
// prevent.
const competitorBulkBatch = 1024

// competitorBulkSetter is the shape an engine has when it can be populated
// through the store's atomic batch. Every adapter over an iqkvs store has it
// and no competitor does, which is the whole of why fillCompetitorCell has two
// paths.
type competitorBulkSetter interface {
	SetBatch(items []iqkvs.SetItem)
}

// fillCompetitorCell writes every key once, which is what puts the store in
// the state the cell measures from.
//
// One write at a time, except on the engines whose single write copies the
// whole shard it lands in: on those, a population made that way costs the
// square of a shard's occupancy, and they are populated through the store's
// atomic batch, which clones each shard once per batch. That is what the cells
// package does and this has to do the same thing, because a competitor
// comparison whose iqkvs column was prepared differently from the sweeps'
// would be two measurements of one engine from two different states.
//
// It is not a refinement. The first version of this file populated every
// engine one key at a time, and the check below reported the read-mostly
// engine taking seven seconds against a budget of two and a bit: the cell
// would have failed rather than run, and the comparison would have come back
// missing the engine it exists to place.
//
// A population inserts and an insert supersedes no value, so the batch leaves
// this engine what single writes leave; [engines.Factory.RecyclesGenerations]
// is where that distinction is drawn, and it bites on an overwrite pass rather
// than on this one.
func fillCompetitorCell(f engines.Factory, e engines.Engine, keys []string, values [][]byte) {
	bulk, ok := e.(competitorBulkSetter)
	if !f.WriteCopiesShard || !ok {
		for i, k := range keys {
			e.Set(k, values[i%len(values)])
		}
		return
	}
	items := make([]iqkvs.SetItem, 0, competitorBulkBatch)
	for start := 0; start < len(keys); start += competitorBulkBatch {
		items = items[:0]
		for i, k := range keys[start:min(start+competitorBulkBatch, len(keys))] {
			items = append(items, iqkvs.SetItem{Key: k, Value: values[(start+i)%len(values)]})
		}
		bulk.SetBatch(items)
	}
}

// competitorParams is the cell shape the comparison runs, which is the shape
// the ratio sweeps run so that the two are readable together.
func competitorParams(engine string, ratio, keys int) harness.Params {
	return harness.Params{
		Engine: engine, Ratio: ratio, Write: harness.Overwrite,
		Keys: keys, KeyLen: 16, ValueLen: engines.CompetitorValueLen,
		Dist: harness.Uniform, HitRate: 100,
	}
}

// BenchmarkCompetitors ranks this library's role defaults against the
// maintained libraries the design names, one class at a time.
//
// The classes are run as separate cells and never averaged together, because a
// cache that may discard an entry nobody deleted answers a different question
// from a map that may not, and a table that ranked them in one column would be
// rewarding the cache for losing data. Which class a cell is in is in its name.
func BenchmarkCompetitors(b *testing.B) {
	keys := competitorKeyspace()
	for _, class := range []string{engines.ClassMap, engines.ClassEvicting} {
		b.Run("class="+class, func(b *testing.B) {
			for _, f := range competitorFieldFor(class) {
				for _, ratio := range competitorRatios {
					p := competitorParams(f.Name, ratio, keys)
					b.Run(p.Name(), func(b *testing.B) { runCompetitorCell(b, f, p) })
				}
			}
		})
	}
}

// runCompetitorCell runs one comparison cell.
//
// It follows the cells package: the preparation is under the harness guard,
// which fails a cell whose setup is over budget and reports what it cost, the
// timed loop counts its iterations with b.Loop so that the preparation runs
// once, the result is consumed so that the read cannot be optimised away, and
// what the engine holds is verified after the timer stops. A benchmark that
// never checks what it read can be turned into one that does not read.
func runCompetitorCell(b *testing.B, f engines.Factory, p harness.Params) {
	if p.Keys > f.MaxPopulation && f.MaxPopulation > 0 {
		b.Skipf("%s may not be populated with %d keys", f.Name, p.Keys)
	}

	var (
		e      engines.Engine
		keys   []string
		value  []byte
		values [][]byte
		trace  harness.Trace
	)
	harness.SetupOnce(b, func() {
		keys = p.KeySet()
		value, values = p.Value(), p.Values()
		trace = harness.NewTrace(p.Dist, p.Keys, min(p.Keys, 1<<14))
		e = f.New(p.Keys)
		// Closed through the cleanup rather than a defer, because the guard
		// ends the cell with b.Fatal when the preparation is over budget and a
		// defer written after this call would never be reached.
		b.Cleanup(e.Close)
		fillCompetitorCell(f, e, keys, values)
	})

	local, writes := 0, 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		k := trace.At(i)
		if harness.IsWrite(i, 0, p.Ratio) {
			e.Set(keys[k], values[writes%len(values)])
			writes++
			continue
		}
		if v, ok := e.Get(keys[k]); ok {
			local += len(v)
		}
	}
	b.StopTimer()
	competitorSink = local

	// A sample rather than the whole key set, so that the check is not what
	// was measured, and after the timer so that it is not measured at all.
	for _, i := range []int{0, len(keys) / 2, len(keys) - 1} {
		v, ok := e.Get(keys[i])
		if err := harness.Verify(value, v, ok); err != nil {
			b.Fatalf("after the run, key %d: %v", i, err)
		}
	}
}

// competitorSink defeats dead-code elimination. It is written and never read,
// and it is a package-level variable in a test file for the reason the cells
// package has one: a local the compiler can see is dead is a read the compiler
// can remove.
var competitorSink int

// TestThePopulationOfAComparisonCellFitsTheSetupBudget prints what each
// competitor costs to populate at the keyspace the comparison runs, and fails
// the ones that would not fit.
//
// It exists because the owner's constraints allow one pass of a cell at
// -benchtime=1x -short and nothing longer, and a smoke pass at a hundredth of
// the keyspace proves nothing about the preparation at the full one. A test is
// not a benchmark: it times nothing per operation and publishes no number. What
// it does is put the setup guard's arithmetic in front of somebody before a
// suite is registered, rather than after a campaign has spent ten minutes
// reaching the cell that fails.
//
// The figures it prints are the ones a registration needs, because a suite
// over these cells has to say whether their setups are charged the ordinary
// allowance or a population allowance, and that is a decision somebody makes
// from these numbers.
func TestThePopulationOfAComparisonCellFitsTheSetupBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("the point of this check is the full keyspace, which a short run does not use")
	}
	const keys = 100_000
	budget := harness.SetupsBudget(1)

	for _, class := range []string{engines.ClassMap, engines.ClassEvicting} {
		for _, f := range competitorFieldFor(class) {
			if f.MaxPopulation > 0 && keys > f.MaxPopulation {
				continue
			}
			t.Run(f.Name, func(t *testing.T) {
				p := competitorParams(f.Name, competitorRatios[0], keys)
				start := time.Now()
				ks := p.KeySet()
				values := p.Values()
				e := f.New(keys)
				defer e.Close()
				fillCompetitorCell(f, e, ks, values)
				took := time.Since(start)

				t.Logf("populating %d keys took %v, against a %v budget for a cell that prepares once and a %v allowance for a large population",
					keys, took.Round(time.Millisecond), budget, harness.PopulationAllowance)
				if took > budget {
					t.Errorf("the preparation of this cell takes %v, over the %v the guard allows, so the cell would fail rather than run",
						took.Round(time.Millisecond), budget)
				}
			})
		}
	}
}
