// Package engines adapts the things a cell can measure to one interface.
//
// Every adapter has to have the same semantics or the comparison is
// meaningless: synchronous visibility, a copy of the value returned to the
// caller unless the cell says otherwise, and no background work the others do
// not also do. Where an adapter cannot match, it says so in its Notes, and
// the tables render that beside its numbers rather than leaving the reader to
// assume the comparison was fair.
package engines

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
)

// Engine is the narrow interface a benchmark cell drives.
//
// It is deliberately smaller than iqkvs.Store: a competitor that is a plain
// map cannot implement thirty optional interfaces, and requiring it to would
// mean measuring the adapter rather than the map.
//
// An engine may offer more than this, and a cell that needs more asks for it
// with a type assertion, the way the library's own callers ask a store. The
// adapters over an iqkvs store offer the store's own statistics, its zero-copy
// reads, its atomic batch write and, where the store is read-mostly, a pin
// that holds its generations alive; [storeEngine] lists the shapes. A cell
// that builds its list of cells from these shapes reads [Factory.ZeroCopy]
// and [Factory.Snapshots] rather than building an engine to find out.
type Engine interface {
	// Name identifies the engine in a cell name and in a table.
	Name() string
	// Get reads a key.
	Get(key string) ([]byte, bool)
	// Set writes a key.
	Set(key string, value []byte)
	// Delete removes a key.
	Delete(key string)
	// Len returns the number of entries, or -1 if the engine cannot say.
	Len() int
	// Close releases whatever the engine holds.
	Close()
	// Notes describes any way this engine's semantics differ from the others.
	Notes() []string
}

// Factory creates an engine sized for a cell.
type Factory struct {
	// Name identifies the engine.
	Name string
	// Class groups engines that are comparable with each other. A cache that
	// evicts is not comparable with a map that does not, and ranking them
	// together would reward the cache for losing data.
	Class string
	// New creates the engine.
	New func(expectedEntries int) Engine

	// NewSharded creates the engine with the store's shard count set, for a
	// cell whose name carries the count. It is nil on an engine the count does
	// not reach, because a cell that named a count on such an engine would be
	// naming a parameter the structure dropped. The two baselines from outside
	// the library have no shards, and two kinds of the library accept the
	// field for uniformity with the others and ignore it: the unsharded
	// copy-on-write map, whose one map is the store, and the trie, whose
	// table reports one partition whatever it was given. Each says so in its
	// own configuration, which is what this rests on. Every other kind hands
	// the count to its table, the bucket-locked table rounding it up to a
	// power of two, which is what a cell that names a count names anyway. A
	// cell that varies the count runs the engines that have this at each count
	// and gives the others one row without it, so that a row's name says
	// exactly what reached the store; [memory.Config.Shards] is what the count
	// means to the store.
	NewSharded func(expectedEntries, shards int) Engine

	// MaxPopulation is the largest key set a cell may populate this engine
	// with. Zero means no limit, which is true of all but one of them.
	//
	// It exists because one candidate's population is quadratic in the key
	// count. RM-A copies every entry in the store on every write, so filling
	// it key by key costs the square of the key count: that is the shape of
	// the structure and not a figure, and the setup-ms column of the ratio
	// suites is where the figure is. The limit is the count above which a
	// population made that way, repeated once per cell over the release
	// sweep, is judged to keep that suite from being run to the end, and a
	// suite nobody can run decides nothing. It is a limit on what a cell may
	// attempt and not a claim that a population at the limit is cheap: one is
	// a pass of single writes over the whole store, which is the kind of
	// population the layout cells' setup guard exists to refuse, and why those
	// cells never make one and populate this engine through the batch instead.
	//
	// A cell whose key count exceeds this skips the engine rather than running
	// it at a key count its name does not mention.
	// Two engines measured at different sizes and printed in one table is the
	// comparison this package exists to prevent, which is why the ratio cells
	// sweep a smaller key set as well: that is where this engine is measured,
	// against every other engine at the same size.
	//
	// It bounds a population made one write at a time, which is the only kind
	// there was when the limit was set. A store engine also offers its atomic
	// batch write, and a batch clones each shard it touches once however many
	// keys land in it, so a cell that populates through the batch is bounded
	// by the batch's own cost and not by this; the layout cells do that on the
	// engines [Factory.WriteCopiesShard] names, and say so where they choose
	// their key counts. The figure still says what it always said about a
	// single write on this engine: it copies the store, so a cell that performs
	// many of them before its timer is charged this much per write, and one
	// that performs a complete pass over the keys is performing a population.
	MaxPopulation int
	// IgnoresShards and IgnoresExpectedEntries say that the table behind this
	// engine accepts the configuration field and does nothing with it, which
	// sync.Map does with both: it cannot be presized and it shards nothing. A
	// cell that sweeps such a field over such an engine measures one state
	// under several names, and a table reads the spread between them as the
	// effect of the field. So a cell sweeping shards or expected entries asks
	// these before it varies the field, and runs the engine once, under a name
	// that says the field does not reach it. The declaration is here rather
	// than derived by probing, because the table says so in its own package
	// documentation and a probe would be guessing at what the doc states.
	IgnoresShards          bool
	IgnoresExpectedEntries bool

	// ShardsPartitionOnlyTheSweeper says that the table honours Shards for one
	// thing, how finely the expiry sweeper partitions its reclamation, and for
	// nothing a cell sweeping shards is about: not the write concurrency, which
	// the bucket-locked table takes from its buckets, and not the read path. A
	// shard sweep over such an engine measures one table state under several
	// names unless the cell sets a TTL and measures the sweeper, so a cell that
	// does neither runs it once, under a name that says the count does not
	// reach what the cell measures. The bucket-locked table's own configuration
	// doc says exactly this of its Shards field.
	//
	// It holds at shard counts up to ShardsReachTheWritesAbove and not past
	// it, and a cell that varies the count asks both, for the reason that
	// field gives.
	ShardsPartitionOnlyTheSweeper bool

	// ShardsReachTheWritesAbove is the shard count above which Shards reaches
	// the writes of a table whose ShardsPartitionOnlyTheSweeper is set, and
	// zero on every other engine. The bucket-locked table keeps the counts
	// the seam requires of it, its length, its bytes and its revision, on
	// accounting stripes it sizes as the larger of the shard count and a
	// floor of its own, and every write takes its bucket's lock through the
	// stripe its hash selects and counts into that stripe. So a count at or
	// below the floor leaves the stripes at the floor and reaches the sweeper
	// alone, and a count above it decides how many stripes the writes are
	// spread over: the flag above is right up to the floor and wrong above
	// it, which is what the fourth check of the balanced sweeps found, with
	// that table run once on the strength of the flag. A cell sweeping the
	// count over such an engine runs it once at or below this and at each
	// count above, and its rows above name what the count decided. The
	// figure is the table's own floor, restated here because the table's
	// package is internal to the memory package and the development module
	// cannot read it, and nothing the store reports says how many stripes it
	// built, so no test here can hold the two together, and the table's own
	// package is where the floor is held.
	ShardsReachTheWritesAbove int

	// WriteCopiesShard says a single write copies the whole of the shard it
	// lands in, or the whole store where there is one shard, so that a
	// population made one write at a time costs the square of a shard's
	// occupancy. It is true of the three copy-on-write engines that replace a
	// shard's map on every write, and false of every engine whose write
	// touches a bounded part of the shard: a layer, an overlay, a segment, a
	// path of a trie or a slot.
	//
	// It exists for one reader. A cell that measures the state a store is in
	// has to put the store in the state a caller's writes leave, and a caller
	// writes one key at a time; the layout cells populate every engine that
	// way except these, on which a single-write population at the cells' key
	// count does not fit the setup budget. These they populate through the
	// atomic batch, which clones each shard once per batch, and on these
	// engines alone that leaves the same table a sequence of single writes
	// leaves: a map per shard holding every entry. On the engines that layer
	// their writes it does not, because a batch there is one publication sized
	// for the batch rather than a write's worth of them, and the difference is
	// the batch's residue rather than the entry's cost. The layout cells hold
	// the flagged engines to that equivalence with a test that populates a
	// store both ways and compares what the heap holds, and an engine flagged
	// false that should have been true fails the setup guard at the cells'
	// count rather than being measured at a state it was never in.
	WriteCopiesShard bool

	// RecyclesGenerations says the engine keeps its superseded generations in
	// a ring and refills them rather than leaving them to the collector, which
	// is true of one engine, the recycling copy-on-write map, and is what
	// [Factory.Snapshots] describes as the clone kind of snapshot.
	//
	// It exists for the same reader as [Factory.WriteCopiesShard], and it
	// qualifies that flag for one kind of write. A population through the
	// atomic batch leaves this engine what single writes leave, because an
	// insert supersedes no value; an overwrite pass through the batch does
	// not. The engine reserves a ring slot per publication, clears the map in
	// it and refills it from the current generation, so the ring's older
	// slots hold the generations the last publications superseded: single
	// writes leave them holding a write's worth of superseded values each,
	// and a batch, which is one publication per shard however many keys it
	// carries, leaves them holding a batch's worth. The layout cells measure
	// what an overwrite leaves, and on this engine a pass through the batch
	// would measure the batch's residue in the ring, so the churn cell's
	// passes and the held cell's superseding pass are single writes here,
	// and TestLayoutBatchLeavesWhatSingleWritesLeave in the cells package
	// holds the flag both ways: an overwrite pass through the batch leaves
	// what single writes leave on every engine flagged for the batch and not
	// this one, and more than single writes leave on this one.
	RecyclesGenerations bool

	// ZeroCopy says the engine offers the borrowed and string reads the store
	// engines expose beside the copying Get: View, ViewValue and GetString on
	// the engine, in the shapes [storeEngine] gives them. The two baselines
	// from outside the library have no such read, because a map hands back
	// the slice it holds and there is nothing to borrow. A cell that measures
	// the zero-copy paths lists only the engines that have them, so that the
	// absence is a row that was never built rather than a skip nobody sees.
	//
	// Which of the three copies nothing is a property of the build and not
	// of the engine. The two borrowed reads go through the conversion in
	// internal/unsafeutil, which copies under every build but iqkvs_unsafe,
	// and the arena engine resolves its value through the same conversion on
	// every read, so its string read copies under those builds too, and its
	// copying Get copies twice there, once in the conversion and once for
	// the slice it returns, where every other engine's copies once. A cell
	// that measures a zero-copy read therefore registers under that tag and
	// proves the path allocates nothing before it times it; under the
	// default build the flag says only that the methods are there.
	ZeroCopy bool

	// Snapshots says a reader can hold a snapshot of the engine, which the
	// engine offers as Pin. It is true of exactly the engines the memory
	// package serves through its read-mostly front end, because a snapshot
	// is that front end's method and a table that mutates in place cannot
	// offer one. A cell that measures what a pin holds lists only these
	// engines.
	//
	// What the snapshot holds differs by engine, and the flag does not say
	// which. On the engines that leave a superseded generation to the
	// collector, a snapshot captures the generation then current in every
	// shard and keeps each alive until it is released, so it holds every
	// generation a later write supersedes. On the engine that recycles its
	// generations through a ring, a snapshot clones every shard's index at
	// the moment it is taken and holds no ring slot at all, because a slot a
	// reader could hold indefinitely would stop that shard's writers reusing
	// it; its pin costs the clone, once, and its writers pay nothing for the
	// pin afterwards. A cell that measures a pin measures which of the two it
	// got, from the heap, rather than reading it from here.
	Snapshots bool
}

// The classes a factory can belong to.
//
// A class is the answer to one question: may this engine lose a key the caller
// stored? Everything else about an engine is a performance difference and
// belongs in a Notes line beside its numbers; that one is a difference in what
// the store promises, and no amount of speed compensates for it.
const (
	// ClassMap is every engine that keeps what it is given until something
	// removes it. All but one of the engines here are in it, including the
	// candidates whose reads or writes differ wildly from one another, because
	// they answer the same question and a reader may rank them.
	ClassMap = "map"

	// ClassEvicting is every engine that may discard an entry nobody deleted.
	// It is ranked on its own: a cache's throughput is a function of the
	// capacity it was given, so it can be made to beat any map here by being
	// given a capacity too small to be useful.
	ClassEvicting = "evicting"
)

// candidatePrefix marks an engine that is a bake-off candidate inside the
// memory package rather than a structure from elsewhere.
//
// It exists because two of the candidates are named for the structures they
// are built on, sync.Map and a mutex-guarded map, and this repository also
// measures those structures raw. "syncmap" is the standard library's map with
// nothing around it; "mem-syncmap" is that map behind the full store, paying
// for the value copy, the context check and the expiry that the raw one does
// not. Telling them apart in a table matters more than a short name.
const candidatePrefix = "mem-"

// evictionPolicy is the policy the evicting candidate is measured with.
//
// It is named rather than left empty because [memory.Config] requires a policy
// before it will build the evicting table at all. Which policy wins is
// criterion 10, and that is a suite of its own over a set of traces: this
// one measures the table, so it fixes the policy at the bake-off's leading
// candidate and varies nothing.
const evictionPolicy = "s3fifo"

// evictionHeadroom is how much larger the evicting candidate's bound is than
// the key set the cell populates.
//
// A cell creates up to twice its key count: the set it populates, plus the
// spare range that the insert and churn writes draw from. The bound has to sit
// above that, or a run's first half measures a table and its second half
// measures the table's admission path, and the cell's one number is the average
// of two different things. Three times the key count clears it with room for
// the unevenness of the bound's division across shards, which at small key
// counts is considerable: a bound of n over 64 shards gives each shard n/64,
// while the busiest shard of a random key set holds appreciably more than the
// mean.
//
// It follows that the policy does not discard anything in these cells, and
// that is deliberate. What varies between the policies is which key is
// discarded, which is a property of the trace rather than of the table, and it
// is measured over traces by criterion 10's own suite. What is measured
// here is the table: its read path, its write path and what the bookkeeping an
// eviction policy needs costs on every write whether or not anything is
// evicted.
const evictionHeadroom = 3

// All returns every registered engine, ordered by name.
//
// It is a function rather than a package-level table because the repository
// forbids package-level state, and because building the list per call costs
// nothing next to running a benchmark.
//
// The default engine kinds are not repeated among the candidates: "readmostly"
// is [memory.EngineCOW] and "balanced" is [memory.EngineStriped], reached
// through the constructors a caller of the library actually uses, so measuring
// them again under a "mem-" name would produce two columns of the same numbers.
//
// The generic package's store is not here either; [Generic] lists it, and
// says why a store whose value type is fixed at construction cannot serve the
// sweeps this list serves.
func All() []Factory {
	kinds := candidates()
	out := make([]Factory, 0, len(kinds)+4)
	out = append(out,
		Factory{
			Name: "readmostly", Class: ClassMap, ZeroCopy: true, Snapshots: true, WriteCopiesShard: true,
			New:        func(expected int) Engine { return newReadMostly(expected, 0) },
			NewSharded: newReadMostly,
		},
		Factory{
			Name: "balanced", Class: ClassMap, ZeroCopy: true,
			New:        func(expected int) Engine { return newBalanced(expected, 0) },
			NewSharded: newBalanced,
		},
		Factory{Name: "syncmap", Class: ClassMap, New: newSyncMap},
		Factory{Name: "rwmutexmap", Class: ClassMap, New: newRWMutexMap},
	)
	out = append(out, kinds...)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Classes returns every class [All] contains, ordered by name.
//
// A cell uses it to run one class at a time, and a table uses it to keep the
// engines that are ranked together in one block.
func Classes() []string {
	seen := map[string]bool{}
	out := []string{}
	for _, f := range All() {
		if !seen[f.Class] {
			seen[f.Class] = true
			out = append(out, f.Class)
		}
	}
	sort.Strings(out)
	return out
}

// OfClass returns the engines in one class, ordered by name.
//
// An empty class means every engine, so that a caller who does not care about
// classes writes no special case.
func OfClass(class string) []Factory {
	all := All()
	if class == "" {
		return all
	}
	out := make([]Factory, 0, len(all))
	for _, f := range all {
		if f.Class == class {
			out = append(out, f)
		}
	}
	return out
}

// Lookup returns the factory with the given name.
func Lookup(name string) (Factory, bool) {
	for _, f := range All() {
		if f.Name == name {
			return f, true
		}
	}
	return Factory{}, false
}

// storeEngine adapts an iqkvs store.
//
// The notes travel with the instance rather than with the factory because a
// cell holds the engine and not the factory that made it, and a table that
// printed a number without the note beside it would be inviting exactly the
// comparison the note exists to qualify.
//
// Beyond [Engine] it offers what the layout cells ask for by assertion, each
// a thin door onto the store's own method with the context and the error
// folded away, the way Get and Set already are:
//
//	Stats() iqkvs.Stats                          the store's own accounting
//	View(key, fn) bool                           the borrowed read, checked
//	ViewValue(key, fn) bool                      the borrowed read, unchecked
//	GetString(key) (string, bool)                the aliasing read
//	SetBatch(items []iqkvs.SetItem)              the atomic batch write
//	Pin() (release func(), ok bool)              a snapshot held until released
//
// The store's optional interfaces are resolved once when the engine is built
// and not on every call, because View and its two companions are what a read
// cell times, and a type assertion inside the timed loop would be measured as
// part of the read.
type storeEngine struct {
	name  string
	store iqkvs.ManagedStore
	ctx   context.Context
	notes []string

	stats   iqkvs.Statser
	viewer  iqkvs.Viewer
	strings iqkvs.ImmutableReader
	batch   iqkvs.AtomicBatcher
	values  interface {
		ViewValue(key string, fn func([]byte) error) (bool, error)
	}
	// snapshot is the read-mostly front end's snapshot, and nil on a store
	// served through the balanced one, which has none.
	snapshot func() *memory.Snapshot
}

// wire resolves the store's optional interfaces into the engine's fields and
// returns the engine, so that a constructor can build and wire in one
// expression. Every store engine is built through it.
func (e *storeEngine) wire() *storeEngine {
	features := iqkvs.FeaturesOf(e.store)
	e.stats, _ = features.Statser()
	e.viewer, _ = features.Viewer()
	e.strings, _ = features.ImmutableReader()
	e.batch, _ = features.AtomicBatcher()
	e.values, _ = e.store.(interface {
		ViewValue(key string, fn func([]byte) error) (bool, error)
	})
	return e
}

func (e *storeEngine) Name() string { return e.name }

func (e *storeEngine) Get(key string) ([]byte, bool) {
	v, found, err := e.store.Get(e.ctx, key)
	if err != nil {
		panic(err)
	}
	return v, found
}

func (e *storeEngine) Set(key string, value []byte) {
	if err := e.store.Set(e.ctx, key, value); err != nil {
		panic(err)
	}
}

func (e *storeEngine) Delete(key string) {
	if err := e.store.Delete(e.ctx, key); err != nil {
		panic(err)
	}
}

func (e *storeEngine) Len() int {
	sz, ok := iqkvs.FeaturesOf(e.store).Sizer()
	if !ok {
		return -1
	}
	n, err := sz.Len(e.ctx)
	if err != nil {
		return -1
	}
	return int(n)
}

func (e *storeEngine) Close() { _ = e.store.Close() }

func (e *storeEngine) Notes() []string { return e.notes }

// Stats returns the store's own accounting. Every memory store has it; the
// zero value comes back from one that does not, and a cell that reads a field
// of it knows from the field's own documentation whether zero means none or
// not counted.
func (e *storeEngine) Stats() iqkvs.Stats {
	if e.stats == nil {
		return iqkvs.Stats{}
	}
	return e.stats.Stats()
}

// View calls fn with the value borrowed for the duration of the call, through
// the store's checked read, and reports whether the key was found. A store
// without the borrowed read panics rather than answering false, because a
// cell that reached here was told by [Factory.ZeroCopy] that it could.
func (e *storeEngine) View(key string, fn func([]byte) error) bool {
	found, err := e.viewer.View(e.ctx, key, fn)
	if err != nil {
		panic(err)
	}
	return found
}

// ViewValue is [storeEngine.View] through the store's context-free read, which
// skips the context check the checked read makes and is the cheaper of the
// two by exactly that.
func (e *storeEngine) ViewValue(key string, fn func([]byte) error) bool {
	found, err := e.values.ViewValue(key, fn)
	if err != nil {
		panic(err)
	}
	return found
}

// GetString returns the value as a string that may alias the store's memory,
// which is the read that carries the retention hazard the library documents.
func (e *storeEngine) GetString(key string) (string, bool) {
	v, found, err := e.strings.GetString(e.ctx, key)
	if err != nil {
		panic(err)
	}
	return v, found
}

// SetBatch writes every item through the store's atomic batch, or none.
//
// It is the atomic batch and not the ordinary one on purpose. On a
// copy-on-write engine the ordinary batch applies its items one write at a
// time, cloning a shard for each, and buys nothing; the atomic batch locks
// the shards it touches and clones each of them once however many items land
// in it, which is what makes a population linear in the key count rather than
// quadratic in a shard's occupancy. What the atomic batch costs beside that
// is its plan: the store compares every item against every earlier item of
// the same batch, so a batch costs the square of its length, and a caller
// populating a large store sizes its batches with both costs in view.
func (e *storeEngine) SetBatch(items []iqkvs.SetItem) {
	if err := e.batch.AtomicSetMany(e.ctx, items); err != nil {
		panic(err)
	}
}

// Pin takes a snapshot of the store and returns the function that releases
// it. What the snapshot holds until then is the engine's to decide, and
// [Factory.Snapshots] says what the two kinds are: a capture of the
// generations then current, kept alive across every later write, or a clone
// of them that holds nothing a writer wants back. It reports false on a store
// served through the balanced front end, which has no snapshot;
// [Factory.Snapshots] says in advance which is which.
func (e *storeEngine) Pin() (release func(), ok bool) {
	if e.snapshot == nil {
		return nil, false
	}
	sn := e.snapshot()
	if sn == nil {
		return nil, false
	}
	return sn.Release, true
}

// newReadMostly and newBalanced build the two defaults. A shard count of zero
// leaves the store's own default, which is what [Factory.New] passes.
func newReadMostly(expected, shards int) Engine {
	rm := memory.NewReadMostly(memory.Config{ExpectedEntries: expected, Shards: shards})
	e := &storeEngine{
		name:     "readmostly",
		ctx:      context.Background(),
		store:    rm,
		snapshot: rm.Snapshot,
		notes: []string{
			"The shipped read-mostly store, which is the sharded copy-on-write table reached through the constructor a caller of the library uses, so it carries the store around the table where a bare structure does not.",
			"A write replaces a shard, so its write cost grows with the number of entries in a shard and a cell with more keys per shard is not measuring the same write.",
		},
	}
	return e.wire()
}

func newBalanced(expected, shards int) Engine {
	e := &storeEngine{
		name:  "balanced",
		ctx:   context.Background(),
		store: memory.NewBalanced(memory.Config{ExpectedEntries: expected, Shards: shards}),
		notes: []string{
			"The shipped balanced store, which is the striped table under read-write mutexes reached through the constructor a caller of the library uses.",
			"Every read takes a read lock, which is a write to a shared cache line, so it is expected to lose to the copy-on-write engines as the core count rises rather than as the load does.",
		},
	}
	return e.wire()
}

// syncMapEngine is the standard library's concurrent map.
//
// It is the read path every engine here has to beat, and it is the honest
// baseline: it is in the standard library, it is what most people reach for,
// and it has no expiry, no capabilities and no descriptor.
type syncMapEngine struct{ m sync.Map }

func newSyncMap(int) Engine { return &syncMapEngine{} }

func (e *syncMapEngine) Name() string { return "syncmap" }

func (e *syncMapEngine) Get(key string) ([]byte, bool) {
	v, ok := e.m.Load(key)
	if !ok {
		return nil, false
	}
	return v.([]byte), true
}

func (e *syncMapEngine) Set(key string, value []byte) { e.m.Store(key, value) }
func (e *syncMapEngine) Delete(key string)            { e.m.Delete(key) }

func (e *syncMapEngine) Len() int {
	n := 0
	e.m.Range(func(any, any) bool { n++; return true })
	return n
}

func (e *syncMapEngine) Close() {}

func (e *syncMapEngine) Notes() []string {
	return []string{
		"sync.Map stores the caller's slice rather than a copy, so its reads do not pay for the copy the iqkvs engines make.",
		"It has no expiry, no versions and no capability reporting.",
	}
}

// rwMutexMapEngine is a plain map behind a read-write mutex.
//
// It is what a reader would write themselves before reaching for a library,
// and it is the comparison that decides whether a library is worth having.
type rwMutexMapEngine struct {
	mu sync.RWMutex
	m  map[string][]byte
}

func newRWMutexMap(expected int) Engine {
	return &rwMutexMapEngine{m: make(map[string][]byte, expected)}
}

func (e *rwMutexMapEngine) Name() string { return "rwmutexmap" }

func (e *rwMutexMapEngine) Get(key string) ([]byte, bool) {
	e.mu.RLock()
	v, ok := e.m[key]
	e.mu.RUnlock()
	return v, ok
}

func (e *rwMutexMapEngine) Set(key string, value []byte) {
	e.mu.Lock()
	e.m[key] = value
	e.mu.Unlock()
}

func (e *rwMutexMapEngine) Delete(key string) {
	e.mu.Lock()
	delete(e.m, key)
	e.mu.Unlock()
}

func (e *rwMutexMapEngine) Len() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.m)
}

func (e *rwMutexMapEngine) Close() {}

func (e *rwMutexMapEngine) Notes() []string {
	return []string{
		"A map under a read-write mutex stores the caller's slice rather than a copy, so its reads do not pay for the copy the iqkvs engines make.",
		"Every reader takes the same lock, so it is expected to fall behind under parallelism rather than under load.",
	}
}

// candidates returns one factory per bake-off engine kind.
//
// It is a function that builds the list rather than a package-level table,
// which is the same rule [memory.EngineKinds] follows and for the same reason:
// a slice returned once and shared is mutable global state whatever the
// intention. Each note is the kind's own documented cost, restated in terms of
// what it does to a comparison, because a reader looking at a table has the
// numbers and not the kind's doc comment.
func candidates() []Factory {
	out := make([]Factory, 0, 14)
	add := func(kind memory.EngineKind, class string, notes ...string) {
		out = append(out, newFactory(kind, class, notes))
	}

	add(memory.EngineCOWSingle, ClassMap,
		"One unsharded copy-on-write map: a write copies every entry in the store, so its write cost grows with the key count where every sharded engine's does not, and a cell with more keys is not measuring the same write.",
		"One mutex serialises every writer, so its parallel numbers are bounded by that whatever the write is.")
	add(memory.EngineDirSwiss, ClassMap,
		"A write clones one segment, so its write cost is bounded by the segment rather than by the store, but the directory clone grows with the store until it is what the write costs.",
		"A directory doubling rehashes every key in the shard, so its write latency has a tail no per-operation mean shows.")
	add(memory.EngineDirMap, ClassMap,
		"The same directory as mem-dirswiss with Go maps as the segments, so the pair is only meaningful read against each other: the difference between them is the segment and nothing else.",
		"A Go map grows itself incrementally, so this one has no rebuild spike where mem-dirswiss has one.")
	add(memory.EngineHAMT, ClassMap,
		"A read makes a dependent load per trie level where a flat table makes one probe, so its read numbers are a different shape rather than a slower version of the same one.",
		"It does not shard, so writers serialise on one mutex, and it allocates on every write where the copying engines allocate once per shard clone.")
	add(memory.EngineFreeze, ClassMap,
		"Writes land in an overlay and the shard is rebuilt once per overlay limit, so a write's cost depends on where in that cycle it fell and only a long run averages it out.",
		"A deletion of a frozen key writes a tombstone and frees nothing, so its memory figures in a delete or churn cell are not comparable with an engine that reclaims.")
	add(memory.EngineDelta, ClassMap,
		"A miss must examine every delta layer before the base answers, so a chain of length k costs k+1 lookups and its miss cells are not comparable with a flat table's.",
		"Every superseded value stays alive until the chain collapses, so its memory figures move with the collapse rather than with the live set.")
	add(memory.EngineCOWRCU, ClassMap,
		"A read announces itself on the shard's state word with a compare-and-swap and leaves with an atomic add, so unlike the other copy-on-write engines its reads write to shared memory and its parallel numbers are the point of it.",
		"It recycles three generations per shard, so it allocates nothing per publication once a shard has published three times, and a short cell measures the warm-up instead.")
	add(memory.EngineRMK, ClassMap,
		"A value is resolved out of an arena rather than read from the record, so its read cost includes an indirection the other engines do not have.",
		"The arena is append-only and reclaims nothing until a compaction, so its memory figures step at a compaction rather than tracking the live set, and it refuses a value over sixteen megabytes.")
	add(memory.EngineSyncMap, ClassMap,
		"The standard library's sync.Map behind the full store, which is what separates it from the raw \"syncmap\" adapter: this one copies the value, checks the context and carries expiry, and the difference between the two columns is what the store costs.",
		"Every mutation is serialised by one mutex, and it has no snapshot, so it is built through the balanced front end however read-dominated the cell is.")
	add(memory.EngineMutexMap, ClassMap,
		"Sharded maps under plain mutexes, which is mem-swisslock's and the balanced engine's control: two goroutines reading different keys in one shard serialise here where a read-write mutex lets them overlap, so its read scaling is bounded by the shard count rather than the core count.",
		"It has no snapshot, so it is built through the balanced front end.")
	add(memory.EngineSwissLock, ClassMap,
		"Open-addressed tables under read-write mutexes: it is the balanced engine with the Go map replaced, so the pair measures the table and nothing else, and reading either against a copy-on-write engine measures something else entirely.",
		"It keeps a lower load factor than a Go map and rehashes every entry it migrates, so its memory per entry and its growth spikes are its own.")
	add(memory.EngineCLHT, ClassMap,
		"The lock is in the bucket rather than the shard, so the configured shard count does not decide its write concurrency: a cell that varies shards is not varying anything here.",
		"Its write concurrency grows with the store rather than being chosen in advance, so a small key set understates it.")
	add(memory.EngineSeqLock, ClassMap,
		"A read takes no lock but retries when it meets a write in progress and falls back to the shard's read lock after four attempts, so its read cost depends on the write rate in the same shard rather than on the read alone.",
		"A write costs three atomic stores and two counter increments against one map assignment, and the collector traces three pointers per entry against a map's two.")
	add(memory.EngineBounded, ClassEvicting,
		"It may discard an entry nobody deleted, so it is ranked separately from every other engine here: a read that misses may be reading a key the cell wrote and the cache dropped, and no map above can do that.",
		"Its throughput is a function of the capacity it is given, so it can be made to beat any map here by being given a capacity too small to be useful. These cells give it three times their key count and the s3fifo policy, which is more than any of them writes, so what is measured is the table and the bookkeeping every write pays for, not which key a policy chooses.",
		"The bound is divided evenly across the shards, so a store well under its nominal bound can still evict from the shard a key set happens to favour.")

	return out
}

// maxPopulationFor returns the largest key set a kind may be populated with.
//
// It is a switch rather than a field on every candidate because only one kind
// needs it, and a limit repeated as a zero on thirteen lines invites somebody
// to fill one in without measuring what they are claiming.
func maxPopulationFor(kind memory.EngineKind) int {
	if kind == memory.EngineCOWSingle {
		return 20_000
	}
	return 0
}

// writeCopiesShardFor reports whether a single write on a kind copies the
// shard it lands in, which is [Factory.WriteCopiesShard] for the candidates.
//
// It is a switch for the reason [maxPopulationFor] is: two kinds have the
// property, and a flag repeated as false on twelve lines invites somebody to
// flip one without checking what the write does. The two are the unsharded
// copy-on-write map, whose one shard is the store, and the recycling
// copy-on-write map, whose write clones the shard into the next ring slot;
// the shipped read-mostly store is the third and is flagged where it is
// registered. The directory kinds clone a segment and not the shard, the
// frozen kind copies an overlay bounded by its limit, the delta kind appends
// a layer, and the trie copies a path, so none of them is here.
func writeCopiesShardFor(kind memory.EngineKind) bool {
	return kind == memory.EngineCOWSingle || kind == memory.EngineCOWRCU
}

// clhtMinStripes is the floor of the cache-line table's accounting stripes,
// restated from memory/internal/clht's minStripes for the reason
// [Factory.ShardsReachTheWritesAbove] gives: the development module cannot
// import that package, and the store reports its sweep partitions and not
// its stripes.
const clhtMinStripes = 64

// shardsReachTheWritesAboveFor returns the count above which the shard count
// reaches a kind's writes on a table that otherwise hands the count to its
// sweeper alone, which is the cache-line table's stripe floor on that kind
// and zero on every other, because every other kind either takes the count
// to its locks at every count or drops it at every count.
func shardsReachTheWritesAboveFor(kind memory.EngineKind) int {
	if kind == memory.EngineCLHT {
		return clhtMinStripes
	}
	return 0
}

// newFactory builds the factory for one engine kind.
//
// It is a function rather than a literal inside the loop because the closure
// has to capture this kind and this name, and a closure written in the loop
// body over shared variables is the classic way to register fourteen factories
// that all build the last one.
//
// Which front end serves the kind is decided here, once, and comes from
// [memory.Config.Validate] rather than from a list. A table without a snapshot
// cannot serve a read-mostly store, and the memory package already knows which
// those are: restating it here would be a second copy of the same reasoning,
// which is how a list like this comes to disagree with the package it
// describes. The answer is what [Factory.Snapshots] reports and what the
// constructor builds through, so the two cannot differ.
//
// Whether the shard count reaches the kind's table is decided here as well,
// and it is the one property of a kind this file states from the table's own
// configuration rather than from the memory package's validation, because the
// memory package accepts the field for every kind and two of its tables say
// in their own configuration that they ignore it: the unsharded copy-on-write
// map and the trie, each of which reports one partition. Those two get no
// sharded constructor, for the reason [Factory.NewSharded] gives.
func newFactory(kind memory.EngineKind, class string, notes []string) Factory {
	name := candidatePrefix + kind.String()
	readMostly := class != ClassEvicting && memory.Config{Engine: kind}.Validate(memory.EngineCOW) == nil
	f := Factory{
		Name:          name,
		Class:         class,
		MaxPopulation: maxPopulationFor(kind),
		// memory/internal/syncmaptable's own doc: Shards is accepted and
		// ignored, Shards reports one, and ExpectedEntries is accepted and
		// ignored because sync.Map cannot be presized.
		IgnoresShards:          kind == memory.EngineSyncMap,
		IgnoresExpectedEntries: kind == memory.EngineSyncMap,
		// memory/internal/clht's Config.Shards doc: it is not the write
		// concurrency; all it decides is how finely the sweeper can reclaim.
		// Its constructor then sizes the accounting stripes as the larger of
		// the count and its floor, so above the floor the count decides the
		// stripes, which is what the second field says.
		ShardsPartitionOnlyTheSweeper: kind == memory.EngineCLHT,
		ShardsReachTheWritesAbove:     shardsReachTheWritesAboveFor(kind),
		WriteCopiesShard:              writeCopiesShardFor(kind),
		RecyclesGenerations:           kind == memory.EngineCOWRCU,
		ZeroCopy:                      true,
		Snapshots:                     readMostly,
		New: func(expected int) Engine {
			return newCandidate(name, kind, class, expected, 0, readMostly, notes)
		},
	}
	if kind != memory.EngineCOWSingle && kind != memory.EngineHAMT {
		f.NewSharded = func(expected, shards int) Engine {
			return newCandidate(name, kind, class, expected, shards, readMostly, notes)
		}
	}
	return f
}

// newCandidate builds the store for one engine kind, through the front end
// [newFactory] chose for it. A shard count of zero leaves the store's default.
func newCandidate(name string, kind memory.EngineKind, class string, expected, shards int, readMostly bool, notes []string) Engine {
	cfg := memory.Config{ExpectedEntries: expected, Shards: shards, Engine: kind}
	if class == ClassEvicting {
		cfg.Eviction = evictionPolicy
		cfg.MaxEntries = int64(evictionHeadroom * max(expected, 1))
	}

	e := &storeEngine{name: name, ctx: context.Background(), notes: notes}
	switch {
	case readMostly:
		rm := memory.NewReadMostly(cfg)
		e.store, e.snapshot = rm, rm.Snapshot
	default:
		e.store = memory.NewBalanced(cfg)
	}
	return e.wire()
}

// InlineValueLen is the length of the value the generic inline engine holds:
// its value type is an array of this many bytes, fixed when the store is
// built, because a value held inline has to have one size the compiler knows.
//
// It is the value length the layout cells use, so that the engine can serve
// them; a cell that wrote a value of any other length would be refused by
// name, and the layout cells hold their value length to this constant so that
// none does.
const InlineValueLen = 64

// Generic returns the factories over the generic package's stores, which are
// the one place the value storage layout's inline-value layout exists: a value of a fixed
// pointer-free type is copied into the map's own slot on the way in and out,
// so an entry costs the key's pointer and nothing else for the value.
//
// They are apart from [All] rather than in it because a value type fixed at
// construction holds one value length, and the ratio sweeps vary theirs; a
// factory there is built once for every cell, and one that refused most of
// them would be a column of skips. The layout cells run one value length, and
// they are where a generic row belongs, because what the store is measured
// for there, bytes and pointers per entry, the copying read and what churn
// leaves, is what its layout changes. The statistics cell builds the generic
// stores itself, over a byte-slice value, under names of its own; the store
// here holds its value inline, which is what the record names for the package,
// and its name says so.
//
// One factory rather than two, through the balanced front end. The read-mostly
// front end's write copies a shard of inline values, which is the length of a
// key plus [InlineValueLen] per entry rather than two words, and the generic
// store has no batch to populate through, so a population there is a
// sequence of single writes each copying a shard of values that size, the
// square of a shard's occupancy in those bytes; the balanced front end writes
// in place, so its population is one write per key. The layout cells populate
// under a setup guard, and the second shape is the one they can populate at
// their key count. Its row reads against the shipped balanced store, which is
// the same front end holding a string, so that the difference between the
// two is the layout and nothing else. The shard count reaches it as it
// reaches the byte store, through the memory configuration the generic one
// carries.
func Generic() []Factory {
	return []Factory{{
		Name:       "generic-inline",
		Class:      ClassMap,
		New:        func(expected int) Engine { return newGenericInline(expected, 0) },
		NewSharded: newGenericInline,
	}}
}

// genericInlineEngine adapts the generic store holding an inline array value.
type genericInlineEngine struct {
	store *generic.Balanced[string, [InlineValueLen]byte]
}

func newGenericInline(expected, shards int) Engine {
	return &genericInlineEngine{
		store: generic.NewBalanced[string, [InlineValueLen]byte](generic.Config[[InlineValueLen]byte]{
			Memory: memory.Config{ExpectedEntries: expected, Shards: shards},
		}),
	}
}

func (e *genericInlineEngine) Name() string { return "generic-inline" }

// Get returns a copy of the value, as every store engine does. The array
// comes back by value and is moved to the heap to be returned as a slice,
// which is the one allocation the copying read costs on every engine here.
func (e *genericInlineEngine) Get(key string) ([]byte, bool) {
	v, ok := e.store.Get(key)
	if !ok {
		return nil, false
	}
	return v[:], true
}

// Set copies the value into the array the store holds. A value of any other
// length is refused by name rather than truncated or padded, because a cell
// that wrote one would be measuring a store holding something other than what
// the cell wrote.
func (e *genericInlineEngine) Set(key string, value []byte) {
	if len(value) != InlineValueLen {
		panic(fmt.Sprintf("generic-inline holds values of exactly %d bytes and was given one of %d", InlineValueLen, len(value)))
	}
	var v [InlineValueLen]byte
	copy(v[:], value)
	if err := e.store.Set(key, v); err != nil {
		panic(err)
	}
}

func (e *genericInlineEngine) Delete(key string) { e.store.Delete(key) }

func (e *genericInlineEngine) Len() int { return int(e.store.Len()) }

func (e *genericInlineEngine) Close() { _ = e.store.Close() }

// Stats returns the store's own accounting, of which the layout cells read
// the pointers per entry it claims, to set beside what the collector scanned.
func (e *genericInlineEngine) Stats() iqkvs.Stats { return e.store.Stats() }

func (e *genericInlineEngine) Notes() []string {
	return []string{
		"The generic package's balanced store holding a fixed-size array value inline in the map's slot, which is the value storage layout's inline layout: the value adds no pointer, and the collector still scans the slot up to the key's pointer, so the scanned words per entry are the slot's and not the value's.",
		"A read copies the array out by value and a write copies it in, so its reads and writes are comparable with the byte engines' copying paths and it has no zero-copy read to compare.",
		"Its value length is fixed at construction, so it serves the layout cells alone and is not among the engines the ratio sweeps rank.",
	}
}
