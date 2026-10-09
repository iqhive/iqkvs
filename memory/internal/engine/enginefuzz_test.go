package engine_test

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/clht"
	"github.com/iqhive/iqkvs/memory/internal/cow"
	"github.com/iqhive/iqkvs/memory/internal/cowrcu"
	"github.com/iqhive/iqkvs/memory/internal/cowsingle"
	"github.com/iqhive/iqkvs/memory/internal/delta"
	"github.com/iqhive/iqkvs/memory/internal/dir"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
	"github.com/iqhive/iqkvs/memory/internal/hamt"
	"github.com/iqhive/iqkvs/memory/internal/mutexmap"
	"github.com/iqhive/iqkvs/memory/internal/pages"
	"github.com/iqhive/iqkvs/memory/internal/rmk"
	"github.com/iqhive/iqkvs/memory/internal/seqlock"
	"github.com/iqhive/iqkvs/memory/internal/striped"
	"github.com/iqhive/iqkvs/memory/internal/swisslock"
	"github.com/iqhive/iqkvs/memory/internal/syncmaptable"
)

// This file is the differential fuzz campaign at the table seam.
//
// Every candidate the phase built sits behind [engine.Engine], and every one of
// them is checked here against a reference model that is a Go map and knows
// nothing about any table. What is compared is not only the value a read hands
// back: it is the whole of what the front end can observe, because that is
// where the defects were. The last checkpoint found four corruptions that every
// unit test passed, and the two that mattered most were reachable only through
// a batch, so a target that drove single writes alone would have found neither.
//
// Four things are compared after every operation, and the second and third are
// the ones a unit test written by the author of a table tends not to ask for.
//
// The result, which is what a caller sees. The accounting, which is Len and
// Bytes, and which follows what is physically held rather than what an
// operation can see: an entry whose deadline has passed and which no sweep has
// reached is invisible and is still occupying its slot and still holding its
// key and its value. An engine whose Bytes disagreed with what it held was the
// defect that appeared in seven tables at once, which is why it is asserted
// here rather than left to each table's own tests. The traits, because a table
// that claims an order or a snapshot is held to it. And the events, because the
// order a subscriber sees changes in cannot be recovered once the lock is gone,
// so a table that publishes the wrong thing, or publishes nothing, is a defect
// no read can expose.
//
// Time is the program's, never the wall clock's: the seam takes the instant as
// a parameter, so expiry here is exact and a corpus entry that found an expiry
// defect reproduces it.

// The tables, each against the model. One target per table rather than one
// target with the table chosen by a byte, so that a crash names the table and
// so that each keeps its own corpus: an input that is interesting for the
// copy-on-write table's republication is usually dull for the bucket-locked
// one, and a shared corpus spends most of its budget proving that.

func FuzzCOWAgainstModel(f *testing.F)       { fuzzEngine(f, engineUnderTest{build: buildCOW}) }
func FuzzStripedAgainstModel(f *testing.F)   { fuzzEngine(f, engineUnderTest{build: buildStriped}) }
func FuzzCOWSingleAgainstModel(f *testing.F) { fuzzEngine(f, engineUnderTest{build: buildCOWSingle}) }

func FuzzDirSwissAgainstModel(f *testing.F) { fuzzEngine(f, engineUnderTest{build: buildDirSwiss}) }
func FuzzDirMapAgainstModel(f *testing.F)   { fuzzEngine(f, engineUnderTest{build: buildDirMap}) }
func FuzzHAMTAgainstModel(f *testing.F)     { fuzzEngine(f, engineUnderTest{build: buildHAMT}) }
func FuzzFreezeAgainstModel(f *testing.F)   { fuzzEngine(f, engineUnderTest{build: buildFreeze}) }
func FuzzDeltaAgainstModel(f *testing.F)    { fuzzEngine(f, engineUnderTest{build: buildDelta}) }
func FuzzCOWRCUAgainstModel(f *testing.F)   { fuzzEngine(f, engineUnderTest{build: buildCOWRCU}) }
func FuzzRMKAgainstModel(f *testing.F)      { fuzzEngine(f, engineUnderTest{build: buildRMK}) }
func FuzzRMKOrderedAgainstModel(f *testing.F) {
	fuzzEngine(f, engineUnderTest{build: buildRMKOrdered})
}
func FuzzSyncMapAgainstModel(f *testing.F)  { fuzzEngine(f, engineUnderTest{build: buildSyncMap}) }
func FuzzMutexMapAgainstModel(f *testing.F) { fuzzEngine(f, engineUnderTest{build: buildMutexMap}) }

func FuzzSwissLockAgainstModel(f *testing.F) { fuzzEngine(f, engineUnderTest{build: buildSwissLock}) }
func FuzzCLHTAgainstModel(f *testing.F)      { fuzzEngine(f, engineUnderTest{build: buildCLHT}) }
func FuzzSeqLockAgainstModel(f *testing.F)   { fuzzEngine(f, engineUnderTest{build: buildSeqLock}) }
func FuzzBoundedAgainstModel(f *testing.F)   { fuzzEngine(f, engineUnderTest{build: buildBounded}) }

// The bounded table with a capacity below the keyspace, so that almost every
// write evicts.
//
// Which key a policy discards is the policy's own business and the model does
// not predict it, so the comparison is narrower here and [driver.checkState]
// says where: the accounting still has to match what the table physically
// holds, no entry may leave without being reported, and the bound has to hold.
// Those are the three things an evicting table gets wrong, and none of them
// needs the model to know which key went.
func FuzzBoundedUnderEviction(f *testing.F) {
	fuzzEngine(f, engineUnderTest{build: buildBoundedSmall, evicting: true})
}

// The concurrent target, and the only one here that is not deterministic.
//
// Two of the corruptions the last checkpoint found were reachable only through
// a batch, and the one shape a sequential program cannot reach at all is a
// batch that is still in flight when a sweep of the shards it is writing to
// arrives. What is asserted afterwards therefore holds under every interleaving
// rather than under one: the sweeper only removes entries whose deadline has
// passed, so a key the batch wrote with no deadline is still there, and the
// accounting has to agree with the entries whatever order the two goroutines
// ran in. It is worth running under the race detector, which is what the
// campaign's target list asks for.
//
// It needs more than one processor, because at one the batch, the sweep and
// the reader run one after another and a sweep almost never meets a batch in
// flight. go test gives it every processor the machine has; dev/fuzz's runners
// give each worker one processor unless dev/fuzz/targets.txt says otherwise, and
// it says procs=3 for this target, one for each goroutine.
func FuzzEngineBatchMeetsSweep(f *testing.F) {
	for _, seed := range concurrentSeeds() {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, program []byte) {
		runConcurrentProgram(t, program)
	})
}

// The builders. They are functions rather than closures written into each
// target so that the concurrent target can range over all of them, and so that
// a table added to the seam is added here once.
//
// Several are built with a tuning dial at its smallest legal setting rather
// than its default. That is deliberate and it is the difference between a
// target that exercises a table's rebuild and one that never reaches it: a
// program of this length writes tens of entries, and a structure that folds,
// migrates or collapses once per thirty-two writes folds once or not at all at
// the default while it folds constantly at the minimum.

func buildCOW(o tableOptions) engine.Engine {
	return cow.New(cow.Config{Shards: o.shards, Hasher: o.hasher})
}

func buildStriped(o tableOptions) engine.Engine {
	return striped.New(striped.Config{Shards: o.shards, Hasher: o.hasher})
}

func buildCOWSingle(o tableOptions) engine.Engine {
	return cowsingle.New(cowsingle.Config{Shards: o.shards, Hasher: o.hasher})
}

// The smallest segment the directory will take, so that a program of this
// length splits and doubles the directory many times rather than never.
func buildDirSwiss(o tableOptions) engine.Engine {
	return dir.NewSwiss(dir.Config{Shards: o.shards, Hasher: o.hasher, SegmentSize: 2})
}

func buildDirMap(o tableOptions) engine.Engine {
	return dir.New(dir.Config{Shards: o.shards, Hasher: o.hasher, SegmentSize: 2})
}

func buildHAMT(o tableOptions) engine.Engine {
	return hamt.New(hamt.Config{Shards: o.shards, Hasher: o.hasher})
}

// A tiny overlay, so that it fills and is folded into the frozen generation
// repeatedly inside one program. The fold is the part that loses an entry.
func buildFreeze(o tableOptions) engine.Engine {
	return freeze.New(freeze.Config{Shards: o.shards, Hasher: o.hasher, OverlayLimit: 2})
}

// A short chain and a short scan, for the reason the freeze table gets a small
// overlay: the collapse is what goes wrong and the defaults do not reach it.
func buildDelta(o tableOptions) engine.Engine {
	return delta.New(delta.Config{Shards: o.shards, Hasher: o.hasher, MaxChain: 2, MaxScan: 2})
}

func buildCOWRCU(o tableOptions) engine.Engine {
	return cowrcu.New(cowrcu.Config{Shards: o.shards, Hasher: o.hasher})
}

// The smallest page, so that the payload vector and its spine turn over as
// often as the program allows.
func buildRMK(o tableOptions) engine.Engine {
	return rmk.New(rmk.Config{Shards: o.shards, Hasher: o.hasher, PageSize: pages.MinPageSize})
}

// The one table that claims Traits.Ordered, which the driver holds it to after
// every operation rather than only at the end: an order that is right at the
// end and wrong in the middle is still an order a caller ranging over the table
// can see broken.
func buildRMKOrdered(o tableOptions) engine.Engine {
	return rmk.New(rmk.Config{
		Shards: o.shards, Hasher: o.hasher,
		PageSize: pages.MinPageSize, Ordered: true,
	})
}

func buildSyncMap(o tableOptions) engine.Engine {
	return syncmaptable.New(syncmaptable.Config{Shards: o.shards, Hasher: o.hasher})
}

func buildMutexMap(o tableOptions) engine.Engine {
	return mutexmap.New(mutexmap.Config{Shards: o.shards, Hasher: o.hasher})
}

// The smallest migration budget the table permits, so that an incremental
// resize is nearly always in flight when the next operation arrives. A key read
// or written while its bucket is mid-migration is the case this table can lose,
// and the default budget steps straight over it.
func buildSwissLock(o tableOptions) engine.Engine {
	return swisslock.New(swisslock.Config{
		Shards: o.shards, Hasher: o.hasher,
		MigrationBudget: swisslock.MinMigrationBudget,
	})
}

func buildCLHT(o tableOptions) engine.Engine {
	return clht.New(clht.Config{Shards: o.shards, Hasher: o.hasher})
}

func buildSeqLock(o tableOptions) engine.Engine {
	return seqlock.New(seqlock.Config{Shards: o.shards, Hasher: o.hasher})
}

// The bounded table with room to spare: its capacity is far above the keyspace,
// so nothing is evicted and the whole comparison applies to it exactly as it
// does to every other table. The eviction machinery is on every write path
// whether or not it fires, and this is what says it changes nothing when it
// does not.
func buildBounded(o tableOptions) engine.Engine {
	return bounded.New(bounded.Config{
		Shards: o.shards, Hasher: o.hasher,
		MaxEntries: 1 << 20,
		PolicySeed: o.seed,
		OnEvict:    o.onEvict,
	})
}

// A bound below the keyspace, so that almost every write evicts. It is four
// rather than three so that on one shard a batch naming every one of its four
// positions distinctly can still be served, which keeps the capacity refusal a
// case the program reaches sometimes rather than the case it reaches always.
func buildBoundedSmall(o tableOptions) engine.Engine {
	return bounded.New(bounded.Config{
		Shards: o.shards, Hasher: o.hasher,
		MaxEntries: 4,
		PolicySeed: o.seed,
		OnEvict:    o.onEvict,
	})
}

// engineBuilders is every table above, for the concurrent target.
func engineBuilders() []func(tableOptions) engine.Engine {
	return []func(tableOptions) engine.Engine{
		buildCOW, buildStriped, buildCOWSingle, buildDirSwiss, buildDirMap,
		buildHAMT, buildFreeze, buildDelta, buildCOWRCU, buildRMK,
		buildRMKOrdered, buildSyncMap, buildMutexMap, buildSwissLock,
		buildCLHT, buildSeqLock, buildBounded,
	}
}

// tableOptions is what a target's builder is handed. The shard count and the
// hash seed come out of the program, so one corpus entry covers a table locked
// one way and the next covers it locked another.
type tableOptions struct {
	shards  int
	hasher  ihash.Hasher
	seed    uint64
	onEvict func(key string, r engine.Record)
}

// engineUnderTest is one target's table and how much of the model applies to
// it.
type engineUnderTest struct {
	build func(tableOptions) engine.Engine
	// evicting says the table may discard entries the program never deleted,
	// which is true of exactly one configuration here and changes what can be
	// asserted; see [FuzzBoundedUnderEviction].
	evicting bool
}

// errRefused is what a program's update callback fails with. It is a sentinel
// so that a table which invents its own error instead of returning the
// callback's is caught.
var errRefused = errors.New("the program refused this update")

// modelEntry is one entry as the model holds it, which is the physical view:
// an entry whose deadline has passed stays here until something removes it,
// because that is what a table does with it and because the accounting follows
// what is physically there rather than what an operation can see.
type modelEntry struct {
	val string
	exp int64
	// ver is the revision the table assigned, and verKnown says whether it has
	// been observed. A write made inside a batch is visible to that batch's
	// later positions before the table has allocated its revision, so for the
	// span of the batch the revision of such an entry is not knowable and is
	// not compared; see [engine.BatchFunc].
	ver      uint64
	verKnown bool
}

func (e modelEntry) expired(now int64) bool { return e.exp != 0 && now >= e.exp }

// model is the reference. It is a Go map and knows nothing about any table,
// which is the whole of its value: a defect the tables share cannot hide in it.
type model struct{ entries map[string]modelEntry }

func newModel() *model { return &model{entries: make(map[string]modelEntry)} }

func (m *model) clone() *model {
	out := &model{entries: make(map[string]modelEntry, len(m.entries))}
	maps.Copy(out.entries, m.entries)
	return out
}

// view returns the two answers the seam keeps apart: cur and found are what an
// operation can see, and present is whether the slot is physically occupied.
// They differ on exactly one entry, the one whose deadline has passed and which
// no sweep has reached, and that entry is where the corruptions were.
func (m *model) view(key string, now int64) (cur modelEntry, found, present bool) {
	e, present := m.entries[key]
	switch {
	case !present:
		return modelEntry{}, false, false
	case e.expired(now):
		return modelEntry{}, false, true
	default:
		return e, true, true
	}
}

// counts is the accounting: the physical entry count and the bytes of keys and
// of values physically held.
func (m *model) counts() (entries, keyBytes, valBytes int64) {
	for k, e := range m.entries {
		entries++
		keyBytes += int64(len(k))
		valBytes += int64(len(e.val))
	}
	return entries, keyBytes, valBytes
}

// apply moves the model by one decided update. The revision comes from the
// table, because revisions are the table's to allocate.
func (m *model) apply(key string, action engine.Action, rec engine.Record, verKnown bool) {
	switch action {
	case engine.ActionSet:
		m.entries[key] = modelEntry{val: rec.Val, exp: rec.Exp, ver: rec.Ver, verKnown: verKnown}
	case engine.ActionDelete:
		delete(m.entries, key)
	case engine.ActionNone:
	default:
		panic("the program produced an action the seam does not define")
	}
}

// decision is one position's update, already decided by the program rather than
// by the table's state, so that the same decision can be made against the model
// and against the table.
type decision struct {
	key    string
	action engine.Action
	rec    engine.Record
	// fail says this position returns an error instead of its action.
	fail bool
}

// expectation is what a result must say, taken from the model at the instant
// the table's callback ran.
type expectation struct {
	dec         decision
	prev        modelEntry
	prevFound   bool
	prevPresent bool
}

// observedEvent is one publication, or one removal a table reported through a
// reclamation callback.
type observedEvent struct {
	key string
	res engine.Result
}

// driver runs one program against one table and one model.
type driver struct {
	t *testing.T
	e engine.Engine
	m *model

	// now is the program's clock. Time here is a parameter of the seam rather
	// than a reading of the wall clock, so a corpus entry that found an expiry
	// defect reproduces it exactly.
	now int64
	// past is an instant earlier than every deadline the program can produce.
	// Get filters against the instant it is given and nothing else, so reading
	// at this instant reports what the table physically holds, expired entries
	// included, which is how the accounting is checked against the entries
	// themselves rather than against the model's opinion of them.
	past int64

	keys   []string
	values []string

	traits   engine.Traits
	evicting bool
	// stats is the last sample taken, so that the counters a table adds to a
	// snapshot can be required to go one way. They are counts of things that
	// have happened, and a count that goes backwards is a counter that wrapped
	// or was reset, which a caller watching one to decide whether their store
	// is the wrong shape would read as the problem going away.
	stats iqkvs.Stats

	// mu guards the two ledgers. A table publishes from inside its own critical
	// section, which is a goroutine the driver does not own.
	mu        sync.Mutex
	events    []observedEvent
	evictions []observedEvent
}

// fuzzKeys is the keyspace: small, so that collisions and overwrites of one key
// happen constantly rather than by luck, and made of the boundaries the format
// imposes rather than of pleasant names.
//
// The empty key is here because the seam permits it and only the front end
// refuses it, so a table that special-cases the empty string breaks here and
// nowhere else. The last two are [iqkvs.MaxPortableKeyBytes] long and differ in
// their final byte, which is where a comparison that stops early and a hash
// that reads a word at a time both go wrong, and they are what an ordered
// table's bytewise promise is hardest against. The rest are short, because a
// short key is what collides in a bucket and what a table inlines.
func fuzzKeys() []string {
	return []string{
		"",
		"a",
		"b",
		"ab",
		"\x00",
		"\xff\xfe",
		strings.Repeat("k", 250),
		strings.Repeat("k", 249) + "l",
	}
}

// fuzzValues spans the empty value, the one-byte value, a value that is a
// counter's encoding, and values either side of the sizes a table is likely to
// have chosen an inline representation for.
//
// The longest is 255 bytes, which is as far as one length byte reaches. What
// happens on the other side of that boundary is the image format's question
// rather than the seam's, because the seam holds a value as a Go string and
// encodes no length at all, and the image format has its own targets.
func fuzzValues() []string {
	return []string{"", "v", "0", "0123456789", strings.Repeat("x", 64), strings.Repeat("y", 255)}
}

// programReader hands out the program's bytes, and zeros once it is exhausted,
// so that a truncated program is a shorter program rather than a rejected one.
type programReader struct {
	b []byte
	i int
}

func (p *programReader) next() byte {
	if p.i >= len(p.b) {
		p.i = len(p.b) + 1
		return 0
	}
	c := p.b[p.i]
	p.i++
	return c
}

func (p *programReader) done() bool { return p.i >= len(p.b) }

// The operations a program is made of. They are small and contiguous so that a
// random byte string is mostly a valid program rather than a rejected one.
const (
	opGet = iota
	opSet
	opDelete
	opNone
	opFail
	opBatch
	opAtomicBatch
	opFailingBatch
	opAdvance
	opSweepShard
	opSweepAll
	opExpireKeys
	opRange
	opClear
	opFence
	opSnapshot
	opStats
	opCount
)

// fuzzEngine is the body of every target above.
func fuzzEngine(f *testing.F, under engineUnderTest) {
	for _, seed := range engineFuzzSeeds() {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, program []byte) {
		runEngineProgram(t, under, program)
	})
}

// runEngineProgram builds the table the program asks for and runs the program
// against it and against the model, comparing after every operation.
//
// Comparing after each operation rather than at the end matters here more than
// it usually does: the first divergence is the defect and everything after it
// is that defect's wake, and a table that has lost an entry goes on producing
// plausible answers for a long time.
func runEngineProgram(t *testing.T, under engineUnderTest, program []byte) {
	p := &programReader{b: program}

	// The first three bytes are the table's shape rather than an operation, so
	// that one corpus entry covers a table locked one way and a mutation of it
	// covers the same sequence locked another. The hash seed is fixed by the
	// program rather than drawn at random, because a table's shard placement
	// follows the hash and a crasher found under a seed nobody recorded does
	// not reproduce.
	shards := []int{1, 2, 8}[int(p.next())%3]
	seed := uint64(p.next())
	base := int64(int8(p.next())) * 100

	d := &driver{
		t:        t,
		m:        newModel(),
		now:      base,
		past:     base - 1,
		keys:     fuzzKeys(),
		values:   fuzzValues(),
		evicting: under.evicting,
	}
	d.e = under.build(tableOptions{
		shards:  shards,
		hasher:  ihash.NewWyHashSeeded(seed),
		seed:    seed,
		onEvict: func(key string, r engine.Record) { d.record(&d.evictions, key, r) },
	})
	defer d.e.Close()

	d.e.SetChangeHook(func(key string, res engine.Result) {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.events = append(d.events, observedEvent{key: key, res: res})
	})
	d.traits = d.e.Traits()
	d.checkState("on the empty table")

	// Bounded, because a fuzz iteration that runs for a long time explores one
	// sequence deeply instead of many sequences at all, and the defects here
	// are shapes rather than depths.
	const maxOps = 96
	for ops := 0; !p.done() && ops < maxOps; ops++ {
		d.step(p)
	}
}

func (d *driver) record(dst *[]observedEvent, key string, r engine.Record) {
	d.mu.Lock()
	defer d.mu.Unlock()
	*dst = append(*dst, observedEvent{key: key, res: engine.Result{Action: engine.ActionDelete, Prev: r}})
}

// takeEvents removes and returns everything the table published since the last
// call.
func (d *driver) takeEvents() []observedEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.events
	d.events = nil
	return out
}

func (d *driver) takeEvictions() []observedEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.evictions
	d.evictions = nil
	return out
}

// dropEvicted removes from a model every key the table has announced a removal
// of since position from in the ledger, and returns the position to resume at.
//
// It is what keeps a batch's own running model honest while the batch is still
// running. A table that evicts makes room for a position as it applies that
// position, so a plain batch is a sequence of updates each of which may discard
// a key an earlier position of the same batch wrote, and a later position asked
// about such a key has to be told it has gone. Reconciling only after the
// operation, which is what every other divergence here needs, would compare a
// callback against a model that was already stale at the moment it ran.
//
// The removals are read rather than taken, because they are still owed to
// [driver.checkState], which is where the table is held to announcing
// everything that left it and to accounting for it.
func (d *driver) dropEvicted(m *model, from int) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ev := range d.evictions[from:] {
		delete(m.entries, ev.key)
	}
	return len(d.evictions)
}

// evictionsSoFar is the position in the removal ledger that a batch starts
// from, so that what it reconciles against is what happened inside it.
func (d *driver) evictionsSoFar() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.evictions)
}

func (d *driver) key(p *programReader) string   { return d.keys[int(p.next())%len(d.keys)] }
func (d *driver) value(p *programReader) string { return d.values[int(p.next())%len(d.values)] }

// decide reads one position's update out of the program.
func (d *driver) decide(p *programReader, action engine.Action) decision {
	dec := decision{key: d.key(p), action: action}
	if action == engine.ActionSet {
		dec.rec.Val = d.value(p)
		// Zero means an entry that never expires, which is the common case and
		// is therefore the one a byte of zero produces. Everything else is a
		// deadline a short way ahead of the program's clock, so that an
		// ordinary advance steps over it.
		if ttl := p.next(); ttl != 0 {
			dec.rec.Exp = d.now + int64(ttl)
		}
	}
	return dec
}

// step runs one operation and then compares everything observable.
func (d *driver) step(p *programReader) {
	switch int(p.next()) % opCount {
	case opGet:
		key := d.key(p)
		// The same entry seen with expiry on and with expiry off. The second
		// read is how an entry that is invisible and still occupying its slot
		// is told apart from one that has gone.
		d.requireGet("Get", key, d.now)
		d.requireGet("Get in the past", key, d.past)
	case opSet:
		d.runUpdate(d.decide(p, engine.ActionSet))
	case opDelete:
		d.runUpdate(d.decide(p, engine.ActionDelete))
	case opNone:
		d.runUpdate(d.decide(p, engine.ActionNone))
	case opFail:
		dec := d.decide(p, engine.ActionSet)
		dec.fail = true
		d.runUpdate(dec)
	case opBatch:
		d.runBatch(p, false, -1)
	case opAtomicBatch:
		d.runBatch(p, true, -1)
	case opFailingBatch:
		// Read before the call rather than inside its argument list, because
		// the order these two bytes are taken in decides what every byte after
		// them means.
		atomicBatch := p.next()%2 == 0
		failAt := int(p.next())
		d.runBatch(p, atomicBatch, failAt)
	case opAdvance:
		// Forwards only. A clock that went backwards would be a program no
		// caller can write, and the disagreement it produced would be the
		// driver's rather than a table's.
		d.now += 1 + int64(p.next())
	case opSweepShard:
		d.runSweepShard(p)
	case opSweepAll:
		d.runSweepAll()
	case opExpireKeys:
		d.runExpireKeys(p)
	case opRange:
		// Both views again, for the reason opGet reads twice.
		d.requireRange("Range", d.now)
		d.requireRange("Range in the past", d.past)
	case opClear:
		d.runClear()
	case opFence:
		d.runFence()
	case opSnapshot:
		d.runSnapshot(p)
	case opStats:
		d.runStats()
	}
	d.checkState("after the operation")
}

// runUpdate drives one single-key update and compares everything it produces.
func (d *driver) runUpdate(dec decision) {
	t := d.t
	var (
		calls int
		want  expectation
	)
	res, err := d.e.Update(d.e.Hash(dec.key), dec.key, d.now,
		func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
			calls++
			want = d.viewOf(d.m, dec)
			d.requireView("an update of", dec.key, cur, found, present, want)
			if dec.fail {
				// A record and an action that must not be applied, so that a
				// table which acts before it looks at the error is caught.
				return engine.Record{Val: "never written"}, engine.ActionSet, errRefused
			}
			return dec.rec, dec.action, nil
		})
	if d.refusedForRoom("an update", []string{dec.key}, err) {
		return
	}
	if calls != 1 {
		t.Fatalf("the update of %q decided %d times, want once", dec.key, calls)
	}
	if dec.fail {
		if !errors.Is(err, errRefused) {
			t.Fatalf("an update whose callback failed returned %v, which does not wrap the "+
				"callback's own error", err)
		}
		d.requireNoEvents("an update that failed")
		return
	}
	if err != nil {
		t.Fatalf("the update of %q was refused: %v", dec.key, err)
	}
	d.requireResult("the update of", dec.key, want, res)
	d.requireRevision(dec.key, dec.action, res)
	d.m.apply(dec.key, dec.action, res.Next, true)
	d.requireEvents("an update", changeEvents([]decision{dec}, []engine.Result{res}))
}

// runBatch drives one batch. Repetition of a key inside the batch is made
// common rather than left to chance: it is where two tables gave one slot back
// twice and a third lost a place per repetition, and none of it showed in Len.
func (d *driver) runBatch(p *programReader, atomicBatch bool, failAt int) {
	t := d.t

	n := int(p.next()) % 5
	decs := make([]decision, n)
	for i := range decs {
		// Set twice, so that a batch mostly writes; a batch of deletions and
		// declines reaches very little of a table.
		action := [...]engine.Action{
			engine.ActionSet, engine.ActionSet, engine.ActionDelete, engine.ActionNone,
		}[int(p.next())%4]
		decs[i] = d.decide(p, action)
		if i > 0 && p.next()%2 == 0 {
			decs[i].key = decs[0].key
		}
	}
	switch {
	case n == 0:
		failAt = -1
	case failAt >= 0:
		failAt %= n
	}

	keys := make([]string, n)
	hs := make([]uint64, n)
	for i, dec := range decs {
		keys[i] = dec.key
		hs[i] = d.e.Hash(dec.key)
	}

	// The model as the batch's own earlier positions leave it. A later position
	// has to be told what an earlier one did to the same key, and the revision
	// of such a write is not yet allocated, which is why it is applied here
	// with the revision marked unknown.
	sim := d.m.clone()
	wants := make([]expectation, n)
	decided := 0
	// Where the removal ledger stood before the batch, so that the removals the
	// batch itself causes can be told from the ones it inherited; see
	// [driver.dropEvicted].
	evicted := d.evictionsSoFar()

	results, err := d.e.UpdateMany(hs, keys, d.now,
		func(i int, cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
			if i != decided {
				t.Fatalf("the batch decided position %d when position %d was next: a position has "+
					"to be told what an earlier one did to the same key, which is only possible "+
					"if the positions are decided in order", i, decided)
			}
			decided++
			// Before the view is taken, because a key an earlier position of
			// this batch wrote may have paid for the room a later one needed.
			evicted = d.dropEvicted(sim, evicted)
			wants[i] = d.viewOf(sim, decs[i])
			d.requireView("a batch position on", decs[i].key, cur, found, present, wants[i])
			if i == failAt {
				return engine.Record{Val: "never written"}, engine.ActionSet, errRefused
			}
			sim.apply(decs[i].key, decs[i].action, decs[i].rec, false)
			return decs[i].rec, decs[i].action, nil
		}, atomicBatch)

	if d.refusedForRoom("a batch", keys, err) {
		return
	}
	if failAt >= 0 {
		d.requireRefusedBatch(atomicBatch, failAt, decs, err)
		return
	}
	if err != nil {
		t.Fatalf("the batch was refused: %v", err)
	}
	if decided != n {
		t.Fatalf("the batch decided %d of its %d positions", decided, n)
	}
	if len(results) != n {
		t.Fatalf("the batch returned %d results for %d keys", len(results), n)
	}
	for i := range decs {
		d.requireResult("batch position "+strconv.Itoa(i)+" on", decs[i].key, wants[i], results[i])
		d.requireRevision(decs[i].key, decs[i].action, results[i])
		d.m.apply(decs[i].key, decs[i].action, results[i].Next, true)
	}
	d.requireEvents("a batch", changeEvents(decs, results))
}

// refusedForRoom reports whether the table turned a write away because the room
// was not there, and holds it to what it may have done on the way.
//
// Only an evicting configuration can produce this, and only when one shard's
// share of the bound is smaller than the number of new keys a batch puts in it:
// the bound is divided between the shards, so a table of four entries over four
// shards holds one apiece and a batch naming two keys that hash together needs
// a room that does not exist however much it evicts.
//
// What the table changed on the way is deliberately not asserted against the
// model. The refusal comes after it has tried to make room, so it may have
// reclaimed expired entries first, and a plain batch refused at its third
// position has applied its first two. What is asserted is the one thing that
// would be wrong whatever it did, which is publishing a change to a key the
// write never named, and then the model takes the table's word for what is
// left, exactly as it does after every operation on an evicting table.
func (d *driver) refusedForRoom(what string, keys []string, err error) bool {
	t := d.t
	if err == nil || !errors.Is(err, iqkvs.ErrCapacity) {
		return false
	}
	if !d.evicting {
		t.Fatalf("%s was turned away for want of room by a table configured to hold every entry "+
			"it is given: %v", what, err)
	}
	for _, ev := range d.takeEvents() {
		if !slices.Contains(keys, ev.key) {
			t.Fatalf("%s was turned away for want of room and published a change to %q, which it "+
				"never named", what, ev.key)
		}
	}
	d.adopt(d.probe())
	return true
}

// requireRefusedBatch holds a batch whose position failAt returned an error to
// what the seam promises about it, which is more for an atomic batch than for a
// plain one.
func (d *driver) requireRefusedBatch(atomicBatch bool, failAt int, decs []decision, err error) {
	t := d.t
	if err == nil {
		t.Fatalf("a batch whose position %d returned an error was accepted", failAt)
	}
	if !errors.Is(err, errRefused) {
		t.Fatalf("the batch returned %v, which does not wrap the error its callback returned", err)
	}

	if atomicBatch {
		// Either every update is applied or none is, and a failure part way
		// through leaves the table as it was. So the model does not move, and
		// there was no change to publish.
		d.requireNoEvents("a rejected atomic batch")
		return
	}

	// A plain batch is a sequence of updates, and the seam does not say whether
	// the positions before the failure are applied: a table that applies as it
	// goes keeps them and a table that decides everything first keeps none.
	// Both are legitimate, so what is required is that the outcome is one of
	// the two rather than something in between, and that the publications say
	// which one it was.
	physical := d.probe()
	if d.evicting {
		// Except on a table that may have discarded a key of its own while the
		// batch was running, where neither outcome is what the entries show and
		// the difference is not the table's answer to this question. The
		// removals are still held to being reported and accounted, in
		// [driver.checkState]; this one question is not asked of it.
		d.takeEvents()
		d.adopt(physical)
		return
	}
	prefixes := []int{0}
	if failAt > 0 {
		prefixes = append(prefixes, failAt)
	}
	kept := make([]int, 0, len(prefixes))
	for _, prefix := range prefixes {
		if d.applyPrefix(prefix, decs).holds(physical) {
			kept = append(kept, prefix)
		}
	}
	if len(kept) == 0 {
		t.Fatalf("a plain batch whose position %d failed left the table holding neither what it "+
			"held before the batch nor what the %d positions before the failure would leave: it "+
			"applied part of a position, or a position after the one that failed", failAt, failAt)
	}

	// Which of the two it was is not always visible in the entries: a position
	// that wrote a key the value it already held leaves the same table either
	// way. The publications are what separates them, because a table that
	// applied a change published it, so the outcome is the one whose entries
	// and whose publications both agree rather than the first whose entries do.
	got := d.takeEvents()
	chosen := -1
	for _, prefix := range kept {
		if publicationsAre(got, decs[:prefix]) {
			chosen = prefix
			break
		}
	}
	if chosen < 0 {
		published := make([]string, 0, len(got))
		for _, ev := range got {
			published = append(published, ev.key)
		}
		t.Fatalf("a plain batch whose position %d failed published changes to %q; it holds what "+
			"keeping one of the first %v positions would leave, and none of those publishes that",
			failAt, published, kept)
	}
	// The table's own word for the revisions, which the results do not carry
	// for a table that decided everything before it applied anything.
	d.adopt(physical)
}

// publicationsAre reports whether a run of publications is exactly the changes
// a run of decisions makes, counted per key.
//
// Per key rather than in sequence, for the reason [driver.requireEvents] gives:
// which key of a batch is published first is the table's own business.
func publicationsAre(got []observedEvent, decs []decision) bool {
	want := make(map[string]int, len(decs))
	changes := 0
	for _, dec := range decs {
		if dec.action != engine.ActionNone {
			want[dec.key]++
			changes++
		}
	}
	if len(got) != changes {
		return false
	}
	for _, ev := range got {
		want[ev.key]--
		if want[ev.key] < 0 {
			return false
		}
	}
	return true
}

// applyPrefix is the model with the batch's first prefix positions applied and
// the rest not. The revisions are left unknown because the results of a refused
// batch do not reliably carry them.
func (d *driver) applyPrefix(prefix int, decs []decision) *model {
	out := d.m.clone()
	for _, dec := range decs[:prefix] {
		out.apply(dec.key, dec.action, dec.rec, false)
	}
	return out
}

// holds reports whether the table's entries are the model's, ignoring
// revisions.
func (m *model) holds(physical map[string]engine.Record) bool {
	if len(physical) != len(m.entries) {
		return false
	}
	for k, e := range m.entries {
		r, ok := physical[k]
		if !ok || r.Val != e.val || r.Exp != e.exp {
			return false
		}
	}
	return true
}

// changeEvents is the publication a run of decisions must produce: one per
// change, in the order the changes were made, carrying the finished result. An
// update that decided nothing changed nothing and is not published.
func changeEvents(decs []decision, results []engine.Result) []observedEvent {
	out := make([]observedEvent, 0, len(decs))
	for i, dec := range decs {
		if dec.action != engine.ActionNone {
			out = append(out, observedEvent{key: dec.key, res: results[i]})
		}
	}
	return out
}

// runSweepShard sweeps one shard under a small budget, which is the state the
// front end's sweeper actually runs in: it reclaims a little at a time rather
// than stalling everything at once.
func (d *driver) runSweepShard(p *programReader) {
	shard := int(p.next()) % d.e.Shards()
	budget := 1 + int(p.next())%4
	d.sweep(shard, budget)
}

// sweep runs one shard's sweep and holds it to what it may remove.
func (d *driver) sweep(shard, budget int) int64 {
	t := d.t
	var reported int
	reclaimed, next := d.e.SweepShard(shard, d.now, budget, func(key string, r engine.Record) {
		d.requireReclaimed("a sweep", key, r)
		reported++
		delete(d.m.entries, key)
	})
	if reclaimed != reported {
		t.Fatalf("the sweep of shard %d reports %d reclaimed and named %d: a front end subscribing "+
			"to expiry sees the entries it was told about and counts the number it was given",
			shard, reclaimed, reported)
	}
	if reclaimed > budget {
		t.Fatalf("the sweep of shard %d removed %d entries on a budget of %d", shard, reclaimed, budget)
	}
	// A reclamation is not a change the change hook publishes. The front end
	// publishes what these callbacks tell it, so a table that did both would
	// have every expiry reach a subscriber twice.
	d.requireNoEvents("a sweep")
	return next
}

// runSweepAll makes one pass over every shard with a budget past the size of
// the table, which is what the front end's sweeper converges on, and holds the
// table to the two things that pass has to achieve.
func (d *driver) runSweepAll() {
	t := d.t
	const budget = 1 << 20

	hints := make([]int64, 0, d.e.Shards())
	for i := range d.e.Shards() {
		hints = append(hints, d.sweep(i, budget))
	}

	// Nothing whose deadline has passed may survive a pass over every shard
	// with a budget past the size of the table. An entry that survives one is
	// held for ever: nothing else goes looking for it.
	//
	// Asked of the table rather than of the model, because a table that is
	// allowed to discard an entry of its own may have taken one during the
	// sweep and reported it down the other callback, and the model would then
	// still be holding a key the table does not have. The table's own answer
	// cannot be wrong about this, and it is the answer the question is about.
	for k, r := range d.probe() {
		if r.Expired(d.now) {
			t.Fatalf("%q has a deadline of %d, the clock is %d, and a sweep of every shard with an "+
				"unlimited budget left it in the table", k, r.Exp, d.now)
		}
	}

	// The earliest deadline a shard reports still pending is what lets the
	// sweeper skip that shard, so it may be earlier than the truth and may
	// never be later. Which shard an entry is in is the table's own business
	// and not always the one the hash names, so what is compared is the
	// earliest hint any shard gave against the earliest deadline the table
	// still holds: a hint later than that is a deadline the sweeper steps over.
	var pending, hint int64
	for _, r := range d.probe() {
		if r.Exp != 0 && (pending == 0 || r.Exp < pending) {
			pending = r.Exp
		}
	}
	for _, h := range hints {
		if h != 0 && (hint == 0 || h < hint) {
			hint = h
		}
	}
	switch {
	case pending == 0:
	case hint == 0:
		t.Fatalf("every shard reports that it holds no pending deadline and the table holds one at "+
			"%d: the sweeper skips a shard that reports none, so that entry is never reclaimed",
			pending)
	case hint > pending:
		t.Fatalf("the earliest deadline any shard reports pending is %d and the table holds one at "+
			"%d: a hint later than a deadline the table holds is a deadline the sweeper steps over",
			hint, pending)
	}
}

// runExpireKeys is the targeted half of reclamation, driven the way the front
// end drives it: the keys are filed under the shard the hash names, because
// that is the hint a table partitioned that way is entitled to act on.
func (d *driver) runExpireKeys(p *programReader) {
	t := d.t

	named := make([]string, 0, 3)
	for range 1 + int(p.next())%3 {
		if k := d.key(p); !slices.Contains(named, k) {
			named = append(named, k)
		}
	}
	shards := d.e.Shards()
	byShard := make(map[int][]string, len(named))
	for _, k := range named {
		s := ihash.Shard(d.e.Hash(k), shards)
		byShard[s] = append(byShard[s], k)
	}

	// Sorted, because ranging a map would make the program's effect depend on
	// the map iteration order and a crasher would then not reproduce.
	for _, s := range slices.Sorted(maps.Keys(byShard)) {
		ks := byShard[s]
		due := 0
		for _, k := range ks {
			if e, held := d.m.entries[k]; held && e.expired(d.now) {
				due++
			}
		}
		reported := 0
		reclaimed := d.e.ExpireKeys(s, d.now, ks, func(key string, r engine.Record) {
			if !slices.Contains(ks, key) {
				t.Fatalf("a named removal took %q, which it was not asked about", key)
			}
			d.requireReclaimed("a named removal", key, r)
			reported++
			delete(d.m.entries, key)
		})
		if reclaimed != reported {
			t.Fatalf("a named removal reports %d reclaimed and named %d", reclaimed, reported)
		}
		if reported != due {
			t.Fatalf("a named removal was given %d keys of which %d were held and due, and it "+
				"removed %d: the targeted half of reclamation exists so that a strategy that "+
				"already knows which keys are due need not pay for a walk", len(ks), due, reported)
		}
		d.requireNoEvents("a named removal")
	}
}

// runClear empties the table.
func (d *driver) runClear() {
	t := d.t
	d.e.Clear()
	d.m.entries = make(map[string]modelEntry)
	// Whether a whole-table removal publishes one change per entry is not
	// something the seam settles, so the ledgers are dropped rather than
	// asserted, and what is checked is that the table is empty and says so.
	d.takeEvents()
	d.takeEvictions()
	if n := d.e.Len(); n != 0 {
		t.Fatalf("Len is %d after Clear", n)
	}
	if k, v := d.e.Bytes(); k != 0 || v != 0 {
		t.Fatalf("Bytes reports %d bytes of keys and %d of values after Clear", k, v)
	}
}

// runStats samples the counters the table adds to a snapshot.
//
// A fresh snapshot every time, because the seam says a table adds its counters
// to the one it is given rather than assigning them: the front end has already
// put its own numbers in some of these fields, and a table that assigns rather
// than adds would discard them. Handing it a zeroed snapshot is what makes the
// table's own contribution the whole of what comes back.
func (d *driver) runStats() {
	t := d.t
	var got iqkvs.Stats
	d.e.Stats(&got)

	if got.Publications < d.stats.Publications {
		t.Fatalf("the table reports %d publications, having reported %d earlier",
			got.Publications, d.stats.Publications)
	}
	if got.StructuralPublications < d.stats.StructuralPublications {
		t.Fatalf("the table reports %d structural publications, having reported %d earlier",
			got.StructuralPublications, d.stats.StructuralPublications)
	}
	// The three class counters are deliberately not compared against
	// Publications. They are counts of writes and Publications is a count of
	// publications, and a batch applies many writes to one shard and publishes
	// it once, so a class counter above the publication count is the ordinary
	// state of a table that batches rather than a counter gone wrong.
	if got.PayloadPublications < d.stats.PayloadPublications {
		t.Fatalf("the table reports %d payload writes, having reported %d earlier",
			got.PayloadPublications, d.stats.PayloadPublications)
	}
	if got.MetadataPublications < d.stats.MetadataPublications {
		t.Fatalf("the table reports %d metadata writes, having reported %d earlier",
			got.MetadataPublications, d.stats.MetadataPublications)
	}
	if got.Compactions < d.stats.Compactions {
		t.Fatalf("the table reports %d compactions, having reported %d earlier",
			got.Compactions, d.stats.Compactions)
	}
	if got.Evicted < d.stats.Evicted {
		t.Fatalf("the table reports %d entries discarded, having reported %d earlier",
			got.Evicted, d.stats.Evicted)
	}
	// Against a reading taken now rather than against the one taken at
	// construction, because this is the one trait that is allowed to move.
	if want := d.e.Traits().GCPointersPerEntry; got.GCPointersPerEntry != want {
		t.Fatalf("the table's statistics say %v pointers per entry and its traits say %v at the "+
			"same moment: a caller reads one of them", got.GCPointersPerEntry, want)
	}
	d.stats = got
}

// promisedTraits is the traits a caller is promised, which is all of them but
// the one that is a live reading. See where it is used for why.
func promisedTraits(t engine.Traits) engine.Traits {
	t.GCPointersPerEntry = 0
	return t
}

// runFence enters every critical section and must disturb nothing.
func (d *driver) runFence() {
	t := d.t
	wasLen := d.e.Len()
	wasKeys, wasValues := d.e.Bytes()
	d.e.Fence()
	if got := d.e.Len(); got != wasLen {
		t.Fatalf("Fence changed Len from %d to %d", wasLen, got)
	}
	if k, v := d.e.Bytes(); k != wasKeys || v != wasValues {
		t.Fatalf("Fence changed Bytes from (%d, %d) to (%d, %d)", wasKeys, wasValues, k, v)
	}
	d.requireNoEvents("a fence")
}

// runSnapshot takes a point-in-time view, writes to the table behind it, and
// requires the view not to have moved.
func (d *driver) runSnapshot(p *programReader) {
	t := d.t
	sn, ok := d.e.(engine.Snapshotter)
	if ok != d.traits.Snapshot {
		t.Fatalf("the table's traits say Snapshot=%v and it %s implement Snapshotter: the "+
			"descriptor a caller reads is built from the traits", d.traits.Snapshot,
			map[bool]string{true: "does", false: "does not"}[ok])
	}
	if !ok {
		return
	}

	taken, at := d.m.clone(), d.now
	view := sn.Snapshot()
	defer view.Release()

	// A write the view must not show. It goes through the ordinary path, so
	// everything a write is held to is held to this one as well.
	d.runUpdate(d.decide(p, engine.ActionSet))

	for _, k := range d.keys {
		want, wantFound, _ := taken.view(k, at)
		r, found := view.Get(d.e.Hash(k), k, at)
		if found != wantFound {
			t.Fatalf("the snapshot shows %q found=%v, it held found=%v when it was taken",
				k, found, wantFound)
		}
		if found && (r.Val != want.val || r.Exp != want.exp) {
			t.Fatalf("the snapshot shows %q = %q with deadline %d, it held %q and %d when it was taken",
				k, r.Val, r.Exp, want.val, want.exp)
		}
	}

	visible := taken.visible(at)
	seen := make(map[string]engine.Record, len(visible))
	view.Range(at, func(k string, r engine.Record) bool {
		if _, repeated := seen[k]; repeated {
			t.Fatalf("the snapshot's walk visited %q twice", k)
		}
		seen[k] = r
		return true
	})
	if len(seen) != len(visible) {
		t.Fatalf("the snapshot's walk visited %d entries, it held %d live when it was taken",
			len(seen), len(visible))
	}
	for k, e := range visible {
		if r, found := seen[k]; !found || r.Val != e.val {
			t.Fatalf("the snapshot's walk gave %q for %q, it held %q when it was taken", r.Val, k, e.val)
		}
	}

	// The seam does not say whether a snapshot counts what it can see or what
	// it physically holds, and the two differ only for an entry whose deadline
	// has passed, so either answer is accepted and neither is pinned here.
	physical, _, _ := taken.counts()
	if n := view.Len(); n != physical && n != int64(len(visible)) {
		t.Fatalf("the snapshot holds %d entries; it was taken from %d, of which %d were live",
			n, physical, len(visible))
	}
}

func (m *model) visible(now int64) map[string]modelEntry {
	out := make(map[string]modelEntry, len(m.entries))
	for k, e := range m.entries {
		if !e.expired(now) {
			out[k] = e
		}
	}
	return out
}

// probe reads every key of the keyspace at an instant earlier than every
// deadline the program can produce, which is what the table physically holds.
//
// Get filters against the instant it is given and against nothing else, so this
// is the one way to see an entry whose deadline has passed and which no sweep
// has reached. It is what makes the accounting checkable against the entries
// themselves rather than against the model's opinion of them, and the
// accounting is where seven tables were wrong at once.
func (d *driver) probe() map[string]engine.Record {
	out := make(map[string]engine.Record, len(d.keys))
	for _, k := range d.keys {
		if r, found := d.e.Get(d.e.Hash(k), k, d.past); found {
			out[k] = r
		}
	}
	return out
}

// checkState compares everything observable after one operation.
func (d *driver) checkState(what string) {
	t := d.t
	physical := d.probe()

	// Every key the table can hold is one the program wrote, so what the probe
	// finds is all of it and the accounting is checked against the entries
	// rather than against a second tally kept alongside them.
	var keyBytes, valBytes int64
	for k, r := range physical {
		keyBytes += int64(len(k))
		valBytes += int64(len(r.Val))
	}
	if got := d.e.Len(); got != int64(len(physical)) {
		t.Fatalf("%s: Len is %d and the table holds %d entries", what, got, len(physical))
	}
	if gotKeys, gotValues := d.e.Bytes(); gotKeys != keyBytes || gotValues != valBytes {
		t.Fatalf("%s: Bytes reports %d bytes of keys and %d of values, and the entries the table "+
			"holds are %d and %d: the accounting follows what is physically there, so an entry "+
			"whose deadline has passed and which no sweep has reached is counted until something "+
			"reclaims it", what, gotKeys, gotValues, keyBytes, valBytes)
	}

	// Nothing may leave the table unannounced, and nothing may appear that was
	// never written. For a table that holds everything it is given, the two
	// together are the model and the table being the same thing.
	removed := d.takeEvictions()
	reported := make(map[string]bool, len(removed))
	for _, r := range removed {
		reported[r.key] = true
		if e, held := d.m.entries[r.key]; held && !d.evicting && !e.expired(d.now) {
			t.Fatalf("%s: the table discarded %q, which had not expired, and it was configured to "+
				"hold every entry it is given", what, r.key)
		}
	}
	for k := range d.m.entries {
		if _, still := physical[k]; !still && !reported[k] {
			t.Fatalf("%s: %q has gone from the table and nothing reported its removal: a front end "+
				"learns that an entry went from the callback and from nowhere else", what, k)
		}
	}
	for k, r := range physical {
		e, expected := d.m.entries[k]
		if !expected {
			t.Fatalf("%s: the table holds %q = %q, which the program did not leave there", what, k, r.Val)
		}
		if r.Val != e.val || r.Exp != e.exp {
			t.Fatalf("%s: the table holds %q = %q with deadline %d, the model holds %q and %d",
				what, k, r.Val, r.Exp, e.val, e.exp)
		}
		if e.verKnown && r.Ver != e.ver {
			t.Fatalf("%s: %q is at revision %d and the table reported %d when it wrote it",
				what, k, r.Ver, e.ver)
		}
	}

	// The model takes the table's word for what is left. It can only do that
	// where a table is allowed to discard an entry on its own, and everything
	// above has already required the discard to be reported and accounted.
	if d.evicting {
		d.adopt(physical)
	}

	// The traits are what the front end builds a caller's descriptor from, and
	// it reads them once, so a table whose answer changes as it fills has told
	// a caller something that stopped being true without telling them again.
	//
	// All but one of them. GCPointersPerEntry is a live reading rather than a
	// promise: the recycling table counts it from the generations it is holding
	// at the moment it is asked, and it reaches a caller only through
	// [iqkvs.Stats], which is sampled fresh every time. So it is the one field
	// that may move, and it is compared in [driver.runStats] against a reading
	// taken at the same instant instead.
	if got := promisedTraits(d.e.Traits()); got != promisedTraits(d.traits) {
		t.Fatalf("%s: the table now describes itself as %+v and described itself as %+v when it "+
			"was built", what, got, promisedTraits(d.traits))
	}

	d.requireRange(what, d.now)
	if bound := d.traits.MaxEntries; bound != 0 && d.e.Len() > bound {
		t.Fatalf("%s: the table holds %d entries and its traits say it holds at most %d",
			what, d.e.Len(), bound)
	}
}

// adopt replaces the model's entries with the table's own.
func (d *driver) adopt(physical map[string]engine.Record) {
	entries := make(map[string]modelEntry, len(physical))
	for k, r := range physical {
		entries[k] = modelEntry{val: r.Val, exp: r.Exp, ver: r.Ver, verKnown: true}
	}
	d.m.entries = entries
}

// requireRange compares a walk against the model, and holds an ordered table to
// the order it claims.
func (d *driver) requireRange(what string, at int64) {
	t := d.t
	seen := make(map[string]engine.Record, len(d.m.entries))
	order := make([]string, 0, len(d.m.entries))
	d.e.Range(at, func(k string, r engine.Record) bool {
		if _, repeated := seen[k]; repeated {
			t.Fatalf("%s: the walk visited %q twice", what, k)
		}
		seen[k] = r
		order = append(order, k)
		return true
	})

	want := d.m.visible(at)
	if len(seen) != len(want) {
		t.Fatalf("%s: the walk visited %d entries, the model holds %d live at %d",
			what, len(seen), len(want), at)
	}
	for k, e := range want {
		r, found := seen[k]
		if !found {
			t.Fatalf("%s: the walk did not visit %q, which is live at %d", what, k, at)
		}
		if r.Val != e.val || r.Exp != e.exp {
			t.Fatalf("%s: the walk gave %q = %q with deadline %d, the model holds %q and %d",
				what, k, r.Val, r.Exp, e.val, e.exp)
		}
	}
	if d.traits.Ordered && !slices.IsSorted(order) {
		t.Fatalf("%s: the table claims Traits.Ordered and the walk visited %q, which is not "+
			"bytewise order: the promise holds after every write, not only once the writing stops",
			what, order)
	}
}

// requireGet compares one read.
func (d *driver) requireGet(what, key string, at int64) {
	t := d.t
	want, wantFound, _ := d.m.view(key, at)
	r, found := d.e.Get(d.e.Hash(key), key, at)
	if found != wantFound {
		t.Fatalf("%s: %q reads found=%v at %d, the model says %v", what, key, found, at, wantFound)
	}
	if !found {
		return
	}
	if r.Val != want.val || r.Exp != want.exp {
		t.Fatalf("%s: %q reads %q with deadline %d, the model holds %q and %d",
			what, key, r.Val, r.Exp, want.val, want.exp)
	}
	if want.verKnown && r.Ver != want.ver {
		t.Fatalf("%s: %q reads revision %d, the table reported %d when it wrote it",
			what, key, r.Ver, want.ver)
	}
}

// viewOf is what a position's callback must be told, taken from a model.
func (d *driver) viewOf(src *model, dec decision) expectation {
	prev, found, present := src.view(dec.key, d.now)
	return expectation{dec: dec, prev: prev, prevFound: found, prevPresent: present}
}

// requireView holds what a callback was told to what it can see and to what is
// physically there, which is the pair the phase settled and the pair a table
// that keeps only one of them gets wrong.
func (d *driver) requireView(what, key string, cur engine.Record, found, present bool, want expectation) {
	t := d.t
	if found != want.prevFound {
		t.Fatalf("%s %q was told found=%v, want %v: what an operation can see is what every "+
			"condition a caller wrote is evaluated against, and an entry whose deadline has "+
			"passed is absent to all of them", what, key, found, want.prevFound)
	}
	if present != want.prevPresent {
		t.Fatalf("%s %q was told present=%v, want %v: this is the view a decision about space is "+
			"taken on, and an entry whose deadline has passed and which no sweep has reached is "+
			"still holding its slot", what, key, present, want.prevPresent)
	}
	if !found {
		return
	}
	if cur.Val != want.prev.val || cur.Exp != want.prev.exp {
		t.Fatalf("%s %q was shown %q with deadline %d, the model holds %q and %d",
			what, key, cur.Val, cur.Exp, want.prev.val, want.prev.exp)
	}
	if want.prev.verKnown && cur.Ver != want.prev.ver {
		t.Fatalf("%s %q was shown revision %d, the table reported %d when it wrote it",
			what, key, cur.Ver, want.prev.ver)
	}
}

// requireResult holds a result to the same pair, and to the record it wrote.
func (d *driver) requireResult(what, key string, want expectation, res engine.Result) {
	t := d.t
	if res.Action != want.dec.action {
		t.Fatalf("%s %q reports action %d, the program decided %d", what, key, res.Action, want.dec.action)
	}
	if res.PrevFound != want.prevFound {
		t.Fatalf("%s %q reports PrevFound=%v, want %v", what, key, res.PrevFound, want.prevFound)
	}
	if res.PrevPresent != want.prevPresent {
		t.Fatalf("%s %q reports PrevPresent=%v and its own callback was told present=%v: the two "+
			"are one answer read at one moment, which is why the field says it is the callback's "+
			"argument reported back out, and a front end that accounts for occupancy from it "+
			"moves its counter by what it is handed here", what, key, res.PrevPresent, want.prevPresent)
	}
	if res.PrevFound {
		if res.Prev.Val != want.prev.val || res.Prev.Exp != want.prev.exp {
			t.Fatalf("%s %q reports a previous value of %q with deadline %d, the model holds %q and %d",
				what, key, res.Prev.Val, res.Prev.Exp, want.prev.val, want.prev.exp)
		}
		if want.prev.verKnown && res.Prev.Ver != want.prev.ver {
			t.Fatalf("%s %q reports a previous revision of %d, the table reported %d when it wrote it",
				what, key, res.Prev.Ver, want.prev.ver)
		}
	}
	if want.dec.action == engine.ActionSet {
		if res.Next.Val != want.dec.rec.Val || res.Next.Exp != want.dec.rec.Exp {
			t.Fatalf("%s %q wrote %q with deadline %d, the program asked for %q and %d",
				what, key, res.Next.Val, res.Next.Exp, want.dec.rec.Val, want.dec.rec.Exp)
		}
	}
}

// requireRevision holds the table to allocating a revision that identifies the
// write, which is what a subscriber rebuilding state orders changes by.
func (d *driver) requireRevision(key string, action engine.Action, res engine.Result) {
	t := d.t
	if action != engine.ActionSet {
		return
	}
	if res.Next.Ver == 0 {
		t.Fatalf("writing %q produced revision zero, which cannot denote an existing entry", key)
	}
	if prev, held := d.m.entries[key]; held && prev.verKnown && res.Next.Ver <= prev.ver {
		t.Fatalf("writing %q produced revision %d, which does not increase past the %d it held",
			key, res.Next.Ver, prev.ver)
	}
}

// requireEvents holds the publications to being one per change, each carrying
// the finished result, and holds one key's changes to the order they were made
// in.
//
// One key's order and not the whole batch's, because one key's order is what
// the seam promises and what a subscriber needs. Two writes to one key reaching
// a subscriber the wrong way round leave it holding the value the store
// replaced, and a removal arriving before the write that created the entry
// leaves it holding a key the store does not have; both of those are per key.
// Which key of a batch is published first is not promised and the tables
// differ, because the publication follows the mutation and a table need not
// mutate in the order the positions were written: the bounded table applies
// every position that frees a slot before every position that takes one, so
// that it is never over its bound part way through a batch, and it publishes in
// that order because that is the order it changed things in.
func (d *driver) requireEvents(what string, want []observedEvent) {
	t := d.t
	got := d.takeEvents()
	if len(got) != len(want) {
		t.Fatalf("%s published %d changes, want %d: the order a subscriber sees changes in cannot "+
			"be recovered once the lock is gone, so a change published late or not at all is a "+
			"stream no subscriber can rebuild from", what, len(got), len(want))
	}

	gotByKey, wantByKey := byKey(got), byKey(want)
	for key, w := range wantByKey {
		g := gotByKey[key]
		if len(g) != len(w) {
			t.Fatalf("%s published %d changes to %q, want %d", what, len(g), key, len(w))
		}
		for i := range w {
			if g[i] != w[i] {
				t.Fatalf("%s published change %d to %q as %+v, and returned %+v: the publication "+
					"carries the revision the table assigned, which is the thing a front end "+
					"publishing from outside the section cannot know in time",
					what, i, key, g[i], w[i])
			}
		}
	}
	for key := range gotByKey {
		if _, wanted := wantByKey[key]; !wanted {
			t.Fatalf("%s published a change to %q and changed nothing there", what, key)
		}
	}
}

// byKey groups publications by the key they are for, keeping the order they
// arrived in within each key.
func byKey(events []observedEvent) map[string][]engine.Result {
	out := make(map[string][]engine.Result, len(events))
	for _, ev := range events {
		out[ev.key] = append(out[ev.key], ev.res)
	}
	return out
}

func (d *driver) requireNoEvents(what string) {
	if got := d.takeEvents(); len(got) != 0 {
		d.t.Fatalf("%s published %d changes and changed nothing", what, len(got))
	}
}

// requireReclaimed holds a reclamation callback to naming an entry the table
// really held and whose deadline had really passed.
func (d *driver) requireReclaimed(what, key string, r engine.Record) {
	t := d.t
	e, held := d.m.entries[key]
	if !held {
		t.Fatalf("%s named %q, which the table does not hold, or named it twice", what, key)
	}
	if !e.expired(d.now) {
		t.Fatalf("%s took %q, whose deadline is %d with the clock at %d", what, key, e.exp, d.now)
	}
	if r.Val != e.val || r.Exp != e.exp {
		t.Fatalf("%s gave %q as %q with deadline %d, the model holds %q and %d",
			what, key, r.Val, r.Exp, e.val, e.exp)
	}
	if e.verKnown && r.Ver != e.ver {
		t.Fatalf("%s gave %q at revision %d, the table reported %d when it wrote it",
			what, key, r.Ver, e.ver)
	}
}

// runConcurrentProgram runs a batch and a sweep against one table at the same
// time, and then holds the table to what must be true however they interleaved.
func runConcurrentProgram(t *testing.T, program []byte) {
	p := &programReader{b: program}

	builders := engineBuilders()
	build := builders[int(p.next())%len(builders)]
	shards := []int{1, 2, 8}[int(p.next())%3]
	seed := uint64(p.next())

	keys := fuzzKeys()
	values := fuzzValues()

	var evicted sync.Map
	e := build(tableOptions{
		shards:  shards,
		hasher:  ihash.NewWyHashSeeded(seed),
		seed:    seed,
		onEvict: func(key string, _ engine.Record) { evicted.Store(key, true) },
	})
	defer e.Close()

	// The clock the program runs at, and a deadline every seeded entry shares,
	// so that the sweep has work to do at the instant the batch is writing.
	const (
		now      = 1_000
		deadline = 500
	)

	// Seeded with entries that are already due, so the sweeper is busy from its
	// first shard rather than finding an empty table.
	for i, k := range keys {
		exp := int64(deadline)
		if i%3 == 0 {
			exp = 0
		}
		if _, err := e.Update(e.Hash(k), k, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: values[i%len(values)], Exp: exp}, engine.ActionSet, nil
		}); err != nil {
			t.Fatalf("seeding %q: %v", k, err)
		}
	}

	// What the batch writes. Everything it writes is permanent, which is what
	// makes the survival of its keys assertable: the sweeper removes only what
	// has expired, so a key written here with no deadline is there at the end
	// whatever order the goroutines ran in.
	n := 1 + int(p.next())%4
	batchKeys := make([]string, n)
	batchHashes := make([]uint64, n)
	batchValues := make([]string, n)
	for i := range batchKeys {
		batchKeys[i] = keys[int(p.next())%len(keys)]
		batchHashes[i] = e.Hash(batchKeys[i])
		batchValues[i] = values[int(p.next())%len(values)]
	}
	atomicBatch := p.next()%2 == 0
	rounds := 1 + int(p.next())%8

	var wg sync.WaitGroup
	wg.Add(3)

	go func() {
		defer wg.Done()
		for range rounds {
			if _, err := e.UpdateMany(batchHashes, batchKeys, now,
				func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: batchValues[i]}, engine.ActionSet, nil
				}, atomicBatch); err != nil {
				t.Errorf("the batch was refused: %v", err)
				return
			}
		}
	}()

	go func() {
		defer wg.Done()
		for range rounds {
			for shard := range e.Shards() {
				e.SweepShard(shard, now, 1<<20, func(key string, r engine.Record) {
					// Checked here rather than afterwards, because afterwards
					// the entry is gone and there is nothing left to say
					// whether it should have been. A sweep that reaches an
					// entry between the moment a batch made it permanent and
					// the moment the batch's lock was released takes a key
					// nobody asked it to take, and this is where that shows.
					if !r.Expired(now) {
						t.Errorf("the sweep took %q, whose deadline is %d with the clock at %d",
							key, r.Exp, now)
					}
					evicted.Store(key, true)
				})
			}
		}
	}()

	// A reader, because a walk that runs while a shard is being republished is
	// where a table hands back a half-built generation, and the race detector
	// has nothing to find unless something is reading.
	go func() {
		defer wg.Done()
		for range rounds {
			e.Range(now, func(string, engine.Record) bool { return true })
			for _, k := range keys {
				e.Get(e.Hash(k), k, now)
			}
		}
	}()

	wg.Wait()

	// Everything below is true under every interleaving.
	held := make(map[string]engine.Record)
	var duplicated string
	e.Range(0, func(k string, r engine.Record) bool {
		if _, repeated := held[k]; repeated {
			duplicated = k
		}
		held[k] = r
		return true
	})
	if duplicated != "" {
		t.Fatalf("the walk visited %q twice", duplicated)
	}

	var keyBytes, valBytes int64
	for k, r := range held {
		keyBytes += int64(len(k))
		valBytes += int64(len(r.Val))
	}
	// A walk at the epoch sees every entry, because no deadline here is at or
	// before it, so what it visits is what the table physically holds.
	if got := e.Len(); got != int64(len(held)) {
		t.Fatalf("Len is %d and the table holds %d entries after a batch and a sweep ran together",
			got, len(held))
	}
	if gotKeys, gotValues := e.Bytes(); gotKeys != keyBytes || gotValues != valBytes {
		t.Fatalf("Bytes reports %d bytes of keys and %d of values and the table holds %d and %d "+
			"after a batch and a sweep ran together: an accounting that is only right when nothing "+
			"else is happening is an accounting a bound cannot be kept against",
			gotKeys, gotValues, keyBytes, valBytes)
	}

	// Every key the batch named is there, with no exception for a key something
	// reported discarding. The batch writes permanent entries and it ran at
	// least once, so from its first round onwards there is nothing in this test
	// entitled to remove any of them: the sweeper takes only what has expired
	// and this configuration of the bounded table never reaches its capacity.
	// An earlier version of this let a reported removal excuse a missing key,
	// which excused exactly the defect the target is for, because a sweep that
	// wrongly removes a permanent entry reports it on the way out.
	for i, k := range batchKeys {
		if _, still := held[k]; still {
			continue
		}
		_, discarded := evicted.Load(k)
		t.Fatalf("%q was written by the batch with no deadline and the table does not hold it "+
			"(position %d of %d, reported as removed: %v): the sweep that ran alongside removes "+
			"only entries whose deadline has passed", k, i, len(batchKeys), discarded)
	}
}

// engineFuzzSeeds are the starting points: the shapes the checkpoint's
// corruptions lived in, so that the fuzzer begins from sequences that already
// reach the awkward code rather than discovering it by chance.
//
// A seed is a starting point and nothing more. One that decodes to something
// other than what its comment says is a worse starting point and not a broken
// test, which is why they are assembled from named pieces rather than written
// as byte literals nobody can check.
func engineFuzzSeeds() [][]byte {
	join := func(parts ...[]byte) []byte {
		var out []byte
		for _, part := range parts {
			out = append(out, part...)
		}
		return out
	}
	// The table's shape: the shard count, the hash seed and the instant the
	// clock starts at, which is a signed byte of hundreds so that the seeds
	// cover deadlines before the epoch as well as after it.
	head := func(shards, seed, base byte) []byte { return []byte{shards, seed, base} }
	get := func(k byte) []byte { return []byte{opGet, k} }
	set := func(k, v, ttl byte) []byte { return []byte{opSet, k, v, ttl} }
	advance := func(by byte) []byte { return []byte{opAdvance, by} }
	expire := func(k byte) []byte { return []byte{opExpireKeys, 0, k} }
	// One batch position: the action, the key, the value and deadline a set
	// writes, and for every position after the first a byte that decides
	// whether it names the first position's key over again.
	pos := func(i int, action, k, v, ttl, reuse byte) []byte {
		out := []byte{action, k}
		if action < 2 {
			out = append(out, v, ttl)
		}
		if i > 0 {
			out = append(out, reuse)
		}
		return out
	}
	const (
		actionSet    = 0
		actionDelete = 2
		reuseFirst   = 0
		keepOwnKey   = 1
	)
	sweepAll := []byte{opSweepAll}
	walk := []byte{opRange}
	fence := []byte{opFence}

	return [][]byte{
		// Nothing at all, which is the empty table answering for itself.
		head(0, 1, 0),

		// One write and one read, on one shard.
		join(head(0, 1, 0), set(1, 3, 0), get(1)),

		// The shape that matters most: an entry whose deadline has passed and
		// which no sweep has reached, overwritten twice inside one atomic
		// batch. Its slot is occupied and nothing can see it, so the batch's
		// first position must be told found=false and present=true and its
		// second must be told both true, and the table must finish holding one
		// key, one key's bytes and one value's bytes.
		join(head(0, 1, 0), set(1, 3, 4), advance(8),
			[]byte{opAtomicBatch, 2},
			pos(0, actionSet, 1, 3, 0, 0),
			pos(1, actionSet, 1, 3, 0, reuseFirst),
			sweepAll, get(1)),

		// The same, deleted twice rather than written twice, and in a plain
		// batch. Two tables gave the one slot back twice here.
		join(head(1, 2, 250), set(2, 5, 3), advance(10),
			[]byte{opBatch, 2},
			pos(0, actionDelete, 2, 0, 0, 0),
			pos(1, actionDelete, 2, 0, 0, reuseFirst),
			expire(2), sweepAll, walk),

		// A batch that overlaps the reclamation of the very keys it writes:
		// entries due at the instant the batch runs, a named removal of one of
		// them, and then a walk of every shard.
		join(head(2, 3, 100), set(6, 4, 2), set(7, 5, 2), advance(5),
			[]byte{opBatch, 3},
			pos(0, actionSet, 6, 1, 0, 0),
			pos(1, actionDelete, 7, 0, 0, keepOwnKey),
			pos(2, actionSet, 6, 4, 9, reuseFirst),
			expire(7), sweepAll, walk, fence),

		// An atomic batch refused by its last position, over an expired entry.
		// Nothing may be applied and nothing may be published.
		join(head(2, 3, 100), set(6, 4, 2), advance(5),
			[]byte{opFailingBatch, 0, 1, 2},
			pos(0, actionSet, 6, 4, 0, 0),
			pos(1, actionDelete, 7, 0, 0, reuseFirst),
			sweepAll, walk),

		// The same refusal in a plain batch, where the positions before the
		// failure may or may not survive and the publications say which.
		join(head(0, 4, 0), set(1, 3, 2), advance(5),
			[]byte{opFailingBatch, 1, 1, 2},
			pos(0, actionSet, 1, 3, 0, 0),
			pos(1, actionSet, 2, 1, 0, keepOwnKey),
			walk),

		// A snapshot taken over an expiring entry, written behind, then swept.
		join(head(0, 5, 0), set(1, 1, 2), []byte{opSnapshot, 2, 3, 0},
			advance(5), sweepAll, walk),

		// The empty key and the two keys that differ only in their last byte at
		// the portable limit, which is what an ordered table's promise and a
		// hash that reads a word at a time are hardest against.
		join(head(1, 6, 0), set(0, 0, 0), set(6, 4, 0), set(7, 4, 0),
			set(6, 5, 3), advance(4), walk, sweepAll, walk),

		// The counters a table adds to a snapshot, sampled either side of the
		// writes that move them.
		join(head(1, 8, 0), []byte{opStats}, set(1, 3, 0), set(2, 4, 2),
			[]byte{opStats}, advance(5), sweepAll, []byte{opStats}, walk),

		// A long run of overwrites of one key, which is what turns a table's
		// payload vector, its overlay or its delta chain over often enough to
		// rebuild many times inside one program.
		join(head(0, 7, 0),
			set(1, 1, 0), set(1, 2, 0), set(1, 3, 0), set(1, 4, 0), set(1, 5, 0),
			set(1, 1, 0), set(1, 2, 0), set(1, 3, 0), set(1, 4, 0), set(1, 5, 0),
			[]byte{opClear}, set(1, 1, 0), walk),
	}
}

// concurrentSeeds start the concurrent target from a table, a shard count and a
// batch rather than from whatever a random byte string decodes to.
func concurrentSeeds() [][]byte {
	// The bytes are, in order: the table, the shard count, the hash seed, how
	// many positions the batch has, a key and a value per position, whether the
	// batch is atomic, and how many rounds each goroutine runs.
	return [][]byte{
		// The copy-on-write table on one shard, an atomic batch of two keys,
		// eight rounds. One shard is where a batch and a sweep contend hardest,
		// because there is nowhere else for either of them to be.
		{0, 0, 1, 1, 1, 3, 2, 1, 0, 7},
		// The bucket-locked table on eight shards, a plain batch of four keys,
		// six rounds. Its partitions are a stride over a bucket array rather
		// than the shards the hash names, so a sweep of shard n and a batch
		// writing shard m are not as separate as they look.
		{14, 2, 7, 3, 1, 3, 2, 1, 6, 4, 7, 5, 1, 5},
		// The bounded table on two shards, an atomic batch of four keys, four
		// rounds. Its capacity is far above this keyspace so nothing is
		// evicted, and the point is that its eviction machinery is on the write
		// path anyway while the sweeper is taking entries out from under it.
		{16, 1, 9, 3, 1, 1, 2, 2, 3, 3, 0, 5, 0, 3},
	}
}
