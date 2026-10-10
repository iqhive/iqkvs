package bounded

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/evict"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// cacheLine is the line size this layout packs against. Two shards on one line
// contend through the hardware however carefully the locks are separated.
const cacheLine = 64

// DefaultMaxEntries is the bound an empty [Config.MaxEntries] selects.
//
// Zero cannot mean unbounded here. This engine's whole claim is that it has a
// capacity it keeps, and a bounded store whose bound defaults to infinity is a
// map that has been told it is a cache. A million entries is large enough that
// a caller who forgot to choose is not surprised by evictions in a test, and
// small enough that forgetting is not a way to exhaust a machine.
const DefaultMaxEntries = 1 << 20

// Config configures a bounded table.
type Config struct {
	// Shards is the number of independently locked partitions. Zero selects a
	// default. More shards mean less contention, more memory, and a bound that
	// is divided into more pieces; see the package comment on what the division
	// costs.
	Shards int

	// Hasher supplies the hash. A nil hasher means a randomly seeded one.
	Hasher ihash.Hasher

	// ExpectedEntries sizes the initial tables, so that filling a store does not
	// rebuild them repeatedly.
	ExpectedEntries int

	// MaxEntries is the largest number of entries the whole table may hold.
	// Zero selects [DefaultMaxEntries]; a negative value is a programming error
	// and panics.
	//
	// It is divided evenly across the shards, and the shard count is reduced if
	// it exceeds the bound, because a shard with a capacity of zero is a store
	// that cannot hold anything.
	MaxEntries int64

	// Policy names the eviction policy, from [PolicyNames]. An empty name
	// selects [DefaultPolicy]. An unknown name is a programming error and
	// panics, because a store that quietly fell back to another policy would
	// report one policy in its descriptor and run another.
	Policy string

	// PolicySamples is K for the sampled policies, and is ignored by the others.
	PolicySamples int

	// PolicySeed seeds the sampled policies, so that a failing eviction sequence
	// can be reproduced. Zero draws a seed per policy at construction.
	PolicySeed uint64

	// OnEvict is called once for every entry the policy discards, with the key
	// and the record as they were at the moment of eviction.
	//
	// It runs inside the shard's write lock, exactly as the sweeper's expiry
	// callback does, so it must be short, must not block and must not call back
	// into the store. The front end publishes it as an event, and the front end
	// is where the queue that makes that safe lives.
	OnEvict func(key string, r engine.Record)

	// Admission names the filter that decides whether a new entry is worth the
	// entry it would displace, from [evict.AdmissionNames]. An empty name
	// selects no filter, which is what this table did before the field existed:
	// every write the policy can make room for is stored. An unknown name is a
	// programming error and panics, for the reason an unknown [Config.Policy]
	// is one.
	//
	// A filter and a policy are alternatives to each other rather than to
	// nothing, which is why criterion 10 ranks them together: a doorkeeper
	// in front of a cheap policy and an expensive policy on its own are two
	// ways of buying the same thing, and only a trace says which is worth it.
	// A policy that never discards an entry has no victim for a filter to weigh
	// a candidate against, so naming one alongside it panics rather than
	// building a store whose descriptor promises a defence it does not have.
	//
	// What it changes is which writes the store takes. The filter is asked
	// about a write that would displace a resident entry and about no other
	// write, so a store below its bound behaves exactly as it does without one,
	// and no read is ever refused or delayed by it. A write the filter turns
	// away fails with [ErrNotAdmitted], nothing is stored and nothing is
	// discarded, and [Table.Traits] names the filter so that a caller reading a
	// descriptor can see that this store refuses writes a store without one
	// would take.
	//
	// What it changes about a read is that a filtered store's reads pay for it,
	// and that is the whole of the cost this option carries. How often a key is
	// asked for is the question the filter exists to answer, and a read-through
	// cache asks for its keys far more often than it writes them, so the reads
	// have to reach the filter or the filter is answering a different question.
	// A read that finds an entry therefore adds one to [shard.sampling], and one
	// read in 2^[admissionReadShift] goes on to be counted in the filter's
	// sketch. No read is ever refused, and no read waits for another or for a
	// writer.
	//
	// The increment is not avoidable while the sampling is even: something has
	// to vary per read, and on a path every reader of a shard shares that is a
	// word written per read. [evict.ReadSampler] sets out the two cheaper
	// arrangements and why both leave most of a store's keys gathering no
	// evidence at all. BenchmarkGetWithAndWithoutAnAdmissionFilter is the pair
	// of numbers, taken from one tree, that says what the whole of it costs. A
	// store that names no filter pays none of it, which
	// TestOnlyAFilteredStorePaysForTheReadSampling holds it to.
	Admission string
}

// entry is what a shard's table stores under a key.
//
// The identifier is the entry's whole relationship with the eviction policy:
// the policy owns no keys, so the store hands it an opaque number and gets the
// same number back when it is time to discard.
//
// It is the key's hash and not a counter, and that is the difference between
// S3-FIFO working and not working. The policy remembers the identifiers of the
// entries it discarded and admits a returning one straight into its main queue,
// which is the whole of its admission decision. A counter gives a returning key
// a fresh identifier, so the ghost queue never recognises anything, and the
// policy degrades to a plain small-queue FIFO while still reporting itself as
// S3-FIFO. TestAGhostedKeyComesBackIntoTheMainQueue is what caught that and is
// what keeps it caught.
//
// Deriving the identifier from the key costs a collision now and then: two
// distinct keys in one shard whose hashes agree cannot both be tracked under
// the same number. The store resolves that by probing for the next free
// identifier, so the collision costs the second key the ghost queue's memory of
// it and nothing else. At the bound this engine defaults to, the chance that any
// two of a million keys share a full 64-bit hash is about one in thirty million,
// and sharding makes it rarer still because only a collision within one shard
// matters. It is resolved rather than merely improbable, because a store that
// panicked once in thirty million is a store nobody can debug.
type entry struct {
	rec engine.Record
	id  uint64
}

// owner is what an identifier resolves back to.
//
// The hash is kept rather than recomputed because eviction is on the write path
// of a full store, which means every write: rehashing the victim's key would put
// one hash of an arbitrarily long string on the path this design exists to keep
// short. The key shares its backing array with the copy the table holds, so this
// costs one pointer word per entry and not a second copy of the key.
type owner struct {
	key  string
	hash uint64
}

// shard is one independently locked partition, with its own table, its own
// eviction policy and its own share of the bound.
//
// The policy is per shard rather than per table so that eviction on one shard
// does not block the reads of another: a single policy over the whole store
// would put every read's Access and every write's Insert behind one lock, which
// is the serialisation the read path is built to avoid.
//
// The padding is not decoration. Without it several shards share a cache line,
// and two goroutines working on unrelated keys contend for that line as surely
// as if they shared a lock. TestShardFitsWholeCacheLines keeps it honest.
type shard struct {
	mu sync.RWMutex // 24 bytes

	// sampling advances once per read of this shard and is what the admission
	// filter's sampling varies on.
	//
	// It is a write, on a read, and it is here rather than avoided because
	// there is nothing else for an even sampler to vary on. A store's reads are
	// cyclic, so a decision taken from the key alone samples the same keys for
	// ever and never the rest, which for the rest is the same as counting no
	// reads at all: TestSamplingIsEvenWhateverOrderTheKeysAreReadIn is that
	// failure written down, and a number that advances only when something else
	// happens fails it too, because the pair of a frozen number and a fixed
	// read order is a cycle. Something has to change per read, and a number
	// that changes per read is a word that is written per read. What that costs
	// a read is measured by BenchmarkGetWithAndWithoutAnAdmissionFilter and
	// stated as a shape on [Config.Admission], so that a caller choosing a
	// filter is choosing it knowingly. A store with no filter never reaches
	// this at all.
	//
	// It is beside the lock, and not in what used to be the shard's padding at
	// the far end, because the read has just taken that lock: the line is
	// already fetched, and a word at the far end is a second line on every
	// read. TestTheSamplingNumberSharesTheLocksCacheLine keeps it here.
	//
	// Readers of one shard share it, which is no contention they did not
	// already have, because the read lock they all take sits on this line too.
	sampling atomic.Uint64

	tbl  *swiss.Table[entry]
	keys map[uint64]owner
	pol  evict.Policy // 16 bytes

	rev uint64
	// keyBytes and valBytes are the bytes of keys and of values this shard
	// holds, counted apart because the front end reports them as two numbers;
	// see [engine.Engine.Bytes]. An overwrite moves only the second of them.
	keyBytes int64
	valBytes int64
	minExp   int64
	capacity int64

	// lastVictim is the hash of the entry the policy most recently discarded
	// from this shard, and it is the bar an admission filter weighs a candidate
	// against. It is written under the write lock like the fields above it, and
	// it is meaningless when no filter is configured.
	//
	// It is the policy's own most recent answer to the question of what is
	// coldest here, and it is the only such answer that can be had without
	// harming the thing the filter defends. A policy names a victim only by
	// discarding it, so asking about the exact entry this write would displace
	// means discarding that entry to find out and putting it back when the
	// candidate loses, which tells the policy that its coldest entry is its
	// newest. Weighing against the entry the policy last gave up costs the
	// staleness of one eviction and tells the policy nothing untrue.
	//
	// Zero means this shard has never evicted anything, so the first write that
	// has to displace something is admitted unweighed: there is nothing yet to
	// weigh it against.
	lastVictim uint64

	// Padding to the end of the second line, so that the three counters below
	// start on the third. That is where they were put rather than where they
	// fell: none of them moves on an ordinary write, so a write that neither
	// evicts, nor is refused, nor finds the lock held touches the two lines
	// above and no more, which is what it touched before the byte total became
	// two numbers and took the word that used to end the second line.
	_ [cacheLine - (8+8+8+8+8+8)%cacheLine]byte

	evicted     atomic.Uint64
	rejected    atomic.Uint64
	contentions atomic.Uint64

	// Padding to a whole number of cache lines, so that the next shard in the
	// array starts on a fresh one. TestShardFitsWholeCacheLines is what holds
	// the sum to three lines, so a field added here fails a test rather than
	// quietly putting two shards on one line.
	_ [cacheLine - (8+8+8)%cacheLine]byte
}

// Table is a sharded swiss table with an eviction policy integrated into it.
type Table struct {
	shards []shard

	// scan is where the last reclamation walk of each shard stopped, in shard
	// order, and it is what stops the walk after it repeating the prefix the
	// last one paid for.
	//
	// A walk that is looking for room stops at the entries it needs, so what it
	// has learned when it stops is that the part of the shard it crossed is
	// holding nothing else it can use. That knowledge is a position and not a
	// deadline, so [shard.minExp] cannot hold it: a deadline gathered from part
	// of a shard is not the shard's, and writing it down as though it were
	// would leave the rest of the shard's expiries unreachable. It is held here
	// instead, and the next walk begins where the last one stopped.
	//
	// Beside the shards rather than in them, exactly as the admission filters
	// are and for the same reason: a shard is padded to whole cache lines and
	// there is nothing left in them. Several shards' positions therefore share
	// a line. What dirties it is a walk that has already taken that shard's
	// write lock and crossed part of the shard under it, and it dirties it once
	// at the end, so the line is not on any path a store spends its time on.
	//
	// Nothing has to be kept in step with it. A position that no longer holds
	// the entry it held is still a position to resume from, and the entry that
	// is there instead is one the walk had not looked at; see
	// [swiss.Table.RangeFrom].
	scan   []int
	hasher ihash.Hasher

	onEvict func(key string, r engine.Record)

	// onChange is the front end's publication hook. It is called from inside
	// the section a change is applied in, because the order a subscriber needs
	// only exists in there; see [engine.ChangeHook]. Nil when nothing is
	// subscribed to the table, which is a plain field rather than an atomic
	// because it is installed before the table is shared.
	onChange engine.ChangeHook

	// adm holds one admission slot per shard, or is nil when no filter was
	// named. Its nilness is what every path that could consult a filter tests
	// first, which is the whole of what a store without one pays for the
	// feature.
	//
	// The filters are per shard and not one per table because the sketch counts
	// every write in a counter of its own and its sample counter is a single
	// word: one filter for the whole store would put an atomic add on one cache
	// line on every write in the store, which is the serialisation the shards
	// exist to avoid. The counters are sized from each shard's share of the
	// bound, so a store at the default bound holds the same number of them
	// either way; a store bounded far below its shard count times the sketch's
	// own floor pays for more counters than its entries need, and that is
	// memory rather than time.
	//
	// They are held here rather than in the shards because a shard is padded to
	// whole cache lines and this would not fit in what is left.
	adm []admission

	policy     string
	admission  string
	samples    int
	seed       uint64
	maxEntries int64
}

// admission is one shard's admission filter and everything that belongs to it.
//
// It is padded to a whole cache line for the reason the shard is: the refusal
// counter is written on the write path of a full shard, and two shards whose
// counters shared a line would contend through the hardware however carefully
// their locks are separated. TestAnAdmissionSlotFitsAWholeCacheLine keeps the
// arithmetic honest.
type admission struct {
	// filter is allocated once and never replaced, because [Table.Get] samples
	// reads into it with no lock held and an interface value swapped under a
	// lock its readers do not take is a data race: two words that are not
	// written together, so the pair a reader sees could be one filter's type
	// with another's data. [Table.Clear] calls Reset on it instead.
	filter evict.Admission

	// reads decides which of this shard's reads the filter is told about. It
	// holds the rate and nothing else; the counter it samples against lives on
	// the shard, where a read has already paid for the line.
	reads evict.ReadSampler

	// refused counts the writes this shard's filter turned away, which is the
	// part of Rejected that a larger bound would not have helped.
	refused atomic.Uint64

	_ [cacheLine - (16+8+8)%cacheLine]byte
}

// admissionReadShift is k in one sampled read in 2^k, for the reads the filter
// is told about.
//
// One in sixteen is enough that most reads pay the shard's own increment and
// nothing more, and frequent enough that a key read the hundreds of times a
// resident of a read-through cache is read reaches the sketch's four-bit
// counters well before they saturate. What sets the ceiling on it is the
// comparison the filter has to win: a resident read R times gathers about
// R/2^k sightings and a scan key written W times gathers W, so a rate that
// leaves those two level leaves the resident undefended.
// TestAResidentSetSurvivesAScanThatWritesEachKeyTwice is sized against this
// value and is what would fail if it grew. A key read fewer than sixteen times
// may contribute no sighting at all, which is the accuracy this trades away.
const admissionReadShift = 4

// ErrNotAdmitted reports that the admission filter turned a new entry away: the
// shard was full, the filter judged the entry not worth the one it would have
// displaced, and so nothing was stored and nothing an operation can see was
// discarded.
//
// The one thing that may have gone is an entry whose deadline had already
// passed, which the refusal path reclaims before it refuses because a store
// whose room is held by those has the room; see [Table.reclaimExpiredLocked].
// Such an entry was absent to every operation before it went, so nothing a
// caller could have read was lost, and the front end publishes it as the expiry
// it is.
//
// It wraps [iqkvs.ErrCapacity] because to a caller it is the same class of
// refusal as a store whose policy will not make room, and every caller that
// already tests for that goes on working. What it adds is which of the two
// happened, and they are answered differently: a capacity refusal wants a
// larger bound or a policy that evicts, and this one wants a key the workload
// asks for more than once.
var ErrNotAdmitted = fmt.Errorf(
	"iqkvs: bounded: the admission filter did not admit the new entry, so nothing was stored and nothing was evicted: %w",
	iqkvs.ErrCapacity)

// New returns a bounded table.
//
// It panics on a configuration that cannot work: a negative bound, a policy
// name that is not one of [PolicyNames], or an admission filter that is not one
// of [evict.AdmissionNames]. All three are programming errors, and finding them
// at the first eviction rather than at construction would be far worse.
func New(cfg Config) *Table {
	if cfg.MaxEntries < 0 {
		panic("iqkvs: bounded: MaxEntries must not be negative")
	}
	maxEntries := cfg.MaxEntries
	if maxEntries == 0 {
		maxEntries = DefaultMaxEntries
	}

	shards := cfg.Shards
	if shards <= 0 {
		shards = 64
	}
	// A bound smaller than the shard count would leave some shards a capacity of
	// zero, and a shard that can hold nothing evicts whatever it is given. The
	// bound is the promise; the shard count is a tuning parameter, so the shard
	// count is what gives way.
	if int64(shards) > maxEntries {
		shards = int(maxEntries)
	}

	h := cfg.Hasher
	if h == nil {
		h = ihash.NewMaphash()
	}

	t := &Table{
		shards:     make([]shard, shards),
		scan:       make([]int, shards),
		hasher:     h,
		onEvict:    cfg.OnEvict,
		policy:     cfg.Policy,
		admission:  cfg.Admission,
		samples:    cfg.PolicySamples,
		seed:       cfg.PolicySeed,
		maxEntries: maxEntries,
	}
	if t.policy == "" {
		t.policy = DefaultPolicy
	}
	if _, ok := newPolicy(t.policy, evict.Config{}); !ok {
		panic("iqkvs: bounded: unknown eviction policy " + t.policy)
	}
	if t.admission != "" {
		if _, ok := evict.NewAdmission(t.admission, evict.Config{}); !ok {
			panic("iqkvs: bounded: unknown admission filter " + t.admission)
		}
		if t.policy == RejectPolicy {
			// A filter decides which of two entries keeps the slot, and a
			// policy that never gives a slot up never poses that question: the
			// gate would not arm, the filter would refuse nothing, and the
			// table would still name it in its traits. A caller reading that
			// descriptor would see a defence that is not there, which is worse
			// than being told the pair is meaningless.
			panic("iqkvs: bounded: the reject policy never discards an entry, so an admission " +
				"filter has no victim to weigh a candidate against")
		}
		// The slice is allocated only when a filter was named, because its
		// nilness is what every path that could consult a filter tests to find
		// out whether there is one at all.
		t.adm = make([]admission, shards)
	}

	// The remainder is spread over the first shards rather than dropped, so that
	// the shard capacities add up to exactly the bound the caller asked for.
	base := maxEntries / int64(shards)
	over := maxEntries % int64(shards)
	for i := range t.shards {
		s := &t.shards[i]
		s.capacity = base
		if int64(i) < over {
			s.capacity++
		}
		t.resetShard(i, cfg.ExpectedEntries/shards+1)
	}
	return t
}

// resetShard gives a shard an empty table, an empty identifier map, a fresh
// policy and a fresh admission filter. It is construction and [Table.Clear]
// sharing one body, so that a cleared store cannot differ from a new one.
//
// It takes the shard's index rather than the shard, because the filters are
// held beside the shards rather than in them: a shard is padded to whole cache
// lines and a filter would not fit in what is left.
func (t *Table) resetShard(i, hint int) {
	s := &t.shards[i]
	// The table is about to be replaced, so a position into the old one says
	// nothing about the new one. It is only a hint, and a hint that is wrong
	// costs a walk rather than an entry, but starting a fresh shard in the
	// middle of nowhere is not worth the sentence it would need.
	t.scan[i] = 0
	if int64(hint) > s.capacity {
		hint = int(s.capacity)
	}
	s.tbl = swiss.New[entry](hint)
	s.keys = make(map[uint64]owner, hint)
	// The policy's capacity is this shard's share, because it is this shard's
	// entries that the policy is ranking. S3-FIFO sizes its small queue from it.
	pol, _ := newPolicy(t.policy, evict.Config{
		Capacity: s.capacity,
		Samples:  t.samples,
		Seed:     t.seed,
	})
	s.pol = pol
	if a := t.adm; a != nil {
		switch {
		case a[i].filter != nil:
			// A clear, which resets the filter rather than replacing it: reads
			// reach it without this lock, so the value may not be swapped. The
			// sampler needs nothing, because it holds a counter and no
			// identifiers.
			a[i].filter.Reset()
		default:
			// Sized from this shard's share for the reason the policy is: it is
			// this shard's keys the filter is estimating. The seed is the
			// policy's, so that one seed reproduces the whole of a store's
			// behaviour.
			a[i].filter, _ = evict.NewAdmission(t.admission, evict.Config{
				Capacity: s.capacity,
				Samples:  t.samples,
				Seed:     t.seed,
			})
			a[i].reads = evict.NewReadSampler(admissionReadShift)
			s.sampling.Store(0)
		}
	}
	s.keyBytes = 0
	s.valBytes = 0
	s.minExp = 0
	// A cleared store has evicted nothing, so it has no bar to weigh a
	// candidate against, exactly as a new one has none.
	s.lastVictim = 0
}

// Hash returns the hash of a key.
func (t *Table) Hash(key string) uint64 { return t.hasher.String(key) }

// shardFor returns the shard a hash belongs to.
func (t *Table) shardFor(h uint64) *shard { return &t.shards[ihash.Shard(h, len(t.shards))] }

// Get returns the record for a key, records the read with the eviction policy,
// and, on a store that named an admission filter, offers a sample of the reads
// to that filter as well.
//
// The policy call is outside the shard lock and after the expiry filter. Outside
// the lock because with the default policy it is two atomic operations on a
// padded stripe and holding a lock across them would make every read of the
// shard wait for them; after the filter because an entry whose expiry has passed
// is absent to the caller, and warming a dead entry's identifier would cost a
// live entry its place.
//
// The policy is taken out of the shard under the read lock even though it is
// called outside it. [Table.Clear] replaces that field under the write lock, and
// an interface value is two words that are not written together, so reading the
// field unlocked is a data race: the pair could be one policy's type with
// another's data. Reading a policy that Clear has just discarded is harmless by
// contrast, because a read is only ever a hint to the policy and this one is
// about an entry the clear has removed anyway.
func (t *Table) Get(h uint64, key string, now int64) (engine.Record, bool) {
	s := t.shardFor(h)
	s.mu.RLock()
	e, ok := s.tbl.Get(h, key)
	pol := s.pol
	s.mu.RUnlock()

	if !ok || e.rec.Expired(now) {
		return engine.Record{}, false
	}
	pol.Access(e.id)
	// Tested here rather than only inside, so that a store with no filter, which
	// is every store that has not asked for one, pays a load and a branch on a
	// field it has already fetched and makes no call at all. That branch is not
	// nothing and is as near to nothing as a feature chosen at run time gets in
	// one function: the filter=none arm of
	// BenchmarkGetWithAndWithoutAnAdmissionFilter is what it is worth against a
	// build with none of this in it.
	if t.adm != nil {
		t.recordReadSample(s, h)
	}
	return e.rec, true
}

// Update applies fn to a key.
//
// It returns [iqkvs.ErrCapacity] when the write needs room the policy will not
// make, which with every policy but reject means the store was configured with
// a capacity of zero, and [ErrNotAdmitted], which wraps it, when the write
// needs room the admission filter will not spend a resident entry on.
func (t *Table) Update(h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	s := t.shardFor(h)
	if !s.mu.TryLock() {
		s.contentions.Add(1)
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	return t.applyLocked(s, h, key, now, fn)
}

// claimIDLocked returns the identifier a new key will be tracked under.
//
// It is the key's hash, moved on to the next free number when another resident
// key already holds it. Zero is skipped because the policies' read ring uses it
// as its empty-slot marker and drops a read recorded under it, which would make
// one key in eighteen quintillion invisible to the policy.
func (s *shard) claimIDLocked(h uint64) uint64 {
	id := h
	for {
		if id == 0 {
			id = 1
		}
		if _, taken := s.keys[id]; !taken {
			return id
		}
		id++
	}
}

// applyLocked runs one update against a shard whose write lock is held.
func (t *Table) applyLocked(s *shard, h uint64, key string, now int64, fn engine.UpdateFunc) (engine.Result, error) {
	// Two views of the same entry. One whose expiry has passed and which no
	// sweep has reached is absent to every operation and is still occupying
	// both a slot and a place in the eviction policy: prev and present are what
	// is physically there and drive the removal, the accounting and the
	// capacity, while cur and found are what an operation sees and drive the
	// callback and the result. Collapsing them counts a key twice on every
	// overwrite of an expired entry and skips the deletion of one entirely.
	stored, present := s.tbl.Get(h, key)
	prev := stored.rec
	cur, found := prev, present
	if found && cur.Expired(now) {
		cur, found = engine.Record{}, false
	}

	next, action, err := fn(cur, found, present)
	if err != nil {
		return engine.Result{}, err
	}

	res := engine.Result{Action: action, Prev: cur, PrevFound: found, PrevPresent: present}
	switch action {
	case engine.ActionSet:
		// Room is made before the write and not after it, so the table is never
		// over its bound even momentarily and a write that cannot fit leaves
		// nothing half done.
		counted := false
		if !present {
			var err error
			if counted, err = t.makeRoomLocked(s, h, now, 1); err != nil {
				return engine.Result{}, err
			}
		}

		s.rev++
		next.Ver = s.rev
		id := stored.id
		if !present {
			id = s.claimIDLocked(h)
			s.keys[id] = owner{key: key, hash: h}
		}
		s.tbl.Put(h, key, entry{rec: next, id: id})
		// An overwrite reinserts the same identifier, which the policy treats as
		// a cost update and not as a new entry: a write is not evidence of
		// popularity, and letting it reorder the policy would let a writer keep
		// an entry nobody reads.
		s.pol.Insert(id, 1)
		// One write is one sighting, and the gate has already taken this
		// write's when it weighed the key against a resident. Counting it twice
		// would give an entry that had to fight for its place a head start over
		// one that was stored into room the shard already had.
		if !counted {
			t.recordSightingLocked(h)
		}
		res.Next = next

		s.valBytes += int64(len(next.Val)) - int64(len(prev.Val))
		if !present {
			s.keyBytes += int64(len(key))
		}
		if next.Exp != 0 && (s.minExp == 0 || next.Exp < s.minExp) {
			s.minExp = next.Exp
		}

	case engine.ActionDelete:
		if present {
			s.tbl.Delete(h, key)
			delete(s.keys, stored.id)
			s.pol.Remove(stored.id)
			s.keyBytes -= int64(len(key))
			s.valBytes -= int64(len(prev.Val))
		}

	case engine.ActionNone:
	}
	// Published before the shard is released, and therefore after any eviction
	// this write caused and before any eviction a later write to this shard
	// causes. That is what stops a subscriber being told an entry was evicted
	// before it is told the entry was written; see [engine.ChangeHook].
	t.publishChangeLocked(key, res)
	return res, nil
}

// makeRoomLocked evicts until a shard can take add more entries, having first
// asked the admission filter whether the new entry is worth what that would
// cost.
//
// The filter is asked here and nowhere else on the single-key path, because
// here is where the store first knows that this write displaces a resident
// entry: a write into a shard that is below its share of the bound displaces
// nothing, so there is nothing to weigh it against and the filter is not
// consulted at all. That is the whole of the gate's cost when a store is not
// full, and it is why a configured filter changes nothing until the bound
// bites.
//
// A candidate that is the shard's own last victim is admitted unweighed, and
// that arm is not an optimisation. Weighing it would compare a key's estimate
// against its own, which is a tie, and a tie goes to the incumbent, so the key
// the store has just discarded could never be written back: the read miss,
// fetch and write back that is the commonest write a cache takes would be
// refused for as long as the shard did not evict again, and every refusal
// raised the candidate's own estimate, which is the bar, so the shard sealed
// against every other key too. There is nothing to weigh in any case. The
// incumbent here is the store's stale memory of the candidate rather than a
// resident entry, and a key the store gave up and is being asked for again is
// the very evidence a filter is looking for.
//
// It reports whether the filter counted the candidate, so that the write which
// follows does not count it a second time.
//
// Neither refusal is made on entries that nothing can see. The room this needs
// is measured against what the shard physically holds, which is right and is
// what the bound has always counted: an entry whose deadline has passed still
// occupies its slot until something reclaims it. What may not be built on that
// count is a result, and a refusal is a result. So on the path where this would
// turn a write away, and only there, the slots that are being held by entries
// no operation can see are taken back first; see [Table.reclaimExpiredLocked].
// Without that a filtered store whose entries had all expired refused every
// write for ever, on every policy, while the same store with no filter took
// them, and a store with the reject policy did the same with no filter at all.
func (t *Table) makeRoomLocked(s *shard, h uint64, now, add int64) (bool, error) {
	need := int64(s.tbl.Len()) + add - s.capacity
	if need <= 0 {
		return false, nil
	}
	// The shard the key belongs to, worked out again rather than passed in,
	// because it is one modulo and it is only ever taken on the path that has
	// already decided to evict something.
	idx := ihash.Shard(h, len(t.shards))
	counted := false
	if a := t.admissionFor(h); a != nil && s.lastVictim != 0 && h != s.lastVictim {
		// The key's hash and not its policy identifier, both here and for the
		// victim, because the filter's whole purpose is to hold an opinion
		// about keys the store is not holding, and a key the store is not
		// holding has no policy identifier. The hash is the key's own, so a key
		// that leaves and comes back brings its frequency with it, and the
		// identifier is claimed at insertion and moved on when another resident
		// key already holds it.
		//
		// Every entry in this table costs one, exactly as Insert charges it, so
		// the two costs are one and the comparison is of the frequencies alone.
		if !a.filter.Admit(h, 1, s.lastVictim, 1) {
			// The filter has said this candidate is not worth a resident entry.
			// That answer is only about the entries there are, so it is only an
			// answer while the room it is refusing is being held by one of them.
			if need-t.reclaimExpiredLocked(s, idx, now, need, nil) <= 0 {
				return true, nil
			}
			a.refused.Add(1)
			s.rejected.Add(1)
			return true, ErrNotAdmitted
		}
		counted = true
	}
	freed := t.evictLocked(s, need, nil)
	if freed < need {
		// The policy will not give up the rest, which for every policy but
		// reject means a shard whose capacity is zero. The entries whose
		// deadlines have passed are not the policy's to refuse, and taking them
		// back here is what stops a store that rejects rather than evicting
		// from sealing itself against every write once its entries expire.
		freed += t.reclaimExpiredLocked(s, idx, now, need-freed, nil)
	}
	if freed < need {
		s.rejected.Add(1)
		return counted, iqkvs.ErrCapacity
	}
	return counted, nil
}

// reclaimExpiredLocked removes up to want entries of a shard whose deadline has
// passed, and reports how many it removed. The shard's write lock is held.
//
// This is the accounting rule this engine settled on, applied to a refusal: the
// removal and the capacity follow what is physically there, and the result an
// operation is given follows what that operation can see. An entry past its
// deadline is absent to every operation, so a store whose slots are all held by
// those has room, and a caller told otherwise has been refused on behalf of
// entries that are not there as far as they are concerned. A caller who has
// really run out of room is refused exactly as before, because this frees
// nothing when there is nothing expired to free.
//
// A shard holding no passed deadline pays one load and one comparison, which is
// what [shard.minExp] is for, and the walk stops as soon as it has what it was
// asked for rather than sweeping the shard.
//
// The removals go through the eviction callback rather than the sweeper's,
// because the front end already has a rule for an entry the policy discarded
// whose deadline had passed and it is exactly this one: the entry count follows
// the physical removal, while the event and the counters follow what an
// operation could see, so it is published as the expiry it is rather than as an
// eviction. Announcing nothing would instead leave the front end's count of its
// own entries wrong for the life of the store.
func (t *Table) reclaimExpiredLocked(s *shard, idx int, now, want int64, price *pricing) int64 {
	if want <= 0 || s.minExp == 0 || s.minExp > now {
		return 0
	}
	doomed, next, whole := s.expiredLocked(now, int(want), &t.scan[idx])
	for _, o := range doomed {
		// Re-priced exactly as an eviction is, and for the same reason: a batch
		// counted a key it is already holding as a slot it owns, and a key that
		// has gone is a slot it has to take again. [pricing.victim] says which
		// removals move the price.
		if price != nil {
			price.victim(o)
		}
		e, deleted := s.tbl.Delete(o.hash, o.key)
		if !deleted {
			panic("iqkvs: bounded: an entry chosen for expiry was not there to remove")
		}
		delete(s.keys, e.id)
		// The policy is told, for the reason [Table.SweepShard] gives: an
		// expired entry left in it is eventually named as a victim and the
		// store is then asked to discard a key it no longer holds.
		s.pol.Remove(e.id)
		s.keyBytes -= int64(len(o.key))
		s.valBytes -= int64(len(e.rec.Val))
		s.evicted.Add(1)
		if t.onEvict != nil {
			t.onEvict(o.key, e.rec)
		}
	}
	if whole {
		s.minExp = next
	}
	// The bar the filter weighs candidates against is deliberately not moved.
	// It is the policy's own most recent answer to what is coldest here, and an
	// entry that expired was nobody's choice.
	return int64(len(doomed))
}

// expiredLocked names up to want entries of a shard whose deadline has passed,
// and reports the earliest deadline among the entries it leaves behind.
//
// That deadline is the shard's own only when this reports that it walked the
// whole shard. A walk told to stop as soon as it had what it was asked for has
// not seen the rest, so its idea of the next deadline is a minimum over part of
// the shard and must not be written down as the shard's; see
// [shard.minExp] for which direction is the safe one to be wrong in.
//
// scan is where such a walk resumes and where it records that it stopped, and a
// nil one asks for the whole shard from the beginning however much it finds,
// which is what a sweep wants. It is the other half of what a walk that stops
// early has learned, and the half a deadline cannot carry: see [Table.scan] for
// why the knowledge is a position, and what it was costing to throw it away.
//
// It is shared with [Table.SweepShard] so that the walk which reclaims on the
// write path and the walk the sweeper makes cannot come to disagree about what
// expired means.
func (s *shard) expiredLocked(now int64, want int, scan *int) (doomed []owner, next int64, whole bool) {
	whole = true
	stopEarly := scan != nil
	start := 0
	if stopEarly {
		start = *scan
	}
	stopped := s.tbl.RangeFrom(start, func(_ string, e entry) bool {
		if e.rec.Exp == 0 {
			return true
		}
		if e.rec.Expired(now) && len(doomed) < want {
			// The hash comes from the identifier map rather than from the
			// hasher, because it is already there: rehashing every expired key
			// would make a walk cost one hash of an arbitrarily long string per
			// entry for a number the store wrote down when it stored it.
			o, known := s.keys[e.id]
			if !known {
				panic("iqkvs: bounded: the table holds an entry the identifier map has forgotten")
			}
			doomed = append(doomed, o)
			if stopEarly && len(doomed) == want {
				whole = false
				return false
			}
			return true
		}
		if next == 0 || e.rec.Exp < next {
			next = e.rec.Exp
		}
		return true
	})
	if stopEarly {
		// Where it stopped, which is where the entry it is about to remove was:
		// the removal puts another entry in that place, so the next walk starts
		// on an entry rather than on the hole this one made. A walk that got
		// all the way round leaves the position where it began, because that is
		// where the part it has just found nothing in ends.
		*scan = stopped
	}
	return doomed, next, whole
}

// admissionFor returns the admission slot belonging to a key's shard, or nil
// when no filter was configured.
//
// The nil test comes first and is the whole of what a store without a filter
// pays for the feature, on the read path as well as the write path.
func (t *Table) admissionFor(h uint64) *admission {
	if t.adm == nil {
		return nil
	}
	return &t.adm[ihash.Shard(h, len(t.shards))]
}

// recordSightingLocked counts one request for a key with that key's shard's
// admission filter.
//
// It is called from inside the shard's write lock, because that is where the
// filter belonging to the shard may be read: [Table.Clear] replaces it under
// the same lock. Every write is counted here and no read is, because the
// counting it does is several atomic read-modify-writes and a read that did it
// would spend more than the filter defends; a read reaches the filter through
// [Table.recordReadSample], which does it for a sample of them and for no
// others.
func (t *Table) recordSightingLocked(h uint64) {
	if a := t.admissionFor(h); a != nil {
		a.filter.Record(h)
	}
}

// recordReadSample offers one read to the admission filter's sampler, and is
// called with no lock held.
//
// The key's hash and not the entry's policy identifier, because the filter
// holds opinions about keys the store is not holding and weighs candidates
// under their hashes. The two agree for every key but the rare one whose
// identifier was probed on past a collision, and giving the filter the hash
// means the evidence a key gathered while resident is still that key's evidence
// when it comes back.
//
// This is what makes a read evidence at all. Without it the filter ranks keys
// by how often they are written, so a read-through cache's resident set, which
// is written once and read for ever, looks exactly like the scan it is being
// defended against.
//
// What a read pays for it is one atomic increment of [shard.sampling], and then
// the filter's own counting on one read in 2^[admissionReadShift]. The
// increment is the part that cannot be avoided rather than the part that was
// not thought about: an even sampler has to have something that varies per
// read, and a thing that varies per read is a word written per read. It is
// stated as a shape on [Config.Admission] and measured by
// BenchmarkGetWithAndWithoutAnAdmissionFilter, and a store with no filter
// reaches the nil test in [Table.Get] and stops.
//
// No lock is held. The filter counts with atomics alone and the slot it is
// read out of is written once at construction, which is why [Table.Clear]
// resets a filter rather than replacing it.
//
// [Table.Get] has already established that there is a filter before calling
// this, and this asks again, because the other callers of [Table.admissionFor]
// have not.
func (t *Table) recordReadSample(s *shard, h uint64) {
	a := t.admissionFor(h)
	if a == nil {
		return
	}
	if !a.reads.Sample(h, s.sampling.Add(1)) {
		return
	}
	a.filter.Record(h)
}

// evictLocked discards entries the policy chooses and reports how many it
// removed.
//
// It never calls Remove for a victim: [evict.Policy.Evict] has already dropped
// them, and telling the policy again would decrement its counts twice.
//
// The pricing is nil everywhere except under a batch's reservation, which is
// the one caller whose idea of how much room it needs can be changed by which
// entries this discards.
func (t *Table) evictLocked(s *shard, need int64, price *pricing) int64 {
	var freed int64
	for _, id := range s.pol.Evict(need) {
		o, known := s.keys[id]
		if !known {
			// The policy contract is that a store gets back exactly the
			// identifiers it put in. This is that contract failing, which means
			// the policy and the table have diverged and every later eviction
			// would discard the wrong key or none. It is the same class of
			// invariant break as the swiss table's load bound, and it is
			// reported the same way rather than silently doing less.
			panic("iqkvs: bounded: the eviction policy named an entry the table does not hold")
		}
		if price != nil {
			price.victim(o)
		}
		e, deleted := s.tbl.Delete(o.hash, o.key)
		if !deleted || e.id != id {
			panic("iqkvs: bounded: the identifier map and the table disagree about a victim")
		}
		delete(s.keys, id)
		s.keyBytes -= int64(len(o.key))
		s.valBytes -= int64(len(e.rec.Val))
		// The bar the next candidate is weighed against, when a filter is
		// configured. It is stored unconditionally because the line is being
		// written anyway by the accounting either side of it, so a test for
		// whether anybody will read it would cost more than the store does.
		s.lastVictim = o.hash
		freed++
		s.evicted.Add(1)
		if t.onEvict != nil {
			t.onEvict(o.key, e.rec)
		}
	}
	return freed
}

// planned is one key's decided update, held between the batch's decision phase
// and its application phase.
//
// The two booleans about presence are not the same thing. found is what the
// callback was shown, which is the logical view: an entry whose expiry has
// passed is absent to it. phys is whether the shard physically held the key
// when the batch was decided, expired entries included, which is the view the
// bound is charged against. Neither can change while the batch runs, because
// every shard it touches is locked for the whole of it.
//
// firstStep, nextStep and class are what let the application run a key's
// decisions together and run the keys in an order that never takes a slot
// before the batch's own deletions have given theirs back. nextStep chains a
// key's decided steps in the order they were given and firstStep names the
// first of them, so every decided step of a key agrees on where its group
// starts. A step that decides nothing changes nothing in the table, so it is a
// group of one wherever it lands. class is the key's whole effect on the
// shard's occupancy and is meaningful on the first step of a group alone.
//
// The whole of this fits in the ninety-six bytes the plan took before it carried
// any of it, because the batch's decision walks the plan once per key looking
// for earlier steps with the same key, and how wide a step is decides how much
// memory that walk reads.
type planned struct {
	key       string
	next      engine.Record
	cur       engine.Record
	firstStep int32
	nextStep  int32
	action    engine.Action
	class     int8
	found     bool
	phys      bool
	// vis is the physical view the callback was shown, which is phys adjusted
	// by the earlier steps of the same batch that decided this key: a batch
	// that sets a key and then updates it again shows the second step a key
	// that is there, whatever the shard held when the batch was decided. It is
	// carried because the result reports what the callback was told and a
	// fresh read at application time cannot know what the batch itself has
	// decided, which is what made a batch position disagree with its own
	// callback. It fits in the padding the fields above it already leave.
	vis bool
	// gated records that the admission filter has already counted this step's
	// key, so that applying the step does not count the same write twice. It
	// fits in the padding the fields above it already leave, so the width this
	// type's own comment is about is the width it was.
	gated bool
}

// superseded reports whether this key is decided again later in the same batch.
//
// Such a step still runs, because a key set twice is written twice, but it
// cannot be the step that says what the batch leaves behind, so the room the
// batch needs is priced from the last decided step for each key alone. That is
// exactly the step with nothing chained after it, which is why this is asked of
// the chain rather than recorded a second time beside it.
func (p *planned) superseded() bool { return p.nextStep >= 0 }

// The classes a key falls into, which are also the order the application runs
// them in: a key that gives a slot back before one that neither gives nor takes,
// and both before one that takes a slot.
const (
	classFrees   int8 = 0
	classNeutral int8 = 1
	classTakes   int8 = 2
)

// heldKeys is the set of keys a batch has counted on the table already holding.
//
// It is built the first time eviction takes one of them and never otherwise, and
// it is shared by every shard's pricing, so the plan is read for it once for the
// whole batch rather than once per shard. A key belongs to exactly one shard, so
// one set over the whole batch answers for all of them.
type heldKeys struct {
	names map[string]struct{}
}

// build reads the plan into the set.
//
// Only a key with a decision the batch will act on and which the table was
// holding when the batch was decided can be in it, because those are the only
// keys whose eviction changes what the batch costs.
func (k *heldKeys) build(plan []planned) {
	k.names = make(map[string]struct{}, len(plan))
	for i := range plan {
		p := &plan[i]
		if p.phys && !p.superseded() && p.action != engine.ActionNone {
			k.names[p.key] = struct{}{}
		}
	}
}

// pricing is what one shard's reservation needs to know about the entries
// eviction takes away from it.
//
// gain is the number of entries the batch will leave in the shard over and above
// what is there now, and it is the whole of what the reservation is priced on.
// resident is a filter over the hashes of the batch's keys that this shard is
// holding, because those are the only entries whose eviction can move that
// number.
type pricing struct {
	plan     []planned
	held     *heldKeys
	resident uint64
	gain     int64
}

// victim re-prices the batch for an entry eviction has just removed.
//
// Evicting a key the batch was going to write over, or one it was going to
// delete, moves the price by exactly one and in the same direction for both: an
// overwrite of a key that has gone is a new entry rather than a replacement, and
// a delete of a key that has gone frees nothing. Every other eviction leaves the
// price alone.
//
// Nothing here is proportional to the size of the batch. Recognising an eviction
// that does not concern the batch is one test of one word, and recognising one
// that does is one map lookup against a set built at most once. Answering the
// same question by walking the plan per eviction is what made the write path of a
// store at its bound, which is every write a cache at its bound takes, slower
// than it was before the batch was priced correctly at all.
func (p *pricing) victim(o owner) {
	if p.resident&(uint64(1)<<(o.hash&63)) == 0 {
		return
	}
	if p.held.names == nil {
		p.held.build(p.plan)
	}
	if _, ours := p.held.names[o.key]; ours {
		p.gain++
	}
}

// UpdateMany applies fn to several keys.
//
// An atomic batch decides everything before it changes anything, so a rejected
// batch leaves no trace an operation can see. A batch the admission filter
// turns away discards nothing a caller could have read, because the filter is
// asked before the reservation evicts; what it may have taken back first is the
// room held by entries whose deadlines had passed, which no operation could see
// in any case. Eviction is the one exception and is not part of the
// batch: room for the batch's new entries is made after the decision and before
// the application, so a batch that then fails for capacity may have evicted. An
// eviction is not one of the batch's writes and undoing it would mean putting
// back an entry the policy has already forgotten.
//
// The room is priced on what the batch will leave behind rather than on the
// order its steps happen to run in, and the application then makes no room of
// its own, which is what makes the promise above true. Charging the bound step
// by step instead would evict a live key to make room for an entry the same
// batch is about to remove.
//
// So that pricing the batch on its result does not make the shard hold the
// batch's peak, the application runs the keys that give a slot back before the
// keys that take one, and runs each key's steps together. No other goroutine can
// see the difference, because every shard the batch touches is locked for the
// whole of it. What can see it is the table: a shard let up to the peak grows
// its index to fit it and never gives that memory back, so a batch of a thousand
// sets and a thousand deletes into a store at its bound left the index at twice
// the size the bound asks for, for the life of the store. The only excursion
// left is the single entry a batch occupies when it adds a key it has not seen
// and then removes it again, which is what
// TestAnAtomicBatchIsPricedOnWhatItLeavesBehind asks for.
func (t *Table) UpdateMany(hs []uint64, keys []string, now int64, fn engine.BatchFunc, atomicBatch bool) ([]engine.Result, error) {
	results := make([]engine.Result, len(keys))

	if !atomicBatch {
		for i, k := range keys {
			r, err := t.Update(hs[i], k, now, func(cur engine.Record, found, present bool) (engine.Record, engine.Action, error) {
				return fn(i, cur, found, present)
			})
			if err != nil {
				return results, err
			}
			results[i] = r
		}
		return results, nil
	}

	order := t.lockOrder(hs)
	for _, idx := range order {
		t.shards[idx].mu.Lock()
	}
	defer func() {
		// Released in reverse order, mirroring acquisition.
		for _, idx := range slices.Backward(order) {
			t.shards[idx].mu.Unlock()
		}
	}()

	plan := make([]planned, len(keys))

	for i, k := range keys {
		idx := ihash.Shard(hs[i], len(t.shards))
		s := &t.shards[idx]

		stored, phys := s.tbl.Get(hs[i], k)
		cur, found := stored.rec, phys
		if found && cur.Expired(now) {
			cur, found = engine.Record{}, false
		}
		// An earlier step of this batch may already have decided this key's
		// fate. Its decision is what the later step must see. The latest earlier
		// step that decided anything is remembered as well, because this step,
		// if it decides anything itself, is what supersedes it.
		prevDecided := -1
		for j := range i {
			// The hash is tested first, and it is what this walk reads. Two
			// steps for one key have one hash, so a mismatch settles it without
			// touching the plan at all, and the hashes are eight bytes each
			// against the plan's ninety-six: on a batch of a thousand keys this
			// walk is the batch's largest single cost, and which array it reads
			// decides most of it. Nothing else is tracked here for the same
			// reason. Two more values carried across this walk cost a fifth of
			// the whole batch on a thousand keys, because they are two more
			// values live across a loop the compiler otherwise keeps in
			// registers.
			if hs[j] != hs[i] || plan[j].key != k {
				continue
			}
			if plan[j].action != engine.ActionNone {
				prevDecided = j
			}
			switch plan[j].action {
			case engine.ActionSet:
				cur, found = plan[j].next, !plan[j].next.Expired(now)
				if !found {
					cur = engine.Record{}
				}
			case engine.ActionDelete:
				cur, found = engine.Record{}, false
			case engine.ActionNone:
			}
		}

		// The physical view the callback is handed, which is what a decision
		// about space is taken on. It is derived from what the walk found
		// rather than carried through the walk, because the last earlier step
		// that decided anything is what left the slot as it is: a set filled it
		// and a delete emptied it, whatever either could see. The walk above
		// says why nothing more is carried through it, and nothing more has to
		// be: the answer is already in the step it remembered.
		present := phys
		if prevDecided >= 0 {
			present = plan[prevDecided].action == engine.ActionSet
		}

		next, action, err := fn(i, cur, found, present)
		if err != nil {
			return results, err
		}
		// The step that heads this key's group. A step that decides nothing
		// changes nothing in the table, so it is a group of its own wherever it
		// is applied; a step that decides something joins the group its key's
		// earlier decisions are already in, and the previous decision is where
		// that group's head is recorded, so no more than that has to be carried
		// through the walk above.
		firstStep := int32(i)
		if action != engine.ActionNone && prevDecided >= 0 {
			firstStep = plan[prevDecided].firstStep
		}
		plan[i] = planned{
			key:       k,
			next:      next,
			cur:       cur,
			firstStep: firstStep,
			nextStep:  -1,
			action:    action,
			class:     classNeutral,
			found:     found,
			phys:      phys,
			vis:       present,
		}
		// Marking only the most recent earlier decision is enough to mark them
		// all, because that step marked its own predecessor when it was decided.
		if action != engine.ActionNone && prevDecided >= 0 {
			plan[prevDecided].nextStep = int32(i)
		}
	}

	// The batch is priced in one pass over the plan, for every shard it touches
	// at once, and eviction then adjusts the price of the shard it evicts from
	// as it goes. Pricing a shard by walking the plan again would be a walk per
	// shard per round of eviction, and a store at its bound evicts for every
	// batch of keys it has not seen, which is what this engine is for.
	//
	// The same pass decides each key's class, on the key's last decided step,
	// because that step is what says whether the key is there when the batch is
	// over. A key set and then deleted again is neutral, not an addition.
	priced := make([]pricing, len(order))
	held := &heldKeys{}
	for at := range priced {
		priced[at].plan, priced[at].held = plan, held
	}
	for i := range plan {
		p := &plan[i]
		if p.superseded() || p.action == engine.ActionNone {
			continue
		}
		at, _ := slices.BinarySearch(order, ihash.Shard(hs[i], len(t.shards)))
		switch {
		case p.action == engine.ActionSet && !p.phys:
			priced[at].gain++
			plan[p.firstStep].class = classTakes
		case p.action == engine.ActionDelete && p.phys:
			priced[at].gain--
			plan[p.firstStep].class = classFrees
		}
		if p.phys {
			priced[at].resident |= uint64(1) << (hs[i] & 63)
		}
	}

	// The filter is asked before the reservation and not inside it, because a
	// batch the filter turns away has to leave behind everything an operation
	// could see, and the reservation's first act is to evict.
	if t.adm != nil {
		if err := t.admitPlanLocked(order, hs, now, plan, priced); err != nil {
			return results, err
		}
	}

	for at, idx := range order {
		if err := t.reserveForPlanLocked(&t.shards[idx], idx, now, &priced[at]); err != nil {
			return results, err
		}
	}

	// The keys are applied in class order and each key's steps together, so
	// that the shard is never asked to hold more than the batch leaves in it.
	// Within a class the keys keep the order they were given, so that two keys
	// that cost the same are still written in the caller's order.
	for class := classFrees; class <= classTakes; class++ {
		for i := range plan {
			if plan[i].firstStep != int32(i) || plan[i].class != class {
				continue
			}
			for j := int32(i); j >= 0; j = plan[j].nextStep {
				results[j] = t.applyPlannedLocked(hs[j], &plan[j])
			}
		}
	}
	return results, nil
}

// applyPlannedLocked runs one decided step of a batch against its shard, whose
// write lock the batch holds.
//
// It makes no room. The reservation has already brought the shard down to what
// the plan will leave in it, counting the keys it evicted out of the batch's own
// set, so there is nothing left for this to decide and nothing for it to fail
// on. Making room per key instead is what let an atomic batch write its first
// key and then refuse its second.
func (t *Table) applyPlannedLocked(h uint64, p *planned) engine.Result {
	s := t.shardFor(h)
	// The physical state is read again here rather than taken from the plan,
	// because making room may have evicted one of the batch's own keys between
	// the decision and this line. The result still reports what the callback
	// saw, which is what the caller asked about, so PrevPresent comes from the
	// plan and not from this read; the accounting below reports what is there,
	// which is what the store owns.
	stored, present := s.tbl.Get(h, p.key)
	res := engine.Result{Action: p.action, Prev: p.cur, PrevFound: p.found, PrevPresent: p.vis}

	switch p.action {
	case engine.ActionSet:
		s.rev++
		next := p.next
		next.Ver = s.rev
		id := stored.id
		if !present {
			id = s.claimIDLocked(h)
			s.keys[id] = owner{key: p.key, hash: h}
		}
		s.tbl.Put(h, p.key, entry{rec: next, id: id})
		s.pol.Insert(id, 1)
		// One write is one sighting, here as on the single-key path, and the
		// gate has already taken it for the steps it weighed.
		if !p.gated {
			t.recordSightingLocked(h)
		}
		res.Next = next

		s.valBytes += int64(len(next.Val)) - int64(len(stored.rec.Val))
		if !present {
			s.keyBytes += int64(len(p.key))
		}
		if next.Exp != 0 && (s.minExp == 0 || next.Exp < s.minExp) {
			s.minExp = next.Exp
		}

	case engine.ActionDelete:
		if present {
			s.tbl.Delete(h, p.key)
			delete(s.keys, stored.id)
			s.pol.Remove(stored.id)
			s.keyBytes -= int64(len(p.key))
			s.valBytes -= int64(len(stored.rec.Val))
		}

	case engine.ActionNone:
	}
	// Inside the batch's own locks, and per step rather than per key, so that a
	// key written twice in one batch is published twice in the order the two
	// steps ran; see [engine.ChangeHook].
	t.publishChangeLocked(p.key, res)
	return res
}

// admitPlanLocked asks the admission filter about every new entry the batch
// would add to a shard that has to displace a resident entry to take it, and
// refuses the whole batch if the filter turns any one of them away.
//
// The whole batch, because an atomic batch is applied entirely or not at all: a
// batch carrying one key the filter will not admit cannot be applied, and
// applying the rest of it would be the store deciding which of the caller's
// keys mattered. A batch refused here has discarded nothing a caller could have
// read, because it is asked before the reservation evicts anything, which is
// the difference between this refusal and the capacity refusal the reservation
// itself can make; entries whose deadlines had passed may have been reclaimed,
// which no operation can tell apart from their having expired, as they had.
//
// It is one pass over the plan for the whole batch and not one per shard. Which
// shards must displace something is settled first, from the prices the pricing
// pass has already computed, so this walk asks a question of each key rather
// than asking the plan a question per shard: a batch of a thousand keys over
// sixty-four shards would otherwise read the plan sixty-four times, which is
// the cost TestPricingABatchDoesNotCostAReadOfItPerEviction exists to keep out
// of this path.
//
// Whether a shard displaces cannot change under it. A price only moves when
// eviction takes one of the batch's own keys, and a shard that is not evicting
// takes nothing.
func (t *Table) admitPlanLocked(order []int, hs []uint64, now int64, plan []planned, priced []pricing) error {
	displacing := make([]bool, len(order))
	for at, idx := range order {
		s := &t.shards[idx]
		displacing[at] = int64(s.tbl.Len())+priced[at].gain-s.capacity > 0
	}

	for i := range plan {
		p := &plan[i]
		// The same three tests the pricing pass makes, and for the same reason:
		// a step that is decided again later is not what the batch leaves
		// behind, and only a set of a key the shard is not already holding
		// costs a resident entry its place.
		if p.superseded() || p.action != engine.ActionSet || p.phys {
			continue
		}
		at, _ := slices.BinarySearch(order, ihash.Shard(hs[i], len(t.shards)))
		s := &t.shards[order[at]]
		// The last arm is the single-key gate's, for the reason
		// [Table.makeRoomLocked] gives: a candidate weighed against itself is a
		// tie, and a tie goes to the incumbent, so a batch that wrote back a
		// key the shard had just discarded could never be applied.
		if !displacing[at] || s.lastVictim == 0 || hs[i] == s.lastVictim {
			continue
		}
		a := &t.adm[order[at]]
		if !a.filter.Admit(hs[i], 1, s.lastVictim, 1) {
			// The single-key gate's escape, for the reason
			// [Table.makeRoomLocked] gives: a refusal is a result, so it may
			// only be made about the entries an operation can see. What that
			// costs the batch is a walk of the one shard that was about to
			// refuse it, and only when that shard is holding a deadline that
			// has passed. A shard the reclamation empties enough is no longer
			// displacing, so the rest of the batch's keys on it are not gated
			// either.
			need := int64(s.tbl.Len()) + priced[at].gain - s.capacity
			t.reclaimExpiredLocked(s, order[at], now, need, &priced[at])
			// Priced again rather than counted down, because reclaiming a key
			// the batch is holding is a slot the batch has to take back.
			if int64(s.tbl.Len())+priced[at].gain-s.capacity <= 0 {
				displacing[at] = false
				// The gate counted this candidate when it weighed it, exactly
				// as it does on the single-key path, so the write that follows
				// must not count it again. A filter told a candidate is twice
				// as popular as it is decides the next comparison about it on
				// evidence the store invented, and this is the path where that
				// comparison says whether the write lands. See
				// TestTheBatchEscapeCountsACandidateOnce.
				p.gated = true
				continue
			}
			a.refused.Add(1)
			s.rejected.Add(1)
			return ErrNotAdmitted
		}
		p.gated = true
	}
	return nil
}

// reserveForPlanLocked evicts until a shard can hold everything the plan will
// leave in it, and refuses the batch if the policy will not give up that much.
//
// The price is adjusted as the eviction runs rather than recomputed after it.
// The policy is free to name a victim the batch itself counted as resident and
// is about to write back, and when it does the room that eviction made has
// already been spent, so the shard needs another; [pricing.victim] is where that
// is noticed. The loop ends because every round either returns or removes at
// least one entry, and a shard the policy has emptied gives nothing more, which
// is the refusal.
//
// A batch refused here has changed nothing except by eviction and by reclaiming
// entries whose deadlines had passed, neither of which is one of the batch's
// writes; see the doc comment on [Table.UpdateMany].
func (t *Table) reserveForPlanLocked(s *shard, idx int, now int64, price *pricing) error {
	for {
		need := int64(s.tbl.Len()) + price.gain - s.capacity
		if need <= 0 {
			return nil
		}
		freed := t.evictLocked(s, need, price)
		if freed < need {
			// The policy will give up no more, so what is left to take back is
			// the room being held by entries no operation can see; see
			// [Table.reclaimExpiredLocked]. A batch is refused for want of room
			// only when the room is really not there.
			freed += t.reclaimExpiredLocked(s, idx, now, need-freed, price)
		}
		// A round that freed nothing at all is the refusal. A round that freed
		// something is priced again at the top, because either removal can take
		// one of the batch's own keys and change what it still needs.
		if freed == 0 {
			s.rejected.Add(1)
			return iqkvs.ErrCapacity
		}
	}
}

// lockOrder returns the distinct shards a batch touches, in a deterministic
// order, so that two concurrent batches cannot deadlock.
func (t *Table) lockOrder(hs []uint64) []int {
	seen := make(map[int]struct{}, len(hs))
	order := make([]int, 0, len(hs))
	for _, h := range hs {
		idx := ihash.Shard(h, len(t.shards))
		if _, ok := seen[idx]; !ok {
			seen[idx] = struct{}{}
			order = append(order, idx)
		}
	}
	slices.Sort(order)
	return order
}

// Range visits every live entry.
//
// It holds one shard's read lock at a time, so a writer is blocked only while
// the walk is inside its shard, and a change to a shard already passed is not
// seen. That is why this table does not claim a consistent range.
//
// A walk records nothing with the eviction policy. A scan that promoted every
// entry it touched would flush the working set of any cache it ran over, which
// is the one thing an admission-based policy is chosen to survive.
func (t *Table) Range(now int64, fn func(string, engine.Record) bool) {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		// Collected under the lock and yielded outside it, so that a callback
		// which touches the store cannot deadlock against the walk.
		type kv struct {
			k string
			r engine.Record
		}
		batch := make([]kv, 0, s.tbl.Len())
		s.tbl.Range(func(k string, e entry) bool {
			if !e.rec.Expired(now) {
				batch = append(batch, kv{k, e.rec})
			}
			return true
		})
		s.mu.RUnlock()

		for _, e := range batch {
			if !fn(e.k, e.r) {
				return
			}
		}
	}
}

// Len returns the number of entries, including any that have expired but have
// not yet been reclaimed.
func (t *Table) Len() int64 {
	var n int64
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		n += int64(s.tbl.Len())
		s.mu.RUnlock()
	}
	return n
}

// Bytes returns the bytes of keys and of values held, counted apart.
//
// Each shard is read under its own lock, so the pair describes no single
// instant of the whole table, which is what [Table.Len] already does.
func (t *Table) Bytes() (keys, values int64) {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		keys += s.keyBytes
		values += s.valBytes
		s.mu.RUnlock()
	}
	return keys, values
}

// Clear removes every entry.
//
// It fires no eviction callback. Eviction is what the store does to make room
// for a write it was given; clearing is what the caller asked for, and
// reporting a caller's own instruction back to them as a stream of eviction
// events would drown the events that mean something.
func (t *Table) Clear() {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.Lock()
		// Revisions carry on from where they were, because a revision that
		// went backwards would let a stale compare-and-swap succeed.
		t.resetShard(i, 0)
		s.mu.Unlock()
	}
}

// Shards returns the number of partitions.
func (t *Table) Shards() int { return len(t.shards) }

// Fence waits for the writes already inside this table to finish publishing.
//
// One pass over the shard locks, which is what this table's sections are: a
// write takes its shard's lock before it calls the caller's function and has
// published its entry before it lets the lock go, so a shard whose lock has
// been taken once since the caller barred new writes holds nothing a walk
// would miss. Nothing is held when this returns; see [engine.Engine.Fence].
func (t *Table) Fence() {
	for i := range t.shards {
		engine.Fence(&t.shards[i].mu)
	}
}

// SweepShard reclaims expired entries from one shard.
//
// The entries are chosen under the lock and removed afterwards but still under
// it, because the swiss table's walk must not be modified while it is running.
func (t *Table) SweepShard(idx int, now int64, budget int, onExpire func(string, engine.Record)) (int, int64) {
	s := &t.shards[idx]

	s.mu.RLock()
	minExp := s.minExp
	s.mu.RUnlock()
	if minExp == 0 || minExp > now {
		return 0, minExp
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// The whole shard, because a sweep is what keeps [shard.minExp] honest: an
	// entry the budget would not let it take still tells it when to come back.
	doomed, next, _ := s.expiredLocked(now, budget, nil)

	reclaimed := 0
	for _, o := range doomed {
		e, deleted := s.tbl.Delete(o.hash, o.key)
		if !deleted {
			panic("iqkvs: bounded: an entry chosen for expiry was not there to remove")
		}
		if onExpire != nil {
			onExpire(o.key, e.rec)
		}
		delete(s.keys, e.id)
		// The policy is told, because an expired entry that stayed in it would
		// eventually be chosen as a victim and the store would be asked to
		// delete a key it no longer holds.
		s.pol.Remove(e.id)
		s.keyBytes -= int64(len(o.key))
		s.valBytes -= int64(len(e.rec.Val))
		reclaimed++
	}
	s.minExp = next
	return reclaimed, next
}

// ExpireKeys removes the named entries whose deadline has really passed.
//
// One section over the batch rather than one per key, because the front end
// files a key under the partition this table puts it in, so a batch belongs to
// one shard and taking its lock once is taking it once.
//
// The policy is told about every removal, for the reason [Table.SweepShard]
// gives: an expired entry left in it is eventually named as a victim and the
// store is asked to discard a key it no longer holds.
//
// The shard's earliest pending expiry is deliberately left alone; see
// [engine.Engine.ExpireKeys] for why an early hint is the safe direction.
func (t *Table) ExpireKeys(shard int, now int64, keys []string, onExpire func(string, engine.Record)) int {
	s := &t.shards[shard]

	s.mu.Lock()
	defer s.mu.Unlock()

	reclaimed := 0
	for _, k := range keys {
		h := t.hasher.String(k)
		e, ok := s.tbl.Get(h, k)
		if !ok || !e.rec.Expired(now) {
			continue
		}
		if _, deleted := s.tbl.Delete(h, k); !deleted {
			continue
		}
		if onExpire != nil {
			onExpire(k, e.rec)
		}
		delete(s.keys, e.id)
		s.pol.Remove(e.id)
		s.keyBytes -= int64(len(k))
		s.valBytes -= int64(len(e.rec.Val))
		reclaimed++
	}
	return reclaimed
}

// SetChangeHook installs the front end's publication hook.
func (t *Table) SetChangeHook(fn engine.ChangeHook) { t.onChange = fn }

// publishChangeLocked hands the front end a change this table has just applied,
// while the section that applied it is still held.
//
// An update that decided nothing changed nothing, so it is not a change and is
// not published: a subscriber told about a compare-and-swap that did not swap
// would record a write that never happened.
//
// It is the counterpart of [Table.onEvict] on the other side of the same lock.
// A write of a key and the eviction that later displaces it are applied in the
// same section, so publishing both from inside it is what stops the eviction
// reaching a subscriber first.
func (t *Table) publishChangeLocked(key string, res engine.Result) {
	if t.onChange != nil && res.Action != engine.ActionNone {
		t.onChange(key, res)
	}
}

// Traits describes this table.
//
// The name begins with the word evicting, and MaxEntries is non-zero. Those are
// the two things a caller who must not lose a key has to be able to see, and
// they are how the descriptor says that this store is ranked against caches
// rather than against maps.
func (t *Table) Traits() engine.Traits {
	return engine.Traits{
		Name:              t.name(),
		Ordered:           false,
		Snapshot:          false,
		RangeIsConsistent: false,
		// This table publishes one partition at a time, so a reader walking
		// between two publications sees the earlier ones changed and the
		// later ones not. The batch is still indivisible against other
		// writers; it is readers it is not isolated from.
		BatchIsolated: false,
		// Counted from the layout in TestGCPointersPerEntryIsCountedFromTheLayout
		// rather than copied from another engine: the key and the value string
		// the swiss entry holds, and the key string the identifier map holds so
		// that an evicted identifier can be turned back into a deletion.
		GCPointersPerEntry: gcPointersPerEntry,
		MaxEntries:         t.maxEntries,
	}
}

// name describes the table for the descriptor.
//
// The filter is named alongside the policy because it changes what the store
// does with a write, not only how fast it does it: a store with a filter
// refuses writes that the same store without one would take, and a caller
// comparing two descriptors has no other way to see that.
func (t *Table) name() string {
	n := "evicting sharded swiss table with an integrated " + t.policy + " policy"
	if t.admission != "" {
		n += " behind a " + t.admission + " admission filter"
	}
	return n
}

// gcPointersPerEntry is how many pointers the collector traces per entry.
//
// It is a named constant so that the layout test can hold it to the structures
// rather than to another engine's number: two in the swiss entry, one in the
// identifier map.
const gcPointersPerEntry = 3

// Stats adds this table's counters to a snapshot.
func (t *Table) Stats(dst *iqkvs.Stats) {
	var (
		evicted     uint64
		rejected    uint64
		notAdmitted uint64
		contentions uint64
		index       int64
	)
	for i := range t.shards {
		s := &t.shards[i]
		evicted += s.evicted.Load()
		rejected += s.rejected.Load()
		contentions += s.contentions.Load()
		if t.adm != nil {
			notAdmitted += t.adm[i].refused.Load()
		}
		s.mu.RLock()
		index += s.tbl.IndexBytes()
		s.mu.RUnlock()
	}
	// Evicted and Rejected are the two numbers that say whether the bound is
	// the right one: a store evicting steadily is too small for its key set, and
	// a store rejecting is one whose policy will not make room at all.
	dst.Evicted = evicted

	// Added rather than assigned, because a refusal for want of capacity is not
	// only this table's to report. The front end turns writes away before the
	// table is ever asked, at its own admission gate and at the batch no
	// eviction could have made room for, and it has already put its count in
	// this field. Assigning here discarded those; the caller's compensation for
	// that, adding the field back to itself after the call, then double counted
	// on the sixteen engines that leave the field alone. Measured with the
	// compensation in place: a store bounded at two, given four keys and
	// refusing two of them, reported four.
	dst.Rejected += rejected
	// Added for the reason Rejected is: the front end has its own gate and has
	// already put its count here. This is a part of Rejected rather than a
	// number beside it, and it is counted apart because a filter's refusal and
	// a bound that is too small want different answers from a caller.
	dst.NotAdmitted += notAdmitted
	dst.ShardLockContentions = contentions
	dst.IndexBytes = index
	dst.GCPointersPerEntry = gcPointersPerEntry
}

// Close releases the table.
func (t *Table) Close() {}

var _ engine.Engine = (*Table)(nil)
