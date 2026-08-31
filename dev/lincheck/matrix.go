package lincheck

import (
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// Property is one ordering claim a store makes about itself.
//
// The matrix is properties against subjects rather than one verdict per engine,
// because the engines here do not all promise the same things. Several publish
// one partition at a time, so they are linearizable per key while offering a
// reader no isolation across keys at all, and a single pass or fail per engine
// would have to mean one of those. Whichever it meant, it would be read as the
// other by somebody choosing an engine from it.
type Property uint8

// The claims the matrix checks. Each is a separate column because each is
// separately promised: an engine may make one and refuse the next, and the
// refusal is as much a result as the check.
const (
	// SingleKey is that every operation on one key appears to take effect at a
	// single instant between its call and its return, so that no two readers
	// can disagree about the order two writes to that key happened in. It is
	// what [iqkvs.ProcessLinearizable] means and it is the claim every engine
	// here makes, including the ones that promise nothing across keys.
	SingleKey Property = iota

	// Publication is [SingleKey] asked at a size no search can reach. The
	// design's correctness argument for the extendible-directory
	// variant turns on the last covering directory store being the one moment a
	// write becomes visible, and a directory only widens once a shard has
	// outgrown its segments, which takes more entries than a linearizability
	// search can hold. This column checks the same claim with a linear-time
	// test over monotone values, so the history can be large enough for the
	// widening to happen while readers are reading through it.
	Publication

	// AtomicBatch is that a batch which claims to be indivisible is indivisible
	// to a reader as well as to another writer. The distinction is the whole of
	// this column: [iqkvs.CapAtomicBatch] is claimed by every store this
	// package builds, and [iqkvs.MultiKey] against [iqkvs.MultiKeyScoped] in
	// the descriptor is what says whether a reader may see half of one.
	AtomicBatch

	// SnapshotInstant is that a snapshot is one moment rather than a walk over
	// a structure that moved underneath it. A snapshot that reports a state the
	// store was never in is not a snapshot, however cheap it was to take.
	SnapshotInstant

	// ConsistentRange is [SnapshotInstant] asked of an enumeration, which is
	// what [iqkvs.CapConsistentScan] offers a caller who never touches a
	// snapshot directly.
	ConsistentRange

	// EventStream is that a subscriber rebuilding state from the change stream
	// is a reader like any other, so the order the stream hands it is an order
	// the store's own readers agree with. A stream that is merely complete can
	// still be useless: a subscriber told about two writes to one key in the
	// wrong order ends up holding a value no reader of that key ever saw.
	EventStream
)

// Properties returns every claim the matrix checks, in declaration order.
//
// It is a function rather than a package-level slice because a package-level
// slice is mutable state whatever the intention, and a caller who sorted or
// truncated the returned value would change what every later caller saw.
func Properties() []Property {
	return []Property{
		SingleKey,
		Publication,
		AtomicBatch,
		SnapshotInstant,
		ConsistentRange,
		EventStream,
	}
}

// String returns the property's name.
func (p Property) String() string {
	switch p {
	case SingleKey:
		return "single-key"
	case Publication:
		return "publication"
	case AtomicBatch:
		return "atomic-batch"
	case SnapshotInstant:
		return "snapshot-instant"
	case ConsistentRange:
		return "consistent-range"
	case EventStream:
		return "event-stream"
	default:
		return "property(" + strconv.Itoa(int(p)) + ")"
	}
}

// Role names the front end a store is opened through.
//
// It is part of a subject rather than a detail of it, because the two front
// ends do not offer the same operations: only [memory.ReadMostly] hands back a
// snapshot, so the snapshot column can only be asked of that role however the
// table underneath it is configured.
type Role uint8

// The front ends.
const (
	// ReadMostly opens the store through [memory.NewReadMostly]. Only tables
	// that can produce a point-in-time view may serve it.
	ReadMostly Role = iota
	// Balanced opens the store through [memory.NewBalanced], which every table
	// here can serve.
	Balanced
)

// Roles returns both front ends, for the reason [Properties] is a function.
func Roles() []Role { return []Role{ReadMostly, Balanced} }

// String returns the role's name.
func (r Role) String() string {
	if r == ReadMostly {
		return "read-mostly"
	}
	return "balanced"
}

// defaultEngine is the role's own table, which is what [memory.Config.Validate]
// wants to be told so that it can refuse a pair that cannot work.
func (r Role) defaultEngine() memory.EngineKind {
	if r == ReadMostly {
		return memory.EngineCOW
	}
	return memory.EngineStriped
}

// Subject is one engine kind, opened through one front end, at one shard count.
//
// The shard count is part of the subject and not a tuning detail, because it
// decides what several of the columns are even allowed to ask. A table that
// publishes one shard at a time offers a reader one instant within a shard and
// no instant at all across them, so a subject with one shard promises things
// the same table with sixty-four does not. Running both is the only way the
// matrix can record that as a property of the arrangement rather than of the
// engine's name.
type Subject struct {
	// Engine is the table structure, as [memory.Config.Engine] selects it.
	Engine memory.EngineKind
	// Role is the front end the store is opened through.
	Role Role
	// Shards is [memory.Config.Shards]. Tables that do not shard ignore it,
	// which is itself worth recording: they are the ones whose answers do not
	// change between the two shard counts.
	Shards int
}

// String names the subject in one token, for a subtest name and a report row.
func (s Subject) String() string {
	return s.Engine.String() + "/" + s.Role.String() + "/shards=" + strconv.Itoa(s.Shards)
}

// segmentEntries is the segment occupancy the matrix gives a table that has an
// extendible-hashing directory to size.
//
// It is far below the default on purpose. The directory only widens once a
// shard has outgrown its segments, and a widening is the one moment the
// publication argument is actually under load, so a matrix that ran against the
// default would be checking a directory that had never moved. At this occupancy
// the [Publication] column's growth writes take a shard through several
// widenings while its readers are reading.
const segmentEntries = 32

// Config returns a configuration this subject can be built from.
//
// Only a table that discards entries needs the eviction fields, and which table
// that is comes from [memory.Config.Validate] rather than from a name written
// here, so a second evicting candidate is covered on the day it is registered.
// The bound is far above anything the matrix writes, so nothing is evicted and
// the register the checks model the store as stays honest; whether an evicting
// store's losses are themselves explicable is a column this matrix does not
// have.
//
// The segment occupancy is offered to every subject and kept only by the ones
// [memory.Config.Validate] accepts it from, rather than being set from a list
// of the two kinds that have a directory today. A list here would be a second
// opinion about which tables those are, and the third directory table to land
// would arrive with the list still naming two.
func (s Subject) Config() memory.Config {
	cfg := memory.Config{Engine: s.Engine, Shards: s.Shards}
	if cfg.Validate(memory.EngineStriped) != nil {
		cfg.MaxEntries = 1 << 20
		cfg.Eviction = memory.EvictionPolicies()[0]
	}
	if segmented := withSegments(cfg); segmented.Validate(s.Role.defaultEngine()) == nil {
		cfg = segmented
	}
	return cfg
}

// withSegments returns cfg asking for the matrix's segment occupancy.
func withSegments(cfg memory.Config) memory.Config {
	cfg.MaxShardEntries = segmentEntries
	return cfg
}

// Buildable reports whether this engine can serve this front end.
//
// The answer is the package's own, taken by asking it to validate the pair,
// rather than a rule restated here that could drift from the one the
// constructors enforce.
func (s Subject) Buildable() bool {
	return s.Config().Validate(s.Role.defaultEngine()) == nil
}

// Subjects returns every engine kind, in every front end it can serve, at each
// of the given shard counts.
//
// Every kind means every kind [memory.EngineKinds] names, including the default
// one. The default resolves to a table that is in the list under its own name,
// so its rows duplicate another engine's; they are here anyway, because what a
// caller who configures nothing gets is the arrangement most of them will run,
// and a matrix that checked every alternative and not the default would be
// checking everything except the shipped one.
func Subjects(shards []int) []Subject {
	var out []Subject
	for _, kind := range memory.EngineKinds() {
		for _, role := range Roles() {
			for _, n := range shards {
				s := Subject{Engine: kind, Role: role, Shards: n}
				if s.Buildable() {
					out = append(out, s)
				}
			}
		}
	}
	return out
}

// Claim is what a subject promises about one property, and what the promise, or
// the absence of one, rests on.
//
// A refusal carries as much as a promise does. The design asks for the
// matrix to record that an engine does not offer a consistent range rather than
// to leave the cell blank, and a refusal with no reason attached is a blank with
// extra words, so [Claim.Because] says where the answer was read from and
// [Claim.Instead] says what weaker check stands in its place.
type Claim struct {
	// Property is the claim this is about.
	Property Property
	// Promised is whether the subject makes it.
	Promised bool
	// Because is where the answer came from: a field of the store's own
	// descriptor, or the arrangement the subject was built with.
	Because string
	// Instead names the weaker claim the matrix checks when this one is not
	// promised, and is empty when the property is promised.
	Instead string
}

// Outcome is what running one cell of the matrix found.
type Outcome uint8

// The outcomes.
const (
	// NotPromised means the subject does not make this claim, so what the
	// matrix searched is the weaker claim [Claim.Instead] names and not this
	// one. It is a result and not a gap: an engine held to a promise it never
	// made would fail for keeping its own contract.
	NotPromised Outcome = iota
	// Held means the search finished and found no violation. It is evidence
	// and not proof: a search over a short history that finds nothing has
	// found nothing, which is why the campaign exists.
	Held
	// Unfinished means the search ran out of its budget. It is reported apart
	// from a violation on purpose, because treating it as one turns a busy
	// machine into a broken build.
	Unfinished
	// Violated means a history was recorded that no ordering can explain. It
	// covers a subject that broke the property it promised and one that broke
	// the weaker claim it was held to in place of a property it did not
	// promise, because a claim declined is not a claim exempt.
	Violated
	// Unbuildable means this engine cannot serve this front end, so there is no
	// store to record a history from.
	Unbuildable
	// NotChecked means the subject promises the property and the matrix found
	// nothing to record it from. It is a hole rather than a result, and it is
	// distinct from [NotPromised] for exactly that reason: a promise nobody
	// checked must not read as a promise nobody made.
	NotChecked
)

// String returns the outcome's name.
func (o Outcome) String() string {
	switch o {
	case NotPromised:
		return "not-promised"
	case Held:
		return "held"
	case Unfinished:
		return "unfinished"
	case Violated:
		return "VIOLATED"
	case Unbuildable:
		return "unbuildable"
	case NotChecked:
		return "NOT-CHECKED"
	default:
		return "outcome(" + strconv.Itoa(int(o)) + ")"
	}
}

// Cell is one subject's answer for one property.
type Cell struct {
	// Subject and Property say which cell this is.
	Subject  Subject
	Property Property
	// Claim is what the subject promised, and why.
	Claim Claim
	// Outcome is what came back.
	Outcome Outcome
	// Ops is how many recorded operations the check looked at, and zero for a
	// cell that was not checked.
	Ops int
	// Detail is the violation, the unfinished search, or a sentence saying what
	// was actually looked at. It is never empty, because a cell whose outcome
	// is the only thing written down cannot be audited by the next reader.
	Detail string
	// Err is the violation itself, where there was one, so that a caller can
	// reach [ViolationError.Info] and render a visualisation.
	Err error
}

// Options bounds one run of the matrix.
//
// The matrix is apparatus rather than a measurement, so these are sizes at
// which a check runs and finishes, not sizes chosen to stress anything. A
// smoke run proves the recording, the models and the refusals all work; the
// campaign runs the same code with [Campaign] on a machine nobody else is
// using.
type Options struct {
	// Clients is how many goroutines drive the store. It is clamped to
	// [MaxClients].
	Clients int
	// Ops is how many operations each client issues, so the whole history is
	// this times [Options.Clients]. The design bounds that product at
	// two hundred, because a search is exponential in how much the operations
	// overlap and sixteen goroutines on a handful of keys overlap almost
	// completely.
	Ops int
	// Keys is the size of the keyspace the searched columns use. It is small on
	// purpose: a violation needs two operations on one key to overlap, and a
	// large keyspace makes that rare enough to hide.
	Keys int
	// Large is the number of keys the [Publication] column fills, which has to
	// be big enough that a directory widens several times while readers are
	// reading through it.
	Large int
	// Seed makes a failing run reproducible from the seed alone.
	Seed uint64
	// Budget bounds each search. An answer of "the search did not finish" is
	// not the same as "the history is wrong", and [TimeoutError] keeps them
	// apart.
	Budget time.Duration
	// Resolution, when positive, rounds every instant a check records down to
	// a multiple of itself. Zero records the platform's monotonic clock as it
	// is. Go reads Windows' monotonic clock from a counter the kernel advances
	// on each timer interrupt, so there an operation called just after another
	// returned often reads the same instant as that return. This is how a
	// machine with a fine clock records what that clock does, and checks that
	// a tie is read as two operations overlapping rather than as one before
	// the other.
	Resolution time.Duration
}

// MaxClients is the most goroutines any check here starts.
//
// It is the repository's sixteen-processor ceiling applied to a checker rather
// than to a benchmark. Nothing here is timed, so the number is not protecting a
// measurement; it is protecting the shared machine, on which a matrix of this
// many subjects starting a goroutine per core per cell would be the heaviest
// thing running.
const MaxClients = 16

// Smoke returns the sizes that prove the matrix works without measuring
// anything.
//
// The searched columns are deliberately short. Porcupine's search is
// exponential in how much the operations overlap, and a smoke run that
// sometimes finished and sometimes did not would report [Unfinished] for
// reasons that had nothing to do with the engine under it.
func Smoke() Options {
	return Options{
		Clients: 4,
		Ops:     24,
		Keys:    3,
		Large:   1 << 11,
		Seed:    1,
		Budget:  5 * time.Second,
	}
}

// Standard returns the sizes a default test run uses.
//
// It is the size the whole matrix is run at by the package's own test, so it is
// bounded by what a repository-wide verification can afford to spend on one
// package under the race detector rather than by what would find the most. That
// is a real constraint and not a compromise hidden in a comment: a suite that
// makes the verification too slow to run is a suite that stops being run.
func Standard() Options {
	return Options{
		Clients: 8,
		Ops:     16,
		Keys:    4,
		Large:   1 << 12,
		Seed:    1,
		Budget:  30 * time.Second,
	}
}

// Campaign returns the sizes the long run uses, which is the run that is
// entitled to say an engine's ordering argument has been searched.
//
// The client count is the upper end of the design's range and the
// operations are chosen so that the whole history stays inside its bound of two
// hundred. Raising the product instead of the seed count is how a campaign
// turns into a machine that reports [Unfinished] on every row: at sixteen
// clients and two hundred operations each, the matrix did not finish a third of
// its subjects in three minutes.
//
// What a campaign varies instead is [Options.Seed], because a different seed is
// a different interleaving and an interleaving is what these defects hide in. A
// thousand short histories from a thousand seeds search far more of the space
// than one history a thousand times as long, and each of them finishes.
//
// No test here runs the whole matrix at this size. It belongs to a driver on a
// machine nobody else is using, which is what [Run] and [Report] are for.
func Campaign() Options {
	return Options{
		Clients: MaxClients,
		Ops:     12,
		Keys:    4,
		Large:   1 << 13,
		Seed:    1,
		Budget:  120 * time.Second,
	}
}

// clients is the client count actually used, which is at least two because a
// history from one goroutine has no concurrency in it to search.
func (o Options) clients() int {
	return min(max(o.Clients, 2), MaxClients)
}

// crossOps is how many operations one goroutine issues in a column whose claim
// spans several keys.
//
// It is far below [Options.Ops] and capped rather than configurable, because a
// cross-key claim cannot be partitioned by key and an unpartitioned search is
// exponential in the whole history rather than in one key's share of it. A
// campaign that raised this would not find more, it would report [Unfinished]
// on every row; what a campaign raises for these columns is the number of
// seeds, which finds different interleavings rather than longer ones.
func (o Options) crossOps() int { return min(max(o.Ops, 4), 16) }

// crossReaders is how many readers a cross-key column runs, for the same
// reason: every reader adds its operations to a search that cannot be split.
func (o Options) crossReaders() int { return min(max(o.clients()-1, 1), 3) }

// onePublicationPoint reports whether everything in this store becomes visible
// at one moment rather than one partition at a time.
//
// Two things say so from outside the package, and the second is needed because
// the first can be wrong. A configuration asking for one shard leaves the table
// nothing to publish separately. A descriptor reporting [iqkvs.MultiKey]
// atomicity is the table saying a reader never sees a multi-key write half
// applied, which is the same property under the name a caller reads it by, and
// it is how an unsharded table answers for itself when a configuration has
// asked it for eight shards it does not have. Asking the shard count alone
// recorded the unsharded candidates as offering no instant at eight shards,
// which was the matrix disbelieving the two engines that actually keep the
// promise.
func (s Subject) onePublicationPoint(d iqkvs.Descriptor) bool {
	return s.Shards == 1 || d.Atomicity == iqkvs.MultiKey
}

// publicationPointReason says which of the two answers above was taken.
func (s Subject) publicationPointReason(d iqkvs.Descriptor) string {
	if d.Atomicity == iqkvs.MultiKey {
		return "the descriptor's multi-key atomicity says the table publishes every partition at once"
	}
	return "one shard leaves the table nothing to publish separately"
}

// Claims returns what this subject promises about every property.
//
// The answers are read from the store's own descriptor wherever the descriptor
// carries one, so that the matrix is checking what a caller is told rather than
// what this package believes. Where the descriptor does not distinguish two
// arrangements that differ, the subject's own shard count decides, and
// [Claim.Because] says so.
func (s Subject) Claims() ([]Claim, error) {
	if !s.Buildable() {
		return nil, errUnbuildable(s)
	}
	st, err := s.open()
	if err != nil {
		return nil, err
	}
	defer func() { _ = st.Close() }()

	d := st.descriptor()
	out := make([]Claim, 0, len(Properties()))
	for _, p := range Properties() {
		out = append(out, s.claim(p, d))
	}
	return out, nil
}

// claim works one property's promise out of the descriptor and the arrangement.
//
// The two shard-dependent answers are the interesting ones and they are not in
// the descriptor. [iqkvs.CapConsistentScan] is claimed by every table that can
// snapshot, and the snapshot it is served from is one atomic load per shard
// taken in a loop rather than one instant across shards, which memory/read.go
// says of itself in the comment above the walk. So a store with one shard does
// offer the instant the capability describes and a store with more does not,
// the capability bit is the same in both, and the matrix records the difference
// here rather than checking every subject against the stronger reading and
// calling the engines wrong for a claim made above them.
func (s Subject) claim(p Property, d iqkvs.Descriptor) Claim {
	c := Claim{Property: p}
	switch p {
	case SingleKey, Publication:
		c.Promised = d.Consistency == iqkvs.ProcessLinearizable
		c.Because = "the descriptor's consistency is " + d.Consistency.String()
		if !c.Promised {
			c.Instead = "nothing: a store that does not claim per-key linearizability is not one of this package's"
		}
	case AtomicBatch:
		c.Promised = d.Atomicity == iqkvs.MultiKey
		c.Because = "the descriptor's atomicity is " + d.Atomicity.String()
		if !c.Promised {
			c.Instead = "that the batch is indivisible against other writers, which is what " +
				"multi-key-scoped means here: each key's own history stays linearizable across " +
				"the batch, and the batch's final outcome is all of it or none of it"
		}
	case SnapshotInstant:
		switch {
		case d.Capabilities&iqkvs.CapSnapshot == 0:
			c.Because = "the descriptor does not claim CapSnapshot"
			c.Instead = "nothing: there is no view to check"
		case s.Role != ReadMostly:
			c.Because = "the balanced front end exposes no Snapshot method, whatever the table underneath can do"
			c.Instead = "nothing: the operation is not reachable through this front end"
		case !s.onePublicationPoint(d):
			c.Because = "a view of " + strconv.Itoa(s.Shards) + " shards is one atomic load per shard " +
				"taken in a loop, which is one instant per shard and not one instant across them, and " +
				"the descriptor's atomicity is " + d.Atomicity.String() + " rather than multi-key"
			c.Instead = "that every key's own value in the snapshot is one the store held, which is " +
				"the per-shard instant the arrangement does provide"
		default:
			c.Promised = true
			c.Because = "the descriptor claims CapSnapshot and " + s.publicationPointReason(d)
		}
	case ConsistentRange:
		switch {
		case d.Capabilities&iqkvs.CapConsistentScan == 0:
			c.Because = "the descriptor does not claim CapConsistentScan"
			c.Instead = "nothing: the option is refused rather than served weakly"
		case !s.onePublicationPoint(d):
			c.Because = "the consistent scan is served from the snapshot walk, which is one atomic " +
				"load per shard rather than one instant across " + strconv.Itoa(s.Shards) +
				", and the descriptor's atomicity is " + d.Atomicity.String() + " rather than multi-key"
			c.Instead = "that every entry the walk returned carried a value the store held, which is " +
				"the per-shard instant the arrangement does provide"
		default:
			c.Promised = true
			c.Because = "the descriptor claims CapConsistentScan and " + s.publicationPointReason(d)
		}
	case EventStream:
		c.Promised = d.Capabilities&iqkvs.CapWatch != 0 && d.Watch.PrevBearing
		c.Because = "the descriptor's watch tier is " + d.Watch.Tier.String() +
			" and it carries previous values: " + strconv.FormatBool(d.Watch.PrevBearing)
		if !c.Promised {
			c.Instead = "nothing: without previous values a subscriber's chain cannot be followed"
		}
	}
	return c
}
