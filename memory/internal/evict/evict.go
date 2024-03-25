// Package evict holds the eviction policies the bounded-mode bake-off compares.
//
// The design records eviction policy as criterion 10 and lists
// eight candidates rather than choosing one, because the ranking depends on the
// trace: S3-FIFO leads on the published cache traces, but a scan-heavy workload
// favours anything with an admission filter and a loop workload favours nothing
// at all. Measuring them is only affordable if they are interchangeable, which
// is what [Policy] is for.
//
// The interface is deliberately smaller than a cache. A policy owns no keys, no
// values and no map: it is handed an opaque entry identifier and a cost, and it
// answers one question, which identifiers to discard. That keeps every policy
// testable without a store, and keeps the store's map the only place an entry
// actually lives.
//
// # What a read costs
//
// The number that decides this bake-off is not the hit ratio alone but the hit
// ratio adjusted for throughput, and the throughput cost of a policy is
// dominated by what it does on a read. A store's reads outnumber its writes by
// the ratio the whole engine is tuned for, so a policy whose Access takes an
// exclusive lock serialises every read in the store and gives back on the read
// path whatever its hit ratio won. Each policy's doc comment therefore states
// what one Access costs it, and the cheap policies record reads into a lossy
// striped ring that costs one atomic add and one atomic store, then fold the
// ring into their metadata during eviction, which is a write-path activity that
// was going to take the lock anyway.
package evict

import "math/rand/v2"

// Policy decides what to discard when a bounded store is full.
//
// A policy is safe for concurrent use. The store calls Access from its read
// path, which is concurrent by definition, and Insert, Remove and Evict from
// its write path, which may also be concurrent across shards.
//
// Identifiers are the store's to allocate and are opaque here. The store gets
// back exactly the identifiers it put in, because it will use them to delete;
// see TestPolicyReturnsOnlyKnownIDs, which is the test that protects that.
type Policy interface {
	// Insert records that an entry was added, with the cost the store charges
	// for it.
	//
	// Inserting an identifier that is already present updates its cost and
	// leaves its position in the policy's ordering alone, because an overwrite
	// is not a new entry and must not look like one.
	Insert(id uint64, cost int64)

	// Access records that an entry was read. It must be cheap; see the package
	// comment.
	Access(id uint64)

	// Remove records that an entry was deleted or expired. A removed entry is
	// never afterwards returned by Evict.
	Remove(id uint64)

	// Evict chooses victims whose combined cost is at least need, removes them
	// from the policy and returns them.
	//
	// A policy that cannot free that much frees what it can and returns fewer
	// victims than were asked for, which is how it reports that it cannot: the
	// caller compares the victims' total cost against need and fails the write
	// with ErrCapacity if it falls short. A policy that never evicts, such as
	// [Reject], returns nothing at all.
	//
	// A need of zero or less returns nothing.
	Evict(need int64) []uint64

	// Len returns the number of entries the policy is tracking.
	Len() int

	// Cost returns the combined cost of those entries.
	Cost() int64

	// Name identifies the policy in the descriptor and in benchmark output.
	Name() string
}

// Admission decides whether a new entry is worth what it displaces.
//
// Eviction alone cannot defend a cache against a scan: every new key looks as
// good as the resident set it is pushing out, so a single pass over cold data
// empties a cache that took hours to fill. An admission filter answers the
// other half of the question, whether the candidate has been seen often enough
// to be worth the victim, and it is the reason a small cache under a Zipf load
// holds its hit ratio while a scan runs through it.
type Admission interface {
	// Record counts one sighting of an entry, whether or not that entry is
	// stored and whether or not it ever will be.
	//
	// A filter that hears only about the entries it turned away knows nothing
	// about the entries it is defending, and a candidate always beats a
	// resident whose sightings were never counted. The store therefore counts
	// every write here.
	//
	// It counts reads too, and only a sample of them, and the sample is
	// recorded from the read itself rather than folded in later. A filter that
	// heard about writes alone would rank a key written once and read for ever
	// level with a key written once and never wanted again, which is the whole
	// of what a read-through cache is asking it to tell apart; but the counting
	// here is several atomic read-modify-writes, so a store that did it on
	// every read would spend more than the filter defends. [ReadSampler] is
	// where that trade is made. What it costs the filter is accuracy about keys
	// read only a handful of times, and what it costs the store is stated
	// there, because a sampler that varies per read is a word written per
	// read.
	Record(id uint64)

	// Admit reports whether an entry of the given cost is worth displacing the
	// proposed victim.
	//
	// It counts the candidate as Record does, because the request that brought
	// the store here is itself a sighting of it. A candidate that went
	// uncounted while it was being refused could never accumulate the evidence
	// that would let it in, so the door would stay shut for the life of the
	// store.
	Admit(id uint64, cost int64, victim uint64, victimCost int64) bool

	// Reset forgets every sighting, leaving the filter as a new one of the same
	// shape.
	//
	// A store that has thrown its entries away needs a filter that has thrown
	// its opinions away, or a cleared cache spends its first thousands of
	// writes being refused on behalf of keys that are no longer there. It is a
	// method rather than the store building a replacement because reads reach a
	// filter through [ReadSampler] with no lock held, and a filter swapped
	// under a lock its readers do not take is a data race.
	//
	// It is safe to call while reads are being recorded. A sighting that races
	// with it is kept or lost according to the race, which is the same answer
	// this structure gives to any two sightings that race with each other.
	Reset()

	// Name identifies the filter in the descriptor and in benchmark output.
	Name() string
}

// Config configures a policy.
//
// One configuration serves every policy so that the bake-off can build them all
// from the same knobs; a policy that has no use for a field says so in its own
// doc comment rather than the field growing a list of exceptions.
type Config struct {
	// Capacity is the total cost the bounded store is allowed to hold.
	//
	// Policies do not enforce it, because the store decides what happens when a
	// write does not fit and only the store knows the cost of the value being
	// written. S3-FIFO uses it to size its small and ghost queues, and TinyLFU
	// reads it as a hint at the number of entries.
	Capacity int64

	// Samples is K, the number of entries the sampled policies draw before
	// choosing the worst of them. Zero means five, which is the value Redis
	// settled on and the point where sampled LRU stops improving noticeably.
	Samples int

	// Seed seeds the sampled policies' generator.
	//
	// It exists so that a failing eviction sequence is reproducible: sampling
	// makes a policy's choices depend on its random stream, and a bug that
	// appears once in ten thousand programs is worthless without the seed that
	// produced it. Zero means a seed drawn at construction, so that two caches
	// in one process do not sample in lockstep.
	Seed uint64
}

// samples returns K, applying the default.
func (c Config) samples() int {
	if c.Samples <= 0 {
		return 5
	}
	return c.Samples
}

// newRand returns the generator for a sampled policy.
//
// The generator is not safe for concurrent use, so every policy that holds one
// draws from it under its own lock, which it holds during eviction anyway.
func newRand(seed uint64) *rand.Rand {
	if seed == 0 {
		return rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}

// Policies returns one of every policy, configured alike.
//
// It is a function rather than a table because a package-level table is a
// mutable global whatever the intention, and because the
// policies need a configuration that only the caller has.
func Policies(cfg Config) []Policy {
	return []Policy{
		NewFIFO(cfg),
		NewCLOCK(cfg),
		NewLRU(cfg),
		NewApproxLRU(cfg),
		NewSampledLFU(cfg),
		NewS3FIFO(cfg),
		NewReject(cfg),
	}
}

// AdmissionNames returns the names [NewAdmission] accepts, in a fixed order.
//
// It is a function rather than a package-level slice for the reason [Policies]
// is one: a package-level slice is mutable global state whatever the intention,
// and a caller that sorted or truncated the returned slice would change what
// every later caller saw.
func AdmissionNames() []string {
	return []string{"tinylfu"}
}

// NewAdmission builds the named admission filter, and reports whether the name
// is one of [AdmissionNames].
//
// It is a switch rather than a map from name to constructor for the reason
// [AdmissionNames] is a function, and the name is reported back rather than
// quietly resolved to a default because a store that fell back to another
// filter would report one filter in its descriptor and run another.
func NewAdmission(name string, cfg Config) (Admission, bool) {
	switch name {
	case "tinylfu":
		return NewTinyLFU(cfg), true
	default:
		return nil, false
	}
}
