package evict

// ReadSampler decides which of a store's reads an [Admission] filter is told
// about.
//
// A filter that hears about writes alone ranks keys by how often they are
// written, which is the wrong question for the store a filter exists to defend.
// A read-through cache writes its working set once and then reads it for the
// rest of the store's life, so under a write-only filter a resident that has
// been asked for thousands of times looks exactly like a key written once and
// never wanted again, and a scan that writes each cold key twice beats the whole
// resident set. That is what this closes.
//
// Counting every read is not the way to close it. [TinyLFU.Record] is a handful
// of atomic read-modify-writes on lines chosen by the key, and putting that on
// the read path would cost a store far more than the filter defends. So the
// reads are sampled: one read in every 2^shift is recorded where it happens,
// and the rest do nothing at all. No read ever waits for another, and nothing
// here takes a lock.
//
// # What a sampled read costs, and why it is not nothing
//
// Every sampler needs something that varies per read, and on a read path shared
// by every reader of a shard, a thing that varies per read is a word that is
// written per read. So a read of a filtered store pays one atomic increment
// before it pays anything else, and that increment is the price of the sampling
// rather than an oversight in it. The store states the shape of it where the
// filter is chosen, and measures it, rather than leaving a caller to find it.
//
// The two cheaper arrangements were tried and are both worse than useless.
// Deciding from the key alone writes nothing at all and samples the same keys
// for ever, so the rest of the store's keys gather no read evidence and the
// filter defends them exactly as a write-only filter would. Advancing the
// number only when something else happens has the same failure by a longer
// route: a fixed read order paired with a number that does not move is a cycle,
// and a handful of keys inside that cycle gather everything while the rest
// gather nothing. TestSamplingIsEvenWhateverOrderTheKeysAreReadIn is where both
// of those show, and it is the reason the increment stays.
//
// Sampling is lossy on purpose, and the loss is evidence not gathered rather
// than evidence mislaid: a key read fewer than 2^shift times may contribute
// nothing, while a key read the hundreds of times a resident of a read-through
// cache is read contributes steadily. Nothing here can lose correctness,
// because a frequency estimate is a hint about what to keep and never an answer
// about what is stored.
//
// # Why not the ring
//
// The design asks for a sampled read to go into a lossy striped ring and
// be folded in later, and that is what [readRing] does for the eviction
// policies. It is not what this does, and the reason is measured rather than
// argued. A ring holds one stripeful per stripe, and the only thing that could
// drain it here is a write, so the reads this exists to count are overwritten
// long before anything drains them: built that way, a resident set did not
// survive a scan at all, which is what having no filter does, and
// TestAResidentSetSurvivesAScanThatWritesEachKeyTwice is where that shows. The
// ring would also not save the increment, since a push into it is an atomic add
// of its own. Recording the sampled read where it happens is what makes the
// evidence arrive, and sampling is what keeps that affordable.
type ReadSampler struct {
	// shift is k in one sampled read out of 2^k, fixed for the sampler's life.
	shift uint
}

// NewReadSampler returns a sampler that passes one read in every 2^shift to the
// filter.
//
// A shift of zero passes every read, which is the most evidence and the most
// read-side traffic. The store picks the shift, because how much a read may be
// asked to pay is the store's question rather than the filter's.
func NewReadSampler(shift uint) ReadSampler {
	return ReadSampler{shift: shift}
}

// Sample reports whether this read of a key is one the filter should be told
// about.
//
// count is the number the sampling varies on, and it has to advance once per
// read. It is the caller's to keep rather than this type's, because where it
// lives decides what the sampling costs: a store that puts it beside the lock
// the read has just taken pays for a line it has already fetched, and a counter
// of this type's own would be a second line on every read. What the caller owes
// is that the number moves once per read; nothing here needs it to be exact,
// ordered, or unshared, and two reads that see the same number cost one
// sampling decision and nothing else.
//
// The identifier is the key's own hash and not the identifier the eviction
// policy knows it by, because a filter holds opinions about keys the store is
// not holding and such a key has no policy identifier. It is the same number
// the gate weighs the key under, so evidence gathered while a key was resident
// is still that key's evidence after it has been evicted.
func (s ReadSampler) Sample(id, count uint64) bool {
	// The count and the key together decide, and not the count alone, because a
	// store's reads are cyclic far more often than they are random: a loop over
	// a working set brings each key to the counter at a fixed offset, so a
	// plain every-2^k test fires on the same few keys every time and never on
	// the rest, which for the ones it never fires on is the same as counting no
	// reads. Mixing the count with the key makes each read its own coin toss,
	// so every key is sampled at the same rate whatever order the store is read
	// in, which is what TestSamplingIsEvenWhateverOrderTheKeysAreReadIn holds
	// this to.
	return mix(count^id)&(1<<s.shift-1) == 0
}
