// Package bounded implements the evicting sharded swiss table: B-F in the
// design's register, and the only candidate in this bake-off that is a
// cache rather than a map.
//
// Each shard holds an open-addressed table from memory/internal/swiss behind
// its own read-write mutex, together with an eviction policy from
// memory/internal/evict and a capacity. A write that would take the shard past
// its capacity asks the policy for victims first, removes them, and only then
// stores. Every other candidate here grows until the machine runs out of
// memory; this one has a bound it keeps.
//
// # It is not competing on the same axis
//
// The design ranks an evicting store separately from a non-evicting one,
// and it is right to. A store that may drop a key it was given answers a
// different question from one that may not, so a throughput number from this
// package and a throughput number from the striped table are not comparable:
// this one can be made arbitrarily fast by making the capacity arbitrarily
// small, and the resulting store would be useless. The figure that ranks this
// package is hit-rate-adjusted throughput on a trace, against other bounded
// stores, and a caller who requires that nothing is ever silently dropped must
// not choose it at any speed. [Table.Traits] says so twice over: the name
// begins with the word evicting, and MaxEntries is non-zero, which no
// non-evicting engine here reports.
//
// # What a read costs, exactly
//
// A read takes the shard's read lock, probes groups of eight slots until it
// meets an empty one, drops the lock, and then, only if the entry was found and
// had not expired, hands the entry's identifier to the policy. Every read is
// recorded with the policy; it is the admission filter below, which is off
// unless a caller asks for it, that hears about a sample of them instead. With
// the default S3-FIFO policy, and with the
// two others built on the same ring, that last step is one atomic add and one
// atomic store into a cache-line-padded stripe chosen by the identifier, and it
// takes no lock at all. So a read waits for a writer that holds its own shard's
// lock, exactly as it does under the striped baseline, and for nothing else:
// not for another read, and not for the eviction policy, which is where a
// bounded store usually puts the queue that the baseline does not have.
//
// The policy has no sampling knob, and the reason is arithmetic rather than
// taste. Any correct sampler has to count reads somewhere, and a counter shared
// by the readers of a shard is itself an atomic read-modify-write on one line.
// Sampling one read in 2^k would therefore replace two shared atomic operations
// with one, saving a single atomic store per read while throwing away 1-1/2^k
// of the recency information the policy ranks on. The ring is already lossy
// where it matters: it keeps the last sixteen reads per stripe between drains
// and forgets the rest, so a burst is compressed whether or not the engine
// samples. Spending the second atomic to record the reads that do fit is the
// better half of that trade, and it is why the policy's sampling rate is one in
// one.
//
// An admission filter changes that paragraph's arithmetic and is the one thing
// here that does. It is off unless a caller names it, and a store that has not
// named one pays a load and a branch on a field the read has already fetched
// and makes no call at all. A store that has named one pays, on every read that
// finds an entry, one atomic increment of the shard's sampling number, and then
// the filter's own counting on one such read in sixteen, which is several more
// atomics on lines chosen by the key. That is a real fraction of a read and it
// is why it is a filter rather than a default: the counter cannot be avoided
// while the sampling stays even, because something has to vary per read and a
// thing that varies per read is a word written per read.
// BenchmarkGetWithAndWithoutAnAdmissionFilter is the pair of numbers,
// memory/internal/evict.ReadSampler is what was tried instead, and
// [Config.Admission] is where a caller is told before they choose.
//
// The policies that do not use the ring are available by name and are honestly
// worse on this path: exact LRU takes an exclusive lock on every read, which
// serialises the readers of a shard and is exactly what the read-mostly family
// exists to avoid, and CLOCK takes a read lock and does a map lookup. They are
// here to be measured, not to be chosen.
//
// A read never promotes an entry it cannot see. An entry whose expiry has
// passed is absent to the caller, so recording a read of it would keep a dead
// entry's identifier warm in the policy and evict a live one in its place. A
// walk with [Table.Range] records nothing at all, which is what stops a full
// scan from promoting the whole table and flushing the working set.
//
// # What it gives up
//
// It drops keys. That is the point, and it is still the largest thing given up:
// a write that finds its shard full removes somebody else's entry, and a caller
// that reads that key next gets a miss for a key it stored and never deleted.
// With the reject policy the write fails with [iqkvs.ErrCapacity] instead, which
// is the same loss moved to the writer.
//
// The bound is per shard, not global. The configured MaxEntries is divided
// evenly across the shards, so a store whose keys land unevenly evicts before it
// is globally full, and the amount it wastes is the imbalance of the hash over
// the shards rather than anything the policy decides.
// TestTheBoundIsPerShardAndCostsWhatTheImbalanceCosts measures that waste rather
// than estimating it, by writing exactly MaxEntries distinct keys into an empty
// store and counting what survives: with a bound of 8192 and a seeded hasher it
// wastes none of it on one shard, 1.31 per cent on four, 1.79 per cent on
// sixteen and 3.96 per cent on sixty-four [measured]. Those figures are counts of surviving keys and not
// timings, so they are reproducible anywhere and do not need a reference
// machine. The alternative, one policy over the whole store, would put every
// write in the store behind one policy lock, which is a worse trade at every
// shard count above one.
//
// It costs one more traced pointer per entry than the striped baseline: three
// against two. Two of them are unavoidable and are the same two the baseline
// pays, the key and the value string. The third is the identifier map, which is
// what integrating an identifier-addressed policy with a key-addressed table
// costs: the policy hands back opaque identifiers when it evicts, and something
// has to turn one back into the key and hash that will delete it. The map's
// string shares the key's backing array with the table, so the price is one
// pointer word and one map slot per entry rather than a second copy of the key.
// TestGCPointersPerEntryIsCountedFromTheLayout counts the structure rather than
// trusting that number.
//
// It has no snapshot and no consistent range, for the same reason the striped
// table has neither: the structure is mutated in place, so a walk holds one
// shard's read lock at a time and a change to a shard already passed is not
// seen. It is not ordered either; the swiss table's entry vector is in no order
// at all.
//
// Writes are dearer than the baseline's by a policy insertion, a map insertion
// and, when the shard is full, an eviction: a policy call, a map lookup, a map
// deletion and a swiss deletion with its backward shift. None of that is on the
// read path, which is where the design was allowed to spend.
//
// # What integrating the policy bought, and what it did not
//
// It bought nothing in hit ratio and was never going to: on Zipf with theta
// 0.99 over ten thousand keys into a cache of a tenth of them, every policy
// reaches the same hit ratio inside this engine as it does driven from outside
// it over the same key stream: identical to four decimal places on one shard for
// the five policies that make no random choices, and within five parts in ten
// thousand for the two that sample. Dividing the bound over eight shards moves
// it by less than a thousandth, except for CLOCK, which gains 0.024 by being
// split [measured]. That is the result the comparison was for:
// TestHitRatioMatchesThePolicyDrivenExternally exists to show that integration
// changed nothing about what the policy admits, so that whatever the engine wins
// on throughput it wins honestly. S3-FIFO reaches 0.7212 on that workload
// [measured], which is the highest of the seven; the reject policy reaches
// 0.6616 and is what a store that refuses rather than evicts is worth on the
// same trace.
//
// It did cost one design decision, and getting it wrong cost hit ratio outright.
// The identifier the store hands the policy is the key's hash and not a counter.
// A counter is the obvious choice and it is wrong: S3-FIFO's ghost queue
// recognises a returning entry by its identifier, and a returning key with a
// fresh number is a key the ghost queue has never seen, so the admission half of
// the policy stops working while the policy goes on calling itself S3-FIFO. That
// was the first thing built here, and it measured 0.7096 against the 0.7212 the
// hash-derived identifier reaches [measured], with
// TestAGhostedKeyComesBackIntoTheMainQueue failing outright. It is recorded
// because anyone integrating one of these policies with a table will reach for
// the counter first.
//
// # What is not settled here
package bounded
