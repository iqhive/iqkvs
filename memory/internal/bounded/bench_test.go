package bounded_test

import (
	"strconv"
	"testing"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// BenchmarkAtomicBatchIntoAFullStore times the write path this engine exists
// for: a cache that is at its bound, taking a batch of keys it has not seen, so
// that every shard the batch touches has to evict before it can apply anything.
//
// It is here because pricing the batch is the part of that path that is easy to
// make quadratic by accident. Reserving room re-prices a shard after every round
// of eviction, and a bounded cache at its bound evicts on every batch, so a
// re-pricing that walks the whole batch is paid once per shard per round rather
// than once per batch.
func BenchmarkAtomicBatchIntoAFullStore(b *testing.B) {
	for _, keys := range []int{128, 1024} {
		b.Run("keys="+strconv.Itoa(keys), func(b *testing.B) {
			const (
				capacity = 8192
				pool     = 1 << 16
			)
			e := bounded.New(bounded.Config{
				MaxEntries: capacity,
				// A seeded hasher, so that which shard each key lands in, and
				// therefore how much eviction the batch causes, is the same on
				// every run of the benchmark.
				Hasher: ihash.NewWyHashSeeded(1),
			})
			all := make([]string, pool)
			hs := make([]uint64, pool)
			for i := range all {
				all[i] = "key-" + strconv.Itoa(i)
				hs[i] = e.Hash(all[i])
			}
			for i := range capacity {
				if _, err := e.Update(hs[i], all[i], 0, set); err != nil {
					b.Fatal(err)
				}
			}

			at := 0
			b.ResetTimer()
			for range b.N {
				if at+keys > pool {
					at = 0
				}
				_, err := e.UpdateMany(hs[at:at+keys], all[at:at+keys], 0,
					func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: "v"}, engine.ActionSet, nil
					}, true)
				if err != nil {
					b.Fatal(err)
				}
				at += keys
			}
		})
	}
}

func set(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
	return engine.Record{Val: "v"}, engine.ActionSet, nil
}

// BenchmarkGetWithAndWithoutAnAdmissionFilter is what says how much a filter
// costs a read.
//
// A filter that counted reads on the read path would be several atomic
// read-modify-writes on lines chosen by the key, which is exactly what this
// engine's read path exists not to do. What it does instead is add to the
// shard's own sampling number, which sits on the line the read has already
// taken for the shard's lock, and pass one read in sixteen to the filter, and
// this is the pair of numbers that says whether that was worth it. The store is
// full and every key is present, so the reads all hit and neither arm is
// measuring misses.
func BenchmarkGetWithAndWithoutAnAdmissionFilter(b *testing.B) {
	for _, filter := range []string{"", "tinylfu"} {
		name := "filter=none"
		if filter != "" {
			name = "filter=" + filter
		}
		b.Run(name, func(b *testing.B) {
			const keyCount = 1 << 16
			e := bounded.New(bounded.Config{
				// Four times the keys, so that no shard is at its share of the
				// bound however unevenly the hash spreads them: nothing is
				// displaced, no write is gated, and what the two arms differ by
				// is the read path alone.
				MaxEntries: 4 * keyCount,
				Policy:     "fifo",
				Admission:  filter,
				// Seeded, so that both arms spread the same keys over the same
				// shards and the difference cannot be the layout.
				Hasher: ihash.NewWyHashSeeded(1),
			})
			keys := make([]string, keyCount)
			hs := make([]uint64, keyCount)
			for i := range keys {
				keys[i] = "key-" + strconv.Itoa(i)
				hs[i] = e.Hash(keys[i])
				if _, err := e.Update(hs[i], keys[i], 0, set); err != nil {
					b.Fatal(err)
				}
			}

			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					if _, ok := e.Get(hs[i], keys[i], 0); !ok {
						b.Fatal("a key the store was given is missing")
					}
					i++
					if i == keyCount {
						i = 0
					}
				}
			})
		})
	}
}

// BenchmarkAWriteAFilteredStoreRefuses times the refusal itself, which is the
// write path of a filtered store that is doing its job: a cache at its bound
// under a stream of keys the workload does not come back to refuses most of
// what it is offered, so the refusal is not a rare path but the common one.
//
// It exists because the gate now has to answer a second question before it
// refuses, whether the room it is refusing is being held by entries no
// operation can see, and a refusal that grew several times dearer for that
// would be a fix that cost more than the defect.
//
// Two of the arms ask the question and answer no, which is what a bounded store
// spends its life doing: a store whose entries carry no deadline can never have
// room held that way, and a store whose entries carry one that has not passed
// could but does not, and both answer from the shard's own earliest deadline
// without looking at an entry. Those two are the refusal, and taken/op is
// nearly nothing in them.
//
// The third answers yes, and neither of the first two ever reached it, so what
// shipped was a benchmark of the path that does not reclaim being read as the
// cost of the one that does. The reclamation walks the shard under the shard's
// write lock, which every writer of that shard pays and not only the one that
// triggered it, and it takes the write rather than refusing it, which is what
// the escape is for and which taken/op is what says.
//
// What the walk costs is the distance to the first entry it can take, and the
// third arm is one end of that distance: a shard where every slot is held by an
// entry nothing can see, so the first slot the walk looks at is one it can use.
// The other end belongs to [BenchmarkAWriteThatTakesBackRoomNothingCanSee],
// which is where the distance is the subject and the filter is not.
//
// The far end cannot be an arm here, and the reason is worth writing down
// because it is what made an earlier reading of it wrong. A filter that has
// halved its counters admits a cold candidate now and then, the policy then
// evicts, and the eviction puts the shard's last entry into the hole it made.
// The last entry is the write that has just landed, which in a reclaiming arm
// is an entry nothing can see, so one such eviction moves the far end to the
// near end and every walk after it is short. That is a property of the
// structure worth knowing and it is not one an arm can hold still, so the arm
// that means to hold it uses a store that never evicts at all.
func BenchmarkAWriteAFilteredStoreRefuses(b *testing.B) {
	// A deadline no arm reaches, one every arm that names it has passed, and
	// the instant the arms that expire anything are taken at.
	const (
		pending = int64(1) << 40
		passed  = int64(1)
		later   = int64(1) << 30
	)
	for _, arm := range []struct {
		name string
		// resident is the deadline the store is filled with and dead is how
		// many of those entries are given a deadline that has already passed
		// instead.
		resident int64
		dead     int
		// written is the deadline each timed write carries, and now is the
		// instant every operation in the arm is taken at.
		written int64
		now     int64
		// warmAt is an instant at which every resident entry is visible, which
		// is when the reads that make the resident set worth defending are
		// taken. It is not always the instant the writes are taken at: an arm
		// whose room is held by entries nothing can see is holding a resident
		// set that was read while it was alive and has since expired, and reads
		// taken after that would teach the filter nothing, because a read
		// cannot see those entries either.
		warmAt int64
	}{
		{"deadlines=none", 0, 0, 0, 0, 0},
		{"deadlines=pending", pending, 0, 0, 0, 0},
		{"deadlines=all passed", passed, 1 << 12, passed, later, 0},
	} {
		b.Run(arm.name, func(b *testing.B) {
			const (
				capacity = 1 << 12
				pool     = 1 << 16
				// Enough reads per resident that the sampler has passed on more
				// of them than one of the filter's counters can hold, so the
				// bar every candidate below is weighed against is a key the
				// filter is sure about rather than one it has a guess about.
				// With fewer, the filter admitted a cold key now and then, and
				// an arm that means to time the walk spent those writes timing
				// the policy instead.
				warm = 512
			)
			// displaced counts the entries the store gave up that an operation
			// could still see, which is what tells an eviction from the escape:
			// the escape only ever takes back a place nothing can see.
			displaced := 0
			e := bounded.New(bounded.Config{
				Shards:     1,
				MaxEntries: capacity,
				Policy:     "fifo",
				Admission:  "tinylfu",
				Hasher:     ihash.NewWyHashSeeded(1),
				OnEvict: func(_ string, r engine.Record) {
					if !r.Expired(arm.now) {
						displaced++
					}
				},
			})
			resident := make([]string, capacity)
			rh := make([]uint64, capacity)
			for i := range resident {
				resident[i] = "r-" + strconv.Itoa(i)
				rh[i] = e.Hash(resident[i])
				exp := arm.resident
				if i < arm.dead {
					exp = passed
				}
				if _, err := e.Update(rh[i], resident[i], arm.now, setExp(exp)); err != nil {
					b.Fatal(err)
				}
			}
			// Read until the resident set is worth defending, so that the bar
			// the gate weighs against is a key the filter has seen many times
			// and the refusals below are refusals rather than a coin toss. The
			// reads are taken while the residents are visible, which for an arm
			// whose room is held by entries nothing can see is before their
			// deadlines passed; see warmAt.
			for range warm {
				for i := range resident {
					e.Get(rh[i], resident[i], arm.warmAt)
				}
			}

			all := make([]string, pool)
			hs := make([]uint64, pool)
			for i := range all {
				all[i] = "cold-" + strconv.Itoa(i)
				hs[i] = e.Hash(all[i])
			}

			// One write before the timer starts, because the first write into a
			// shard that has never evicted anything is admitted unweighed:
			// there is nothing yet to weigh it against. Every arm pays for that
			// write here so that the timed loop is the same write every time,
			// and the arm below needs it for a second reason: the eviction it
			// causes moves the shard's last entry into the hole it made, which
			// is the entry that arm is about to put in one particular place.
			if _, err := e.Update(hs[pool-1], all[pool-1], arm.now, setExp(arm.resident)); err != nil {
				b.Fatal(err)
			}

			// Each write carries the arm's own deadline, so that an arm holding
			// room nothing can see goes on holding exactly as much of it: the
			// write the escape lets through replaces the entry it reclaimed.
			// Without that the reclaiming arms would drain into the pending arm
			// after one shard's worth of writes and time that instead.
			write := setExp(arm.written)

			at, taken := 0, 0
			displaced = 0
			b.ResetTimer()
			for range b.N {
				if _, err := e.Update(hs[at], all[at], arm.now, write); err == nil {
					taken++
				}
				at++
				if at == pool {
					at = 0
				}
			}
			b.StopTimer()
			// Reported because it is what says which of the two things an arm
			// is timing: nearly nothing taken is the refusal, and everything
			// taken is the escape.
			b.ReportMetric(float64(taken)/float64(b.N), "taken/op")

			// The assertions below are about proportions, and a proportion of
			// one write is a coin toss: a refusing arm admits a candidate now
			// and then, and a run of b.N = 1, which is how every benchmark
			// starts and most of what a smoke run of ten iterations asks for,
			// failed whenever that one write was the one admitted. So a short
			// run is topped up, untimed and on the same store, to a sample the
			// proportion means something over. The metric above is the timed
			// writes' alone.
			const sample = 256
			writes := b.N
			for ; writes < sample; writes++ {
				if _, err := e.Update(hs[at], all[at], arm.now, write); err == nil {
					taken++
				}
				at++
				if at == pool {
					at = 0
				}
			}

			// And asserted, because an arm that does not enter the branch it is
			// named for is a benchmark of something else with the right name on
			// it, which is how an engine comparison in this repository came to
			// mean nothing for months.
			//
			// The escape is asserted exactly and the refusal is not, and the
			// difference is the filter rather than a lack of nerve. An arm
			// whose room is all held by entries nothing can see has a place for
			// every write, whichever of the two paths finds it, so anything
			// less than all of them is that arm timing a refusal by mistake.
			//
			// A refusing arm admits a candidate now and then, and more of them
			// the longer it runs. The keys it offers come from a pool, so a run
			// longer than the pool offers keys the filter has seen before,
			// while the bar those are weighed against decays: a counter halves
			// as the sketch fills and nothing reads the residents any more. So
			// what this arm has to keep is that it is refusing most of what it
			// is offered, which is what makes the figure a refusal's, and
			// taken/op is what says how much of it exactly.
			switch {
			case arm.written == 0 && taken*2 > writes:
				b.Fatalf("%d of %d writes were taken, so this arm is not timing a refusal",
					taken, writes)
			case arm.written != 0 && taken != writes:
				b.Fatalf("%d of %d writes were refused, so this arm is timing a refusal rather "+
					"than the escape from one", writes-taken, writes)
			case arm.written != 0 && displaced != 0:
				b.Fatalf("%d entries an operation could still see were given up, so this arm is "+
					"timing the policy evicting rather than the walk reclaiming", displaced)
			}
		})
	}
}

// setExp is set with a deadline.
func setExp(exp int64) engine.UpdateFunc {
	return func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "v", Exp: exp}, engine.ActionSet, nil
	}
}

// What the walk that takes back room nothing can see costs, at both ends of the
// distance it travels.
//
// The store rejects rather than evicting, which is this path undiluted. Such a
// store gives nothing up when it is full, so the only room it can find is the
// room its own expired entries are holding, and every write that gets in got in
// through the walk. That is what makes the assertion below exact rather than
// nearly so, and it is a configuration a caller really chooses: a store that
// must not silently drop a key is the one that names this policy.
//
// The two arms are the two ends of the distance. In the first, every slot is
// held by an entry no operation can see, so the first slot the walk looks at is
// one it can use. In the second, the shard holds one such entry among live
// ones, and it is the entry a walk from the beginning reaches last.
//
// The second is the state a store with a mixture of deadlines is in whenever
// one of them has just passed, and it used to be a walk of the shard per write:
// the walk stops as soon as it has what it needs, so it has not seen the rest
// of the shard, so it may not write down what it found as the shard's earliest
// deadline, so the write behind it starts again from the beginning. What it had
// learned was a position rather than a deadline, and there was nowhere to put a
// position. There is now, and the two arms saying the same thing is the whole
// of what it buys; see [Table.scan].
//
// Every write carries a deadline that has already passed, so the entry it
// leaves behind is the one the next write reclaims, and the shard is in the
// arm's state for every write rather than for the first.
//
// The figures belong in a report rather than in a comment; see B-MEM-03.
func BenchmarkAWriteThatTakesBackRoomNothingCanSee(b *testing.B) {
	// A deadline no arm reaches, one every arm has passed, and the instant
	// every operation is taken at.
	const (
		pending = int64(1) << 40
		passed  = int64(1)
		now     = int64(1) << 30
	)
	for _, arm := range []struct {
		name string
		// resident is the deadline the shard is filled with. The one entry the
		// walk is looking for is written afterwards either way, so this is what
		// decides whether the walk meets it at once or crosses the shard.
		resident int64
		// visible is how many entries an operation can see once the shard is
		// filled, which is what the arm's state is and what it is asserted to
		// have held.
		visible int
	}{
		{"distance=first slot", passed, 0},
		{"distance=whole shard", pending, 1<<12 - 1},
	} {
		b.Run(arm.name, func(b *testing.B) {
			const (
				capacity = 1 << 12
				pool     = 1 << 16
			)
			e := bounded.New(bounded.Config{
				Shards:     1,
				MaxEntries: capacity,
				// The policy that refuses rather than discarding, so that the
				// walk is the only thing that can make room.
				Policy: "reject",
				Hasher: ihash.NewWyHashSeeded(1),
			})
			resident := make([]string, capacity)
			rh := make([]uint64, capacity)
			for i := range resident {
				resident[i] = "r-" + strconv.Itoa(i)
				rh[i] = e.Hash(resident[i])
				// The last of them is the entry the walk will be looking for,
				// whatever the arm: it is written last, so it sits at the end of
				// the shard's own order, which is where a walk from the
				// beginning arrives last.
				exp := arm.resident
				if i == capacity-1 {
					exp = passed
				}
				if _, err := e.Update(rh[i], resident[i], now, setExp(exp)); err != nil {
					b.Fatal(err)
				}
			}

			all := make([]string, pool)
			hs := make([]uint64, pool)
			for i := range all {
				all[i] = "cold-" + strconv.Itoa(i)
				hs[i] = e.Hash(all[i])
			}

			seen := 0
			e.Range(now, func(string, engine.Record) bool {
				seen++
				return true
			})
			if seen != arm.visible || e.Len() != capacity {
				b.Fatalf("the shard holds %d entries of which %d are visible, and this arm is "+
					"about to time a walk over %d of which %d are visible",
					e.Len(), seen, capacity, arm.visible)
			}

			at, taken := 0, 0
			b.ResetTimer()
			for range b.N {
				if _, err := e.Update(hs[at], all[at], now, setExp(passed)); err == nil {
					taken++
				}
				at++
				if at == pool {
					at = 0
				}
			}
			b.StopTimer()
			// Exact, because a store that never evicts has no other way to
			// admit a write: every one of these went in through the walk, or
			// this arm is timing a refusal and saying it timed the escape.
			if taken != b.N {
				b.Fatalf("%d of %d writes were refused, so the walk did not make the room",
					b.N-taken, b.N)
			}
		})
	}
}
