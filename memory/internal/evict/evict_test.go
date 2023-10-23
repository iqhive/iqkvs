package evict_test

import (
	"math/rand"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/evict"
)

// factory names and builds one policy.
type factory struct {
	name string
	make func(evict.Config) evict.Policy
}

// factories returns a builder for every policy in the package.
//
// It is a function rather than a table because a package-level table is a
// mutable global whatever the intention. TestFactoriesCoverEveryPolicy keeps it
// in step with evict.Policies, so that a policy added to the bake-off cannot
// quietly escape the fuzz target below.
func factories() []factory {
	return []factory{
		{"fifo", func(c evict.Config) evict.Policy { return evict.NewFIFO(c) }},
		{"clock", func(c evict.Config) evict.Policy { return evict.NewCLOCK(c) }},
		{"lru", func(c evict.Config) evict.Policy { return evict.NewLRU(c) }},
		{"approxlru", func(c evict.Config) evict.Policy { return evict.NewApproxLRU(c) }},
		{"sampledlfu", func(c evict.Config) evict.Policy { return evict.NewSampledLFU(c) }},
		{"s3fifo", func(c evict.Config) evict.Policy { return evict.NewS3FIFO(c) }},
		{"reject", func(c evict.Config) evict.Policy { return evict.NewReject(c) }},
	}
}

// A policy that is not in the fuzz table is a policy nothing checks. The
// bake-off list and the test table are built independently and compared here,
// because the failure of a new policy to reach the tests is silent otherwise.
func TestFactoriesCoverEveryPolicy(t *testing.T) {
	built := make([]string, 0, len(factories()))
	listed := make([]string, 0, len(factories()))
	for _, f := range factories() {
		p := f.make(evict.Config{Capacity: 64, Seed: 1})
		if p.Name() != f.name {
			t.Errorf("factory %q builds a policy calling itself %q", f.name, p.Name())
		}
		built = append(built, p.Name())
	}
	for _, p := range evict.Policies(evict.Config{Capacity: 64, Seed: 1}) {
		listed = append(listed, p.Name())
	}

	slices.Sort(built)
	slices.Sort(listed)
	if !slices.Equal(built, listed) {
		t.Errorf("the test table holds %v and the bake-off holds %v", built, listed)
	}
}

// bounded is a model of the store a policy serves: it holds what the policy was
// told about, so that every answer the policy gives can be checked against what
// it was given rather than against itself.
type bounded struct {
	t        *testing.T
	p        evict.Policy
	capacity int64
	live     map[uint64]int64
	total    int64
	// evicted records every identifier the policy has handed back since it was
	// last told about that entry again, which is how eviction twice is caught.
	evicted map[uint64]int
}

func newBounded(t *testing.T, p evict.Policy, capacity int64) *bounded {
	t.Helper()
	return &bounded{
		t:        t,
		p:        p,
		capacity: capacity,
		live:     make(map[uint64]int64),
		evicted:  make(map[uint64]int),
	}
}

// check asserts the invariants that hold after every operation.
func (b *bounded) check(step string) {
	b.t.Helper()
	if got := b.p.Cost(); got != b.total {
		b.t.Fatalf("%s: %s reports a cost of %d, the store holds %d", b.p.Name(), step, got, b.total)
	}
	if got := b.p.Len(); got != len(b.live) {
		b.t.Fatalf("%s: %s reports %d entries, the store holds %d", b.p.Name(), step, got, len(b.live))
	}
	if b.p.Cost() > b.capacity {
		b.t.Fatalf("%s: %s left a cost of %d over a capacity of %d", b.p.Name(), step, b.p.Cost(), b.capacity)
	}
}

// insert does what a bounded store does on a write: make room if the entry does
// not fit, then either write it or refuse it.
func (b *bounded) insert(id uint64, cost int64) {
	if cost > b.capacity {
		return
	}
	if need := b.total + cost - b.live[id] - b.capacity; need > 0 {
		b.evict(need)
	}
	if b.total+cost-b.live[id] > b.capacity {
		// The policy could not free enough, so the store fails the write with
		// ErrCapacity and tells the policy nothing.
		return
	}

	b.total += cost - b.live[id]
	b.live[id] = cost
	delete(b.evicted, id)
	b.p.Insert(id, cost)
	b.check("insert")
}

func (b *bounded) access(id uint64) {
	b.p.Access(id)
	b.check("access")
}

func (b *bounded) remove(id uint64) {
	if cost, ok := b.live[id]; ok {
		b.total -= cost
		delete(b.live, id)
	}
	b.p.Remove(id)
	b.check("remove")
}

// evict asks for room and checks every victim against what the policy was told.
func (b *bounded) evict(need int64) {
	victims := b.p.Evict(need)

	seen := make(map[uint64]bool, len(victims))
	var freed int64
	for _, id := range victims {
		if seen[id] {
			b.t.Fatalf("%s: returned %d twice in one eviction", b.p.Name(), id)
		}
		seen[id] = true

		cost, ok := b.live[id]
		if !ok {
			if n := b.evicted[id]; n > 0 {
				b.t.Fatalf("%s: evicted %d again, having already evicted it %d times", b.p.Name(), id, n)
			}
			b.t.Fatalf("%s: evicted %d, which it was never given or which was removed", b.p.Name(), id)
		}
		freed += cost
		b.total -= cost
		delete(b.live, id)
		b.evicted[id]++
	}

	if b.p.Name() == "reject" {
		// The one policy that refuses instead of evicting: its report that it
		// cannot free anything is an empty answer, whatever was asked.
		if len(victims) != 0 {
			b.t.Fatalf("reject evicted %v", victims)
		}
		b.check("evict")
		return
	}
	if freed < need && b.total != 0 {
		b.t.Fatalf("%s: freed %d of the %d asked for while still holding %d",
			b.p.Name(), freed, need, b.total)
	}
	b.check("evict")
}

// run interprets a program of arbitrary bytes as a sequence of store
// operations. Two bytes make one step: what to do, and to which entry.
func (b *bounded) run(prog []byte) {
	for i := 0; i+1 < len(prog); i += 2 {
		op, arg := prog[i], prog[i+1]
		// Seventeen identifiers, so that zero occurs: it is the read ring's
		// empty-slot marker and must be harmless as an entry identifier.
		id := uint64(arg % 17)
		switch op % 4 {
		case 0:
			b.insert(id, int64(op/4%7)+1)
		case 1:
			b.access(id)
		case 2:
			b.remove(id)
		default:
			b.evict(int64(op/4%8) + 1)
		}
	}
}

// FuzzBoundedEviction runs arbitrary programs of insert, access, remove and
// evict against every policy, checking after each step that the policy has
// stayed inside the capacity it was given, that it freed what it was asked to
// free or reported that it could not, that it never returned the same entry
// twice, and that it never named an entry that had been removed.
//
// These are the properties a bounded store relies on and cannot check for
// itself at run time: a policy that returns an identifier the store no longer
// holds makes the store delete an entry a caller has just written, and a policy
// whose cost accounting drifts either leaks memory or evicts a full cache down
// to nothing. Both are silent in production and both are one step of an
// arbitrary program away in here.
func FuzzBoundedEviction(f *testing.F) {
	f.Add(uint64(1), []byte{0, 1, 0, 2, 0, 3, 3, 1})
	f.Add(uint64(2), []byte{0, 1, 1, 1, 0, 2, 1, 1, 3, 4, 2, 1, 3, 9})
	f.Add(uint64(3), []byte{4, 5, 8, 5, 12, 5, 16, 5, 3, 200, 2, 5, 3, 200})
	f.Add(uint64(4), []byte{0, 0, 1, 0, 3, 1, 0, 0, 2, 0})
	f.Add(uint64(5), []byte{
		0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 8,
		1, 3, 1, 3, 1, 4, 3, 12, 0, 9, 0, 10, 3, 40, 2, 3,
	})

	f.Fuzz(func(t *testing.T, seed uint64, prog []byte) {
		// A program long enough to exercise the structures is long enough; the
		// bound keeps a pathological corpus entry from turning the fuzz target
		// into a soak test.
		if len(prog) > 4096 {
			prog = prog[:4096]
		}
		const capacity = 64

		for _, f := range factories() {
			p := f.make(evict.Config{Capacity: capacity, Seed: seed})
			newBounded(t, p, capacity).run(prog)
		}
	})
}

// The store deletes whatever the policy names, so a policy that invents an
// identifier destroys an entry that is still live and still wanted. The fuzz
// target above covers this over arbitrary programs; this test covers it over a
// long random one, where the policies' internal arrays are reused, compacted and
// grown many times, which is where a stale index would surface.
func TestPolicyReturnsOnlyKnownIDs(t *testing.T) {
	const (
		capacity = 128
		ids      = 40
		steps    = 20000
	)

	for _, f := range factories() {
		f := f
		{
			t.Run(f.name, func(t *testing.T) {
				p := f.make(evict.Config{Capacity: capacity, Seed: 7})
				rng := rand.New(rand.NewSource(int64(7)))
				known := make(map[uint64]bool)
				b := newBounded(t, p, capacity)

				for remaining := steps; remaining > 0; remaining-- {

					id := uint64(rng.Intn(ids))
					switch rng.Intn(10) {
					case 0, 1, 2, 3:
						known[id] = true
						b.insert(id, int64(rng.Intn(9))+1)
					case 4, 5, 6, 7:
						b.access(id)
					case 8:
						b.remove(id)
					default:
						for _, v := range p.Evict(int64(rng.Intn(16)) + 1) {
							if !known[v] {
								t.Fatalf("%s named %d, which was never inserted", p.Name(), v)
							}
							if _, live := b.live[v]; !live {
								t.Fatalf("%s named %d, which the store does not hold", p.Name(), v)
							}
							b.total -= b.live[v]
							delete(b.live, v)
						}
						b.check("evict")
					}

				}

			})
		}
	}
}

// Asking for nothing must do nothing. A store calls Evict with the shortfall it
// has computed, and a policy that discarded an entry for a shortfall of zero
// would shrink a cache on every write that happened to fit.
func TestEvictOfNothingDiscardsNothing(t *testing.T) {
	for _, f := range factories() {
		f := f
		{
			t.Run(f.name, func(t *testing.T) {
				p := f.make(evict.Config{Capacity: 100, Seed: 3})

				count := uint64(10)
				for id := uint64(0); id < count; id++ {

					p.Insert(id, 5)

				}

				for _, need := range []int64{0, -1, -1000} {
					if victims := p.Evict(need); len(victims) != 0 {
						t.Fatalf("Evict(%d) discarded %v", need, victims)
					}
				}
				if p.Len() != 10 || p.Cost() != 50 {
					t.Fatalf("holding %d entries costing %d, want 10 costing 50", p.Len(), p.Cost())
				}
			})
		}
	}
}

// A policy asked for more than it holds must hand back everything and stop,
// which is how it tells the store that the write cannot be made to fit and must
// fail with ErrCapacity. A policy that looped looking for one more victim would
// hang the store under its own lock.
func TestEvictReportsWhatItCannotFree(t *testing.T) {
	for _, f := range factories() {
		f := f
		{
			t.Run(f.name, func(t *testing.T) {
				p := f.make(evict.Config{Capacity: 100, Seed: 3})

				count2 := uint64(4)
				for id := uint64(0); id < count2; id++ {

					p.Insert(id, 3)

				}

				victims := p.Evict(1 << 20)
				if f.name == "reject" {
					if len(victims) != 0 || p.Len() != 4 {
						t.Fatalf("reject freed %v", victims)
					}
					return
				}
				if len(victims) != 4 {
					t.Fatalf("freed %d entries of 4", len(victims))
				}
				if p.Len() != 0 || p.Cost() != 0 {
					t.Fatalf("holding %d entries costing %d after evicting everything", p.Len(), p.Cost())
				}
			})
		}
	}
}

// An entry the store has deleted no longer exists, and a policy that named it
// afterwards would make the store delete whatever was written under that
// identifier next.
func TestRemovedEntriesAreNeverVictims(t *testing.T) {
	for _, f := range factories() {
		f := f
		{
			t.Run(f.name, func(t *testing.T) {
				p := f.make(evict.Config{Capacity: 100, Seed: 11})

				count3 := uint64(20)
				for id := uint64(0); id < count3; id++ {

					p.Insert(id, 5)
					p.Access(id)

				}

				count4 := uint64(20)
				for id := uint64(0); id < count4; id++ {

					if id%2 == 0 {
						p.Remove(id)
					}

				}

				for _, id := range p.Evict(1 << 20) {
					if id%2 == 0 {
						t.Fatalf("%s named %d, which was removed", p.Name(), id)
					}
				}
			})
		}
	}
}
