package evict_test

import (
	"math/rand/v2"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/evict"
)

// The hit ratio is half of the criterion 10 is decided on, and it is the
// half no other test in this package measures: every other test asserts a
// property of one eviction, and a policy can satisfy all of them while ranking
// last on a real trace. This file is the measurement, run as a test so that a
// change which costs the expected winner its hit ratio fails here rather than
// being discovered in a bake-off report.
//
// The workload is Zipf because that is the shape of a key popularity
// distribution in the caches this library is for, and because a uniform
// workload cannot distinguish any of these policies: with no reuse to exploit,
// every policy holds a fixed fraction of the keyspace and every policy's hit
// ratio is that fraction.

// zipfRun describes one measured workload.
type zipfRun struct {
	capacity  int64
	keyspace  uint64
	requests  int
	skew      float64
	seed      uint64
	warmupRun int
}

// defaultZipf is the workload the recorded numbers were measured on. The
// capacity is a tenth of the keyspace, which is the interesting region: a cache
// large enough to hold the working set makes every policy look alike, and one
// far too small makes them all look equally bad.
func defaultZipf() zipfRun {
	return zipfRun{
		capacity: 1000,
		keyspace: 10000,
		requests: 200000,
		skew:     1.2,
		seed:     0x5eed,
	}
}

// simulate runs the workload against one policy and reports hits and requests.
//
// It is a cache in the sense the policy needs and no other: a resident set, a
// bound on the number of entries, and a miss that evicts until the new entry
// fits. Every entry costs one, so a cost bound and an entry bound are the same
// bound and the arithmetic stays readable.
func simulate(t *testing.T, p evict.Policy, w zipfRun) (hits, total int) {
	t.Helper()

	src := rand.New(rand.NewPCG(w.seed, w.seed^0x9e3779b97f4a7c15))
	z := rand.NewZipf(src, w.skew, 1, w.keyspace-1)
	resident := make(map[uint64]bool, w.capacity)

	for i := range w.requests {
		// Identifier zero is the read ring's empty-slot marker and its reads
		// are deliberately not recorded, so the keyspace starts at one. Leaving
		// it in would hand the most popular key in a Zipf distribution to the
		// one identifier the ring cannot see.
		id := z.Uint64() + 1
		counted := i >= w.warmupRun
		if counted {
			total++
		}
		if resident[id] {
			if counted {
				hits++
			}
			p.Access(id)
			continue
		}
		for p.Cost() >= w.capacity {
			victims := p.Evict(1)
			if len(victims) == 0 {
				break
			}
			for _, v := range victims {
				delete(resident, v)
			}
		}
		p.Insert(id, 1)
		resident[id] = true
	}
	if got := len(resident); int64(got) > w.capacity {
		t.Fatalf("the simulated cache holds %d entries against a bound of %d", got, w.capacity)
	}
	return hits, total
}

// TestZipfHitRatio measures every policy on one workload and records what it
// achieved. The assertion is deliberately weak, because the numbers are the
// point and a tight bound on a hit ratio is a bound on the random stream: what
// must hold is that a policy which takes reuse into account beats the one that
// does not, and that a policy which never evicts is not being measured as
// though it did.
func TestZipfHitRatio(t *testing.T) {
	w := defaultZipf()
	ratios := make(map[string]float64)
	for _, p := range evict.Policies(evict.Config{Capacity: w.capacity, Seed: w.seed}) {
		if p.Name() == "reject" {
			// Reject frees nothing, so the simulated cache stops admitting once
			// it is full and the ratio measures the first thousand keys rather
			// than the policy.
			continue
		}
		hits, total := simulate(t, p, w)
		ratios[p.Name()] = float64(hits) / float64(total)
		t.Logf("%-10s hit ratio %.4f (%d of %d) over a Zipf(%.2f) workload, %d keys into a cache of %d",
			p.Name(), ratios[p.Name()], hits, total, w.skew, w.keyspace, w.capacity)
	}

	base := ratios["fifo"]
	for _, name := range []string{"lru", "s3fifo"} {
		if ratios[name] <= base {
			t.Errorf("%s reached %.4f against FIFO's %.4f: a policy that reads the workload and does no better than insertion order is not worth its metadata",
				name, ratios[name], base)
		}
	}
}

// TestS3FIFOHitRatioAcrossWorkloads records what the expected winner achieves
// over a spread of seeds and skews rather than on one stream.
//
// It exists because of what the queue-rebuild fix turned out to do. Adding the
// rebuild changed admission, by removing stale ghost slots that used to make
// the policy forget a fresh ghost record early, and the difference it makes is
// small enough that a single stream cannot tell it from the random seed. The
// numbers this logs are the ones the decision quotes, and a change that
// moves any of them is a change to admission whatever its author intended.
func TestS3FIFOHitRatioAcrossWorkloads(t *testing.T) {
	for _, skew := range []float64{1.05, 1.2, 1.5} {
		for _, seed := range []uint64{0x5eed, 0xa11ce, 0xb0b} {
			w := defaultZipf()
			w.skew, w.seed = skew, seed
			p := evict.NewS3FIFO(evict.Config{Capacity: w.capacity, Seed: seed})
			hits, total := simulate(t, p, w)
			t.Logf("skew %.2f seed %#x: hit ratio %.5f (%d of %d)",
				skew, seed, float64(hits)/float64(total), hits, total)
		}
	}
}
