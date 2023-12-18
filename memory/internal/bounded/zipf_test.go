package bounded_test

import (
	"math"
	"math/rand"
	"slices"
	"strconv"
	"testing"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/evict"
)

// Use the same skew and capacity for each policy so hit ratios are comparable.
const (
	zipfKeys     = 10000
	zipfTheta    = 0.99
	zipfCapacity = 1000
	zipfOps      = 200000
	zipfSeed     = 0x5eed5eed5eed5eed
)

// zipfStream draws key ranks from a Zipf distribution, deterministically.
//
// It is built from the cumulative distribution rather than from a rejection
// method so that one seed always produces one stream: a hit ratio that moved
// because the generator drew differently would be indistinguishable from a hit
// ratio that moved because the policy changed, which is the whole thing this
// test exists to tell apart.
type zipfStream struct {
	cum []float64
	rng *rand.Rand
}

func newZipfStream(n int, theta float64, seed uint64) *zipfStream {
	cum := make([]float64, n)
	var sum float64

	count := n
	for i := 0; i < count; i++ {

		sum += 1 / math.Pow(float64(i+1), theta)
		cum[i] = sum

	}

	for i := range cum {
		cum[i] /= sum
	}
	return &zipfStream{cum: cum, rng: rand.New(rand.NewSource(int64(seed)))}
}

func (z *zipfStream) next() string {
	i, _ := slices.BinarySearch(z.cum, z.rng.Float64())
	return "key" + strconv.Itoa(min(i, len(z.cum)-1))
}

// external is the same policy driving a plain map from outside a store: what
// the bake-off would have to write if the engine did not integrate one.
//
// It exists to answer one question and no other. If its hit ratio and the
// engine's differ, then integrating the policy changed what the policy admits,
// and every eviction number this engine reports would be about a different
// policy from the one named in its descriptor.
type external struct {
	pol      evict.Policy
	hasher   ihash.Hasher
	ids      map[string]uint64
	keys     map[uint64]string
	capacity int
}

// newExternal builds the harness with the same hasher the engine is given, so
// that both sides hand the policy the same identifiers for the same keys.
// Anything else would compare two policies rather than two ways of driving one:
// S3-FIFO's ghost queue recognises a returning entry by its identifier, so a
// harness that numbered its entries differently would get a different admission
// decision and the comparison would say nothing about the integration.
func newExternal(name string, capacity int, hasher ihash.Hasher) *external {
	pol, ok := policyByName(name, int64(capacity))
	if !ok {
		panic("unknown policy " + name)
	}
	return &external{
		pol:      pol,
		hasher:   hasher,
		ids:      make(map[string]uint64),
		keys:     make(map[uint64]string),
		capacity: capacity,
	}
}

// policyByName mirrors the engine's own name switch, because the comparison is
// only worth anything if both sides build the same policy with the same
// configuration.
func policyByName(name string, capacity int64) (evict.Policy, bool) {
	cfg := evict.Config{Capacity: capacity}
	switch name {
	case "s3fifo":
		return evict.NewS3FIFO(cfg), true
	case "fifo":
		return evict.NewFIFO(cfg), true
	case "clock":
		return evict.NewCLOCK(cfg), true
	case "lru":
		return evict.NewLRU(cfg), true
	case "approxlru":
		return evict.NewApproxLRU(cfg), true
	case "sampledlfu":
		return evict.NewSampledLFU(cfg), true
	case "reject":
		return evict.NewReject(cfg), true
	default:
		return nil, false
	}
}

func (x *external) get(key string) bool {
	id, ok := x.ids[key]
	if !ok {
		return false
	}
	x.pol.Access(id)
	return true
}

func (x *external) put(key string) {
	if len(x.ids) >= x.capacity {
		for _, id := range x.pol.Evict(int64(len(x.ids)) - int64(x.capacity) + 1) {
			victim := x.keys[id]
			delete(x.keys, id)
			delete(x.ids, victim)
		}
		if len(x.ids) >= x.capacity {
			return
		}
	}
	id := x.hasher.String(key)
	for {
		if id == 0 {
			id = 1
		}
		if _, taken := x.keys[id]; !taken {
			break
		}
		id++
	}
	x.ids[key] = id
	x.keys[id] = key
	x.pol.Insert(id, 1)
}

// Integrating a policy into the engine has to buy throughput and must not
// change the policy's decisions. This measures the second half: the same
// policy, the same capacity and the same key stream, once inside the engine and
// once driven from outside it, must admit and discard the same entries and so
// reach the same hit ratio.
//
// It also measures what dividing the bound across shards costs, which is the
// price of the first half. That number is reported rather than asserted,
// because it belongs to the bake-off.
func TestHitRatioMatchesThePolicyDrivenExternally(t *testing.T) {
	for _, name := range bounded.PolicyNames() {
		name := name
		{
			t.Run(name, func(t *testing.T) {
				// A seeded hasher rather than the default randomly seeded one, so
				// that the numbers this test logs are the same on every run and a
				// change in them is a change in the policy.
				hasher := ihash.NewWyHashSeeded(zipfSeed)
				inside := runIntegrated(t, name, 1, hasher)
				outside := runExternal(name, hasher)
				sharded := runIntegrated(t, name, 8, hasher)

				t.Logf("hit ratio: integrated on one shard %.4f, driven externally %.4f, integrated on eight shards %.4f",
					inside, outside, sharded)
				t.Logf("integration cost in hit ratio: %+.4f on one shard, %+.4f on eight",
					inside-outside, sharded-outside)

				if math.Abs(inside-outside) > 0.005 {
					t.Errorf("the integrated policy reached %.4f and the same policy driven externally reached %.4f: "+
						"integrating it changed which entries it admits", inside, outside)
				}
			})
		}
	}
}

// runIntegrated replays the workload through the engine and reports the hit
// ratio.
func runIntegrated(t *testing.T, policy string, shards int, hasher ihash.Hasher) float64 {
	t.Helper()
	e := bounded.New(bounded.Config{
		Shards:     shards,
		MaxEntries: zipfCapacity,
		Policy:     policy,
		Hasher:     hasher,
	})
	z := newZipfStream(zipfKeys, zipfTheta, zipfSeed)

	var hits int

	for remaining := zipfOps; remaining > 0; remaining-- {

		k := z.next()
		if _, ok := e.Get(e.Hash(k), k, 0); ok {
			hits++
			continue
		}
		// A miss is filled, which is what a cache in front of something slower
		// does and what makes the hit ratio mean anything.
		if _, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}); err != nil && policy != "reject" {
			t.Fatalf("write failed: %v", err)
		}

	}

	if err := e.CheckInvariantsForTest(); err != nil {
		t.Fatal(err)
	}
	return float64(hits) / float64(zipfOps)
}

// runExternal replays the same workload against the same policy driven from
// outside a store.
func runExternal(policy string, hasher ihash.Hasher) float64 {
	x := newExternal(policy, zipfCapacity, hasher)
	z := newZipfStream(zipfKeys, zipfTheta, zipfSeed)

	var hits int

	for remaining2 := zipfOps; remaining2 > 0; remaining2-- {

		k := z.next()
		if x.get(k) {
			hits++
			continue
		}
		x.put(k)

	}

	return float64(hits) / float64(zipfOps)
}

// The bound is divided evenly across the shards, so a store whose keys land
// unevenly evicts before it is globally full. This measures the waste rather
// than estimating it: exactly MaxEntries distinct keys are written into an empty
// store, and whatever is missing afterwards was evicted by a shard that was full
// while another had room.
func TestTheBoundIsPerShardAndCostsWhatTheImbalanceCosts(t *testing.T) {
	const capacity = 8192

	// A seeded hasher, because the waste is a property of how one hash spreads
	// one key set: with the default randomly seeded hasher the figure moves by a
	// percentage point between runs, and a number that moves is a number nobody
	// can compare against the next change.
	for _, shards := range []int{1, 4, 16, 64} {
		e := bounded.New(bounded.Config{
			Shards:     shards,
			MaxEntries: capacity,
			Policy:     "fifo",
			Hasher:     ihash.NewWyHashSeeded(zipfSeed),
		})

		count2 := capacity
		for i := 0; i < count2; i++ {

			put(t, e, "key"+strconv.Itoa(i), "v", 0)

		}

		held := e.Len()
		waste := float64(capacity-int(held)) / float64(capacity)
		t.Logf("%2d shards: %d of %d distinct keys held, %.2f%% of the bound wasted to shard imbalance",
			shards, held, capacity, 100*waste)

		if shards == 1 && held != capacity {
			t.Errorf("one shard held %d of %d keys, and one shard cannot be imbalanced", held, capacity)
		}
		// A hash that spread keys badly, or a capacity split that lost the
		// remainder, would show up as waste far beyond what the square root of
		// the shard occupancy predicts.
		if waste > 0.10 {
			t.Errorf("%d shards wasted %.2f%% of the bound, which is more than shard imbalance explains",
				shards, 100*waste)
		}
	}
}

func TestAdmissionThroughTheStore(t *testing.T) {
	const (
		capacity = 200
		hot      = 50
		scan     = 2000
	)

	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: capacity, Policy: "s3fifo"})

	count3 :=

		// A working set that is read more than once, which is the evidence S3-FIFO
		// promotes on.
		hot
	for i := 0; i < count3; i++ {

		put(t, e, "hot"+strconv.Itoa(i), "v", 0)

	}

	for remaining3 := 4; remaining3 > 0; remaining3-- {

		count4 := hot
		for i := 0; i < count4; i++ {

			k := "hot" + strconv.Itoa(i)
			if _, ok := e.Get(e.Hash(k), k, 0); !ok {
				t.Fatalf("%q was not stored", k)
			}

		}

	}

	count5 :=

		// A scan of keys that are never asked for again, ten times the size of the
		// cache. This is what an admission filter exists to survive.
		scan
	for i := 0; i < count5; i++ {

		k := "scan" + strconv.Itoa(i)
		put(t, e, k, "v", 0)
		e.Get(e.Hash(k), k, 0)

	}

	survivors := 0

	count6 := hot
	for i := 0; i < count6; i++ {

		k := "hot" + strconv.Itoa(i)
		if _, ok := e.Get(e.Hash(k), k, 0); ok {
			survivors++
		}

	}

	t.Logf("after a scan of %d one-hit-wonder keys through a cache of %d, %d of %d twice-read keys survived",
		scan, capacity, survivors, hot)

	// The floor is what today's behaviour clears comfortably, and it is here so
	// that a change which makes the policy admit a scan fails a test rather than
	// quietly losing hit ratio. It is not a design of the policy.
	if survivors*2 < hot {
		t.Errorf("%d of %d twice-read keys survived a scan: the policy admitted the scan", survivors, hot)
	}
}

func TestAGhostedKeyComesBackIntoTheMainQueue(t *testing.T) {
	const (
		capacity = 200
		scan     = 300
	)

	e := bounded.New(bounded.Config{Shards: 1, MaxEntries: capacity, Policy: "s3fifo"})

	put(t, e, "returning", "v", 0)

	count7 := scan
	for i := 0; i < count7; i++ {

		put(t, e, "first-scan"+strconv.Itoa(i), "v", 0)

	}

	if _, ok := e.Get(e.Hash("returning"), "returning", 0); ok {
		t.Fatal("the key was meant to be discarded by the first scan and was not; the test proves nothing")
	}

	// One of these has been discarded once before and one has not. Nothing else
	// distinguishes them: neither is ever read.
	put(t, e, "returning", "v", 0)
	put(t, e, "newcomer", "v", 0)

	count8 := scan
	for i := 0; i < count8; i++ {

		put(t, e, "second-scan"+strconv.Itoa(i), "v", 0)

	}

	_, returned := e.Get(e.Hash("returning"), "returning", 0)
	_, newcomer := e.Get(e.Hash("newcomer"), "newcomer", 0)
	t.Logf("after a second scan of %d keys through a cache of %d: the key that had been discarded once survived=%v, "+
		"the key seen for the first time survived=%v", scan, capacity, returned, newcomer)

	if !returned {
		t.Error("a key the policy had discarded and that was written again did not survive a scan: " +
			"the ghost queue is not admitting a returning key into the main queue")
	}
	if newcomer {
		t.Error("a key written once and never read survived a scan of one-hit-wonder keys: " +
			"the small queue is admitting to the main queue on one sighting")
	}
}
