package evict_test

import (
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/evict"
)

// The filter is the store's defence against a scan, so it must be usable
// wherever an Admission is expected; a constructor that drifted out of the
// interface would only be discovered by the engine that tried to use it.
func TestTinyLFUIsAnAdmission(t *testing.T) {
	var a evict.Admission = evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 1})
	if a.Name() != "tinylfu" {
		t.Errorf("the filter calls itself %q", a.Name())
	}
}

// The doorkeeper's whole purpose is that a key seen once costs no counter. If
// first sightings reached the sketch, the counters would be spent on the long
// tail of keys that are never asked for twice, which is most of a real trace,
// and the estimates for the keys that matter would be collision noise.
func TestTinyLFUKeepsFirstSightingsOutOfTheSketch(t *testing.T) {
	f := evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 3})

	const key = 12345
	if got := f.Estimate(key); got != 0 {
		t.Fatalf("an unseen key estimates %d, want 0", got)
	}

	f.Record(key)
	if got := f.Estimate(key); got != 1 {
		t.Fatalf("after one sighting the estimate is %d, want 1 from the doorkeeper alone", got)
	}
	f.Record(key)
	if got := f.Estimate(key); got != 2 {
		t.Fatalf("after two sightings the estimate is %d, want 2: the doorkeeper plus one counter", got)
	}
}

// Admission is the difference between a cache that survives a scan and one that
// is emptied by it: the candidate has to look at least as popular as what it
// would displace, and a key nobody has asked for before does not.
func TestTinyLFURefusesAOneHitWonderAndAdmitsAPopularKey(t *testing.T) {
	f := evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 3})

	const (
		resident  = 1
		candidate = 2
	)

	for remaining := 50; remaining > 0; remaining-- {

		f.Record(resident)

	}

	if f.Admit(candidate, 1, resident, 1) {
		t.Error("admitted a key seen once over a key seen fifty times")
	}
	if !f.Admit(resident, 1, candidate, 1) {
		t.Error("refused a key seen fifty times over a key seen twice")
	}
}

// A tie goes to the incumbent, which is what makes a scan of unseen keys bounce
// off a cache of keys that have each been seen once: without it, every new key
// displaces one, and a single pass over cold data costs the whole cache.
func TestTinyLFUGivesTiesToTheIncumbent(t *testing.T) {
	f := evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 3})

	const (
		resident  = 7
		candidate = 8
	)
	f.Record(resident)
	if f.Admit(candidate, 1, resident, 1) {
		t.Error("admitted a candidate that only matched the resident's estimate")
	}
}

// Cost is weighed against popularity, because a cache bounded by bytes is not a
// cache bounded by entries: an entry ten times the size has to be worth ten
// times as much to be worth admitting.
func TestTinyLFUWeighsCostAgainstPopularity(t *testing.T) {
	f := evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 3})

	const (
		resident  = 21
		candidate = 22
	)

	for remaining2 := 4; remaining2 > 0; remaining2-- {

		f.Record(resident)

	}

	for remaining3 := 20; remaining3 > 0; remaining3-- {

		f.Record(candidate)

	}

	if !f.Admit(candidate, 1, resident, 1) {
		t.Error("refused a much more popular candidate of the same size")
	}
	if f.Admit(candidate, 64, resident, 1) {
		t.Error("admitted a candidate sixty-four times the size for four times the popularity")
	}
}

// Frequency without decay is a record of the past rather than a prediction of
// the future. If the sketch never halved, a cache would hold whatever was
// popular when it was warmed and refuse everything that became popular
// afterwards, which is the worst failure a cache can have because it looks like
// a working cache.
func TestTinyLFUHalvesItsCountersSoThePastFades(t *testing.T) {
	f := evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 3})

	const key = 999999

	for remaining4 := 20; remaining4 > 0; remaining4-- {

		f.Record(key)

	}

	before := f.Estimate(key)
	if before < 8 {
		t.Fatalf("a key seen twenty times estimates %d", before)
	}

	// Enough traffic from other keys to cross the sample size and force a
	// halving. Each key is recorded twice so that the second sighting reaches
	// the sketch, which is what the sample size counts.
	for id := uint64(1); id <= 8000; id++ {
		f.Record(id)
		f.Record(id)
		f.Record(id)
	}

	if after := f.Estimate(key); after >= before {
		t.Errorf("the estimate for an old key is %d after the reset and was %d before it", after, before)
	}
}

// FuzzTinyLFUEstimate checks the property a count-min sketch is chosen for: it
// may overestimate a key's popularity when keys collide, and it must never
// underestimate it, because an underestimate makes the filter refuse a key that
// deserves admission and the cache never recovers from that on its own.
//
// With one key and nothing to collide with, the estimate is exact, which pins
// the doorkeeper's contribution as well: the first sighting is counted once and
// only once.
func FuzzTinyLFUEstimate(f *testing.F) {
	f.Add(uint64(1), uint8(0))
	f.Add(uint64(2), uint8(1))
	f.Add(uint64(3), uint8(17))
	f.Add(uint64(0), uint8(255))

	f.Fuzz(func(t *testing.T, id uint64, sightings uint8) {
		filter := evict.NewTinyLFU(evict.Config{Capacity: 1024, Seed: 1})

		for remaining5 := sightings; remaining5 > 0; remaining5-- { // The doorkeeper holds the first sighting and the sketch holds the
			// rest, saturating at fifteen.

			filter.Record(id)

		}

		want := uint32(0)
		if sightings > 0 {
			want = 1 + min(uint32(sightings)-1, 15)
		}
		if got := filter.Estimate(id); got != want {
			t.Fatalf("%d sightings of %d estimate %d, want %d", sightings, id, got, want)
		}
	})
}
