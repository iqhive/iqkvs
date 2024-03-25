package evict

import (
	"strconv"
	"testing"
)

// Every key read the same number of times must gather roughly the same
// evidence, whatever order the store is read in.
//
// This is not a property a sampler gets for free. The obvious sampler tests the
// count against a power of two, and a store's reads are cyclic far more often
// than they are random: a loop over a working set brings each key to the
// counter at a fixed offset in that count, so the same keys are picked every
// time and the rest are never picked at all, which for the ones it never picks
// is the same as not counting reads. The fixed read order below is what
// reproduces that, and a sampler built the obvious way fails here.
func TestSamplingIsEvenWhateverOrderTheKeysAreReadIn(t *testing.T) {
	const (
		keys      = 64
		reads     = 200
		shift     = 4
		wantAtAll = keys // every key has to gather something
	)
	f := NewTinyLFU(Config{Capacity: keys, Seed: 1})
	s := NewReadSampler(shift)
	ids := make([]uint64, keys)
	for i := range ids {
		// Hashed rather than sequential, because a store's identifiers are
		// hashes and consecutive numbers would land on consecutive stripes.
		ids[i] = mix(uint64(i) + 1)
		f.Record(ids[i])
	}
	var count uint64
	for range reads {
		for _, id := range ids {
			// The store's own rule: the number advances once per read, whether
			// or not the read is sampled. A number that only moved when
			// something else happened would leave this test's fixed read order
			// paired with a frozen number, which is a cycle over a handful of
			// keys and no evidence at all for the rest; that is what the
			// counted-per-read version of this costs a read, and it is why
			// [ReadSampler] pays it.
			count++
			if s.Sample(id, count) {
				f.Record(id)
			}
		}
	}
	counted := 0
	for _, id := range ids {
		// Two, because one is what the doorkeeper alone gives a key that was
		// written once and never sampled.
		if f.Estimate(id) > 1 {
			counted++
		}
	}
	if counted < wantAtAll {
		t.Errorf("of %d keys read %d times each, only %d gathered any read evidence at all; "+
			"the sampler is aliasing with the order they are read in", keys, reads, counted)
	}
}

// A sampler must pass on a share of the reads near one in 2^shift, because the
// share is what decides whether a resident outranks a key the workload writes
// twice, and a sampler that passed almost none would leave a read-through
// cache defenceless while looking as though it counted reads.
func TestTheSampledShareIsNearOneInTwoToTheShift(t *testing.T) {
	for _, shift := range []uint{0, 2, 4, 6} {
		t.Run("shift="+strconv.Itoa(int(shift)), func(t *testing.T) {
			const reads = 1 << 16
			c := &countingFilter{}
			s := NewReadSampler(shift)
			for i := range reads {
				if s.Sample(mix(uint64(i)), uint64(i)) {
					c.Record(0)
				}
			}
			want := reads >> shift
			// A quarter either way, because the decision is a hash of the
			// count and the key rather than a counted quota, so the share is a
			// binomial rather than an exact fraction.
			if c.n < want*3/4 || c.n > want*5/4 {
				t.Errorf("%d reads at shift %d passed %d to the filter, want near %d",
					reads, shift, c.n, want)
			}
		})
	}
}

// countingFilter counts what a sampler passes on and answers nothing else,
// because the share is the only thing the sampler decides.
type countingFilter struct{ n int }

func (c *countingFilter) Record(uint64)                           { c.n++ }
func (c *countingFilter) Admit(uint64, int64, uint64, int64) bool { return true }
func (c *countingFilter) Reset()                                  { c.n = 0 }
func (c *countingFilter) Name() string                            { return "counting" }

var _ Admission = (*countingFilter)(nil)

// Resetting a filter must leave it with no opinion at all.
//
// A store clears its filter by resetting it rather than by building a new one,
// because reads reach a filter with no lock held and an interface value swapped
// under a lock its readers do not take is a data race. So the forgetting has to
// happen here, and a reset that only halved would leave a cleared cache
// refusing writes on behalf of keys it no longer holds.
func TestResettingAFilterForgetsEverySighting(t *testing.T) {
	f := NewTinyLFU(Config{Capacity: 1 << 10, Seed: 1})
	const hot = 12345
	for range 100 {
		f.Record(hot)
	}
	if f.Estimate(hot) < 2 {
		t.Fatalf("a key recorded a hundred times estimates at %d, so this test proves nothing",
			f.Estimate(hot))
	}
	f.Reset()
	if got := f.Estimate(hot); got != 0 {
		t.Errorf("after a reset a key recorded a hundred times still estimates at %d", got)
	}
	// And the filter still works afterwards, rather than having been left in a
	// state where nothing counts.
	f.Record(hot)
	f.Record(hot)
	if got := f.Estimate(hot); got == 0 {
		t.Error("after a reset the filter counts nothing")
	}
}
