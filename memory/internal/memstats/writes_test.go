package memstats

import (
	"slices"
	"testing"
)

// words returns every counter word of every stripe, in stripe order, so that a
// test can say which of them a read wrote.
func (t *table) words() []uint64 {
	out := make([]uint64, 0, stripeWords*len(t.stripes))
	for i := range t.stripes {
		s := &t.stripes[i]
		out = append(out, s.hits.Load(), s.misses.Load(), s.batches.Load(), s.batchKeys.Load())
	}
	return out
}

// TestAnUnsampledReadWritesNoWord holds the property the sampled mode exists
// for: a read the draw did not select touches no shared memory at all. It is
// held by what the read writes rather than by what a snapshot reports, because
// a snapshot multiplies and rounds and a word either moved or it did not.
//
// The plausible way to get this wrong is to draw the sample from a shared
// counter, which writes a line on every read in order to decide whether to
// write one on this read. So the draw is supplied and counted: every read must
// draw exactly once from the source it was given and from nowhere else, and
// when that source says no, every word of every stripe stays where it was.
func TestAnUnsampledReadWritesNoWord(t *testing.T) {
	t.Parallel()

	const n = 1000

	draws := 0
	// Every low bit set, so the masked test says no whatever the shift.
	never := func() uint64 { draws++; return ^uint64(0) }
	s := NewSampled(Config{Stripes: 4, Random: never})

	for range n {
		s.Hit()
		s.Miss()
		s.Batch(3, 1)
	}

	if draws != 3*n {
		t.Errorf("%d reads drew %d words from the source they were given, so the sampling decision is being taken from somewhere else",
			3*n, draws)
	}
	for i, w := range s.words() {
		if w != 0 {
			t.Errorf("word %d of the stripes is %d after %d reads the draw did not select: an unsampled read wrote to shared memory",
				i, w, 3*n)
		}
	}
	if s.Counted() != (Counted{}) {
		t.Errorf("the raw sums are %+v after reads the draw did not select", s.Counted())
	}
}

// TestASampledReadWritesOneStripe is the other half: when the draw says yes, the
// words of exactly one stripe move, by exactly what the read did, and no other
// stripe is touched. A single read moves one word; a batch moves the four of its
// stripe, because a counted batch is counted in full.
func TestASampledReadWritesOneStripe(t *testing.T) {
	t.Parallel()

	// A drawn zero is sampled, and its high bits select stripe zero.
	always := func() uint64 { return 0 }
	s := NewSampled(Config{Stripes: 4, Random: always})

	s.Hit()
	if got := s.words(); got[0] != 1 || sum(got) != 1 {
		t.Errorf("a sampled hit left the words at %v, want one hit on stripe zero and nothing else", got)
	}
	s.Miss()
	if got := s.words(); got[1] != 1 || sum(got) != 2 {
		t.Errorf("a sampled miss left the words at %v, want one miss on stripe zero and nothing else", got)
	}
	s.Batch(3, 1)
	want := Counted{Hits: 4, Misses: 2, Batches: 1, BatchKeys: 4}
	if got := s.Counted(); got != want {
		t.Errorf("a sampled batch of three hits and one miss left the raw sums at %+v, want %+v", got, want)
	}
	if got := s.words(); sum(got[stripeWords:]) != 0 {
		t.Errorf("a sampled read touched a stripe the draw did not select: %v", got)
	}
}

// TestAnExactReadWritesOneStripe holds the same shape for the mode that counts
// everything: each read moves the words of the one stripe the draw selected and
// no other, which is what makes the stripes worth their padding.
func TestAnExactReadWritesOneStripe(t *testing.T) {
	t.Parallel()

	// Stripe three of four, every time.
	third := func() uint64 { return 3 }
	e := NewExact(Config{Stripes: 4, Random: third})

	e.Hit()
	e.Miss()
	e.Batch(3, 1)
	got := e.words()
	if sum(got[:3*stripeWords]) != 0 {
		t.Errorf("an exact read touched a stripe the draw did not select: %v", got)
	}
	if want := []uint64{4, 2, 1, 4}; !slices.Equal(got[3*stripeWords:], want) {
		t.Errorf("the selected stripe holds %v, want %v", got[3*stripeWords:], want)
	}
}

func sum(words []uint64) uint64 {
	var total uint64
	for _, w := range words {
		total += w
	}
	return total
}
