package pages_test

import (
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// generation is a published vector together with what it read when it was
// published. Re-reading it after every later step is the whole point: the
// design is only worth anything if a page copied on write never changes a
// vector somebody else is still holding.
type generation struct {
	vector *pages.Vector
	// want is indexed by id, so want[0] is unused and is never compared.
	want []pages.Entry
	// step records which operation produced this generation, so that a failure
	// says how old the generation that changed was.
	step int
}

// FuzzPayloadPages drives arbitrary sequences of With, Append and Compact and
// checks, after every step, that every generation it is still holding reads
// exactly what it read when it was made. A page written in place rather than
// copied fails here and nowhere else: the current generation would look
// perfectly correct.
//
// Most steps extend the newest generation, and one in eight derives from an
// older one instead. The branch is what gives the check something to catch,
// because a step that only ever extends the newest generation writes at the
// one index no earlier generation can see: an append lands at the receiver's
// own length, and every generation the run is still holding is at most that
// long. Deriving from an older generation puts the write back inside the range
// its descendants are reading, which is the arrangement in which a shared page
// written in place shows up as somebody else's entry changing. It is also what
// two writers branching from one published generation do, which [pages.Vector]
// documents as lossy for the caller's index but never destructive to a page.
func FuzzPayloadPages(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11})
	f.Add([]byte{0, 0, 0, 0, 3, 1, 9, 9, 5, 3, 0, 0, 3, 0, 7, 7})
	f.Add([]byte{5, 2, 0, 0})
	f.Add(make([]byte, 128))
	seed := make([]byte, 512)
	for i := range seed {
		seed[i] = byte(i * 7)
	}
	f.Add(seed)
	// A seed that appends steadily and then branches back, so that the corpus
	// on its own exercises a write derived from a generation many steps old
	// rather than waiting for the engine to discover the shape.
	branching := make([]byte, 0, 600)

	count := 200
	for step := 0; step <

		// the three high bits select a branch, the low three an append
		count; step++ {

		op := byte(0)
		if step%5 == 4 {
			op = 0xe0
		}
		branching = append(branching, op, byte(step*3), byte(step*11))

	}

	f.Add(branching)

	f.Fuzz(func(t *testing.T, program []byte) {
		const (
			maxSteps       = 400
			maxGenerations = 8
		)

		start, err := pages.New(64)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		current := generation{vector: start, want: make([]pages.Entry, 1)}
		held := []generation{current}
		// retired is the size of the fullest generation that has fallen out of
		// the recent window, maintained independently of which generation the
		// trim decided to keep so that the two can be compared below.
		retired := 0

		rest := program
		take := func() byte {
			if len(rest) == 0 {
				return 0
			}
			b := rest[0]
			rest = rest[1:]
			return b
		}

		for step := 1; len(rest) > 0 && step <= maxSteps; step++ {
			op, a, b := take(), take(), take()
			payload := pages.Entry{
				Off:    uint64(a) * 32,
				Ver:    uint64(step),
				Exp:    int64(b),
				KeyLen: uint32(a) + 1,
				ValLen: uint32(b) + 1,
			}

			// The three high bits of op choose between extending the newest
			// generation, which is what a table's writer does, and branching
			// from one of the generations still being held. Branching is the
			// rarer case because the run also has to grow a vector past a
			// single page for any of this to be interesting.
			base := current
			if op>>5 == 7 && len(held) > 1 {
				base = held[int(a)%len(held)]
			}

			switch {
			case op%8 < 4 || base.vector.Len() == 0:
				next, id, err := base.vector.Append(payload)
				if err != nil {
					t.Fatalf("step %d: Append: %v", step, err)
				}
				if id == 0 {
					t.Fatalf("step %d: Append returned the sentinel id", step)
				}
				if want := pages.ID(len(base.want)); id != want {
					t.Fatalf("step %d: Append returned id %d, want %d", step, id, want)
				}
				want := make([]pages.Entry, len(base.want), len(base.want)+1)
				copy(want, base.want)
				current = generation{vector: next, want: append(want, payload), step: step}

			case op%8 < 7:
				id := pages.ID(uint32(a)<<8|uint32(b))%pages.ID(base.vector.Len()) + 1
				next, err := base.vector.With(id, payload)
				if err != nil {
					t.Fatalf("step %d: With(%d) on %d entries: %v", step, id, base.vector.Len(), err)
				}
				want := make([]pages.Entry, len(base.want))
				copy(want, base.want)
				want[id] = payload
				current = generation{vector: next, want: want, step: step}

			default:
				// Keeping one id in every k, with k at least two, drops
				// something without always dropping everything.
				k := pages.ID(a%6) + 2
				next, remap := base.vector.Compact(func(id pages.ID, _ pages.Entry) bool {
					return id%k != 0
				})
				want := make([]pages.Entry, 1, len(base.want))
				for id := 1; id < len(base.want); id++ {
					old := pages.ID(id)
					if old%k == 0 {
						if remap[old] != 0 {
							t.Fatalf("step %d: dropped id %d maps to %d", step, old, remap[old])
						}
						continue
					}
					want = append(want, base.want[old])
					if remap[old] != pages.ID(len(want)-1) {
						t.Fatalf("step %d: id %d maps to %d, want %d", step, old, remap[old], len(want)-1)
					}
				}
				if len(remap) != len(base.want) {
					t.Fatalf("step %d: remap has %d entries, want %d", step, len(remap), len(base.want))
				}
				current = generation{vector: next, want: want, step: step}
			}

			held = append(held, current)
			if len(held) > maxGenerations {
				// Drop from the middle, so that one old generation stays in the
				// set beside the recent ones: it is the one with the most writes
				// layered over it and the most chances to have been corrupted,
				// and it is the only thing here that can catch a shared page
				// written more steps ago than the set is wide.
				//
				// The one kept is the fullest of the candidates rather than the
				// first of them, and that is the whole difference between a
				// retained generation that checks something and one that does
				// not. The first is whatever the dispatch produced at step one,
				// which is forced to be an append onto an empty vector, and the
				// compaction predicate keeps id one for every k it can choose,
				// so the first non-empty generation held exactly one entry for
				// the whole run and re-reading it asserted one slot.
				keepFrom := len(held) - maxGenerations + 1
				anchor := 0

				count2 := keepFrom
				for i := 0; i < count2; i++ {

					if entries := len(held[i].want) - 1; entries > retired {
						retired = entries
					}
					if len(held[i].want) > len(held[anchor].want) {
						anchor = i
					}

				}

				held = append(held[anchor:anchor+1], held[keepFrom:]...)
				if len(held[0].want) == 1 {
					t.Fatalf("step %d: the retained old generation holds no entries, so re-reading it checks nothing", step)
				}
				if got := len(held[0].want) - 1; got != retired {
					t.Fatalf("step %d: the trim kept an old generation of %d entries and dropped one of %d: the retained generation checks less than it could",
						step, got, retired)
				}
			}

			for _, g := range held {
				check(t, g, step)
			}
		}
	})
}

// check re-reads one generation in full and reports the first difference
// between what it holds now and what it held when it was published.
func check(t *testing.T, g generation, step int) {
	t.Helper()

	if got, want := g.vector.Len(), len(g.want)-1; got != want {
		t.Fatalf("at step %d the generation from step %d holds %d entries, want %d",
			step, g.step, got, want)
	}
	for id := 1; id < len(g.want); id++ {
		got, ok := g.vector.Get(pages.ID(id))
		if !ok {
			t.Fatalf("at step %d the generation from step %d lost entry %d", step, g.step, id)
		}
		if got != g.want[id] {
			t.Fatalf("at step %d the generation from step %d reads %+v for id %d, want %+v: a shared page was written",
				step, g.step, got, id, g.want[id])
		}
	}
	if _, ok := g.vector.Get(pages.ID(len(g.want))); ok {
		t.Fatalf("at step %d the generation from step %d reads past its own end", step, g.step)
	}
	if _, ok := g.vector.Get(0); ok {
		t.Fatalf("at step %d the generation from step %d resolved the sentinel id", step, g.step)
	}
}
