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

			switch {
			case op%8 < 4 || current.vector.Len() == 0:
				next, id, err := current.vector.Append(payload)
				if err != nil {
					t.Fatalf("step %d: Append: %v", step, err)
				}
				if id == 0 {
					t.Fatalf("step %d: Append returned the sentinel id", step)
				}
				if want := pages.ID(len(current.want)); id != want {
					t.Fatalf("step %d: Append returned id %d, want %d", step, id, want)
				}
				want := make([]pages.Entry, len(current.want), len(current.want)+1)
				copy(want, current.want)
				current = generation{vector: next, want: append(want, payload), step: step}

			case op%8 < 7:
				id := pages.ID(uint32(a)<<8|uint32(b))%pages.ID(current.vector.Len()) + 1
				next, err := current.vector.With(id, payload)
				if err != nil {
					t.Fatalf("step %d: With(%d) on %d entries: %v", step, id, current.vector.Len(), err)
				}
				want := make([]pages.Entry, len(current.want))
				copy(want, current.want)
				want[id] = payload
				current = generation{vector: next, want: want, step: step}

			default:
				// Keeping one id in every k, with k at least two, drops
				// something without always dropping everything.
				k := pages.ID(a%6) + 2
				next, remap := current.vector.Compact(func(id pages.ID, _ pages.Entry) bool {
					return id%k != 0
				})
				want := make([]pages.Entry, 1, len(current.want))
				for id := 1; id < len(current.want); id++ {
					old := pages.ID(id)
					if old%k == 0 {
						if remap[old] != 0 {
							t.Fatalf("step %d: dropped id %d maps to %d", step, old, remap[old])
						}
						continue
					}
					want = append(want, current.want[old])
					if remap[old] != pages.ID(len(want)-1) {
						t.Fatalf("step %d: id %d maps to %d, want %d", step, old, remap[old], len(want)-1)
					}
				}
				if len(remap) != len(current.want) {
					t.Fatalf("step %d: remap has %d entries, want %d", step, len(remap), len(current.want))
				}
				current = generation{vector: next, want: want, step: step}
			}

			held = append(held, current)
			if len(held) > maxGenerations {
				// Drop from the middle, so that one old generation stays in the
				// set beside the recent ones: it is the one with the most writes
				// layered over it and the most chances to have been corrupted,
				// and it is the only thing here that can catch a shared page
				// written more steps ago than the set is wide. It has to be a
				// generation that holds entries, because check() on one holding
				// none asserts nothing at all, and the vector New returned holds
				// none.
				anchor := 0
				for anchor+1 < len(held) && len(held[anchor].want) == 1 {
					anchor++
				}
				held = append(held[anchor:anchor+1], held[len(held)-maxGenerations+1:]...)
				if len(held[0].want) == 1 {
					t.Fatalf("step %d: the retained old generation holds no entries, so re-reading it checks nothing", step)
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
