package rcu

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// generation is the payload the tests publish. Every word of it holds the
// generation's own identifier, so a reader that finds two words disagreeing has
// caught a writer overwriting a generation that somebody was still holding,
// which is the one failure this package exists to make impossible.
type generation struct {
	id    uint64
	cells [16]uint64
}

// fill writes id into every word of v, yielding part way through so that a
// writer overwriting a live generation has a wide window in which a reader can
// see the tear rather than a single instruction in which it cannot.
func fill(v *generation, id uint64) {
	v.id = id
	for i := range v.cells {
		v.cells[i] = id
		if i%4 == 3 {
			runtime.Gosched()
		}
	}
}

// TestRingNeverReusesAGenerationAReaderHolds is the property the package is
// for. Readers hold guards across many publications while the writer recycles
// three slots as fast as it can, and every reader checks that the generation it
// holds does not change underneath it. A slot handed back to the writer while a
// guard held it would show up here as a torn payload, and under -race as a
// write racing a read.
func TestRingNeverReusesAGenerationAReaderHolds(t *testing.T) {
	const publications = 1000
	readers := max(2, runtime.GOMAXPROCS(0))

	r := NewRing[generation](nil)
	var stop atomic.Bool
	var wg sync.WaitGroup

	for remaining := readers; remaining > 0; remaining-- {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var g Guard
			for !stop.Load() {
				v := r.Acquire(&g)
				if v == nil {
					r.Release(&g)
					runtime.Gosched()
					continue
				}
				id := v.id

				for remaining2 := 4; remaining2 > 0; remaining2-- {

					if v.id != id {
						t.Errorf("generation %d changed under a guard, its identifier is now %d", id, v.id)
						break
					}
					for i, cell := range v.cells {
						if cell != id {
							t.Errorf("generation %d was reused under a guard, cell %d holds %d", id, i, cell)
							break
						}
					}
					runtime.Gosched()

				}

				r.Release(&g)
			}
		}()

	}

	count := uint64(publications)
	for i := uint64(0); i < count; i++ {

		s := r.Reserve()
		fill(s.Value(), i+1)
		r.Retire(r.Publish(s))

	}

	stop.Store(true)
	wg.Wait()
}

// TestRetireDoesNotFreeAGenerationAGuardHolds pins the rule that makes the
// concurrent case safe: retirement clears the writer's claim but the slot stays
// out of circulation until the last reader has gone, and the release is what
// frees it.
func TestRetireDoesNotFreeAGenerationAGuardHolds(t *testing.T) {
	r := NewRing[generation](nil)

	first := r.Reserve()
	fill(first.Value(), 1)
	if superseded := r.Publish(first); superseded != nil {
		t.Fatalf("the first publication superseded a generation, want none")
	}

	var g Guard
	v := r.Acquire(&g)
	if v == nil || v.id != 1 {
		t.Fatalf("Acquire returned %v, want the first generation", v)
	}
	if !g.Held() {
		t.Error("a guard that pinned a generation reports that it holds nothing")
	}

	second := r.Reserve()
	fill(second.Value(), 2)
	superseded := r.Publish(second)
	if superseded != first {
		t.Fatalf("Publish returned a slot other than the one it superseded")
	}

	r.Retire(superseded)
	if superseded.Reusable() {
		t.Error("a retired generation became reusable while a guard held it")
	}
	if got := superseded.Guards(); got != 1 {
		t.Errorf("the retired generation reports %d guards, want 1", got)
	}
	// The slot this drains stays reserved on purpose. It is the only other free
	// slot, so keeping it out of circulation means the reservation at the end of
	// the test can be satisfied by nothing except the slot the release freed.
	if free := reserveAll(r); len(free) != 1 || free[0] == superseded {
		t.Errorf("the ring offered %d slots including the held one, want the one remaining slot", len(free))
	}

	r.Release(&g)
	if g.Held() {
		t.Error("a released guard still reports that it holds a generation")
	}
	if !superseded.Reusable() {
		t.Fatal("releasing the last guard did not free the retired generation")
	}
	if got := superseded.Guards(); got != 0 {
		t.Errorf("the freed generation reports %d guards, want 0", got)
	}
	if s, ok := r.TryReserve(); !ok || s != superseded {
		t.Error("the ring did not hand the freed generation back for reuse")
	}
}

// reserveAll drains the ring of every slot that is free at this moment. The
// tests use it to ask what the ring is willing to give away, which is the only
// way to prove from the outside that a held slot is not on offer.
func reserveAll[T any](r *Ring[T]) []*Slot[T] {
	var taken []*Slot[T]
	for {
		s, ok := r.TryReserve()
		if !ok {
			return taken
		}
		taken = append(taken, s)
	}
}

// TestRingHoldsExactlyThreeGenerations pins the size of the ring. Three is a
// design decision with an argument behind it, so a fourth slot or a second one
// should fail a test rather than quietly change the memory a store holds.
func TestRingHoldsExactlyThreeGenerations(t *testing.T) {
	r := NewRing[generation](nil)
	if got := len(reserveAll(r)); got != 3 {
		t.Errorf("the ring offered %d slots, want the three the design argues for, and Slots says %d", got, Slots)
	}
	if _, ok := r.TryReserve(); ok {
		t.Error("the ring offered a slot when all of them were in use")
	}
}

// TestAcquireBeforeAnyPublicationReturnsNothing covers the state a store is in
// between construction and its first write, where a reader must be told there
// is nothing rather than handed an empty generation it would mistake for one.
func TestAcquireBeforeAnyPublicationReturnsNothing(t *testing.T) {
	r := NewRing[generation](nil)
	var g Guard
	if v := r.Acquire(&g); v != nil {
		t.Errorf("Acquire returned %v before anything was published, want nil", v)
	}
	if g.Held() {
		t.Error("a guard that found nothing to pin reports that it holds a generation")
	}
	r.Release(&g)
}

// TestGuardCostsNoAllocation protects the reason a guard is one atomic word.
// The read path pays for it on every read, so an allocation here would be a
// heap object and a garbage collector scan per lookup.
func TestGuardCostsNoAllocation(t *testing.T) {
	r := NewRing[generation](nil)
	s := r.Reserve()
	fill(s.Value(), 1)
	r.Retire(r.Publish(s))

	var g Guard
	var seen uint64
	allocs := testing.AllocsPerRun(1000, func() {
		v := r.Acquire(&g)
		seen += v.id
		r.Release(&g)
	})
	if allocs != 0 {
		t.Errorf("acquiring and releasing a guard allocated %v objects, want 0", allocs)
	}
	if seen == 0 {
		t.Error("the measured loop never read a generation, so it measured nothing")
	}
}

// TestRingStopsAllocatingOnceItsSlotsAreWarm is the claim criterion 9
// tests: recycling means a steady stream of publications allocates nothing at
// all, because the payload the writer fills is the one an older generation left
// behind.
//
// It counts the payloads the ring builds rather than the allocations a
// publication makes, because the ring only reaches its third slot when a reader
// overlaps a publication, and a measurement that publishes without readers
// cannot tell a warm ring from one that has left a slot cold and will allocate
// at whatever later publication first needs it.
func TestRingStopsAllocatingOnceItsSlotsAreWarm(t *testing.T) {
	built := 0
	r := NewRing[generation](func() *generation {
		built++
		return new(generation)
	})
	var id uint64
	publish := func() {
		s := r.Reserve()
		id++
		s.Value().id = id
		r.Retire(r.Publish(s))
	}

	for remaining3 := Slots; remaining3 > 0; remaining3-- {

		publish()

	}

	warm := built
	if warm != Slots {
		t.Errorf("the ring built %d payloads over its first %d generations, want %d, so a later publication will pay for the one it has not built yet", warm, Slots, Slots)
	}

	// A reader that holds a generation across two publications is the case that
	// needs all three slots, and so the case a ring with a cold slot allocates
	// for. The reader runs on its own goroutine because a writer that held a
	// guard could be waiting for itself in Reserve.
	pinned, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		var g Guard
		r.Acquire(&g)
		close(pinned)
		<-resume
		r.Release(&g)
	}()
	<-pinned
	publish()
	publish()
	close(resume)
	<-done

	if built != warm {
		t.Errorf("a publication a reader overlapped built %d more payloads, want none from a ring that had reported itself warm at %d", built-warm, warm)
	}
	if allocs := testing.AllocsPerRun(100, publish); allocs != 0 {
		t.Errorf("a publication into a warm ring allocated %v objects, want 0", allocs)
	}
}

// TestHeapAllocatesEveryGeneration is the other half of the comparison. The
// fallback exists to be measured against the ring, and a fallback that had
// quietly acquired a cache would make that measurement meaningless.
func TestHeapAllocatesEveryGeneration(t *testing.T) {
	h := NewHeap[generation](nil)
	var id uint64
	publish := func() {
		s := h.Reserve()
		id++
		s.Value().id = id
		h.Retire(h.Publish(s))
	}
	publish()
	if allocs := testing.AllocsPerRun(100, publish); allocs < 1 {
		t.Errorf("a publication onto the heap allocated %v objects, want at least one", allocs)
	}
}

// TestBothStrategiesPublishTheSameWay checks that the two answers to decision
// point 19 are interchangeable behind Reclaimer, since a table that behaved
// differently under one of them would compare the table rather than the
// reclamation.
func TestBothStrategiesPublishTheSameWay(t *testing.T) {
	strategies := []struct {
		name string
		make func() Reclaimer[generation]
	}{
		{"ring", func() Reclaimer[generation] { return NewRing[generation](nil) }},
		{"heap", func() Reclaimer[generation] { return NewHeap[generation](nil) }},
	}
	for _, strategy := range strategies {
		strategy := strategy
		{
			t.Run(strategy.name, func(t *testing.T) {
				r := strategy.make()
				var g Guard
				if v := r.Acquire(&g); v != nil {
					t.Errorf("Acquire returned %v before anything was published, want nil", v)
				}
				r.Release(&g)

				count2 := uint64(8)
				for id := uint64(0); id < count2; id++ {

					s, ok := r.TryReserve()
					if !ok {
						t.Fatalf("TryReserve found no free slot at generation %d", id+1)
					}
					fill(s.Value(), id+1)
					superseded := r.Publish(s)
					if (superseded == nil) != (id == 0) {
						t.Fatalf("generation %d superseded %v, want a slot only after the first", id+1, superseded)
					}

					v := r.Acquire(&g)
					if v == nil || v.id != id+1 {
						t.Fatalf("Acquire returned %v, want generation %d", v, id+1)
					}
					r.Release(&g)
					r.Retire(superseded)

				}

			})
		}
	}
}

// TestPublishRejectsAForeignSlot covers a misuse that would otherwise hand
// readers a token naming a slot the writer never reserved, which is silent
// corruption rather than a crash.
func TestPublishRejectsAForeignSlot(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("publishing a slot from another ring did not panic")
		}
	}()
	r := NewRing[generation](nil)
	other := NewRing[generation](nil)
	r.Publish(other.Reserve())
}

// TestRetireRejectsASecondRetirement covers the misuse that would let two
// writers build in one slot: a second retirement clears an ownership bit that
// the next reservation owns.
//
// It reads the slot back afterwards because the panic is only half the promise.
// A rejection that had already changed the state word would leave the ring
// permanently one slot short, which is worse than the misuse it reports, and a
// caller that recovers the panic would never learn of it.
func TestRetireRejectsASecondRetirement(t *testing.T) {
	r := NewRing[generation](nil)
	s := r.Reserve()
	r.Retire(s)
	expectPanic(t, "retiring a slot twice", func() { r.Retire(s) })

	if !s.Reusable() {
		t.Error("the rejected retirement took a free slot out of circulation, so the ring can never hand it back")
	}
	if got := s.Guards(); got != 0 {
		t.Errorf("the rejected retirement left %d guards on a slot no reader holds", got)
	}
	if got := len(reserveAll(r)); got != Slots {
		t.Errorf("the ring offered %d slots after a rejected retirement, want all %d", got, Slots)
	}
}

// TestARejectedRetirementLeavesAGuardsClaimAlone is the variant that needs no
// recover to do damage. Retiring a held generation twice used to subtract the
// ownership bit before it looked at it, which left a slot a reader was walking
// reporting no guards at all, and made that reader's release drive the count
// below zero.
func TestARejectedRetirementLeavesAGuardsClaimAlone(t *testing.T) {
	r := NewRing[generation](nil)
	first := r.Reserve()
	fill(first.Value(), 1)
	r.Retire(r.Publish(first))

	var g Guard
	if v := r.Acquire(&g); v == nil || v.id != 1 {
		t.Fatalf("Acquire returned %v, want the first generation", v)
	}
	second := r.Reserve()
	fill(second.Value(), 2)
	r.Retire(r.Publish(second))

	expectPanic(t, "retiring a held generation twice", func() { r.Retire(first) })

	if got := first.Guards(); got != 1 {
		t.Errorf("the held generation reports %d guards after a rejected retirement, want the 1 reader walking it", got)
	}
	if first.Reusable() {
		t.Error("a rejected retirement offered a generation a reader still holds for reuse")
	}
	r.Release(&g)
	if !first.Reusable() {
		t.Error("releasing the last guard did not free the generation")
	}
	if got := first.Guards(); got != 0 {
		t.Errorf("the freed generation reports %d guards, want 0", got)
	}
}

// TestPublishRejectsASlotTheWriterHasGivenBack covers the misuse the provenance
// check exists for but did not catch: publishing a retired slot leaves the
// published token naming a slot the ring is willing to hand to the next writer,
// which overwrites a payload readers are being pointed at.
func TestPublishRejectsASlotTheWriterHasGivenBack(t *testing.T) {
	r := NewRing[generation](nil)
	s := r.Reserve()
	r.Retire(s)
	expectPanic(t, "publishing a retired slot", func() { r.Publish(s) })

	// The token is read rather than a reader run, because a reader sent to a
	// slot the ring counts as free is the failure under test and it would loop
	// looking for a generation nobody ever published.
	if tok := r.published.Load(); tok != 0 {
		t.Errorf("a rejected publication left the ring publishing generation %d out of a slot no writer holds", tok>>indexBits)
	}
	if got := len(reserveAll(r)); got != Slots {
		t.Errorf("the ring offered %d slots after a rejected publication, want all %d", got, Slots)
	}
}

// TestPublishRejectsTheGenerationItHasAlreadyPublished covers the same
// corruption reached from the other side. Publishing the live slot again makes
// Publish name that slot as the one it superseded, so the caller's one-line
// idiom would go on to retire the generation it had just published, and a ring
// that allowed both would offer the published slot for reuse while readers were
// still being sent to it.
func TestPublishRejectsTheGenerationItHasAlreadyPublished(t *testing.T) {
	r := NewRing[generation](nil)
	s := r.Reserve()
	fill(s.Value(), 1)
	r.Retire(r.Publish(s))

	expectPanic(t, "publishing the live generation again", func() { r.Publish(s) })

	var g Guard
	if v := r.Acquire(&g); v == nil || v.id != 1 {
		t.Fatalf("Acquire returned %v after a rejected publication, want the generation that is still published", v)
	}
	if s.Reusable() {
		t.Error("the ring is willing to reuse the slot its published token names")
	}
	r.Release(&g)
	for _, free := range reserveAll(r) {
		if free == s {
			t.Error("the ring handed out the slot that holds the published generation")
		}
	}
}

// TestRetireRejectsTheGenerationItIsStillPublishing covers the last way the
// published token could come to name a slot the ring believes is free. Readers
// take that token on trust, so a writer that retires the generation it has just
// published would hand the next writer a payload readers are being sent to.
func TestRetireRejectsTheGenerationItIsStillPublishing(t *testing.T) {
	r := NewRing[generation](nil)
	s := r.Reserve()
	fill(s.Value(), 1)
	r.Retire(r.Publish(s))

	var g Guard
	if v := r.Acquire(&g); v == nil || v.id != 1 {
		t.Fatalf("Acquire returned %v, want the generation the ring is publishing", v)
	}
	r.Release(&g)

	expectPanic(t, "retiring the published generation", func() { r.Retire(s) })
	expectPanic(t, "retiring a slot from another ring", func() { r.Retire(NewRing[generation](nil).Reserve()) })

	if s.Reusable() {
		t.Error("the ring is willing to reuse the slot its published token names")
	}
	for _, free := range reserveAll(r) {
		if free == s {
			t.Error("the ring handed out the slot that holds the published generation")
		}
	}
}

// expectPanic runs f and reports a test failure if it returns. The tests use it
// so that a rejected misuse can be followed by assertions about what the
// rejection left behind, which a deferred recover at the top of a test cannot
// do because it has already given up the test by the time it runs.
func expectPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s did not panic", what)
		}
	}()
	f()
}

// TestAResumedAcquisitionDoesNotMakeAFreeSlotLookBusy replays the interleaving
// a preempted reader produces. A reader that loads the published token and is
// descheduled before it announces itself may resume long after the generation
// it loaded has been superseded, retired and released, and the slot its token
// names is by then free. Announcing on that slot anyway told a writer that all
// three slots were in use, which is the signal the writer applies backpressure
// on, and told Guards that a generation nobody was walking was still pinned,
// which is the number criterion 9 is settled by.
//
// The reader's resumption is driven one step at a time because the damage lasts
// only from the announcement to the recheck, and a reader that is allowed to
// run to its recheck has already tidied it away. That window is unbounded: it
// is exactly the window in which a reader can be descheduled again.
func TestAResumedAcquisitionDoesNotMakeAFreeSlotLookBusy(t *testing.T) {
	r := NewRing[generation](nil)
	var id uint64
	publish := func() {
		s := r.Reserve()
		id++
		fill(s.Value(), id)
		r.Retire(r.Publish(s))
	}

	// Two readers load the published token, one on each of the first two
	// generations, and go no further.
	stalled := make([]uint64, 0, 2)
	publish()
	stalled = append(stalled, r.published.Load())
	var first, second Guard
	if v := r.Acquire(&first); v == nil || v.id != 1 {
		t.Fatalf("Acquire returned %v, want the first generation", v)
	}
	publish()
	stalled = append(stalled, r.published.Load())
	if v := r.Acquire(&second); v == nil || v.id != 2 {
		t.Fatalf("Acquire returned %v, want the second generation", v)
	}
	// A third generation pushes both of theirs out, and the readers that really
	// held those generations let them go, so both slots are now free.
	publish()
	r.Release(&first)
	r.Release(&second)

	// The stalled readers resume as far as the announcement, which is the one
	// point in an acquisition where a reader touches a slot it may turn out not
	// to be entitled to.
	for _, tok := range stalled {
		tok := tok
		{
			if r.slots[tok&indexMask].announce() {
				t.Errorf("a reader announced itself on generation %d, which the ring had already reclaimed", tok>>indexBits)
			}
		}
	}

	for i, tok := range stalled {
		tok := tok
		{
			s := &r.slots[tok&indexMask]
			if got := s.Guards(); got != 0 {
				t.Errorf("the slot that held generation %d reports %d guards, want 0 because no reader holds it", i+1, got)
			}
			if !s.Reusable() {
				t.Errorf("the slot that held generation %d is not reusable, though no reader holds it", i+1)
			}
		}
	}
	if got := len(reserveAll(r)); got != Slots-1 {
		t.Errorf("the ring offered %d slots, want the %d that no reader holds", got, Slots-1)
	}
}

// TestAResumedAcquisitionDoesNotJoinTheCountOfARetiredGeneration is the same
// property measured on a slot that is not free. A retired generation's guard
// count is the retention measure, so it must count the readers still walking
// that generation and nobody else, and a reader that arrives with a token the
// ring has moved past is not walking anything.
func TestAResumedAcquisitionDoesNotJoinTheCountOfARetiredGeneration(t *testing.T) {
	r := NewRing[generation](nil)
	first := r.Reserve()
	fill(first.Value(), 1)
	r.Retire(r.Publish(first))

	// One reader stalls after loading the token; another really holds the
	// generation that token names.
	stalled := r.published.Load()
	var holder Guard
	if v := r.Acquire(&holder); v == nil || v.id != 1 {
		t.Fatalf("Acquire returned %v, want the first generation", v)
	}

	second := r.Reserve()
	fill(second.Value(), 2)
	r.Retire(r.Publish(second))

	if r.slots[stalled&indexMask].announce() {
		t.Error("a reader announced itself on the superseded generation after the writer had retired it")
	}
	if got := first.Guards(); got != 1 {
		t.Errorf("the retired generation reports %d guards, want the 1 reader that is walking it", got)
	}
	r.Release(&holder)
	if !first.Reusable() {
		t.Error("releasing the last real guard did not free the retired generation")
	}
	if got := len(reserveAll(r)); got != Slots-1 {
		t.Errorf("the ring offered %d slots, want the %d that no reader holds", got, Slots-1)
	}
}

// These benchmarks compare the per-reader cost of guarding a recyclable
// generation with leaving reclamation to the garbage collector.
func BenchmarkRingAcquireRelease(b *testing.B) {
	r := NewRing[generation](nil)
	s := r.Reserve()
	fill(s.Value(), 1)
	r.Retire(r.Publish(s))
	b.RunParallel(func(pb *testing.PB) {
		var g Guard
		var seen, rounds uint64
		for pb.Next() {
			seen += r.Acquire(&g).id
			r.Release(&g)
			rounds++
		}
		if seen != rounds {
			b.Errorf("the loop read %d over %d rounds, want one per round", seen, rounds)
		}
	})
}

func BenchmarkHeapAcquire(b *testing.B) {
	h := NewHeap[generation](nil)
	s := h.Reserve()
	fill(s.Value(), 1)
	h.Retire(h.Publish(s))
	b.RunParallel(func(pb *testing.PB) {
		var g Guard
		var seen, rounds uint64
		for pb.Next() {
			seen += h.Acquire(&g).id
			h.Release(&g)
			rounds++
		}
		if seen != rounds {
			b.Errorf("the loop read %d over %d rounds, want one per round", seen, rounds)
		}
	})
}
