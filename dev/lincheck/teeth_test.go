package lincheck

import (
	"context"
	"errors"
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// A checker that has never refused anything is a checker nobody has tested.
// Everything below hands one of this package's models or checks a history it
// must refuse, and then the nearest history it must accept, because a check
// that refuses everything is as useless as one that refuses nothing.

const teethBudget = 10 * time.Second

// The cross-key model exists to catch a reader seeing half of a batch, which is
// the claim [AtomicBatch] is about and the one a per-key checker cannot express
// at all.
func TestTheKeyspaceModelRefusesAHalfAppliedBatch(t *testing.T) {
	keys := []string{"a", "b"}
	half := []porcupine.Operation{
		{ClientId: 0, Input: keyspaceInput{kind: ksWrite, value: "v"}, Output: keyspaceOutput{}, Call: 0, Return: 10},
		{ClientId: 1, Input: keyspaceInput{kind: ksRead, key: "a"}, Output: keyspaceOutput{state: "v"}, Call: 20, Return: 21},
		{ClientId: 1, Input: keyspaceInput{kind: ksRead, key: "b"}, Output: keyspaceOutput{state: absentMark}, Call: 22, Return: 23},
	}
	if err := search(keyspaceModel(keys), half, teethBudget); err == nil {
		t.Error("a reader that saw one key of an indivisible batch written and the other not was accepted")
	}

	// The same two readings, from before the batch rather than across it.
	whole := []porcupine.Operation{
		{ClientId: 0, Input: keyspaceInput{kind: ksWrite, value: "v"}, Output: keyspaceOutput{}, Call: 0, Return: 30},
		{ClientId: 1, Input: keyspaceInput{kind: ksRead, key: "a"}, Output: keyspaceOutput{state: absentMark}, Call: 20, Return: 21},
		{ClientId: 1, Input: keyspaceInput{kind: ksRead, key: "b"}, Output: keyspaceOutput{state: absentMark}, Call: 22, Return: 23},
	}
	if err := search(keyspaceModel(keys), whole, teethBudget); err != nil {
		t.Errorf("a batch that had simply not happened yet was refused: %v", err)
	}
}

// The witness model exists to use the stream as a constraint rather than to
// check it against itself, so the same readings have to be accepted under one
// stream order and refused under the other.
func TestTheWitnessModelUsesTheStreamsOrder(t *testing.T) {
	// Two writes that overlap each other and both readers, so nothing but an
	// order over them decides what the readers should have seen. The readers
	// saw a and then b, which the first order explains and the second cannot.
	ops := []porcupine.Operation{
		{ClientId: 0, Input: input{key: "k", kind: kvtest.OpSet, value: "a"}, Output: output{}, Call: 0, Return: 100},
		{ClientId: 1, Input: input{key: "k", kind: kvtest.OpSet, value: "b"}, Output: output{}, Call: 0, Return: 100},
		{ClientId: 2, Input: input{key: "k", kind: kvtest.OpGet}, Output: output{value: "a", found: true}, Call: 10, Return: 20},
		{ClientId: 2, Input: input{key: "k", kind: kvtest.OpGet}, Output: output{value: "b", found: true}, Call: 30, Return: 40},
	}

	if err := search(witnessModel(map[string][]string{"k": {"a", "b"}}), ops, teethBudget); err != nil {
		t.Errorf("a stream that announced a then b was refused beside the readers that saw exactly that: %v", err)
	}
	if err := search(witnessModel(map[string][]string{"k": {"b", "a"}}), ops, teethBudget); err == nil {
		t.Error("a stream that announced b then a was accepted beside readers who saw a and then b")
	}
}

// The publication column is the one check here that is not a search, so it has
// to be shown refusing both shapes it exists to refuse.
func TestThePublicationVerdictRefusesStaleAndFutureReadings(t *testing.T) {
	const keys, slots = 1, publicationRounds + 1
	writeCall := make([]int64, slots)
	writeReturn := make([]int64, slots)
	for i := range writeCall {
		writeCall[i], writeReturn[i] = -1, -1
	}
	writeCall[0], writeReturn[0] = 0, 1
	writeCall[1], writeReturn[1] = 10, 11

	fresh := func() *publicationView {
		v := newPublicationView(keys, slots)
		v.minReturn[0], v.maxCall[0] = 1, 5
		v.minReturn[1], v.maxCall[1] = 12, 30
		return v
	}

	if res := fresh().verdict(keys, slots, writeCall, writeReturn, 0); res.err != nil {
		t.Errorf("readings that sit inside their own writes were refused: %v", res.err)
	}

	stale := fresh()
	stale.maxCall[0] = 20
	if res := stale.verdict(keys, slots, writeCall, writeReturn, 0); res.err == nil {
		t.Error("a reader called after the next round had been written and returned, and still holding the " +
			"old round, was accepted")
	}

	future := fresh()
	future.minReturn[1] = 5
	if res := future.verdict(keys, slots, writeCall, writeReturn, 0); res.err == nil {
		t.Error("a reader that returned a round before the write that produced it was called was accepted")
	}

	missed := fresh()
	missed.misses = 1
	if res := missed.verdict(keys, slots, writeCall, writeReturn, 0); res.err == nil {
		t.Error("a read that missed a key written before any reader started was accepted")
	}
}

// Two equal readings of the clock order nothing. Windows' monotonic clock
// advances only on a timer interrupt, so a read called just after a write
// returned, or a read that returned just after a write was called, reads the
// same instant as the write, and either may have come first. The verdict
// failed every subject on the Windows race leg by reading a call at the same
// instant as the next round's return as a call after it. One tick apart, both
// shapes are still refused.
func TestThePublicationVerdictTreatsEqualInstantsAsConcurrent(t *testing.T) {
	const keys, slots = 1, publicationRounds + 1
	writeCall := make([]int64, slots)
	writeReturn := make([]int64, slots)
	for i := range writeCall {
		writeCall[i], writeReturn[i] = -1, -1
	}
	writeCall[0], writeReturn[0] = 0, 0
	writeCall[1], writeReturn[1] = 10, 10

	// Round 0 read by a call in the tick round 1's write returned in, and
	// round 1 returned in the tick its write was called in.
	tied := newPublicationView(keys, slots)
	tied.minReturn[0], tied.maxCall[0] = 0, 10
	tied.minReturn[1], tied.maxCall[1] = 10, 10
	if res := tied.verdict(keys, slots, writeCall, writeReturn, 0); res.err != nil {
		t.Errorf("readings that share an instant with the write they are measured against were refused: %v", res.err)
	}

	stale := newPublicationView(keys, slots)
	stale.minReturn[0], stale.maxCall[0] = 0, 11
	if res := stale.verdict(keys, slots, writeCall, writeReturn, 0); res.err == nil {
		t.Error("a reader called one tick after the next round had returned, and still holding the old round, was accepted")
	}

	future := newPublicationView(keys, slots)
	future.minReturn[0], future.maxCall[0] = 0, 0
	future.minReturn[1], future.maxCall[1] = 9, 9
	if res := future.verdict(keys, slots, writeCall, writeReturn, 0); res.err == nil {
		t.Error("a reader that returned a round one tick before its write was called was accepted")
	}
}

// windowsTick is the step Windows' default timer interrupt advances its
// monotonic clock by, which is the clock Go's monotonic readings come from
// there. A process that raises the timer's resolution makes it finer, so this
// is the coarsest a Windows runner records rather than what every one does.
const windowsTick = 15625 * time.Microsecond

// The publication column is recorded on whatever clock the platform has, so it
// is run here on one as coarse as Windows' against two stores that keep the
// promise and the stale store that breaks it. The first two must hold: on this
// clock nearly every read shares an instant with a write, and a column that
// read the tie as an order refused every subject on the Windows race leg. The
// stale store must still be refused, at the coarse clock and at the platform's
// own, because a column that accepted everything would also pass the first two.
func TestThePublicationColumnOnACoarseClock(t *testing.T) {
	coarse := Smoke()
	coarse.Resolution = windowsTick

	for _, s := range []Subject{
		{Engine: memory.EngineDirSwiss, Role: ReadMostly, Shards: 1},
		{Engine: memory.EngineStriped, Role: Balanced, Shards: 8},
	} {
		t.Run(s.String(), func(t *testing.T) {
			cell := s.Check(Publication, coarse)
			if cell.Outcome != Held {
				t.Errorf("a store that keeps the promise was reported %s on a clock with a %v tick: %s",
					cell.Outcome, windowsTick, cell.Detail)
			}
		})
	}

	for name, o := range map[string]Options{"coarse": coarse, "platform": Smoke()} {
		t.Run("stale/"+name, func(t *testing.T) {
			store := &staleStore{ManagedStore: memory.NewBalanced(memory.Config{})}
			t.Cleanup(func() { _ = store.Close() })
			if res := checkPublication(&opened{ManagedStore: store}, o); res.err == nil {
				t.Errorf("a store that serves the first value it ever read for a key was accepted: %s", res.detail)
			}
		})
	}
}

// A publication that reaches some readers before others does its damage while
// the write is still running: one read is handed the new round, and a read
// called after that one returned is handed the old one. Neither is measured
// against a write that has returned, so only the readers measured against each
// other can see it, which is what the merged view is for. Called in the same
// instant the newer round was returned, the older read overlaps it and is
// accepted.
func TestThePublicationVerdictRefusesReadersThatDisagree(t *testing.T) {
	const keys, slots = 1, publicationRounds + 1
	writeCall := make([]int64, slots)
	writeReturn := make([]int64, slots)
	for i := range writeCall {
		writeCall[i], writeReturn[i] = -1, -1
	}
	writeCall[0], writeReturn[0] = 0, 1
	writeCall[1], writeReturn[1] = 10, 40

	view := func(oldCalledAt int64) *publicationView {
		v := newPublicationView(keys, slots)
		v.minReturn[0], v.maxCall[0] = 1, oldCalledAt
		v.minReturn[1], v.maxCall[1] = 20, 15
		return v
	}

	if res := view(25).verdict(keys, slots, writeCall, writeReturn, 0); res.err == nil {
		t.Error("a read called after another read had returned the newer round, and handed the older one, was accepted")
	}
	if res := view(20).verdict(keys, slots, writeCall, writeReturn, 0); res.err != nil {
		t.Errorf("a read called in the instant another read returned the newer round was refused for holding the older one: %v", res.err)
	}
}

// The chain is what a subscriber rebuilding state actually walks, so a swapped
// pair and a dropped event both have to be visible in it.
func TestTheChainRefusesASwappedAndADroppedEvent(t *testing.T) {
	put := func(value, prev string) recordedEvent {
		e := iqkvs.Event{Type: iqkvs.EventPut, Key: "k", Value: []byte(value)}
		if prev != "" {
			e.Prev = []byte(prev)
		}
		return recordedEvent{event: e}
	}

	if err := checkChain([]recordedEvent{put("a", ""), put("b", "a"), put("c", "b")}); err != nil {
		t.Errorf("an unbroken chain was refused: %v", err)
	}
	if err := checkChain([]recordedEvent{put("a", ""), put("c", "b"), put("b", "a")}); err == nil {
		t.Error("two events delivered in the wrong order were accepted")
	}
	if err := checkChain([]recordedEvent{put("a", ""), put("c", "b")}); err == nil {
		t.Error("an event dropped out of the middle of a chain was accepted")
	}
}

// Two of the columns drive a real store and record it themselves, and a model
// that refuses the right histories proves nothing about a driver that records
// the wrong ones. So these run the drivers against a store that is deliberately
// wrong in the one way each column exists to catch.
//
// A deliberately coarsened clock can make a stale read overlap the write
// it missed. Delaying reads by two model ticks makes that incorrect ordering
// visible to the history checker.
func TestTheDriversCatchAStoreThatServesStaleReads(t *testing.T) {
	const windowsTick = 15625 * time.Microsecond
	for _, c := range []struct {
		name string
		run  func(*opened, Options) result
	}{
		{"single-key", checkSingleKey},
		{"publication", checkPublication},
	} {
		for _, resolution := range []time.Duration{0, windowsTick} {
			name := c.name
			if resolution > 0 {
				name += " on a coarse clock"
			}
			t.Run(name, func(t *testing.T) {
				store := &staleStore{ManagedStore: memory.NewBalanced(memory.Config{}), hold: 2 * windowsTick}
				t.Cleanup(func() { _ = store.Close() })

				o := Smoke()
				o.Resolution = resolution
				res := c.run(&opened{ManagedStore: store}, o)
				if res.err == nil {
					t.Errorf("a store that serves the first value it ever read for a key was accepted: %s", res.detail)
				}
			})
		}
	}
}

// staleStore answers every read with the first value it ever saw for that key.
//
// It is the cheapest store that is wrong in the way this whole package exists
// to detect: every write lands, every read is served from a moment that has
// passed, and nothing about it is visible to a test that checks one operation
// at a time.
type staleStore struct {
	iqkvs.ManagedStore

	// hold is how long every read takes beyond the store's own.
	hold time.Duration

	mu     sync.Mutex
	frozen map[string]string
}

// Get returns whatever this store first answered for the key.
func (s *staleStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	time.Sleep(s.hold)
	value, found, err := s.ManagedStore.Get(ctx, key)
	if err != nil || !found {
		return value, found, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.frozen == nil {
		s.frozen = map[string]string{}
	}
	if held, seen := s.frozen[key]; seen {
		return []byte(held), true, nil
	}
	s.frozen[key] = string(value)
	return value, true, nil
}

// The publication column's driver has to see readers disagreeing as well as a
// reader disagreeing with the writer, so it is run against a store whose
// writes reach some reads before others. Every read the flickering store hands
// the old round is called before the write returns, so the question about the
// writer alone never sees it. It is run on the platform's clock and on one as
// coarse as Windows', because the column can only see a disagreement the clock
// it records can tell apart, and the store is built to make one on any clock.
func TestThePublicationDriverCatchesAWriteSomeReadersSeeFirst(t *testing.T) {
	coarse := Smoke()
	coarse.Resolution = windowsTick
	for name, o := range map[string]Options{"platform": Smoke(), "coarse": coarse} {
		t.Run(name, func(t *testing.T) {
			store := &flickerStore{
				ManagedStore: memory.NewBalanced(memory.Config{}),
				step:         o.Resolution,
				pending:      map[string]*flicker{},
			}
			t.Cleanup(func() { _ = store.Close() })

			res := checkPublication(&opened{ManagedStore: store}, o)
			if res.err == nil {
				t.Errorf("a store that hands a write's new value to one read and its old value to a later one was accepted: %s",
					res.detail)
			}
		})
	}
}

// flickerWrites is how many writes the flickering store holds open, and
// flickerReads how many reads it serves in each half of one. One disagreement
// is enough to refuse the run, and each held write lasts at least two steps of
// the clock the column records. flickerWindow is the longest it holds one
// write open. The readers keep reading for as long as the writer is writing,
// so a held write ends on the clock long before this; it is there so that a
// driver whose readers had stopped fails the test rather than hangs it.
const (
	flickerWrites = 16
	flickerReads  = 4
	flickerWindow = 5 * time.Second
)

// flickerStore makes a write to a key that already holds a value visible to
// the reads of it before the write takes effect, and then withdraws it until
// the write does, so that a reader sees the new value and a reader called
// after that one returned sees the old one.
//
// It is the shape a directory widening would have if the new table reached the
// readers through one directory slot before the last covering store: every
// write lands, nothing is ever stale once the write has returned, and readers
// in the meantime do not agree on which value is current.
//
// The column orders two readings only when its clock tells them apart, so an
// old-value read called in the tick a new-value read returned in overlaps it
// and is rightly accepted. A clock that advances on a timer interrupt puts
// nearly all of a write held for microseconds inside one tick, and that is how
// this store was accepted at a 15.625ms step when it alternated the two values
// from one read to the next. So each half of a held write lasts until the
// clock has moved on: the new value until the clock has moved past the first
// read handed it, and the old value until reads called after the clock moved
// again have been handed it. step is the resolution the column records at,
// zero for the platform's own clock, and the clock has moved past an instant
// once it reads more than step later.
type flickerStore struct {
	iqkvs.ManagedStore
	step time.Duration

	mu      sync.Mutex
	pending map[string]*flicker
	held    int
}

// flicker is one held write.
type flicker struct {
	// next is the value being written.
	next string
	// newAt is when the first read was handed next, and newReads how many have
	// been.
	newAt    time.Time
	newReads int
	// oldAt is when the store went back to handing out the old value, zero
	// until it has, and lateReads how many reads called after the clock moved
	// past it have been handed the old value.
	oldAt     time.Time
	lateReads int
}

// moved reports whether the clock the column records reads later at now than
// at then.
func (s *flickerStore) moved(then, now time.Time) bool { return now.Sub(then) > s.step }

// Set holds the write open while the reads of the key are handed first the
// new value and then the old one.
func (s *flickerStore) Set(ctx context.Context, key string, value []byte) error {
	if _, found, err := s.ManagedStore.Get(ctx, key); err != nil || !found {
		return s.ManagedStore.Set(ctx, key, value)
	}

	s.mu.Lock()
	if s.held >= flickerWrites {
		s.mu.Unlock()
		return s.ManagedStore.Set(ctx, key, value)
	}
	s.held++
	f := &flicker{next: string(value)}
	s.pending[key] = f
	s.mu.Unlock()

	for deadline := time.Now().Add(flickerWindow); time.Now().Before(deadline); runtime.Gosched() {
		s.mu.Lock()
		if f.oldAt.IsZero() && f.newReads >= flickerReads && s.moved(f.newAt, time.Now()) {
			f.oldAt = time.Now()
		}
		finished := f.lateReads >= flickerReads
		s.mu.Unlock()
		if finished {
			break
		}
	}

	err := s.ManagedStore.Set(ctx, key, value)
	s.mu.Lock()
	delete(s.pending, key)
	s.mu.Unlock()
	return err
}

// Get hands a read of a key with a write held open the new value until the
// write turns back, and the old value after it.
func (s *flickerStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	called := time.Now()
	value, found, err := s.ManagedStore.Get(ctx, key)
	if err != nil || !found {
		return value, found, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	f, held := s.pending[key]
	if !held {
		return value, true, nil
	}
	if f.oldAt.IsZero() {
		if f.newReads == 0 {
			f.newAt = time.Now()
		}
		f.newReads++
		return []byte(f.next), true, nil
	}
	if s.moved(f.oldAt, called) {
		f.lateReads++
	}
	return value, true, nil
}

// The sentinel a fresh view uses has to be a value no reading can produce, or
// an unobserved slot would read as an observation of it.
func TestAnUnobservedPublicationSlotIsNotAReading(t *testing.T) {
	v := newPublicationView(1, 2)
	if v.minReturn[0] != math.MaxInt64 || v.maxCall[0] != -1 {
		t.Fatal("a fresh view does not start unobserved")
	}
	// Nothing observed is refused as a run that checked nothing, and not as a
	// reading that broke a rule: it used to pass, and a publication run whose
	// readers the scheduler never ran was accepted over zero observations.
	res := v.verdict(1, 2, []int64{0, 10}, []int64{1, 11}, 0)
	if res.ops != 0 {
		t.Errorf("a view that observed nothing reported %d observations", res.ops)
	}
	if res.err == nil || !strings.Contains(res.err.Error(), "checked nothing") {
		t.Errorf("a view that observed nothing was not refused as having checked nothing: %v", res.err)
	}

	// One slot observed and the other not: the unobserved one is not read as
	// a reading of round one at the sentinel's time.
	v.observe(0, 2, "0", true, nil, 2, 3)
	res = v.verdict(1, 2, []int64{0, 10}, []int64{1, 11}, 0)
	if res.err != nil || res.ops != 1 {
		t.Errorf("a view that observed one slot reported %d observations and %v", res.ops, res.err)
	}
}

// A read that failed, missed or returned a value nobody wrote observes no
// round, so a store whose every read went wrong also observed nothing. The
// verdict has to say what went wrong with the reads, because "checked nothing"
// sends whoever triages the cell to the scheduler instead of the read path.
func TestAPublicationRunWhoseEveryReadWentWrongSaysHow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		read  func(v *publicationView)
		wants string
	}{
		{"failed", func(v *publicationView) { v.observe(0, 2, "", false, errors.New("down"), 2, 3) }, "2 reads of a key that is always present failed"},
		{"missed", func(v *publicationView) { v.observe(0, 2, "", false, nil, 2, 3) }, "2 reads missed a key"},
		{"unknown", func(v *publicationView) { v.observe(0, 2, "not-a-round", true, nil, 2, 3) }, "2 reads returned a value no writer ever wrote"},
	} {
		v := newPublicationView(1, 2)
		tc.read(v)
		tc.read(v)
		res := v.verdict(1, 2, []int64{0, 10}, []int64{1, 11}, 0)
		if res.ops != 0 {
			t.Errorf("%s: a view whose every read went wrong reported %d observations", tc.name, res.ops)
		}
		if res.err == nil || !strings.Contains(res.err.Error(), tc.wants) {
			t.Errorf("%s: a view whose every read went wrong was not refused by what went wrong: %v", tc.name, res.err)
		}
	}
}
