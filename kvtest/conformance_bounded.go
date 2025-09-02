package kvtest

import (
	"context"
	"errors"
	"io"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
)

// BoundedFactory creates a store that holds at most maxEntries entries.
//
// It is separate from [Factory] because a bound is a configuration and not a
// capability: the same driver builds a bounded store and an unbounded one, and
// only the driver knows how to ask for one. The store it returns is closed by
// the suite, exactly as [Factory]'s is, and must be empty.
//
// The bound it is given is small, in the hundreds, because the cases fill the
// store to it several times over. A driver whose smallest usable bound is
// larger may round up, and must then report what it rounded to through
// [iqkvs.Descriptor]: the suite asserts against the descriptor rather than
// against the number it asked for.
type BoundedFactory func(tb testing.TB, maxEntries int64) iqkvs.Store

// WithBoundedStore supplies a way to build a store with a maximum entry count,
// which switches on the cases that hold a driver to it.
//
// Without it the bound is not checked at all, and that was the state this
// package was in while three separate paths in one driver were walking past
// theirs. A maximum entry count is a promise several drivers make, and a
// promise nothing checks is a promise that holds until somebody looks.
func WithBoundedStore(f BoundedFactory) Option { return func(o *Options) { o.Bounded = f } }

// boundedStore creates a bounded store for one case and arranges for it to be
// closed.
func (s *suite) boundedStore(t *testing.T, maxEntries int64) iqkvs.Store {
	t.Helper()
	st := s.opts.Bounded(t, maxEntries)
	t.Cleanup(func() { closeStore(t, st) })
	return st
}

// boundOf reports the entry bound a store published, and whether it published
// one at all.
//
// Read from the store rather than from what the factory was asked for, because
// the descriptor is the number a caller can see and therefore the only number
// the store can be held to.
func boundOf(st iqkvs.Store) (int64, bool) {
	n := iqkvs.Inspect(st).Limits.MaxEntries
	return n, n > 0
}

// testMaxEntries holds a store to the entry bound its descriptor publishes.
//
// # What is being checked
//
// [iqkvs.Limits.MaxEntries] is a promise about the store and not about one
// write path. A store that says it does not evict holds at most that many
// entries however the entries arrive, and holds exactly that many once it has
// been offered more; a store that says it may evict holds at most that many and
// refuses nothing, because refusing is what a store does instead of evicting
// and not as well as it.
//
// The cases fill the store and then ask it for keys until it says no, and check
// what it took rather than what it says it holds. A store one place looser
// takes one key too many and a store one place tighter takes one too few, and
// both are the same defect seen from opposite sides: an entry count that is not
// the number of entries. Reading a counter back instead would only show that
// the store agrees with itself.
//
// # Why the concurrent cases are here
//
// A bound is kept by deciding, for each write that would create an entry,
// whether there is room. That decision and the entry are two events unless
// something makes them one, and every way of getting them out of order has been
// a real defect in a real driver: writers racing each other each admitted
// against a count that did not yet include the others; a bulk load admitted
// against the contents it was about to replace while writes landed beside it; a
// clear stating that the store held nothing while writes that had already been
// admitted were still on their way in. The last two leave a store permanently
// looser than its bound, so the case that catches them is the one that fills
// the store afterwards and counts what it takes.
func (s *suite) testMaxEntries(t *testing.T) {
	const bound = 128

	probe := s.boundedStore(t, bound)
	limit, published := boundOf(probe)
	if !published {
		t.Skip("this store publishes no entry bound, so there is nothing here to hold it to")
	}
	evicts := s.contract.MayEvict

	t.Run("Refuses", func(t *testing.T) { s.boundRefuses(t, limit, evicts) })
	t.Run("EveryDoor", func(t *testing.T) { s.boundEveryDoor(t, limit, evicts) })
	t.Run("RacingWriters", func(t *testing.T) { s.boundRacingWriters(t, limit, evicts) })
	t.Run("RacingWithClear", func(t *testing.T) { s.boundRacingWithClear(t, limit, evicts) })
	t.Run("RacingWithLoad", func(t *testing.T) { s.boundRacingWithLoad(t, limit, evicts) })
}

// boundRefuses holds the store to taking its bound and then saying no.
func (s *suite) boundRefuses(t *testing.T, limit int64, evicts bool) {
	ctx := ctxOf(t)
	st := s.boundedStore(t, limit)

	for i := range limit {
		if err := st.Set(ctx, boundKey("fill", i), []byte("v")); err != nil {
			t.Fatalf("filling the store to its bound of %d failed at entry %d: %v", limit, i, err)
		}
	}

	err := st.Set(ctx, "one-too-many", []byte("v"))
	switch {
	case evicts && err != nil:
		t.Errorf("a store that says it may evict refused a write with %v; "+
			"a bound kept by discarding is not a bound kept by refusing", err)
	case !evicts && !errors.Is(err, iqkvs.ErrCapacity):
		t.Errorf("the write past the bound returned %v, want ErrCapacity", err)
	}

	held := s.boundHeld(t, st)
	if held > limit {
		t.Errorf("the store holds %d entries against a published bound of %d", held, limit)
	}
	if evicts {
		return
	}
	if held != limit {
		t.Errorf("the store holds %d entries after being offered one more than its bound of %d, "+
			"so it discarded something it said it would keep", held, limit)
	}
	if _, found, _ := st.Get(ctx, boundKey("fill", 0)); !found {
		t.Error("the first entry is gone, so the store discarded rather than refused")
	}
	// An overwrite creates nothing, so the bound has nothing to say about it,
	// and a store that claims a place for one refuses writes it has room for.
	if err := st.Set(ctx, boundKey("fill", 0), []byte("replaced")); err != nil {
		t.Errorf("overwriting an entry the store already holds, at the bound, returned %v", err)
	}
	// A slot freed is a slot the next write may have.
	if err := st.Delete(ctx, boundKey("fill", 0)); err != nil {
		t.Fatal(err)
	}
	if err := st.Set(ctx, "after-a-delete", []byte("v")); err != nil {
		t.Errorf("writing after a delete freed a place returned %v", err)
	}
}

// boundEveryDoor offers a full store one more entry through every way in the
// store advertises.
//
// Enumerating the doors is the point: a bound kept on the plain write path and
// nowhere else is a bound any other caller walks past, and that is how a driver
// in this repository came to admit entries through three of them.
func (s *suite) boundEveryDoor(t *testing.T, limit int64, evicts bool) {
	if evicts {
		t.Skip("a store that may evict refuses nothing, so there is no refusal here to enumerate")
	}
	ctx := ctxOf(t)

	for name, door := range s.creatingDoors(ctx) {
		t.Run(name, func(t *testing.T) {
			st := s.boundedStore(t, limit)
			for i := range limit {
				if err := st.Set(ctx, boundKey("fill", i), []byte("v")); err != nil {
					t.Fatalf("filling the store to its bound failed at entry %d: %v", i, err)
				}
			}
			err := door(st, "past-the-bound")
			if err == nil {
				t.Fatalf("%s created an entry in a store already holding its bound of %d", name, limit)
			}
			if !errors.Is(err, iqkvs.ErrCapacity) {
				t.Errorf("%s returned %v past the bound, want ErrCapacity", name, err)
			}
			if held := s.boundHeld(t, st); held != limit {
				t.Errorf("after %s was refused the store holds %d entries, want its bound of %d", name, held, limit)
			}
		})
	}
}

// creatingDoors is every way this store can bring a new entry into existence,
// as far as the store advertises them.
//
// Each is a function of the key, so that a case can offer the same new key
// through each door in turn against a store that is already full.
func (s *suite) creatingDoors(ctx context.Context) map[string]func(iqkvs.Store, string) error {
	doors := map[string]func(iqkvs.Store, string) error{
		"Set": func(st iqkvs.Store, k string) error { return st.Set(ctx, k, []byte("v")) },
	}
	if s.desc.Capabilities.Has(iqkvs.CapConditional) {
		doors["Create"] = func(st iqkvs.Store, k string) error {
			c, ok := iqkvs.FeaturesOf(st).ConditionalWriter()
			if !ok {
				return nil
			}
			_, err := c.Create(ctx, k, []byte("v"), iqkvs.WriteOptions{})
			return err
		}
	}
	if s.desc.Capabilities.Has(iqkvs.CapSwap) {
		doors["Swap"] = func(st iqkvs.Store, k string) error {
			w, ok := iqkvs.FeaturesOf(st).Swapper()
			if !ok {
				return nil
			}
			_, _, err := w.Swap(ctx, k, []byte("v"), iqkvs.WriteOptions{})
			return err
		}
	}
	if s.desc.Capabilities.Has(iqkvs.CapCounter) {
		doors["Increment"] = func(st iqkvs.Store, k string) error {
			c, ok := iqkvs.FeaturesOf(st).Counter()
			if !ok {
				return nil
			}
			_, err := c.Increment(ctx, k, 1, 0)
			return err
		}
	}
	if s.desc.Capabilities.Has(iqkvs.CapBatch) {
		doors["SetMany"] = func(st iqkvs.Store, k string) error {
			b, ok := iqkvs.FeaturesOf(st).BatchWriter()
			if !ok {
				return nil
			}
			return b.SetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		}
	}
	if s.desc.Capabilities.Has(iqkvs.CapAtomicBatch) {
		doors["AtomicSetMany"] = func(st iqkvs.Store, k string) error {
			b, ok := iqkvs.FeaturesOf(st).AtomicBatcher()
			if !ok {
				return nil
			}
			return b.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: k, Value: []byte("v")}})
		}
	}
	return doors
}

// boundRacingWriters holds the bound against writers that are all creating keys
// at once.
//
// Every writer reads the same count while the others are between deciding and
// writing, so a store that decides admission from a settled count admits one
// entry per writer in that window and stays above its bound for ever after.
func (s *suite) boundRacingWriters(t *testing.T, limit int64, evicts bool) {
	ctx := ctxOf(t)
	st := s.boundedStore(t, limit)

	boundRace(func(w, i int) {
		// Not asserted on: which writer got which place is the scheduler's
		// business, and what the store took is asserted afterwards.
		_ = st.Set(ctx, boundKey("racer"+strconv.Itoa(w), int64(i)), []byte("v"))
	}, 8, int(limit)*4)

	s.boundSettled(t, st, limit, evicts, "writers racing each other")
}

// boundRacingWithClear holds the bound against a clear that runs while writers
// are creating keys.
//
// A clear that states the store now holds nothing states it of the writes that
// had finished, and every write that had been admitted and not yet arrived is
// then an entry the store is holding and not counting. It never comes back, so
// the store this leaves is permanently looser than its bound, which is what the
// filling afterwards is here to find.
func (s *suite) boundRacingWithClear(t *testing.T, limit int64, evicts bool) {
	ctx := ctxOf(t)
	st := s.boundedStore(t, limit)
	clearer, ok := iqkvs.FeaturesOf(st).Clearer()
	if !ok || !s.desc.Capabilities.Has(iqkvs.CapClear) {
		t.Skip("this store cannot be cleared")
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := range 16 {
		goutil.StartGroup(&wg, func() {
			for i := 0; !stop.Load(); i++ {
				_ = st.Set(ctx, boundKey("racer"+strconv.Itoa(w), int64(i)), []byte("v"))
			}
		})
	}
	// Repeated for the reason the load case repeats; see [suite.boundRacingWithLoad].
	for range 400 {
		if err := clearer.Clear(ctx); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("clearing the store returned %v", err)
		}
	}
	stop.Store(true)
	wg.Wait()

	s.boundSettled(t, st, limit, evicts, "a clear running beside writers")
}

// boundRacingWithLoad holds the bound against a bulk load that runs while
// writers are creating keys.
//
// A load decides that the image fits against the contents it is about to
// replace, and the writes beside it are admitted against those same contents,
// so both decisions are right and the store still ends up holding the image
// plus whatever landed while the load was reading.
func (s *suite) boundRacingWithLoad(t *testing.T, limit int64, evicts bool) {
	if !s.desc.Capabilities.Has(iqkvs.CapImage) {
		t.Skip("this store cannot save or load an image")
	}
	ctx := ctxOf(t)

	donor := s.boundedStore(t, limit)
	donorImager, ok := iqkvs.FeaturesOf(donor).Imager()
	if !ok {
		t.Skip("this store cannot save or load an image")
	}
	for i := range limit {
		if err := donor.Set(ctx, boundKey("image", i), []byte("v")); err != nil {
			t.Fatalf("filling the donor to %d entries failed at %d: %v", limit, i, err)
		}
	}
	image := &boundBuffer{}
	if err := donorImager.SaveImage(ctx, image); err != nil {
		if s.unsupported(err) {
			t.Skip("this store declares images and does not save them")
		}
		t.Fatal(err)
	}

	// A fresh store each round, and the load released while it is still filling
	// up, because that is the only moment the window is open. A store already
	// at its bound refuses every writer beside the load, so nothing is created
	// while the load is reading and nothing survives it; a store still filling
	// admits them against the contents the load is about to throw away, and
	// each one that lands after the load has read the store is an entry the
	// image is then stacked on top of.
	for round := range 16 {
		st := s.boundedStore(t, limit)
		imager, _ := iqkvs.FeaturesOf(st).Imager()

		var stop atomic.Bool
		var wg sync.WaitGroup
		for w := range 16 {
			goutil.StartGroup(&wg, func() {
				for i := 0; !stop.Load(); i++ {
					_ = st.Set(ctx, boundKey("racer"+strconv.Itoa(w), int64(i)), []byte("v"))
				}
			})
		}
		err := imager.LoadImage(ctx, image.reader())
		stop.Store(true)
		wg.Wait()
		if err != nil {
			// A store that divides its bound across partitions may refuse an
			// image that fits the whole and not the part, having discarded
			// nothing; that refusal is the store keeping its bound rather than
			// breaking it.
			if evicts && errors.Is(err, iqkvs.ErrCapacity) {
				continue
			}
			t.Fatalf("round %d: loading an image of the store's own bound returned %v", round, err)
		}
		s.boundSettled(t, st, limit, evicts, "a load running beside writers")
		if t.Failed() {
			return
		}
	}
}

// boundSettled fills a quiescent store and holds what it took to what it had
// left.
//
// This is the assertion the whole section is built around. Asking the store for
// keys until it refuses measures the bound as a caller experiences it, and
// comparing what it took against what it was already holding catches a store
// that is loose and a store that is tight with the same arithmetic. Reading an
// entry count back instead would show only that the store agrees with itself,
// which every one of these defects did.
func (s *suite) boundSettled(t *testing.T, st iqkvs.Store, limit int64, evicts bool, during string) {
	t.Helper()
	ctx := ctxOf(t)

	held := s.boundHeld(t, st)
	if held > limit {
		// Already over: how many more it would take is not a further finding,
		// and asking would only print a negative number of places left.
		t.Errorf("with %s the store settled at %d entries against a published bound of %d",
			during, held, limit)
		return
	}

	var took int64
	for i := range limit * 4 {
		if err := st.Set(ctx, boundKey("after", i), []byte("v")); err != nil {
			break
		}
		took++
	}

	if evicts {
		if took == 0 {
			t.Errorf("with %s a store that may evict refused every one of the %d keys it was offered afterwards",
				during, limit*4)
		}
		if settled := s.boundHeld(t, st); settled > limit {
			t.Errorf("with %s the store settled at %d entries against a published bound of %d",
				during, settled, limit)
		}
		return
	}

	if want := limit - held; took != want {
		t.Errorf("with %s the store was holding %d entries and then took %d more before refusing, want %d: "+
			"the bound is out by %d, and a bound that is out by anything is out for ever",
			during, held, took, want, took-want)
	}
	if settled := s.boundHeld(t, st); settled != limit {
		t.Errorf("with %s the store settled at %d entries after being filled, want its bound of %d",
			during, settled, limit)
	}
}

// boundHeld is how many entries the store holds, by whichever answer it offers.
func (s *suite) boundHeld(t *testing.T, st iqkvs.Store) int64 {
	t.Helper()
	sizer, ok := iqkvs.FeaturesOf(st).Sizer()
	if !ok {
		t.Skip("this store cannot say how many entries it holds, so its bound cannot be checked against it")
	}
	n, err := sizer.Len(ctxOf(t))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// boundRace runs write goroutines that all start together.
//
// They are released by spinning on a word rather than by closing a channel,
// because closing one wakes the waiters in turn and that stagger is enough to
// let a store through the window a place at a time.
func boundRace(write func(worker, i int), workers, each int) {
	var ready, released atomic.Int64
	var wg sync.WaitGroup
	for w := range workers {
		goutil.StartGroup(&wg, func() {
			ready.Add(1)
			for released.Load() == 0 {
				runtime.Gosched()
			}
			for i := range each {
				write(w, i)
			}
		})
	}
	for ready.Load() < int64(workers) {
		runtime.Gosched()
	}
	released.Store(1)
	wg.Wait()
}

// boundKey names one of a case's keys.
func boundKey(prefix string, i int64) string { return prefix + "-" + strconv.FormatInt(i, 10) }

// boundBuffer is the writer and reader an image case needs, without reaching
// for a package this one does not import.
type boundBuffer struct{ b []byte }

func (w *boundBuffer) Write(p []byte) (int, error) {
	w.b = append(w.b, p...)
	return len(p), nil
}

// reader hands back a fresh reader over what was written, so that one image can
// be loaded many times.
func (w *boundBuffer) reader() *boundReader { return &boundReader{b: w.b} }

// boundReader reads one pass over an image.
type boundReader struct {
	b []byte
	n int
}

func (r *boundReader) Read(p []byte) (int, error) {
	if r.n >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.n:])
	r.n += n
	return n, nil
}
