package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// contention is one generator, driving whichever comparison a candidate has.
//
// One generator rather than five is the second half of the fairness clause. A
// compare-and-swap is only interesting under concurrency, and a benchmark whose
// candidates were each driven by their own loop would be comparing the loops:
// how often each re-read, how it backed off, how many attempts it allowed. This
// is the same read-modify-write for all of them, and the only difference
// between two runs is what the swap itself does.
type contention struct {
	// store is the candidate under test.
	store CASStore
	// key is the one key every worker contends for. One key rather than one
	// each, because a swap that never loses is a swap that was never tested.
	key string
	// workers and increments are the shape of the run: how many goroutines,
	// and how many successful increments each of them must complete.
	workers    int
	increments int
	// attemptBound stops a worker that cannot make progress from running for
	// ever. Reaching it is a failure of the run rather than of the candidate,
	// and the message says so.
	attemptBound int
}

// contentionResult is what one run cost.
type contentionResult struct {
	// swaps is how many read-modify-writes took effect, which must be the
	// workers times the increments.
	swaps int64
	// refused is how many attempts found the key changed underneath them,
	// which is the contention the run generated rather than a failure.
	refused int64
	// conflicts is how many attempts were refused by the candidate itself
	// after exhausting its own bounded retries, which only the transaction
	// mode can produce.
	conflicts int64
}

// casReporter is what the contention harness reports a defect through.
//
// It is an interface rather than testing.TB because a harness that cannot
// report a defect proves nothing, and the only way to decide that it can is to
// drive it against a store that really loses an update and read what it said.
// With testing.TB in these signatures that check would have to assert the
// defect itself, which is a check about the store rather than about the
// harness.
type casReporter interface {
	Helper()
	Errorf(format string, args ...any)
	Logf(format string, args ...any)
}

// run drives the generator and returns what happened.
//
// A failure here is a failure of the run rather than of the candidate: the
// contended key would not seed, or a worker ran out of attempts. The assertions
// about what a compare-and-swap must have done are in [contention.verify].
func (c contention) run(ctx context.Context, rep casReporter) contentionResult {
	rep.Helper()
	var result contentionResult
	if err := c.store.Set(ctx, c.key, []byte("0")); err != nil {
		rep.Errorf("seeding the contended key: %v", err)
		return result
	}

	var (
		mu     sync.Mutex
		wg     sync.WaitGroup
		failed error
	)
	for range c.workers {
		wg.Go(func() {
			swaps, refused, conflicts, err := c.worker(ctx)
			mu.Lock()
			defer mu.Unlock()
			result.swaps += swaps
			result.refused += refused
			result.conflicts += conflicts
			if err != nil && failed == nil {
				failed = err
			}
		})
	}
	wg.Wait()
	if failed != nil {
		rep.Errorf("a worker failed: %v", failed)
	}
	return result
}

// verify is the assertion the whole harness exists to make.
//
// With several goroutines reading, adding one and writing back, the counter at
// the end is the number of writes that took effect. A strategy that let one
// write through on a stale read finishes below it, which is the defect nobody
// notices in production until a balance is wrong.
//
// It is a method beside the generator rather than a block inside one test,
// because the check that this harness can report the defect drives exactly this
// and reads what it said. A copy of these assertions written out in the test
// would be a check that the copy can fail.
func (c contention) verify(ctx context.Context, rep casReporter, result contentionResult) {
	rep.Helper()
	want := int64(c.workers * c.increments)
	if result.swaps != want {
		rep.Errorf("the run made %d swaps, want %d", result.swaps, want)
	}
	value, found, err := c.store.Get(ctx, c.key)
	if err != nil || !found {
		rep.Errorf("reading the contended key back: found=%v err=%v", found, err)
		return
	}
	if string(value) != strconv.FormatInt(result.swaps, 10) {
		rep.Errorf("the counter finished at %q after %d swaps, so a stale write was accepted", value, result.swaps)
	}
	if result.refused == 0 {
		rep.Errorf("no attempt was ever refused, so this run generated no contention and decides nothing")
	}
}

// worker performs one goroutine's share of the increments.
func (c contention) worker(ctx context.Context) (swaps, refused, conflicts int64, err error) {
	attempts := 0
	for swaps < int64(c.increments) {
		attempts++
		if attempts > c.attemptBound {
			return swaps, refused, conflicts, errors.New(
				"a worker ran out of attempts before making its increments, so the run measured a livelock rather than a strategy")
		}
		applied, conflicted, err := c.increment(ctx, c.key)
		switch {
		case err != nil:
			return swaps, refused, conflicts, err
		case applied:
			swaps++
		case conflicted:
			conflicts++
			refused++
		default:
			refused++
		}
	}
	return swaps, refused, conflicts, nil
}

// increment is one read-modify-write through whichever comparison the candidate
// has.
//
// A candidate that keeps a version is driven by version, and one that does not
// is driven by value, because that is the comparison each of them offers. Both
// shapes are a read, an addition and a conditional write, so what differs
// between two rows of a benchmark is the write.
func (c contention) increment(ctx context.Context, key string) (applied, conflicted bool, err error) {
	if versioned, ok := c.store.(iqkvs.CompareAndSwapper); ok {
		reader, _ := c.store.(iqkvs.VersionedReader)
		current, found, err := reader.GetVersioned(ctx, key)
		if err != nil {
			return false, false, err
		}
		if !found {
			return false, false, errors.New("the contended key disappeared, which nothing in this run removes")
		}
		next, err := incrementDecimal(current.Value)
		if err != nil {
			return false, false, err
		}
		applied, _, err := versioned.CompareAndSwap(ctx, key, current.Version, next, iqkvs.WriteOptions{})
		if errors.Is(err, iqkvs.ErrConflict) {
			// The candidate gave up after its own bounded retries, which is an
			// outcome it is allowed to have and one the generator counts.
			return false, true, nil
		}
		return applied, false, err
	}

	values, ok := c.store.(iqkvs.ValueCompareAndSwapper)
	if !ok {
		return false, false, errors.New("the store has neither comparison, so there is nothing to contend for")
	}
	current, found, err := c.store.Get(ctx, key)
	if err != nil {
		return false, false, err
	}
	if !found {
		return false, false, errors.New("the contended key disappeared, which nothing in this run removes")
	}
	next, err := incrementDecimal(current)
	if err != nil {
		return false, false, err
	}
	applied, err = values.CompareAndSwapValue(ctx, key, current, next, iqkvs.WriteOptions{})
	if errors.Is(err, iqkvs.ErrConflict) {
		return false, true, nil
	}
	return applied, false, err
}

// incrementDecimal adds one to a decimal counter held as a value.
//
// The counter is in the value rather than in a Redis counter because the point
// is the read-modify-write: an INCRBY would be the server adding up, which is
// what a compare-and-swap exists to do without.
func incrementDecimal(value []byte) ([]byte, error) {
	n, err := strconv.ParseInt(string(value), 10, 64)
	if err != nil {
		return nil, errors.New("the contended value is not a decimal counter, so something else wrote it")
	}
	return []byte(strconv.FormatInt(n+1, 10)), nil
}

// TestCASContention drives every candidate through the one generator and
// asserts that nothing was lost.
//
// The assertion is the whole of what a compare-and-swap promises: with several
// goroutines reading, adding one and writing back, the counter at the end is
// the number of writes that took effect. A strategy that let one write through
// on a stale read would finish below it, which is the defect nobody notices in
// production until a balance is wrong.
func TestCASContention(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			store := subject.openCAS(t, h)

			generator := contention{
				store:        store,
				key:          "contended",
				workers:      8,
				increments:   16,
				attemptBound: 4096,
			}
			ctx := t.Context()
			result := generator.run(ctx, t)
			generator.verify(ctx, t, result)
			t.Logf("%s: swaps=%d refused=%d conflicts=%d metrics=%+v",
				subject.name(), result.swaps, result.refused, result.conflicts, store.Metrics())
		})
	}
}

// TestCASContentionIsGeneratedByTheSameProgram is the check that the fairness
// claim is true of the code rather than of the prose.
//
// The generator is one type with one increment method, and this asserts that it
// drives a candidate of each shape: one that compares versions and one that
// compares values. A generator that had quietly grown a branch per mode would
// fail here, because the branch would have to be named.
func TestCASContentionIsGeneratedByTheSameProgram(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	shapes := []casSubject{
		{mode: CASEnvelope, versioning: true},
		{mode: CASSidecar},
	}
	for _, subject := range shapes {
		store := subject.openCAS(t, h)
		generator := contention{store: store, key: "shared-" + subject.name(), workers: 2, increments: 4, attemptBound: 512}
		if result := generator.run(t.Context(), t); result.swaps != 8 {
			t.Errorf("%s made %d swaps, want 8", subject.name(), result.swaps)
		}
	}
}

// TestTheContentionHarnessReportsALostUpdate is the check that the harness can
// fail.
//
// A harness that cannot report a defect proves nothing, and this is the defect
// it exists for: a strategy that ignored its comparison and always wrote would
// lose updates. What is driven here is the harness itself, its own run and its
// own assertions, against a store whose comparison is thrown away; what is
// asserted is that it said so. Driving the store and asserting the loss by hand
// would be a check about the store.
func TestTheContentionHarnessReportsALostUpdate(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASEnvelope}.openCAS(t, h)
	blind := newBlindSwapper(store, 2)

	generator := contention{store: blind, key: "blind", workers: 2, increments: 1, attemptBound: 16}
	log := &casCheckLog{}
	ctx := t.Context()
	generator.verify(ctx, log, generator.run(ctx, log))

	if !log.reported("a stale write was accepted") {
		t.Errorf("the harness ran a store that loses updates and reported %v, and none of it is the lost update", log.failures)
	}
	value, _, err := store.Get(ctx, generator.key)
	if err != nil {
		t.Fatal(err)
	}
	if string(value) != "1" {
		t.Fatalf("the blind store finished at %q after two writes from one read, so the fixture did not lose an update", value)
	}
}

// TestTheContentionHarnessPassesAStoreThatLosesNothing is the other half.
//
// A harness that reported a defect whatever it was given would be as useless as
// one that never did, so the same run against a candidate reports nothing at
// all.
func TestTheContentionHarnessPassesAStoreThatLosesNothing(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASEnvelope}.openCAS(t, h)

	generator := contention{store: store, key: "honest", workers: 4, increments: 8, attemptBound: 512}
	log := &casCheckLog{}
	ctx := t.Context()
	generator.verify(ctx, log, generator.run(ctx, log))

	if len(log.failures) != 0 {
		t.Errorf("the harness reported %v against a candidate that lost nothing", log.failures)
	}
}

// casCheckLog collects what the harness reported instead of failing a test with
// it.
type casCheckLog struct {
	mu       sync.Mutex
	failures []string
}

// Helper is what testing.TB's is, and there is nothing to do here.
func (l *casCheckLog) Helper() {}

// Errorf records one failure.
func (l *casCheckLog) Errorf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures = append(l.failures, fmt.Sprintf(format, args...))
}

// Logf discards, because what a run said about itself is not what this decides.
func (l *casCheckLog) Logf(string, ...any) {}

// reported says whether any failure carries this text.
func (l *casCheckLog) reported(text string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, failure := range l.failures {
		if strings.Contains(failure, text) {
			return true
		}
	}
	return false
}

// blindSwapper is a store whose comparison always writes, which is the defect
// the harness exists to catch.
//
// The interleaving is arranged rather than hoped for. A store that ignores its
// comparison usually loses an update under several goroutines and does not have
// to, so a check that relied on the race would decide nothing on the runs where
// no update happened to be lost. Here every worker's write is held until every
// worker has read, so all of them write from the same value they read and
// exactly one increment survives.
type blindSwapper struct {
	CASStore

	// workers is how many calls the rendezvous waits for.
	workers int

	mu       sync.Mutex
	waiting  int
	released bool
	gate     chan struct{}
}

// newBlindSwapper builds the blind store for a run of this many workers.
func newBlindSwapper(store CASStore, workers int) *blindSwapper {
	return &blindSwapper{CASStore: store, workers: workers, gate: make(chan struct{})}
}

// CompareAndSwapValue writes whatever it is given, ignoring the value the
// caller says they saw.
func (b *blindSwapper) CompareAndSwapValue(
	ctx context.Context, key string, _, replacement []byte, _ iqkvs.WriteOptions,
) (bool, error) {
	b.rendezvous()
	return true, b.Set(ctx, key, replacement)
}

// rendezvous holds each of the first calls until all of them have arrived,
// which is after each of their reads.
//
// The wait is bounded, because a worker that never arrives would otherwise hang
// the run rather than fail it, and a test that hangs reports nothing at all.
func (b *blindSwapper) rendezvous() {
	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		return
	}
	b.waiting++
	last := b.waiting == b.workers
	if last {
		b.released = true
		close(b.gate)
	}
	b.mu.Unlock()
	if last {
		return
	}
	select {
	case <-b.gate:
	case <-time.After(10 * time.Second):
	}
}
