package cells

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/memory"
)

// TestBalsweepTTLChurnReclaimsInsideTheLoop holds the TTL churn row's check
// to the store, on every candidate: a deadline of the row's length, on a
// store sweeping at the row's interval, is reclaimed within the window
// [balsweepReclaimWindow] gives, so that a row which reports nothing
// reclaimed after that long is reporting a store that did not churn rather
// than a check that asked too soon. It polls the store until it has
// reclaimed or the window is over, from the moment before the first deadline
// is written, which is when the store starts its tickers, and logs how long
// the reclamation took, so that a window that is only just met is visible
// before it is missed.
//
// The window rests on a premise the store does not control, that each of its
// two tickers wakes within [balsweepTickSlack] of its period, and the test
// used to assume it, so a machine that broke it failed the test in the
// store's name. On a hosted Linux runner, under the race detector with other
// test binaries sharing its processors, the seqlock candidate's store made no
// pass at all in the 12.75ms the test gave it, and what reproducing that
// found in the way was the machine and the runtime, not the store's
// arithmetic. The sweeper's goroutine waits for a processor to be woken on.
// Once woken it takes hold of its store through a weak pointer before every
// pass, so that a store nobody closed can be collected, and the runtime parks
// that upgrade from a collection's first attempt to end its marking until its
// mark termination is over, which takes in any concurrent marking the
// collector goes back to in between and, on a starved machine, as long as the
// slowest processor takes to answer each attempt. And the write burst, which
// is the test's own, ran past the window, after which the test looked once
// without ever having yielded its processor. On one processor shared with a
// busy loop the test failed so in one subtest in three, under Go 1.24 and
// Go 1.24 alike, and against a scratch build whose sweeper held its store
// strongly it failed the same way, less often.
//
// So the premise is measured rather than assumed. A [balsweepWakeProbe] is
// started beside the store the way the store starts its sweeper, and is woken
// the way the sweeper is woken; the test times each of its own writes, because
// a writer the machine takes off its processor in the middle of one holds up
// any pass that needs its lock; and the store is held to the window with each
// ticker allowed the later of the two, where that is more than the slack. On
// a machine that kept the premise that is the row's window exactly, so a
// store that needs longer than the window still fails here; and the probe
// shares nothing with the store but the processors and the runtime, so a
// store that is late at its own work, rather than late to be woken, is not
// excused by it.
//
// Neither measure is the sweeper, so there are stalls they cannot see: the
// machine can take the sweeper's own thread off its processor at a moment it
// leaves the probe's and the writer's alone. Those stalls are transient, so
// the test holds [balsweepReclaimAttempts] fresh stores to the window and
// fails only when none of them reclaimed inside it: a store that sweeps late,
// or not at all, does so on every attempt. A store whose sweeper never runs
// fails on every machine, at the row's window where the machine kept time and
// at [balsweepReclaimLimit] at the latest where it did not.
func TestBalsweepTTLChurnReclaimsInsideTheLoop(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the cell's window is 9ms against deadlines of 1ms, and Windows' timers fire on a tick coarser than that window, so a sweeper there makes no pass inside it; the campaign runs on Linux")
	}
	kp := harness.Params{Keys: 1024, KeyLen: balsweepKeyLen, ValueLen: balsweepValueLen}
	keys, value := kp.KeySet(), kp.Value()
	window := balsweepReclaimWindow(balsweepTTL, balsweepSweepInterval)
	for _, e := range balsweepEngines() {
		t.Run(e.name, func(t *testing.T) {
			misses := make([]string, 0, balsweepReclaimAttempts)
			for attempt := range balsweepReclaimAttempts {
				r := balsweepReclaimOnce(t, e, kp.Keys, keys, value)
				if r.reclaimed == 0 {
					misses = append(misses, r.String())
					t.Logf("attempt %d: the store reclaimed nothing: %s", attempt, r)
					continue
				}
				if r.allowed > window {
					t.Logf("%s, attempt %d, reclaimed within %v of a %v window, after %d passes; the probe beside it was woken %v late and the longest write took %v, and the later of those is more than the %v the row allows, so the row's %v window was not what this attempt held the store to",
						e.name, attempt, r.took, r.allowed, r.passes, r.late, r.stalled, balsweepTickSlack, window)
					return
				}
				t.Logf("%s, attempt %d, reclaimed within %v of the %v window, after %d passes, beside a probe woken at most %v late and writes of at most %v",
					e.name, attempt, r.took, window, r.passes, r.late, r.stalled)
				return
			}
			t.Errorf("%d keys with a deadline of %v were written to each of %d stores, and none of them reclaimed any inside the window, which is the row's %v with each ticker allowed the later of how late a goroutine woken beside the store the way its sweeper is woken was and how long the longest write took, where that is more than the %v the row allows: %s",
				kp.Keys, balsweepTTL, balsweepReclaimAttempts, window, balsweepTickSlack, strings.Join(misses, "; "))
		})
	}
}

// balsweepReclaimAttempts is how many fresh stores the store-alone test of the
// TTL churn row's window holds to it before it takes a store that reclaimed
// nothing inside it to be the store's fault rather than a stall neither its
// [balsweepWakeProbe] nor its writes could see. It is the argument
// [balsweepResidueAttempts] makes of a reading: what the store does wrong it
// does on every attempt, and what the machine does to one thread at the wrong
// moment it does on one.
const balsweepReclaimAttempts = 3

// balsweepReclaimReading is what one attempt of the store-alone test of the
// TTL churn row's window saw: how long it ran, the window it held the store
// to, how late its [balsweepWakeProbe] was woken, the longest one of its own
// writes took, and how many passes the store made and entries it reclaimed
// in that time.
type balsweepReclaimReading struct {
	took, allowed, late, stalled time.Duration
	passes, reclaimed            uint64
}

// String renders the reading for a failure message; it names no key.
func (r balsweepReclaimReading) String() string {
	return fmt.Sprintf("%v of a %v window passed, the store made %d passes, the probe was woken at most %v late and the longest write took %v",
		r.took, r.allowed, r.passes, r.late, r.stalled)
}

// balsweepReclaimOnce builds a fresh store of the candidate, writes every key
// with the row's deadline from the moment before the first write, which is
// when the store starts its tickers, and polls it until it has reclaimed
// something or the window [balsweepWindowAllowing] gives is over.
//
// The window allows each ticker the later of what the probe was late by and
// the longest one of the test's own writes took. The writes are the test's,
// and they take the locks a pass takes: a writer the machine took off its
// processor in the middle of a write held up any pass that needed its lock
// for as long, and on a candidate whose locks spin rather than park the pass
// spends that time spinning and yielding, which leaves the probe on time
// beside it. Measured on two processors shared with busy loops, the cache-line
// table's first passes that ran long nearly all ran alongside a write that
// took milliseconds, where a write takes microseconds. A write that waited on
// a pass is counted the same way, so a store whose pass holds a lock for
// milliseconds is allowed them here; what a pass holds a lock for is the
// memory package's own tests' to hold, not this one's.
func balsweepReclaimOnce(t *testing.T, e balsweepEngine, expected int, keys []string, value []byte) balsweepReclaimReading {
	t.Helper()
	ctx := context.Background()
	s, err := balsweepBuild(balsweepConfig{
		engine: e, expected: balsweepExpectedFor(e, expected), shards: balsweepShardsFor(e, balsweepShards),
		expiration: memory.ExpirationConfig{ClockResolution: balsweepClockResolution, SweepInterval: balsweepSweepInterval},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer balsweepClose(t, s)
	before := s.Stats()
	start := time.Now()
	probe := balsweepStartWakeProbe(balsweepSweepInterval)
	defer probe.close()
	var stalled time.Duration
	for _, k := range keys {
		began := time.Now()
		if err := s.SetTTL(ctx, k, value, balsweepTTL); err != nil {
			t.Fatal(err)
		}
		stalled = max(stalled, time.Since(began))
	}
	after := s.Stats()
	allowed := balsweepWindowAllowing(max(probe.late(), stalled))
	for after.SweepReclaimed == before.SweepReclaimed {
		allowed = balsweepWindowAllowing(max(probe.late(), stalled))
		if time.Since(start) >= allowed {
			break
		}
		time.Sleep(balsweepSweepInterval / 4)
		after = s.Stats()
	}
	return balsweepReclaimReading{
		took:      time.Since(start),
		allowed:   allowed,
		late:      probe.late(),
		stalled:   stalled,
		passes:    after.SweepRuns - before.SweepRuns,
		reclaimed: after.SweepReclaimed - before.SweepReclaimed,
	}
}

// balsweepWindowAllowing returns the window the store-alone test of the TTL
// churn row holds a store to when the machine was measured keeping a sweeper
// from its pass for late, which [balsweepReclaimOnce] takes from its
// [balsweepWakeProbe] and its own writes: the row's window where that is
// within [balsweepTickSlack], the window with late in place of the slack where
// it is more, and never more than [balsweepReclaimLimit].
func balsweepWindowAllowing(late time.Duration) time.Duration {
	return min(balsweepReclaimWindowLate(balsweepTTL, balsweepSweepInterval, max(late, balsweepTickSlack)), balsweepReclaimLimit)
}

// balsweepReclaimLimit is the longest the store-alone test of the TTL churn
// row's window waits for a reclamation, however late it measured the machine
// to be. Its [balsweepWakeProbe] counts the wait it is in, so on a machine
// that runs nothing of the process the window it allows grows as fast as the
// test waits; this is the bound that keeps the test able to fail a store
// whose sweeper never runs on such a machine, and it is far enough past any
// window a probe that was woken at all allows that a store which sweeps is
// not failed by it.
const balsweepReclaimLimit = time.Second

// balsweepWakeProbe is a goroutine that is woken the way a memory store's
// expiry sweeper is woken and then does nothing, so that the store-alone test
// of the TTL churn row's window can tell how late this machine and this
// runtime were waking a sweeper while the store was held to a window that
// assumes they wake it within [balsweepTickSlack].
//
// It is started the way a store starts its sweeper, by the goroutine that is
// about to write, as a fresh goroutine that makes its ticker at the sweep
// interval when it first runs, so the wait for a processor to start it on is
// in its first wake as it is in the sweeper's first pass. And each wake
// upgrades a weak pointer before it is counted, as the sweeper upgrades its
// weak handle on the store before every pass, because the runtime parks that
// upgrade from a collection's first attempt to end its marking until its mark
// termination is over, concurrent marking resumed in between included; the
// memory package's sweep function says how. Measured
// beside stores on processors shared with busy loops under the race
// detector, that wait was where the first pass's delay went in about half the
// attempts that failed, a scratch build whose sweeper held its store strongly
// had no such wait, and a probe that skipped the upgrade would have excused
// none of those.
//
// What it records is the longest it went past its period, from being started
// to its first wake and from each wake to the next, and
// [balsweepWakeProbe.late] counts the wait it is in as well. It measures a
// third ticker in the same process at the same time rather than the store's
// two, because measuring those would be measuring the store; the window's
// premise is about the machine and the runtime, and so is the probe.
type balsweepWakeProbe struct {
	period time.Duration
	start  time.Time

	// last is when the probe last woke, or was started, and worst the longest
	// it has gone between two of those, both in nanoseconds since start on the
	// monotonic clock. Only the probe's goroutine writes them.
	last  atomic.Int64
	worst atomic.Int64

	stop chan struct{}
	done chan struct{}
}

// balsweepStartWakeProbe starts a probe woken every period.
func balsweepStartWakeProbe(period time.Duration) *balsweepWakeProbe {
	p := &balsweepWakeProbe{period: period, start: time.Now(), stop: make(chan struct{}), done: make(chan struct{})}
	go p.run(weak.Make(p))
	return p
}

// run is the probe's goroutine. The weak pointer it upgrades is to the probe
// itself, which the goroutine holds, so the upgrade always succeeds; what it
// costs is the runtime's, which is the point.
func (p *balsweepWakeProbe) run(self weak.Pointer[balsweepWakeProbe]) {
	defer close(p.done)
	ticker := time.NewTicker(p.period)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if self.Value() == nil {
				continue
			}
			now := int64(time.Since(p.start))
			if gap := now - p.last.Swap(now); gap > p.worst.Load() {
				p.worst.Store(gap)
			}
		case <-p.stop:
			return
		}
	}
}

// late returns how far past its period the probe has gone between two wakes
// at the worst, counting the wait it is in now, or zero if it has never gone
// past it.
func (p *balsweepWakeProbe) late() time.Duration {
	gap := max(p.worst.Load(), int64(time.Since(p.start))-p.last.Load())
	return max(time.Duration(gap)-p.period, 0)
}

// close stops the probe and waits for its goroutine to end.
func (p *balsweepWakeProbe) close() {
	close(p.stop)
	<-p.done
}

// balsweepResidueTolerance is how far, in bytes per live entry, two stores of
// one configuration populated alike may read from each other through the
// footprint before the reading is taken to be charging one of them for
// something the other holds too. It is set below what charging one store
// alone for a key string both hold would read as, so that a reading in that
// error, which is the second draft's, fails.
//
// It is not zero because the reading has a floor of its own: the live heap
// of a process that is doing nothing moves between two forced collections,
// in either direction, by the runtime's own bookkeeping, and that movement
// does not grow with the store. So the test reads stores large enough that
// the floor is a fraction of a byte an entry and the tolerance stands well
// clear of it, and the cell's own residue, taken at the registered key
// count, carries the same floor in its last place.
const balsweepResidueTolerance = 3.0

// balsweepResidueTestKeys is how many keys the residue test populates, chosen
// so that the reading's floor, which is a fixed number of bytes, comes to a
// fraction of [balsweepResidueTolerance] an entry.
const balsweepResidueTestKeys = 16_384

// balsweepResidueAttempts is how many fresh stores the residue test reads
// before it takes a reading outside the tolerance to be the reading's fault.
//
// Beside its floor the reading has an occasional spike, of a whole object's
// worth in either direction, that is the runtime's and not the store's: a
// goroutine the runtime preempts asynchronously has its innermost frame
// scanned conservatively at the next collection, and a stale slice header in
// that frame, the population's or a render's, holds what it pointed at for
// one reading. A charge the reading makes systematically, as the second
// draft's was, is there on every attempt; a spike is there on one.
const balsweepResidueAttempts = 3

// balsweepReadingsAgree reads fresh stores through read until one reading
// satisfies within, up to [balsweepResidueAttempts] times, logging each, and
// reports whether one did.
func balsweepReadingsAgree(t *testing.T, name string, read func() balsweepResidue, within func(balsweepResidue) bool) bool {
	t.Helper()
	for attempt := range balsweepResidueAttempts {
		r := read()
		t.Logf("%s, attempt %d: churned %.1f, clean %.1f, residue %.2f bytes a live entry", name, attempt, r.churned, r.clean, r.residue)
		if within(r) {
			return true
		}
	}
	return false
}
