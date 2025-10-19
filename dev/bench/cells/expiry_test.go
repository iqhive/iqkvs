package cells

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/engines"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/memory"
)

// The expiry cells: B-MEM-02, which decides the clock (criterion 2), and
// B-MEM-03, which decides how an expired entry is reclaimed (criterion
// 14). Both are about time, and what makes them different from the ratio
// sweeps is that some of what they measure is not a per-operation cost at all:
// how long after a key's deadline the space it held is actually free is a
// wall-clock measurement of a background goroutine, and it is taken by
// watching rather than by timing an operation.
//
// Every cell here runs its setup under the harness's guard, so a setup that
// outgrows the budget fails the cell by name rather than running for minutes,
// and the cells that watch the wall clock are sized so that one execution of
// one of them, setup, loop and watch together, fits the cell budget; a test
// below holds the arithmetic. The keyspaces are what a pass at the registered
// size showed fits the guard, and that is the only evidence that counts: the
// smoke pass scales the keyspace by a hundredth and cannot see a setup that
// is over. Every package-level identifier starts with "expiry", because
// several agents add cells to this package and a bare name would be a
// collision waiting to happen.

// expiryClockOption is one clock a cell can build a store with.
type expiryClockOption struct {
	label      string
	resolution time.Duration
	// consulted says the read path reaches this clock. It is false for the
	// one cell whose store has never held a deadline, and true for every cell
	// that names a resolution: at a tenth and at all of the keys the populated
	// deadlines see to that, and at none of them the cell holds one deadline
	// and lets it go before timing, so that the resolution it names is one
	// the read actually pays for.
	consulted bool
}

// expiryClocks returns the clocks the clock cell sweeps: the precise clock,
// which is a clock read per operation, and the coarse clock at the store's
// default tick, which is a relaxed load of a word a ticker refreshes.
//
// Two and not more, because the decision is between those two and a coarser
// tick measures nothing the default does not. The coarse clock is one atomic
// load on a read whatever its resolution; the resolution sets how often the
// ticker refreshes that word and how far up a deadline is rounded, and
// neither reaches a read of a key whose deadline is an hour away. The two
// coarser ticks this sweep used to carry were ninety cells confirming that,
// which is a null the code fixes and not a measurement, and they are gone.
// The one coarse tick that remains is the store's default, so the row is the
// shipped configuration and not a control chosen for the purpose.
func expiryClocks() []expiryClockOption {
	resolutions := []time.Duration{harness.ExpiryClockPrecise, time.Millisecond}
	out := make([]expiryClockOption, 0, len(resolutions))
	for _, r := range resolutions {
		out = append(out, expiryClockOption{label: harness.ExpiryClockLabel(r), resolution: r, consulted: true})
	}
	return out
}

// expiryClockNamed returns the clock option with the given label, so that a
// cell which needs one particular clock asks for it by the name it will print
// rather than by its position in the sweep.
func expiryClockNamed(tb testing.TB, label string) expiryClockOption {
	tb.Helper()
	for _, c := range expiryClocks() {
		if c.label == label {
			return c
		}
	}
	tb.Fatalf("no clock in the sweep is called %q", label)
	return expiryClockOption{}
}

// expiryClockUnused is the clock cell's floor: a store with expiry enabled
// that has never held a deadline, whose reads never consult a clock at all.
// It is the one cell at no keys that names no resolution, for the reason
// [harness.ExpiryClockUnused] gives.
func expiryClockUnused() expiryClockOption {
	return expiryClockOption{label: harness.ExpiryClockUnused}
}

// expiryLongTTL is the deadline the clock cell writes. It is long enough that
// nothing expires while the cell runs, because the cell measures what a read
// pays to consult the clock and not what a miss costs.
const expiryLongTTL = time.Hour

// expiryClockKeys is the clock cell's keyspace, the smaller of the two the
// ratio sweeps use.
//
// It was the larger, on the argument that a batched population is cheap, and
// the argument was wrong: at the larger size the population outran the setup
// budget on nearly every engine, and the smoke pass, which scales the
// keyspace by a hundredth, could not see it. The guard sees it, and a
// keyspace that outgrows the guard fails every cell before it runs. This size
// is the one a pass at the registered size showed fits the guard on every
// engine, and its working set still leaves the first level of cache on the
// reference machine, which is what a read cell needs and all it needs.
const expiryClockKeys = 10_000

// expiryStoreEngines returns the engines of the map class that are stores of
// the memory package, which is every engine that has an expiry to measure.
//
// The two bare structures in that class are left out here and their names are
// logged, so a reader of a verbose run can see which engines a cell did not
// run rather than infer it. A "mem-" name that resolves to no kind is fatal,
// because that is a candidate the cells would otherwise measure nowhere.
func expiryStoreEngines(tb testing.TB) []harness.ExpiryEngine {
	tb.Helper()
	var out []harness.ExpiryEngine
	for _, f := range engines.OfClass(engines.ClassMap) {
		e, err := harness.ExpiryEngineOf(f.Name)
		if errors.As(err, new(*harness.ExpiryNotAStoreError)) {
			tb.Logf("%s is a bare structure with no expiry and is not measured here", f.Name)
			continue
		}
		if err != nil {
			tb.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// expiryClockCase is one cell of the clock sweep.
type expiryClockCase struct {
	params harness.ExpiryParams
	engine harness.ExpiryEngine
	clock  expiryClockOption
}

// expiryClockGrid returns every cell BenchmarkExpiryClock runs, so that the
// benchmark and the tests that check its names and count walk one list.
func expiryClockGrid(tb testing.TB) []expiryClockCase {
	tb.Helper()
	stores := expiryStoreEngines(tb)
	out := make([]expiryClockCase, 0, len(stores)*(3*len(expiryClocks())+1))
	for _, e := range stores {
		for _, pct := range []int{0, 10, 100} {
			clocks := expiryClocks()
			if pct == 0 {
				clocks = append([]expiryClockOption{expiryClockUnused()}, clocks...)
			}
			for _, c := range clocks {
				p := harness.ExpiryParams{
					Engine: e.Name, Keys: scaleKeys(expiryClockKeys), KeyLen: 16, ValueLen: 64,
					TTLKeysPercent: pct, Clock: c.label,
				}
				if pct > 0 {
					p.TTL = expiryLongTTL
				}
				out = append(out, expiryClockCase{params: p, engine: e, clock: c})
			}
		}
	}
	return out
}

// BenchmarkExpiryClock is B-MEM-02: what a read pays for the clock, per
// engine, per clock, with none, a tenth and all of the keys carrying a
// deadline.
//
// The row at no keys is in two parts. One cell, "unused", is a store that has
// never held a deadline: its reads pass the table a zero instant and consult
// no clock, and it is the floor for what the feature costs by existing. A
// store built with expiry switched off takes exactly that read path, so it is
// not a second cell. The other cells at no keys name a clock, and in each the
// store has held one deadline and let it go before timing, because a store
// that has ever held a deadline consults its clock on every read from then
// on: those cells are what the clock costs a read apart from any deadline
// check, which is the comparison criterion 2 is about. The rows at a
// tenth and at all of the keys then separate two of the design's
// candidates from each other: a store that consults the clock once it has
// ever held a deadline pays the same at a tenth as at all, and one that
// branches on the entry's own deadline first pays a tenth of it.
//
// Reads only, uniform over every key, and every read hits: nothing expires
// during the cell, so a read that misses is a defect the cell reports rather
// than a number it prints.
//
// Every store engine runs, the single-shard copy-on-write candidate included:
// the limit that skips it elsewhere is for population key by key, which
// clones the whole store per key, and this cell populates in atomic batches,
// which clone it once per batch.
func BenchmarkExpiryClock(b *testing.B) {
	for _, c := range expiryClockGrid(b) {
		b.Run(c.params.Name(), func(b *testing.B) { expiryClockCell(b, c) })
	}
}

// expiryClockCell runs one cell of BenchmarkExpiryClock.
func expiryClockCell(b *testing.B, c expiryClockCase) {
	ctx := context.Background()
	p := c.params
	withTTL := expiryEveryNth(p.TTLKeysPercent)

	var (
		s     *harness.ExpiryStore
		keys  []string
		value []byte
		trace harness.Trace
	)
	harness.Setup(b, func() {
		var err error
		s, err = harness.ExpiryStoreFor(harness.ExpiryStoreConfig{
			Engine:          c.engine,
			ExpectedEntries: p.Keys,
			Expiration:      memory.ExpirationConfig{ClockResolution: c.clock.resolution},
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { expiryClose(b, s) })
		keys = p.KeySet()
		value = p.Value()
		if err := s.Populate(ctx, keys, value, p.TTL, withTTL); err != nil {
			b.Fatal(err)
		}
		if c.clock.consulted && p.TTLKeysPercent == 0 {
			expiryPrime(b, s, p, value, c.clock)
		}
		expiryVerifyDeadlines(b, s, keys, withTTL, c.clock)
		expiryVerifyReads(b, s.Store, keys, value)
		trace = harness.NewTrace(harness.Uniform, p.Keys, 1<<16)
	})

	local, reads, found := 0, 0, 0
	i := 0
	b.ReportAllocs()
	for b.Loop() {
		v, ok, err := s.Store.Get(ctx, keys[trace.At(i)])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			local += len(v)
			found++
		}
		reads++
		i++
	}
	sink = local

	if found != reads {
		b.Errorf("%d of %d reads missed, and nothing in this cell expires", reads-found, reads)
	}
	b.ReportMetric(float64(found)/float64(max(reads, 1)), "found/op")
	expiryVerifyReads(b, s.Store, keys, value)
}

// expiryClose releases a cell's store once the cell is over.
func expiryClose(tb testing.TB, s *harness.ExpiryStore) {
	tb.Helper()
	if err := s.Close(); err != nil {
		tb.Error(err)
	}
}

// expiryPrime makes a store whose keys carry no deadline consult its clock on
// every read, by writing one key outside the set with a deadline and deleting
// it again.
//
// A store of the memory package begins consulting its clock on the first
// write that carries a deadline and never stops, whatever later becomes of
// that entry; that is the store's own documented behaviour, and it is what
// makes a resolution at no keys a resolution the read pays for. The deadline
// is checked while it is held, at the precision the cell claims, so a cell
// whose clock knob did not take fails here rather than printing a number under
// the wrong name.
func expiryPrime(b *testing.B, s *harness.ExpiryStore, p harness.ExpiryParams, value []byte, c expiryClockOption) {
	b.Helper()
	ctx := context.Background()
	key := harness.MakeKey(p.Keys, p.KeyLen)
	if err := s.TTL.SetTTL(ctx, key, value, expiryLongTTL); err != nil {
		b.Fatal(err)
	}
	info, err := s.Expiration.Expiration(ctx, key)
	if err != nil {
		b.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		b.Fatalf("the priming key was written with a deadline and reports state %v", info.State)
	}
	if want := max(c.resolution, 0); info.Precision != want {
		b.Fatalf("the priming key reports a clock precision of %v and the cell claims %v", info.Precision, want)
	}
	if err := s.Store.Delete(ctx, key); err != nil {
		b.Fatal(err)
	}
	if _, ok, err := s.Store.Get(ctx, key); err != nil || ok {
		b.Fatalf("the priming key is still readable after its delete (found %v, error %v)", ok, err)
	}
}

// expiryEveryNth returns which key indices carry a deadline for a percentage
// of keys: none, every tenth, or all. Only those three are asked for, and
// anything in between would be a percentage the name could not render
// exactly.
func expiryEveryNth(pct int) func(i int) bool {
	switch {
	case pct <= 0:
		return func(int) bool { return false }
	case pct >= 100:
		return func(int) bool { return true }
	default:
		n := 100 / pct
		return func(i int) bool { return i%n == 0 }
	}
}

// expiryVerifyDeadlines checks a sample of keys against what the cell name
// claims: a key written with a deadline reports one at the clock's own
// precision, and a key written without reports none.
//
// It is what catches a cell whose clock knob did not take. A store that was
// asked for a precise clock and built a coarse one would report a precision
// of a millisecond here and fail, rather than printing a number under the
// wrong name.
func expiryVerifyDeadlines(tb testing.TB, s *harness.ExpiryStore, keys []string, withTTL func(int) bool, c expiryClockOption) {
	tb.Helper()
	ctx := context.Background()
	want := max(c.resolution, 0)
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		info, err := s.Expiration.Expiration(ctx, keys[i])
		if err != nil {
			tb.Fatal(err)
		}
		switch {
		case withTTL(i) && info.State != iqkvs.ExpirationScheduled:
			tb.Fatalf("key %d was written with a deadline and reports state %v", i, info.State)
		case withTTL(i) && info.Precision != want:
			tb.Fatalf("key %d reports a clock precision of %v and the cell claims %v", i, info.Precision, want)
		case !withTTL(i) && info.State != iqkvs.ExpirationPersistent:
			tb.Fatalf("key %d was written without a deadline and reports state %v", i, info.State)
		}
	}
}

// expiryVerifyReads samples the store the way verify does for an engine, so a
// store that returns the wrong shape fails here rather than producing a
// remarkable number.
func expiryVerifyReads(tb testing.TB, store iqkvs.Store, keys []string, value []byte) {
	tb.Helper()
	ctx := context.Background()
	for i := 0; i < len(keys); i += max(len(keys)/16, 1) {
		v, ok, err := store.Get(ctx, keys[i])
		if err != nil {
			tb.Fatal(err)
		}
		if err := harness.Verify(value, v, ok); err != nil {
			tb.Fatalf("key %d: %v", i, err)
		}
	}
}

// expirySweeperEngines returns the engines the sweeper cell runs.
//
// The two shipped front ends and not the fourteen candidates, because a
// reclamation strategy lives in the front end and what differs between the
// tables is how a shard gives an entry back: a copy-on-write shard clones to
// reclaim where a striped one removes in place. Those are the two paths, and
// each of the shipped engines is one of them. The candidates would multiply
// the cells by seven for a comparison the decision does not turn on.
func expirySweeperEngines(tb testing.TB) []harness.ExpiryEngine {
	tb.Helper()
	out := make([]harness.ExpiryEngine, 0, 2)
	for _, name := range []string{"balanced", "readmostly"} {
		e, err := harness.ExpiryEngineOf(name)
		if err != nil {
			tb.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// The sweeper cell's fixed configuration. The keyspace, the shard count, the
// pass interval and the budget together fix how long the cell has to watch,
// and [expirySweeperWindow] is the arithmetic; see BenchmarkExpirySweeper for
// why each is what it is.
const (
	// expirySweeperKeys is the keyspace. Ten thousand rather than the
	// design's million, because the cell budget bounds one execution
	// at three seconds and the watch has to hold the slowest strategy's
	// coverage of the store: two passes at this size, and over a hundred at
	// a million.
	expirySweeperKeys = 10_000
	// expirySweeperShards is the store's shard count, set rather than left
	// to the default because the watch is derived from it.
	expirySweeperShards = 64
	// expirySweeperTTL is the deadline every key carries, from the
	// design.
	expirySweeperTTL = time.Second
	// expirySweepInterval is the pass interval, and it is what fixes the
	// phase of the shard walk's ticker against the sample's deadline. The
	// sample is the first deadline the store holds, and the first deadline is
	// what starts the ticker, so the deadline falls the time to live after
	// the ticker started; an interval that divides the time to live with half
	// an interval left over puts the deadline halfway between two passes. The
	// walk's lag is then half an interval by construction, plus what the pass
	// and its scheduling cost, where it used to be one draw from anywhere in
	// the interval that the cell neither controlled nor reported. A test
	// holds the arithmetic. It is also short enough that the passes the
	// slowest strategy needs fit inside the watch; expirySweepBudget is the
	// store's default.
	expirySweepInterval = 400 * time.Millisecond
	expirySweepBudget   = 128
	// expiryLagSample is how many keys are left to expire so that their
	// reclamation can be watched. It is a sample rather than the whole store
	// because ten thousand keys expiring at once is a burst the budget
	// throttles, and what the cell asks is how long the space of an expired
	// key is held while the rest of the store is being refreshed around it.
	expiryLagSample = 256
	// expiryLatencyEvery is how often a refresh write is timed individually:
	// one in this many. Timing every write would add two clock reads to an
	// operation that costs a few hundred nanoseconds, so the tail is taken
	// from a sample and the sample size is reported.
	expiryLatencyEvery = 16
	// expiryLatencyRing is how many timed writes the tail is computed over.
	expiryLatencyRing = 1 << 18
	// expiryObserverPoll is how often the observer reads the physical entry
	// count, and so the resolution of every lag the cell reports.
	expiryObserverPoll = 2 * time.Millisecond
	// expirySweeperMargin is what the cell budget has to leave over for the
	// resource readings and the report once the watch closes, which the fit
	// test charges beside the setup budget, the deadline and the watch.
	expirySweeperMargin = 100 * time.Millisecond
)

// expirySweeperCase is one cell of the sweeper sweep.
type expirySweeperCase struct {
	params  harness.ExpiryParams
	engine  harness.ExpiryEngine
	sweeper string
}

// expirySweeperParams builds the parameters of one sweeper cell at a given
// keyspace, so that the grid and the test that checks the cell fits its budget
// describe one configuration.
//
// Every strategy's name carries the interval and the budget, the one that
// reclaims nothing included. "lazy" never reads either: it starts no
// goroutine to run a pass at the interval and files nothing a budget could
// bound. They are in its name because they are the suite's constants, the
// same on every row, and a row that dropped them would not pair with the
// rows it is the floor for; the cell says so again under -v when it runs
// that strategy. That strategy is also only the on-access half of the
// record's lazy candidate, and the registration says which half it is not.
func expirySweeperParams(engine, sweeper string, keys int) harness.ExpiryParams {
	return harness.ExpiryParams{
		Engine: engine, Keys: keys, KeyLen: 16, ValueLen: 64, Shards: expirySweeperShards,
		TTLKeysPercent: 100, TTL: expirySweeperTTL, Sweeper: harness.ExpirySweeperLabel(sweeper),
		SweepInterval: expirySweepInterval, SweepBudget: expirySweepBudget,
	}
}

// expirySweeperGrid returns every cell BenchmarkExpirySweeper runs.
func expirySweeperGrid(tb testing.TB) []expirySweeperCase {
	tb.Helper()
	stores := expirySweeperEngines(tb)
	out := make([]expirySweeperCase, 0, len(stores)*len(harness.ExpirySweepers()))
	for _, e := range stores {
		for _, sw := range harness.ExpirySweepers() {
			out = append(out, expirySweeperCase{
				params:  expirySweeperParams(e.Name, sw, scaleKeys(expirySweeperKeys)),
				engine:  e,
				sweeper: sw,
			})
		}
	}
	return out
}

// expirySweeperWindow returns how many passes the slowest strategy needs to
// cover the store, and how long past the sample's deadline the cell watches
// for its reclamation.
//
// The strategy that walks its own list examines a budget of entries per shard
// per pass, so it reaches every entry once in as many passes as a shard holds
// budgets of entries, and the shard walk that is the control reclaims within
// one pass. The watch is that many passes at the pass interval, and half an
// interval more, because a pass timer that fired just before the deadline
// fires again a whole interval later and a loaded machine can hold the
// goroutine past that. A strategy that knows its deadlines reclaims well
// inside the first interval, and one that reclaims nothing in the background
// lets the whole watch elapse; both are what the cell reports, as a lag or as
// a fraction reclaimed of zero.
func expirySweeperWindow(p harness.ExpiryParams) (passes int, window time.Duration) {
	perShard := (p.Keys + p.Shards - 1) / p.Shards
	passes = max((perShard+p.SweepBudget-1)/p.SweepBudget, 1)
	window = time.Duration(passes)*p.SweepInterval + p.SweepInterval/2
	return passes, window
}

// expirySweeperPhase returns how far past a pass of the shard walk's fixed
// ticker the sample's deadline falls, which is the part of the walk's lag the
// cell fixes by construction; see expirySweepInterval.
func expirySweeperPhase(p harness.ExpiryParams) time.Duration {
	return p.TTL % p.SweepInterval
}

// BenchmarkExpirySweeper is B-MEM-03: ten thousand keys at a one second
// deadline under continuous refresh, for each reclamation strategy and the
// shard walk that is its control.
//
// One goroutine refreshes every key in turn, over and over, so every key is
// rewritten well inside its deadline and the strategy is told a new deadline
// for it every time. That is the write side of the trade: filing a deadline
// costs the write something, and the mean, the sampled tail and the
// allocations of a refresh are what it costs. It is one goroutine and nothing
// contends with it for a shard, so the tail is the tail of an uncontended
// write and says nothing about what a writer pays while a pass holds its
// shard; the registration records that under what is not measured.
//
// A sample of the keys is never refreshed. They expire one second after they
// are written, and an observer watching the store's physical entry count
// records when the space they held was given back. That is reclamation lag,
// and it is the measurement criterion 14 has been waiting for: how long
// after a deadline the memory is actually free, under the strategy that
// decides it. It is a sampled measurement, taken at the observer's poll
// interval over the sample's size, and both are reported beside it.
//
// The sample is written first, before the rest of the store, and that order
// is what makes the shard walk's lag a number rather than a draw. The walk
// runs on a fixed ticker that starts at the first deadline the store holds,
// so writing the sample first makes the sample's own write the ticker's
// start, and the deadline then falls the time to live after it whatever the
// population goes on to cost; the interval is chosen so that the deadline
// falls halfway between two passes, which the cell reports as the tick phase.
// The walk's lag is that phase plus what the pass and its scheduling cost. A
// strategy that knows its deadlines wakes for the earliest one it holds and
// is not bound by the phase, and the one that walks its own list reaches the
// sample when its cursor does, which the same order fixes too: the sample
// heads every shard's list. Every other key's deadline is later than the
// sample's and is pushed later still by the refresh before it falls due, so
// what the observer sees leave the count is the sample, and the fraction of
// the refreshed keys still live at the end says whether anything else went.
//
// The watch is sized from the configuration rather than fixed, by
// [expirySweeperWindow], so that the strategy the decision defaults to, which
// walks its own list a budget of entries per shard per pass, is given the
// passes it needs to reach the sample and its lag is a number rather than an
// absence. That is also why the keyspace is ten thousand and not the
// design's million: one execution of one cell has three seconds, the
// deadline is one of them, and the watch has to hold the slowest strategy's
// coverage of the store, which at a million keys would be minutes. The store
// is populated in atomic batches and the setup runs under the guard, so a
// keyspace that outgrew the setup budget would fail the cell rather than run.
//
// The refresh keeps going, untimed, until the sample is reclaimed or the
// watch closes, so that the store is under the same load while the
// reclamation is watched as it was while the writes were timed.
//
// Processor time is the runtime's own estimate over the timed loop and the
// watch together, as processors kept busy: the refresh goroutine is one of
// them, and what is above one is the sweeper, the observer and the collector.
// Memory is the heap in use after a forced collection, per key, with the
// store loaded and again at the end, so that a strategy that grows with every
// refresh shows as growth rather than hiding in a total.
//
// An engine whose refresh cannot keep up lets keys expire that the cell meant
// to keep, and the cell reports the fraction of the refreshed keys still live
// at the end so that the reader can see when that happened rather than being
// handed a lag that measured a flood.
func BenchmarkExpirySweeper(b *testing.B) {
	for _, c := range expirySweeperGrid(b) {
		b.Run(c.params.Name(), func(b *testing.B) { expirySweeperCell(b, c) })
	}
}

// expirySweeperCell runs one cell of BenchmarkExpirySweeper.
func expirySweeperCell(b *testing.B, c expirySweeperCase) {
	began := time.Now()
	ctx := context.Background()
	p := c.params
	passes, window := expirySweeperWindow(p)

	var (
		s                   *harness.ExpiryStore
		keys                []string
		values              [][]byte
		order, sample       []int
		lat                 *harness.ExpiryLatencies
		observer            *harness.ExpiryObserver
		deadline            time.Time
		entries0            int64
		base, loaded, start harness.ExpiryResources
	)
	harness.Setup(b, func() {
		keys = p.KeySet()
		values = p.Values()
		value := values[0]

		// The keys left to expire, and the order the rest are refreshed in.
		// Both are built before the baseline reading so that the cell's own
		// buffers are not counted as the store's memory. The stride is at
		// least two so that a smoke run's hundred keys still leave some to
		// refresh.
		stride := max(p.Keys/expiryLagSample, 2)
		for i := range p.Keys {
			switch i % stride {
			case 0:
				sample = append(sample, i)
			default:
				order = append(order, i)
			}
		}
		// The keys the population writes, which is every key but the
		// sample's, in a list of their own so that the population is one
		// batched write over exactly those.
		rest := make([]string, 0, len(order))
		for _, i := range order {
			rest = append(rest, keys[i])
		}
		lat = harness.ExpiryLatencyRing(expiryLatencyRing)

		base = harness.ExpiryResourcesNow()
		var err error
		s, err = harness.ExpiryStoreFor(harness.ExpiryStoreConfig{
			Engine:          c.engine,
			ExpectedEntries: p.Keys,
			Shards:          p.Shards,
			Expiration: memory.ExpirationConfig{
				Sweeper:       c.sweeper,
				SweepInterval: p.SweepInterval,
				SweepBudget:   p.SweepBudget,
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { expiryClose(b, s) })

		// The sample first, one key at a time. Its first write is the first
		// deadline the store holds, which is what starts the store's ticker,
		// so the ticker's phase against the sample's deadline is the time to
		// live and not whatever the population happens to take; see
		// expirySweepInterval. One at a time rather than in a batch so that
		// the deadlines are the sample's own writes and nothing else.
		for _, i := range sample {
			if err := s.TTL.SetTTL(ctx, keys[i], value, p.TTL); err != nil {
				b.Fatal(err)
			}
		}
		for _, i := range sample {
			info, err := s.Expiration.Expiration(ctx, keys[i])
			if err != nil {
				b.Fatal(err)
			}
			if info.State != iqkvs.ExpirationScheduled {
				b.Fatalf("sample key %d was written with a deadline and reports state %v", i, info.State)
			}
			if info.ExpiresAt.After(deadline) {
				deadline = info.ExpiresAt
			}
		}
		if err := s.Populate(ctx, rest, value, p.TTL, func(int) bool { return true }); err != nil {
			b.Fatal(err)
		}
		expiryVerifyReads(b, s.Store, keys, value)
		loaded = harness.ExpiryResourcesNow()

		entries0 = s.Stats().Entries
		if entries0 != int64(p.Keys) {
			b.Fatalf("the store holds %d entries and the cell wrote %d", entries0, p.Keys)
		}
		target := entries0 - int64(len(sample))
		observer = harness.ExpiryObserve(expiryObserverPoll,
			func() int64 { return s.Stats().Entries },
			func(v int64) bool { return v <= target })
		b.Cleanup(observer.Stop)
		start = harness.ExpiryResourcesNow()
	})
	if c.sweeper == "lazy" {
		b.Logf("%s reclaims nothing of its own accord, so the interval and the budget its name carries never reach it; they are the suite's constants", p.Name())
	}

	refresh := func(i, n int) {
		k := keys[order[i]]
		v := values[n%len(values)]
		if n%expiryLatencyEvery == 0 {
			t := time.Now()
			err := s.TTL.SetTTL(ctx, k, v, p.TTL)
			lat.Add(int64(time.Since(t)))
			if err != nil {
				b.Fatal(err)
			}
			return
		}
		if err := s.TTL.SetTTL(ctx, k, v, p.TTL); err != nil {
			b.Fatal(err)
		}
	}
	writes, i := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		refresh(i, writes)
		writes++
		i++
		if i == len(order) {
			i = 0
		}
	}
	timed := writes

	// Keep refreshing, untimed, until the sample has been reclaimed or the
	// watch closes.
	limit := deadline.Add(window)
	for !observer.Done() && time.Now().Before(limit) {
		for range 256 {
			refresh(i, writes)
			writes++
			i++
			if i == len(order) {
				i = 0
			}
		}
	}
	observer.Stop()
	end := harness.ExpiryResourcesNow()

	expiryReportSweeper(b, s, p, expirySweeperResult{
		keys: keys, order: order, sample: sample,
		deadline: deadline, entries0: entries0, observer: observer, lat: lat,
		base: base, loaded: loaded, start: start, end: end,
		passes: passes, window: window, timed: timed, writes: writes,
	})
	// This is the one family whose execution is bound by the wall clock and
	// not by the loop, so its whole time is reported where the guard reports
	// the setup's: it is the number the cell budget bounds, and a results
	// file should show it without anybody adding up the parts.
	b.ReportMetric(float64(time.Since(began))/float64(time.Millisecond), "cell-ms")
}

// expirySweeperResult is everything the sweeper cell hands to its reporter.
type expirySweeperResult struct {
	keys     []string
	order    []int
	sample   []int
	deadline time.Time
	entries0 int64
	observer *harness.ExpiryObserver
	lat      *harness.ExpiryLatencies

	base, loaded, start, end harness.ExpiryResources
	passes                   int
	window                   time.Duration
	timed, writes            int
}

// expiryReportSweeper turns the sweeper cell's observations into metrics and
// checks what the cell claims.
func expiryReportSweeper(b *testing.B, s *harness.ExpiryStore, p harness.ExpiryParams, r expirySweeperResult) {
	b.Helper()
	ctx := context.Background()

	// The sample must have expired, whatever reclaimed it or did not: an
	// expired entry is invisible from the moment it expires, so a sample key
	// still visible is a deadline that did not take.
	for _, i := range r.sample {
		info, err := s.Expiration.Expiration(ctx, r.keys[i])
		if err != nil {
			b.Fatal(err)
		}
		if info.State != iqkvs.ExpirationMissing {
			b.Fatalf("sample key %d is past its deadline and reports state %v", i, info.State)
		}
	}

	// The refreshed keys should still be there. A fraction below one is not a
	// defect of the cell but of the engine's ability to keep up, and it is
	// reported so the lag beside it can be read in that light.
	live := 0
	checked := 0
	for j := 0; j < len(r.order); j += max(len(r.order)/64, 1) {
		_, ok, err := s.Store.Get(ctx, r.keys[r.order[j]])
		if err != nil {
			b.Fatal(err)
		}
		if ok {
			live++
		}
		checked++
	}
	b.ReportMetric(float64(live)/float64(max(checked, 1)), "live-frac")

	sampleN := int64(len(r.sample))
	last := r.observer.Last().Value
	reclaimed := r.entries0 - last
	b.ReportMetric(float64(sampleN), "sample")
	b.ReportMetric(float64(reclaimed)/float64(sampleN), "reclaimed-frac")
	b.ReportMetric(float64(r.observer.Poll())/float64(time.Millisecond), "poll-ms")
	b.ReportMetric(float64(r.passes), "cover-passes")
	b.ReportMetric(float64(r.window)/float64(time.Millisecond), "window-ms")
	// The part of the shard walk's lag the cell fixed rather than measured:
	// how far past a pass of its fixed ticker the deadline was placed. It is
	// a constant of the configuration, reported so that a lag in the same
	// row can be read against it without consulting the source.
	b.ReportMetric(float64(expirySweeperPhase(p))/float64(time.Millisecond), "tick-phase-ms")
	lagAt := func(name string, freed int64) {
		at, ok := r.observer.FirstAt(func(v int64) bool { return r.entries0-v >= freed })
		if !ok {
			return
		}
		// The sample's deadlines span the time it took to write them, and the
		// latest is the one used, so the first of them can go a moment before
		// it; that reads as no lag rather than a negative one.
		lag := max(at.Sub(r.deadline), 0)
		b.ReportMetric(float64(lag)/float64(time.Millisecond), name)
	}
	lagAt("lag-first-ms", 1)
	lagAt("lag-half-ms", (sampleN+1)/2)
	lagAt("lag-all-ms", sampleN)

	ps := r.lat.Percentiles(50, 99, 99.9)
	b.ReportMetric(float64(ps[0]), "p50-ns")
	b.ReportMetric(float64(ps[1]), "p99-ns")
	b.ReportMetric(float64(ps[2]), "p999-ns")
	b.ReportMetric(float64(r.lat.Kept()), "lat-samples")

	user, gc := r.end.CoresSince(r.start)
	b.ReportMetric(user, "cpu-user")
	b.ReportMetric(gc, "cpu-gc")
	n := float64(p.Keys)
	b.ReportMetric(float64(int64(r.loaded.HeapInuse)-int64(r.base.HeapInuse))/n, "heap-B/entry")
	b.ReportMetric(float64(int64(r.end.HeapInuse)-int64(r.loaded.HeapInuse))/n, "heap-growth-B/entry")
	if rss, ok := harness.ExpiryResidentBytes(); ok {
		b.ReportMetric(float64(rss)/(1<<20), "rss-MB")
	}
	b.ReportMetric(float64(r.writes), "refreshes")
	b.Logf("%d timed refreshes of %d keys; %d in all; %d entries at the start and %d at the end; watched %v past the deadline at most",
		r.timed, len(r.order), r.writes, r.entries0, last, r.window)
}

// expiryRefusalKeys is the refusal cell's keyspace and its bound: the store is
// populated exactly to it, so that every write in the loop finds it full.
//
// It was ten times this, and at that size the population outran the setup
// budget on the balanced table, which the smoke pass at a hundredth of the
// keyspace could not see; this size is what a pass at the registered size
// showed fits the guard. The size reaches the measurement in one place. A
// refusal that finds nothing due answers a comparison per shard whatever the
// shards hold, and a strategy that names its keys reclaims one key however
// many it holds, but the shard walk finds the entry a refusal reclaims by
// walking the shard, and the shard is the keyspace over
// [expiryRefusalShards]. Both are in the name.
const expiryRefusalKeys = 10_000

// expiryRefusalShards is the refusal cell's shard count, set rather than left
// to the store's default for the reason [expiryRefusalKeys] gives: the walk
// that finds the entry a refusal reclaims is a walk of one shard, so the
// shard's size is part of what that arm measures, and a size that is part of
// a measurement is carried in the name. It is the sweeper cell's count, so
// that a shard holds the same number of keys in both families and a reader
// can set the two against each other.
const expiryRefusalShards = expirySweeperShards

// expiryRefusalBudget is the sweep budget of the arm in which the entries
// come due, and it is one so that every write is the write the arm is named
// for.
//
// A refused write reclaims up to the budget from the shard it is aimed at and
// is then admitted, and the writes behind it are admitted into the room it
// made until that is used up. At the store's default budget that is one
// reclaiming write in well over a hundred, and the mean of the arm was the
// admitted writes, which the ratio suites already price. At a budget of one
// every write finds the store full and asks the strategy for the one entry it
// needs, so the number is the refusal and nothing else, and the cell asserts
// from the inside that every write it admitted reclaimed exactly one entry.
//
// What the strategies do with a budget of one is not the same thing, and the
// arm reports the difference rather than hiding it. For the shard walk, the
// heap and the wheel the budget bounds what a look removes, and a look that
// has anything due to find finds it: the walk examines the whole shard
// whatever the budget, and the other two hold their deadlines in order. For
// the strategy that walks its own list the budget bounds what a look examines,
// one entry from its cursor, and a removal moves the newest entry in the list,
// which is never due, into the slot the cursor is on; so its look finds due
// and not-due entries turn about, and a write whose look finds nothing in any
// shard is refused with room in the store. That is a few writes per pass, and
// it is what that strategy costs on a refusal at this budget, so the arm
// reports it as refused/op and a test holds it to that strategy alone.
//
// What the number is not is the store's cost at its default budget: there the
// shard walk finds a budget's worth in one walk and spreads the walk over
// them, where a strategy that names its keys pays per key either way, so the
// default amortises the walk and not the strategies. This arm prices the
// refusal per entry it asks for, and says so.
const expiryRefusalBudget = 1

// expiryRefusalCase is one cell of the refusal sweep.
type expiryRefusalCase struct {
	params  harness.ExpiryParams
	engine  harness.ExpiryEngine
	sweeper string
	clock   expiryClockOption
}

// expiryRefusalRow is one row of the refusal cell's grid: which arm, the
// clock's era, the clock and the strategy.
type expiryRefusalRow struct {
	due, era string
	clock    expiryClockOption
	sweeper  string
}

// expiryRefusalSweepers returns the strategies the refusal cell runs, which
// are the ones that differ from one another on a refusal; see
// [harness.ExpiryRefusalSweepers] for how that is decided and a test below
// for the fact it rests on. The strategy that reclaims nothing of its own
// accord is told nothing and can name nothing, so on a refusal the store walks
// the shard for it exactly as it does with no strategy named, and a row for
// it would be the shard walk's row under a second name.
func expiryRefusalSweepers(tb testing.TB) []string {
	tb.Helper()
	out, err := harness.ExpiryRefusalSweepers()
	if err != nil {
		tb.Fatal(err)
	}
	return out
}

// expiryRefusalRows returns the rows BenchmarkExpiryRefusal runs.
//
// It is a list rather than a product of its axes, because most of the product
// measures nothing: each axis reaches the code on some rows and not on
// others, and a row on which an axis does not reach the code is another row's
// measurement printed under a second name. Each group below says which axes
// reach it and why the others are held where they are.
func expiryRefusalRows(tb testing.TB) []expiryRefusalRow {
	tb.Helper()
	precise := expiryClockNamed(tb, harness.ExpiryClockLabel(harness.ExpiryClockPrecise))
	coarse := expiryClockNamed(tb, harness.ExpiryClockLabel(time.Millisecond))
	sweepers := expiryRefusalSweepers(tb)
	rows := make([]expiryRefusalRow, 0, 2+2*len(sweepers))

	// The gated refusal. Nothing is ever due, the first look over the shards
	// finds that and closes the gate, and every refusal behind it is spared
	// its look for as long as the gate holds. The clock decides how long that
	// is, one tick on the coarse clock and until the earliest deadline the
	// look saw on the precise one, so both clocks run; and the cell's clock
	// runs with the wall clock so that the tick passes, because a clock that
	// stood still held the coarse gate for the whole cell exactly as the
	// precise gate is held, and printed one measurement under both names.
	// The coarse row is therefore the refusal plus a look per tick of wall
	// time, and it reports the ticks the loop spanned; the precise row is the
	// refusal and no look at all, and it holds the clock's advance under the
	// deadline the gate is at. The strategy is consulted only by the look,
	// once a tick at most, which is not a share of a refusal a table can
	// print, so these rows run the shard walk alone.
	for _, c := range []expiryClockOption{coarse, precise} {
		rows = append(rows, expiryRefusalRow{due: "never", era: "now", clock: c})
	}
	// The ungated refusal. A clock before the epoch leaves the store no gate,
	// because the instant a look would write down cannot be told from a
	// look's mark, and that is so on either clock; every refusal looks, and
	// the look is one answer per shard from the strategy. That is the row the
	// strategies differ on, and it runs on the store's default clock, since
	// the precise clock would change the look's clock read and nothing about
	// the look.
	for _, sw := range sweepers {
		rows = append(rows, expiryRefusalRow{due: "never", era: "1900", clock: coarse, sweeper: sw})
	}
	// The refusal that reclaims. Every write finds the store full and asks
	// the strategy for the one entry it needs, and a write that is given one
	// reclaims exactly it and is admitted, so the strategy is on every write
	// and the gate is on none: a look that gave something back closes no
	// gate, and a look that found nothing on this arm closes it at a deadline
	// already past, which is why the era, which reaches the code only through
	// the gate, is held at the one every real clock has.
	// It runs on the precise clock, which sees the step of the cell's clock
	// that makes a pass's entries due the instant it is made; the coarse
	// clock sees it a tick later, and the writes made in that tick find
	// nothing due and are refused, which is the never-due arm's measurement
	// inside this one's. The clock's own cost on a write is the clock suite's
	// measurement and is not this arm's.
	for _, sw := range sweepers {
		rows = append(rows, expiryRefusalRow{due: "perpass", era: "now", clock: precise, sweeper: sw})
	}
	return rows
}

// expiryRefusalCaseFor builds the cell for one row at a keyspace.
//
// The entries of the arm in which nothing comes due carry a deadline an hour
// away, and those of the arm in which every write reclaims carry the sweeper
// cell's one second, which the cell's own clock is stepped past. The
// background pass is set an hour apart so that nothing but the write path
// reclaims, and the balanced engine alone, because the bound and the escape
// from it are the front end's and the plan's own measurement was taken there.
func expiryRefusalCaseFor(tb testing.TB, r expiryRefusalRow, keys int) expiryRefusalCase {
	tb.Helper()
	e, err := harness.ExpiryEngineOf("balanced")
	if err != nil {
		tb.Fatal(err)
	}
	p := harness.ExpiryParams{
		Engine: e.Name, Keys: keys, KeyLen: 16, ValueLen: 64, Shards: expiryRefusalShards,
		TTLKeysPercent: 100, TTL: expiryLongTTL, Clock: r.clock.label, Sweeper: harness.ExpirySweeperLabel(r.sweeper),
		SweepInterval: time.Hour, Era: r.era, Bound: keys, Due: r.due,
	}
	if r.due == "perpass" {
		p.TTL = expirySweeperTTL
		p.SweepBudget = expiryRefusalBudget
	}
	return expiryRefusalCase{params: p, engine: e, sweeper: r.sweeper, clock: r.clock}
}

// expiryRefusalGrid returns every cell BenchmarkExpiryRefusal runs.
func expiryRefusalGrid(tb testing.TB) []expiryRefusalCase {
	tb.Helper()
	rows := expiryRefusalRows(tb)
	out := make([]expiryRefusalCase, 0, len(rows))
	for _, r := range rows {
		out = append(out, expiryRefusalCaseFor(tb, r, scaleKeys(expiryRefusalKeys)))
	}
	return out
}

// BenchmarkExpiryRefusal is the rest of B-MEM-03: what a bounded store pays on
// the write it has no room for, which is the second place a reclamation
// strategy is paid for.
//
// A store at its bound gives back whatever has expired before it refuses a
// write, and how it finds out whether anything has is the strategy's doing: one
// that was told the deadlines answers from what it holds, and the walk asks
// each shard for its earliest. A look that found nothing due closes a gate
// that spares the refusals behind it, and the plan records that a store whose
// clock reads an instant before the epoch cannot keep that gate, so the era of
// the clock is an axis here and not a footnote. The clock is the cell's own,
// so that the era can be chosen and so that entries come due when the cell
// says rather than when the wall clock does; it runs at the wall clock's rate
// from the era it was given, because the gate on the coarse clock holds for
// one tick of wall time and a clock that stood still held it for the whole
// cell; see [harness.ExpiryClock].
//
// Two arms, and [expiryRefusalRows] says which rows each runs and why. With
// nothing ever due, every write is refused and the cell prices the refusal
// alone: the gate, or the look it replaces. With the entries due once per
// pass, the clock is stepped past the populated entries' deadline before the
// loop and again each time the writer has been round the bound, so from the
// very first write the entries of the previous pass are due while the current
// one runs; every write finds the store full and asks the strategy for the one
// entry it needs, from the shard it is aimed at or the next shard that offers
// one, and a write that is given an entry reclaims exactly it and is admitted,
// which is what a budget of one makes of it; see expiryRefusalBudget. That arm
// asserts from the inside that every admitted write reclaimed exactly one
// entry and that the store is exactly full when the loop is over, so a number
// printed under its name is the refusal and never a plain admission, and it
// reports the writes whose look was given nothing as refused/op, which for
// one strategy is a few per pass and for the others none. The step before
// the loop is what makes the arm independent of how long the loop runs:
// without it the first pass is pure refusal, and a loop too short to finish
// that pass reports the never-due arm's measurement under the churn arm's
// name. The pass boundary itself, where the clock is stepped inside the loop,
// is past the reach of any smoke pass, so a test drives the same writer
// through whole passes at a keyspace a test can afford.
func BenchmarkExpiryRefusal(b *testing.B) {
	for _, c := range expiryRefusalGrid(b) {
		b.Run(c.params.Name(), func(b *testing.B) { expiryRefusalCell(b, c) })
	}
}

// expiryRefusalCell runs one cell of BenchmarkExpiryRefusal.
func expiryRefusalCell(b *testing.B, c expiryRefusalCase) {
	ctx := context.Background()
	var w *expiryRefusalWriter
	harness.Setup(b, func() { w = expiryRefusalSetup(b, c) })

	before := w.s.Stats()
	from := w.clock.Now()
	b.ReportAllocs()
	for b.Loop() {
		if err := w.write(ctx); err != nil {
			b.Fatal(err)
		}
	}
	advance := w.clock.Now().Sub(from)
	after := w.s.Stats()

	expiryRefusalCheck(b, c, w, before, after)
	ops := float64(max(w.admitted+w.refused, 1))
	reclaimed := after.SweepReclaimed - before.SweepReclaimed
	b.ReportMetric(float64(w.refused)/ops, "refused/op")
	b.ReportMetric(float64(w.admitted)/ops, "admitted/op")
	b.ReportMetric(float64(reclaimed)/ops, "reclaimed/op")
	if c.params.Due == "never" && c.params.Era == "now" {
		expiryReportGate(b, c, advance)
	}
	b.Logf("%d refused, %d admitted, %d reclaimed, %d entries at the end",
		w.refused, w.admitted, reclaimed, after.Entries)
}

// expiryReportGate reports what the gated rows need beside their number: how
// far the store's clock moved while the loop ran, which is what decides how
// often the gate lifted.
//
// The store keeps no count of its looks, and says why: a bounded store under
// pressure refuses continuously, and a counter that took a look for a pass
// came to count refusals. So the cell reports the thing the looks follow from
// instead. On the coarse clock the gate holds for one tick and lifts on the
// next, so the ticks the loop spanned are the looks it paid for, at most one
// each; on the precise clock the gate is at the earliest deadline the first
// look saw, an hour away, and the cell holds the clock's advance under that
// deadline, because a loop that outran it would have looked again under a
// name that promises it did not.
func expiryReportGate(b *testing.B, c expiryRefusalCase, advance time.Duration) {
	b.Helper()
	b.ReportMetric(float64(advance)/float64(time.Millisecond), "clock-ms")
	if c.clock.resolution > 0 {
		ticks := advance / c.clock.resolution
		b.ReportMetric(float64(ticks), "gate-ticks")
		b.Logf("the store's clock moved %v over the loop, %d ticks at %v, so the gate lifted and a look was paid for at most %d times",
			advance, ticks, c.clock.resolution, ticks)
		return
	}
	if advance >= c.params.TTL {
		b.Fatalf("the store's clock moved %v over the loop, past the %v deadline the gate is at, so the refusals were not all spared their look",
			advance, c.params.TTL)
	}
	b.Logf("the store's clock moved %v over the loop, inside the %v deadline the gate is at, so no refusal after the first looked",
		advance, c.params.TTL)
}

// expiryRefusalWriter makes the refusal cell's writes and keeps the tallies.
//
// It is a type rather than the loop body so that a test can drive it through
// whole passes at a keyspace a test can afford. The pass boundary, where the
// clock is stepped and the entries of the pass just written come due for the
// next, is the one branch of the cell that no smoke pass reaches, because it
// comes after a bound's worth of writes, and a branch nothing reaches is one
// nobody can show was taken.
type expiryRefusalWriter struct {
	s       *harness.ExpiryStore
	clock   *harness.ExpiryClock
	spare   []string
	values  [][]byte
	ttl     time.Duration
	step    time.Duration
	perPass bool
	pass    int

	n, j              int
	admitted, refused int
	lastErr           error
}

// write makes one write and tallies what it came back as, stepping the clock
// first when a pass is complete.
//
// It returns an error that is not the bound's, checked on one refusal in
// sixty-four so that the check is not on every write; the last error is kept
// and checked once the loop is over, so a refusal for the wrong reason on the
// final writes is not lost between samples.
func (w *expiryRefusalWriter) write(ctx context.Context) error {
	if w.perPass && w.n == w.pass {
		w.clock.Advance(w.step)
		w.n = 0
	}
	err := w.s.TTL.SetTTL(ctx, w.spare[w.j], w.values[w.j%len(w.values)], w.ttl)
	switch {
	case err != nil:
		w.refused++
		w.lastErr = err
		if w.refused&63 == 0 && !errors.Is(err, iqkvs.ErrCapacity) {
			return err
		}
	default:
		w.admitted++
	}
	w.n++
	w.j++
	if w.j == len(w.spare) {
		w.j = 0
	}
	return nil
}

// expiryRefusalSetup builds the store a refusal cell measures, populates it
// exactly to its bound, checks that it is the store the cell names, and
// returns the writer that drives it. The benchmark runs it under the guard
// and the test runs it as it is.
func expiryRefusalSetup(tb testing.TB, c expiryRefusalCase) *expiryRefusalWriter {
	tb.Helper()
	ctx := context.Background()
	p := c.params
	w := &expiryRefusalWriter{
		ttl:     p.TTL,
		perPass: p.Due == "perpass",
		pass:    p.Keys,
		// The step that makes the previous pass's entries due: a deadline is
		// the clock reading plus the time to live, rounded up to the
		// resolution, and one nanosecond past that is past it.
		step: p.TTL + max(c.clock.resolution, 0) + time.Nanosecond,
	}

	clock, err := harness.ExpiryClockInEra(p.Era)
	if err != nil {
		tb.Fatal(err)
	}
	w.clock = clock
	w.s, err = harness.ExpiryStoreFor(harness.ExpiryStoreConfig{
		Engine:          c.engine,
		ExpectedEntries: p.Keys,
		Shards:          p.Shards,
		Clock:           clock,
		MaxEntries:      int64(p.Bound),
		Expiration: memory.ExpirationConfig{
			Sweeper:         c.sweeper,
			ClockResolution: c.clock.resolution,
			SweepInterval:   p.SweepInterval,
			SweepBudget:     p.SweepBudget,
		},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { expiryClose(tb, w.s) })

	keys := p.KeySet()
	w.values = p.Values()
	if err := w.s.Populate(ctx, keys, w.values[0], p.TTL, func(int) bool { return true }); err != nil {
		tb.Fatal(err)
	}
	expiryVerifyDeadlines(tb, w.s, keys, func(int) bool { return true }, c.clock)
	expiryVerifyEra(tb, w.s, keys[0], p.Era)
	if got := w.s.Stats().Entries; got != int64(p.Bound) {
		tb.Fatalf("the store holds %d entries and the cell needs it full at %d", got, p.Bound)
	}

	// Three passes of spare keys, so that a key admitted in one pass is not
	// written again while its slot is still physically held: the previous
	// pass's entries are reclaimed during the pass after it, and a write to a
	// key whose expired entry is still there reuses the slot rather than
	// being refused, which is the other write path and not this one.
	w.spare = make([]string, 3*p.Keys)
	for i := range w.spare {
		w.spare[i] = harness.MakeKey(p.Keys+i, p.KeyLen)
	}
	if w.perPass {
		clock.Advance(w.step)
		expiryVerifyDue(tb, w.s, keys[0])
	}
	return w
}

// expiryRefusalCheck holds a refusal cell, once its writes are over, to what
// its arm's name promises: with nothing due, every write was refused at the
// bound and nothing was reclaimed; with a pass due, the store reclaimed
// exactly one entry for every write it admitted, and admitted at least one.
// Both arms hold the store to exactly its bound, because a refused write
// changes nothing and an admitted one refills the slot it reclaimed, so a
// count that is anything else is a write that did something other than what
// the arm says.
func expiryRefusalCheck(tb testing.TB, c expiryRefusalCase, w *expiryRefusalWriter, before, after iqkvs.Stats) {
	tb.Helper()
	if w.lastErr != nil && !errors.Is(w.lastErr, iqkvs.ErrCapacity) {
		tb.Fatalf("a write failed with something other than the bound: %v", w.lastErr)
	}
	reclaimed := after.SweepReclaimed - before.SweepReclaimed
	switch {
	case !w.perPass && w.admitted > 0:
		tb.Fatalf("the store admitted %d writes it had no room for, so this is not a refusal", w.admitted)
	case !w.perPass && reclaimed > 0:
		tb.Fatalf("the store reclaimed %d entries with nothing ever due", reclaimed)
	case w.perPass && w.admitted == 0:
		tb.Fatalf("the store admitted none of %d writes with a pass of entries due, so nothing reclaimed", w.refused)
	case w.perPass && reclaimed != uint64(w.admitted):
		tb.Fatalf("the store reclaimed %d entries for %d admitted writes, and the arm promises one per write", reclaimed, w.admitted)
	}
	if after.Entries != int64(c.params.Bound) {
		tb.Fatalf("the store holds %d entries at the end against a bound of %d it was full at", after.Entries, c.params.Bound)
	}
}

// expiryVerifyDue checks that the store sees a populated entry as expired the
// moment the cell has stepped its clock, and fails if it does not.
//
// The arm that steps its clock runs on the precise clock, which reads the
// cell's clock on every operation and so sees the step at once. A store that
// needed a tick to see it would be one on the coarse clock, and the writes it
// made in that tick would find nothing due under a name that promises every
// write reclaims; failing here is what keeps that name honest.
func expiryVerifyDue(tb testing.TB, s *harness.ExpiryStore, key string) {
	tb.Helper()
	info, err := s.Expiration.Expiration(context.Background(), key)
	if err != nil {
		tb.Fatal(err)
	}
	if info.State != iqkvs.ExpirationMissing {
		tb.Fatalf("the store did not see the step of its clock at once; the key reports state %v", info.State)
	}
}

// expiryVerifyEra checks that the store's clock reads the era the cell claims,
// by asking for a deadline and looking at its year. A cell whose injected
// clock did not reach the store would otherwise measure the system clock's
// era under the other one's name.
func expiryVerifyEra(tb testing.TB, s *harness.ExpiryStore, key, era string) {
	tb.Helper()
	info, err := s.Expiration.Expiration(context.Background(), key)
	if err != nil {
		tb.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		tb.Fatalf("the key reports state %v and the era check needs a deadline", info.State)
	}
	before := info.ExpiresAt.UnixNano() < 0
	if want := era == "1900"; before != want {
		tb.Fatalf("the store's deadlines fall in %d and the cell claims the era %q", info.ExpiresAt.Year(), era)
	}
}

// expiryCellPaths returns the full path of every expiry cell as go test would
// print it, which is what a suite's match is applied to.
func expiryCellPaths(tb testing.TB) []string {
	tb.Helper()
	clock, sweeper, refusal := expiryClockGrid(tb), expirySweeperGrid(tb), expiryRefusalGrid(tb)
	out := make([]string, 0, len(clock)+len(sweeper)+len(refusal))
	for _, c := range clock {
		out = append(out, "BenchmarkExpiryClock/"+c.params.Name())
	}
	for _, c := range sweeper {
		out = append(out, "BenchmarkExpirySweeper/"+c.params.Name())
	}
	for _, c := range refusal {
		out = append(out, "BenchmarkExpiryRefusal/"+c.params.Name())
	}
	return out
}

// expirySuites names the suites that run the expiry cells, each of which
// states a cell count the tests here hold true.
func expirySuites() []string { return []string{"clock", "sweeper"} }

// TestExpirySuitesStateTheirCellCounts holds the clock and sweeper
// registrations to the cells: each suite's stated count is the number of
// expiry cell paths its match selects, and every expiry cell is run by
// exactly one of them, so that the projection the runner admits a suite on is
// the suite that runs and the campaign runs each cell once.
func TestExpirySuitesStateTheirCellCounts(t *testing.T) {
	paths := expiryCellPaths(t)
	runBy := make(map[string]int, len(paths))
	for _, name := range expirySuites() {
		s, ok := suites.Lookup(name)
		if !ok {
			t.Errorf("no suite called %s is registered", name)
			continue
		}
		p, err := suites.Project(s)
		if err != nil {
			t.Error(err)
			continue
		}
		got := 0
		for _, path := range paths {
			if s.Selects(path) {
				got++
				runBy[path]++
			}
		}
		if got != p.Cells {
			t.Errorf("suite %s is registered with %d cells and runs %d", s.Name, p.Cells, got)
		}
	}
	for _, path := range paths {
		if runBy[path] != 1 {
			t.Errorf("%s is run by %d of the expiry suites", path, runBy[path])
		}
	}
}

// TestExpirySweeperCellFitsTheCellBudget holds the sweeper cell's arithmetic
// to the cell budget at the registered keyspace, not the smoke run's: the most
// the guard allows a setup, the deadline the sample waits for, the watch past
// it and the margin for the readings and the report must fit one execution.
// The keyspace, the shard count, the interval and the budget are what the
// watch is derived from, and a change to any of them fails here before a cell
// runs for longer than it may. It also holds the interval to the phase the
// cell claims: the deadline falls halfway between two passes of the shard
// walk's ticker, or the walk's lag is a draw again.
func TestExpirySweeperCellFitsTheCellBudget(t *testing.T) {
	for _, e := range expirySweeperEngines(t) {
		for _, sw := range harness.ExpirySweepers() {
			p := expirySweeperParams(e.Name, sw, expirySweeperKeys)
			passes, window := expirySweeperWindow(p)
			worst := harness.SetupBudget + p.TTL + window + expirySweeperMargin
			if worst > harness.CellBudget {
				t.Errorf("%s at %d keys needs %d passes and a watch of %v, and one execution could take %v of the %v cell budget",
					p.Name(), p.Keys, passes, window, worst, harness.CellBudget)
			}
			if phase := expirySweeperPhase(p); phase != p.SweepInterval/2 {
				t.Errorf("%s puts the deadline %v past a pass of the shard walk's ticker, and the cell claims halfway, which is %v",
					p.Name(), phase, p.SweepInterval/2)
			}
		}
	}
	if _, window := expirySweeperWindow(expirySweeperParams("balanced", "", expirySweeperKeys)); window <= expirySweepInterval {
		t.Errorf("the watch is %v, no longer than one pass interval, so the shard walk could miss it", window)
	}
}

// TestExpiryRefusalArmsDoWhatTheyClaim drives every row of the refusal grid
// through the cell's own writer at a keyspace a test can afford, for three
// whole passes, and holds each to what its arm's name promises: the never-due
// arm refuses every write at the bound, and the per-pass arm reclaims exactly
// one entry for every write it admits, across the pass boundaries where the
// clock is stepped inside the loop, which is the branch a smoke pass at a
// handful of writes never reaches. More than two passes' worth admitted is
// what shows the steps were seen, because a step that was not would leave
// every write after the first pass refused.
//
// A write refused on the per-pass arm is one whose look was given nothing in
// any shard while the store held due entries, and only the strategy whose
// budget bounds what its look examines rather than what it removes can be
// given nothing at a budget of one; see expiryRefusalBudget. Every other
// strategy is held to refusing none, so that a refusal on this arm is never
// taken as that strategy's property when it is a defect of the cell.
func TestExpiryRefusalArmsDoWhatTheyClaim(t *testing.T) {
	const keys = 256
	ctx := context.Background()
	for _, r := range expiryRefusalRows(t) {
		c := expiryRefusalCaseFor(t, r, keys)
		t.Run(c.params.Name(), func(t *testing.T) {
			w := expiryRefusalSetup(t, c)
			before := w.s.Stats()
			for range 3 * keys {
				if err := w.write(ctx); err != nil {
					t.Fatal(err)
				}
			}
			after := w.s.Stats()
			expiryRefusalCheck(t, c, w, before, after)
			switch {
			case w.perPass && w.admitted <= 2*keys:
				t.Errorf("%d of %d writes were admitted across three passes, so a step of the clock was not seen", w.admitted, 3*keys)
			case w.perPass && w.refused > 0 && c.sweeper != "incremental":
				t.Errorf("%d of %d writes were refused with a pass of entries due, and only a look bounded in what it examines can be given nothing", w.refused, 3*keys)
			case !w.perPass && w.refused != 3*keys:
				t.Errorf("%d of %d writes were refused with nothing ever due", w.refused, 3*keys)
			}
		})
	}
}

// TestExpiryRefusalSweepersAreTheOnesThatDiffer holds the refusal grid's
// strategy list to the fact it rests on: a strategy left out is one whose
// store reports that it reclaims nothing of its own accord, which is what
// makes a refusal walk the shard for it as it does with no strategy, and
// every strategy the memory package has is either in the list or reports
// that. The list must keep the shard walk, which is the control, and must
// leave out "lazy", which is the strategy the reasoning was written about.
func TestExpiryRefusalSweepersAreTheOnesThatDiffer(t *testing.T) {
	in := map[string]bool{}
	for _, sw := range expiryRefusalSweepers(t) {
		in[sw] = true
	}
	if !in[""] {
		t.Error("the refusal grid leaves out the shard walk, which is its control")
	}
	if in["lazy"] {
		t.Error("the refusal grid runs lazy, which is the shard walk under a second name on a refusal")
	}
	for _, sw := range harness.ExpirySweepers() {
		cfg := memory.Config{ExpectedEntries: 1, Shards: 1, Expiration: memory.ExpirationConfig{Sweeper: sw}}
		if err := cfg.Validate(memory.EngineStriped); err != nil {
			t.Fatal(err)
		}
		store := memory.NewBalanced(cfg)
		model := store.Descriptor().Expiration
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		logical := model == iqkvs.LogicallyEnforced
		if in[sw] == logical {
			t.Errorf("a store running %s reports the expiration model %v, and the refusal grid runs the strategy: %v",
				harness.ExpirySweeperLabel(sw), model, in[sw])
		}
	}
}

// TestExpiryCellNamesAreUnique fails if two expiry cells would share a name,
// for the reason TestCellNamesAreUnique gives: benchstat would pair them and a
// table would print whichever came last.
func TestExpiryCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, path := range expiryCellPaths(t) {
		if seen[path] {
			t.Errorf("two cells share the name %q", path)
		}
		seen[path] = true
	}
	if len(seen) == 0 {
		t.Fatal("no expiry cell names were generated")
	}
}

// TestExpiryCellNamesCarryTheirAxes checks that every axis a cell varies
// appears in its name, because a cell whose name does not carry the
// parameter that changed is the defect these suites are most likely to ship:
// it looks exactly like a working cell in every table. For the refusal cell
// it also checks the other direction, that the budget is named on the arm it
// reaches and on no other, because a parameter in a name that the code never
// reads is the same defect the other way round.
func TestExpiryCellNamesCarryTheirAxes(t *testing.T) {
	for _, c := range expiryClockGrid(t) {
		name := c.params.Name()
		for _, want := range []string{"engine=" + c.engine.Name, "clock=" + c.clock.label, "ttlkeys="} {
			if !strings.Contains(name, want) {
				t.Errorf("clock cell %q does not name %q", name, want)
			}
		}
		if unused := c.clock.label == harness.ExpiryClockUnused; unused != !c.clock.consulted {
			t.Errorf("clock cell %q is labelled unused=%v and its read consults the clock=%v", name, unused, c.clock.consulted)
		}
		if c.clock.label == harness.ExpiryClockUnused && c.params.TTLKeysPercent != 0 {
			t.Errorf("clock cell %q leaves the clock unused while writing deadlines", name)
		}
	}
	for _, c := range expirySweeperGrid(t) {
		name := c.params.Name()
		for _, want := range []string{"engine=" + c.engine.Name, "keys=", "shards=", "sweeper=" + harness.ExpirySweeperLabel(c.sweeper), "ttlkeys=100pct", "ttl=1s", "interval=400ms", "budget="} {
			if !strings.Contains(name, want) {
				t.Errorf("sweeper cell %q does not name %q", name, want)
			}
		}
	}
	for _, c := range expiryRefusalGrid(t) {
		name := c.params.Name()
		for _, want := range []string{"sweeper=" + harness.ExpirySweeperLabel(c.sweeper), "shards=", "ttlkeys=100pct", "clock=" + c.clock.label, "era=" + c.params.Era, "interval=1h", "bound=", "due=" + c.params.Due} {
			if !strings.Contains(name, want) {
				t.Errorf("refusal cell %q does not name %q", name, want)
			}
		}
		if budgeted := strings.Contains(name, "/budget="); budgeted != (c.params.Due == "perpass") {
			t.Errorf("refusal cell %q names a budget=%v, and the budget reaches the code only on the arm that reclaims", name, budgeted)
		}
		if c.sweeper == "lazy" {
			t.Errorf("refusal cell %q runs lazy, which is the shard walk under a second name on a refusal", name)
		}
	}
}

// TestExpiryEveryStoreEngineIsMeasured protects the clock sweep against a
// candidate that is registered and resolves to nothing here: every engine in
// the map class must either be a store the sweep runs or a bare structure the
// sweep names as such.
func TestExpiryEveryStoreEngineIsMeasured(t *testing.T) {
	measured := map[string]bool{}
	for _, e := range expiryStoreEngines(t) {
		measured[e.Name] = true
	}
	for _, f := range engines.OfClass(engines.ClassMap) {
		_, err := harness.ExpiryEngineOf(f.Name)
		notStore := errors.As(err, new(*harness.ExpiryNotAStoreError))
		switch {
		case notStore:
			if measured[f.Name] {
				t.Errorf("%s is a bare structure and is measured as a store", f.Name)
			}
		case err != nil:
			t.Errorf("%s: %v", f.Name, err)
		case !measured[f.Name]:
			t.Errorf("%s is a store and the clock sweep does not run it", f.Name)
		}
	}
	if len(measured) < 2 {
		t.Fatalf("only %d store engines resolve, and the two shipped ones alone would be that many", len(measured))
	}
	for _, sw := range harness.ExpirySweepers() {
		if sw == "" {
			continue
		}
		found := false
		for _, known := range memory.SweeperStrategies() {
			found = found || known == sw
		}
		if !found {
			t.Errorf("the sweep names a strategy %q the memory package has not got", sw)
		}
	}
}

// TestExpiryClockErasReadWhereTheyClaim checks the cell's own clock: the era
// before the epoch is negative and the one after is not, the clock runs with
// the wall clock rather than standing still, and a step moves it by what was
// asked on top of that.
//
// The step is held to at least a second and to less than a second more,
// because the two readings around it are a moment of wall time apart and that
// moment is the clock running, which is what the test is checking it does; a
// machine on which two adjacent readings are a second apart is one no test
// here can say anything on.
func TestExpiryClockErasReadWhereTheyClaim(t *testing.T) {
	early, err := harness.ExpiryClockInEra("1900")
	if err != nil {
		t.Fatal(err)
	}
	if early.Now().UnixNano() >= 0 {
		t.Errorf("the 1900 clock reads %v, which is not before the epoch", early.Now())
	}
	if early.Now().Year() != 1900 {
		t.Errorf("the 1900 clock reads %v, which is not in 1900", early.Now())
	}
	now, err := harness.ExpiryClockInEra("now")
	if err != nil {
		t.Fatal(err)
	}
	if now.Now().UnixNano() <= 0 {
		t.Errorf("the now clock reads %v, which is not after the epoch", now.Now())
	}
	if wall := time.Now(); now.Now().Before(wall) {
		t.Errorf("the now clock reads %v, before the wall clock's %v, so it is not running with it", now.Now(), wall)
	}
	first := early.Now()
	deadline := time.Now().Add(2 * time.Second)
	for !early.Now().After(first) {
		if time.Now().After(deadline) {
			t.Fatal("the clock did not move on its own in two seconds, so it is standing still")
		}
		time.Sleep(time.Millisecond)
	}
	was := now.Now()
	now.Advance(time.Second)
	if got := now.Now().Sub(was); got < time.Second || got >= 2*time.Second {
		t.Errorf("advancing by a second moved the clock by %v", got)
	}
	if _, err := harness.ExpiryClockInEra("1066"); err == nil {
		t.Error("an era the harness does not define was accepted")
	}
}

// TestExpiryLatenciesReportTheTail checks the sampler the sweeper cell's tail
// comes from: percentiles are taken from what was kept, and the ring keeps
// the most recent samples once it wraps.
func TestExpiryLatenciesReportTheTail(t *testing.T) {
	l := harness.ExpiryLatencyRing(100)
	for i := range 100 {
		l.Add(int64(i))
	}
	ps := l.Percentiles(50, 99)
	if ps[0] != 50 || ps[1] != 99 {
		t.Errorf("percentiles of 0..99 are %v", ps)
	}
	for i := range 50 {
		l.Add(int64(1000 + i))
	}
	if l.Kept() != 100 || l.Total() != 150 {
		t.Errorf("the ring kept %d of %d", l.Kept(), l.Total())
	}
	if got := l.Percentiles(99)[0]; got < 1000 {
		t.Errorf("after wrapping, the 99th percentile is %d, which is from the samples that should have gone", got)
	}
}

// TestExpiryObserverSeesAChange checks that the observer records the moment a
// count moves and stops when told the value it was waiting for.
func TestExpiryObserverSeesAChange(t *testing.T) {
	// Atomic because the observer reads it from its own goroutine while this
	// one writes it, which is exactly the shape the observer exists to watch
	// and exactly the shape the race detector exists to catch.
	var v atomic.Int64
	read := v.Load
	o := harness.ExpiryObserve(time.Millisecond, read, func(x int64) bool { return x <= -2 })
	defer o.Stop()
	if _, ok := o.FirstAt(func(x int64) bool { return x < 0 }); ok {
		t.Fatal("a change was recorded before any happened")
	}
	moved := time.Now()
	v.Store(-1)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if at, ok := o.FirstAt(func(x int64) bool { return x <= -1 }); ok {
			if at.Before(moved) {
				t.Errorf("the change was seen at %v, before it was made at %v", at, moved)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the observer never saw the count move")
		}
		time.Sleep(time.Millisecond)
	}
	v.Store(-2)
	for !o.Done() {
		if time.Now().After(deadline) {
			t.Fatal("the observer never stopped on the value it was waiting for")
		}
		time.Sleep(time.Millisecond)
	}
}
