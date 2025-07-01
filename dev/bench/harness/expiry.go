package harness

import (
	"context"
	"errors"
	"os"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

// This file holds what the expiry cells share and nothing else does: a store
// built with its expiry knobs set, a clock whose era and progress the cell
// controls, a latency sampler, an observer that watches a count change over
// wall time, and the process's own resource counters. They live here rather
// than in the cells because the cells for criteria 2 and 14 are two
// benchmarks that need all of them, and a second copy in each would drift.

// ExpiryParams describes one expiry cell.
//
// Every field that is set appears in the cell's name, for the reason
// [Params] gives: a number in a table has to be traceable to what produced it.
// The fields are a union over the clock, sweeper and refusal cells, and a cell
// leaves the ones it does not vary at their zero value so they do not appear.
type ExpiryParams struct {
	// Engine names the implementation under test, as the engines package
	// names it.
	Engine string
	// Keys is the number of distinct keys populated.
	Keys int
	// KeyLen is the length of a key in bytes.
	KeyLen int
	// ValueLen is the length of a value in bytes.
	ValueLen int
	// Shards is the store's shard count when a cell sets it, or zero to leave
	// the store's default. A cell sets it when a measurement depends on it,
	// as the sweeper cell's observation window does: a strategy that examines
	// a budget of entries per shard per pass covers the store in as many
	// passes as the keys per shard divided by that budget.
	Shards int

	// TTLKeysPercent is the percentage of keys written with a deadline. It is
	// the clock cell's axis and is meaningful at zero, so it is named whenever
	// TTL is also set or the clock is.
	TTLKeysPercent int
	// TTL is the time to live the expiring writes carry. Zero means the cell
	// writes no deadline at all.
	TTL time.Duration
	// Clock is the clock label from [ExpiryClockLabel], or empty when the cell
	// leaves the store's default.
	Clock string
	// Sweeper is the reclamation strategy label from [ExpirySweeperLabel], or
	// empty when the cell does not vary it.
	Sweeper string
	// SweepInterval and SweepBudget are the store's pass interval and per
	// shard budget, named when a cell's measurement depends on them.
	SweepInterval time.Duration
	SweepBudget   int
	// Era is the clock's era label, as [ExpiryClockInEra] takes it, or empty
	// when the cell uses the system clock.
	Era string
	// Bound is the store's entry bound, or zero for an unbounded store.
	Bound int
	// Due says when the bounded cell's entries come due: "never" or
	// "perpass". Empty when the cell has no bound.
	Due string
}

// Name renders the parameters as a sub-benchmark path, in a fixed order so
// that benchstat can pair two runs of one cell.
func (p ExpiryParams) Name() string {
	var b strings.Builder
	add := func(k, v string) {
		if b.Len() > 0 {
			b.WriteByte('/')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(v)
	}
	add("engine", p.Engine)
	add("keys", compactCount(p.Keys))
	add("klen", strconv.Itoa(p.KeyLen))
	add("val", strconv.Itoa(p.ValueLen))
	if p.Shards != 0 {
		add("shards", strconv.Itoa(p.Shards))
	}
	if p.Clock != "" || p.TTL != 0 {
		// Named whenever the cell writes or could write a deadline, zero
		// included: the clock cell's zero is a measurement rather than an
		// absence, and a cell that writes every key with one says so rather
		// than leaving all and unspecified to look alike.
		add("ttlkeys", strconv.Itoa(p.TTLKeysPercent)+"pct")
	}
	if p.TTL != 0 {
		add("ttl", expiryDuration(p.TTL))
	}
	if p.Clock != "" {
		add("clock", p.Clock)
	}
	if p.Sweeper != "" {
		add("sweeper", p.Sweeper)
	}
	if p.SweepInterval != 0 {
		add("interval", expiryDuration(p.SweepInterval))
	}
	if p.SweepBudget != 0 {
		add("budget", strconv.Itoa(p.SweepBudget))
	}
	if p.Era != "" {
		add("era", p.Era)
	}
	if p.Bound != 0 {
		add("bound", compactCount(p.Bound))
	}
	if p.Due != "" {
		add("due", p.Due)
	}
	return b.String()
}

// expiryDuration renders a duration in the shortest exact unit, so that an
// hour is "1h" rather than "1h0m0s" and a cell name stays readable in a table.
func expiryDuration(d time.Duration) string {
	switch {
	case d != 0 && d%time.Hour == 0:
		return strconv.FormatInt(int64(d/time.Hour), 10) + "h"
	case d != 0 && d%time.Second == 0:
		return strconv.FormatInt(int64(d/time.Second), 10) + "s"
	case d != 0 && d%time.Millisecond == 0:
		return strconv.FormatInt(int64(d/time.Millisecond), 10) + "ms"
	default:
		return d.String()
	}
}

// keyParams returns the ratio-cell parameters that generate this cell's keys
// and values, so that the expiry cells draw them from the same generator as
// every other cell and a key here is the same key there.
func (p ExpiryParams) keyParams() Params {
	return Params{Keys: p.Keys, KeyLen: p.KeyLen, ValueLen: p.ValueLen}
}

// KeySet builds the key set for the cell; see [Params.KeySet].
func (p ExpiryParams) KeySet() []string { return p.keyParams().KeySet() }

// Values returns the ring of distinct values the cell writes; see
// [Params.Values].
func (p ExpiryParams) Values() [][]byte { return p.keyParams().Values() }

// Value returns the first value of the ring; see [Params.Value].
func (p ExpiryParams) Value() []byte { return p.keyParams().Value() }

// ExpiryClockPrecise is the [memory.ExpirationConfig.ClockResolution] that
// selects an exact clock read per operation.
//
// The design and the engine-naming and expiry rules write that choice as a resolution of zero, and
// the field's own documentation says zero selects the default of one
// millisecond and a negative value selects the exact clock. The field is what
// runs, so the cells pass this and name it "precise"; the discrepancy is
// recorded in the suite's notes rather than resolved here.
const ExpiryClockPrecise = -1 * time.Nanosecond

// ExpiryClockUnused names the clock cell in which no read ever consults a
// clock: a store built with expiry enabled at its default resolution that has
// never held a deadline.
//
// It is one cell rather than one per resolution because the resolution never
// reaches the read path in such a store. A store that has never held a
// deadline passes the table a zero instant instead of reading its clock, so
// a cell per resolution there would be one measurement printed under several
// names. A
// store built with expiry switched off altogether takes the same read path for
// the same reason, and is not a separate cell either.
const ExpiryClockUnused = "unused"

// ExpiryClockLabel names a clock resolution for a cell name: "precise" is a
// clock read per operation, and anything else is the coarse clock's tick.
func ExpiryClockLabel(resolution time.Duration) string {
	if resolution < 0 {
		return "precise"
	}
	return expiryDuration(resolution)
}

// ExpirySweeperLabel names a reclamation strategy for a cell name.
//
// The empty strategy is the walk of every shard the tables have always done,
// and it is the control the four named strategies are read against, so it
// needs a name a table can print.
func ExpirySweeperLabel(strategy string) string {
	if strategy == "" {
		return "walk"
	}
	return strategy
}

// ExpirySweepers returns every reclamation strategy a cell sweeps, the
// control first.
func ExpirySweepers() []string {
	return append([]string{""}, memory.SweeperStrategies()...)
}

// ExpiryRefusalSweepers returns the strategies that are distinct from one
// another on a bounded store's refusal, the control first.
//
// It is [ExpirySweepers] less the strategies that reclaim nothing of their own
// accord. Such a strategy is told no deadline on the write path and can name no
// key on a refusal, so the store walks the shard for it exactly as it does with
// no strategy named, and a refusal cell run under both names prints one
// measurement twice. Which strategies those are is asked of the store rather
// than read off a list of names, through the expiration model a store built
// with the strategy reports: a store that only filters expired entries on read
// says so in its descriptor, and that is the store's own word for reclaiming
// nothing. A strategy the memory package gains later is classified here
// without anybody editing this file.
func ExpiryRefusalSweepers() ([]string, error) {
	var out []string
	for _, name := range ExpirySweepers() {
		reclaims, err := expiryStrategyReclaims(name)
		if err != nil {
			return nil, err
		}
		if reclaims {
			out = append(out, name)
		}
	}
	return out, nil
}

// expiryStrategyReclaims reports whether a store running the named strategy
// reclaims expired entries of its own accord, as its descriptor says.
//
// The store is the smallest one the package builds, because the question is
// about the strategy and not the table, and it is closed before the answer is
// given so that asking starts nothing that outlives the call.
func expiryStrategyReclaims(name string) (bool, error) {
	cfg := memory.Config{
		ExpectedEntries: 1,
		Shards:          1,
		Expiration:      memory.ExpirationConfig{Sweeper: name},
	}
	if err := cfg.Validate(memory.EngineStriped); err != nil {
		return false, err
	}
	store := memory.NewBalanced(cfg)
	model := store.Descriptor().Expiration
	if err := store.Close(); err != nil {
		return false, err
	}
	switch model {
	case iqkvs.LogicallyEnforced:
		return false, nil
	case iqkvs.NativeExact, iqkvs.NativeCoarse:
		return true, nil
	default:
		return false, errors.New("harness: a store running the " + ExpirySweeperLabel(name) +
			" strategy reports the expiration model " + model.String() + ", which says nothing about reclamation")
	}
}

// ExpiryNotAStoreError reports an engine name that is a bare structure rather
// than a store of the memory package, which has no expiry to measure. It is a
// type rather than a sentinel so that a cell can tell this refusal, which it
// skips over and names, from every other, which it fails on.
type ExpiryNotAStoreError struct {
	// Name is the engine's name.
	Name string
}

// Error names the engine and says why it is not measured.
func (e *ExpiryNotAStoreError) Error() string {
	return "harness: " + e.Name + " is a bare structure with no expiry"
}

// ExpiryEngine says how to build one of the engines package's names as a store
// of the memory package, which is what the expiry cells need and what the
// engines package's factories do not expose: a factory takes an entry count and
// builds its own configuration, and these cells have to set the expiry fields
// on it.
type ExpiryEngine struct {
	// Name is the engine's name as a cell prints it.
	Name string
	// Kind is the table structure, or [memory.EngineDefault] for one of the
	// two shipped front ends, which choose their own.
	Kind memory.EngineKind
	// ReadMostly says the store is built through [memory.NewReadMostly];
	// otherwise it is built through [memory.NewBalanced]. For a candidate kind
	// the choice follows [memory.Config.Validate], as the engines package's
	// own factory does, so a table without a snapshot is never asked to serve
	// a read-mostly store.
	ReadMostly bool
}

// ExpiryEngineOf resolves an engine name from the engines package.
//
// The two shipped names build through their own constructors with no kind
// named, which is exactly what a caller of the library does and what the
// engines package's factories do. A "mem-" name is a bake-off candidate and
// resolves to the kind whose name follows the prefix; one that resolves to no
// kind is an error rather than a skip, because a candidate the cells silently
// left out would be measured nowhere. Any other name is a bare structure and
// returns an [ExpiryNotAStoreError], which a cell skips over and says so.
func ExpiryEngineOf(name string) (ExpiryEngine, error) {
	switch name {
	case "readmostly":
		return ExpiryEngine{Name: name, Kind: memory.EngineDefault, ReadMostly: true}, nil
	case "balanced":
		return ExpiryEngine{Name: name, Kind: memory.EngineDefault}, nil
	}
	suffix, ok := strings.CutPrefix(name, "mem-")
	if !ok {
		return ExpiryEngine{}, &ExpiryNotAStoreError{Name: name}
	}
	for _, kind := range memory.EngineKinds() {
		if kind == memory.EngineDefault || kind.String() != suffix {
			continue
		}
		e := ExpiryEngine{Name: name, Kind: kind}
		cfg := memory.Config{Engine: kind}
		e.ReadMostly = cfg.Validate(memory.EngineCOW) == nil
		return e, nil
	}
	return ExpiryEngine{}, errors.New("harness: " + name + " names no engine kind the memory package has")
}

// ExpiryStoreConfig is what a cell sets on the store it measures.
type ExpiryStoreConfig struct {
	// Engine is the engine to build.
	Engine ExpiryEngine
	// ExpectedEntries sizes the store's tables.
	ExpectedEntries int
	// Shards is the store's shard count, or zero for the store's default.
	Shards int
	// Expiration is passed through to the store.
	Expiration memory.ExpirationConfig
	// Clock is passed through to the store. Nil means the system clock.
	Clock memory.Clock
	// MaxEntries bounds the store. Zero means unbounded. No eviction policy is
	// ever set, so a bounded store refuses rather than discards, which is the
	// path the refusal cell measures.
	MaxEntries int64
}

// ExpiryStore is a store of the memory package with the interfaces the expiry
// cells drive resolved once, so that a cell's loop pays an interface call and
// not a feature lookup.
type ExpiryStore struct {
	// Store is the store itself.
	Store iqkvs.ManagedStore
	// TTL writes a key with a deadline.
	TTL iqkvs.TTLWriter
	// Expiration reports a key's deadline, which is how a cell proves the
	// deadline it wrote is the one the store holds.
	Expiration iqkvs.ExpirationReader
	// Batch is how a cell populates; see [ExpiryStore.Populate] for what one
	// batch costs the table.
	Batch iqkvs.AtomicBatcher
	stats iqkvs.Statser
}

// ExpiryStoreFor builds the store a cell measures.
//
// It returns an error rather than panicking for a configuration the store
// refuses, so that a cell can report which combination of its axes the store
// will not take, and it fails when the store lacks any interface the cells
// need, because a cell that quietly measured a store without one would be
// measuring nothing. That includes a store built with expiry switched off,
// which writes no deadlines: no cell builds one, because its read path is the
// one a store that never held a deadline takes, and [ExpiryClockUnused] is
// that cell.
func ExpiryStoreFor(cfg ExpiryStoreConfig) (*ExpiryStore, error) {
	mc := memory.Config{
		ExpectedEntries: cfg.ExpectedEntries,
		Shards:          cfg.Shards,
		Engine:          cfg.Engine.Kind,
		Expiration:      cfg.Expiration,
		Clock:           cfg.Clock,
		MaxEntries:      cfg.MaxEntries,
	}
	front := memory.EngineStriped
	if cfg.Engine.ReadMostly {
		front = memory.EngineCOW
	}
	if err := mc.Validate(front); err != nil {
		return nil, err
	}
	var store iqkvs.ManagedStore
	switch {
	case cfg.Engine.ReadMostly:
		store = memory.NewReadMostly(mc)
	default:
		store = memory.NewBalanced(mc)
	}

	f := iqkvs.FeaturesOf(store)
	s := &ExpiryStore{Store: store}
	var ok bool
	if s.TTL, ok = f.TTLWriter(); !ok {
		return nil, expiryCloseWith(store, "the store writes no deadlines")
	}
	if s.Expiration, ok = f.ExpirationReader(); !ok {
		return nil, expiryCloseWith(store, "the store reports no deadlines")
	}
	if s.Batch, ok = f.AtomicBatcher(); !ok {
		return nil, expiryCloseWith(store, "the store takes no atomic batches")
	}
	if s.stats, ok = f.Statser(); !ok {
		return nil, expiryCloseWith(store, "the store reports no statistics")
	}
	return s, nil
}

// expiryCloseWith releases a store a constructor cannot use and returns the reason.
func expiryCloseWith(store iqkvs.ManagedStore, reason string) error {
	_ = store.Close()
	return errors.New("harness: " + reason)
}

// Stats returns the store's counters. Entries is the physical count, expired
// but unreclaimed entries included, which is what a reclamation observer
// watches.
func (s *ExpiryStore) Stats() iqkvs.Stats { return s.stats.Stats() }

// Close releases the store.
func (s *ExpiryStore) Close() error { return s.Store.Close() }

// ExpiryPopulateBatch is how many keys one population batch carries.
//
// An atomic batch clones a copy-on-write shard once per batch that touches it
// rather than once per key, which is why the population is batched at all; see
// [ExpiryStore.Populate]. The clones are not what bounds the population,
// though, and this comment used to say they were: at ten times the keyspace
// the cells now use, the population outran the setup budget on the striped
// tables as well, which clone nothing, so what a batch of this size costs a
// table is the batch's own work over its keys and not the clones it saves.
// Nothing about what a keyspace costs to populate is derived from this
// constant. It is timed at the registered size, once, under the guard, because
// a smoke pass at a hundredth of the keyspace cannot see what the guard sees.
const ExpiryPopulateBatch = 4096

// Populate writes every key in atomic batches of [ExpiryPopulateBatch]. Keys
// at an index that ttlAt reports carry the deadline; the rest are persistent.
//
// The batches are atomic because that is the path on which a batch costs a
// table less than the same writes one at a time. Every table in the memory
// package applies a non-atomic batch by calling its single-key update once per
// key, so on a copy-on-write table that batch clones the key's shard once per
// key, exactly as a loop of single writes would; the first draft of these
// cells populated that way and spent minutes cloning. An atomic batch is
// planned first and applied second, with every shard it touches locked for
// the batch and cloned once however many keys land in it, and the single-shard
// table clones once for the whole batch. On the striped tables the difference
// is only that the touched shards are held together rather than in turn. The
// bound of a bounded store is claimed a key at a time inside the batch either
// way, so a store populated exactly to its bound is full and refuses the next
// write, which is the state the refusal cell needs.
//
// It is called outside the timed region, so what matters here is that the
// resulting store is the one the cell names and that building it fits the
// setup budget.
func (s *ExpiryStore) Populate(ctx context.Context, keys []string, value []byte, ttl time.Duration, ttlAt func(i int) bool) error {
	items := make([]iqkvs.SetItem, 0, ExpiryPopulateBatch)
	for i, k := range keys {
		item := iqkvs.SetItem{Key: k, Value: value}
		if ttlAt(i) {
			item.TTL = ttl
		}
		items = append(items, item)
		if len(items) == cap(items) || i == len(keys)-1 {
			if err := s.Batch.AtomicSetMany(ctx, items); err != nil {
				return err
			}
			items = items[:0]
		}
	}
	return nil
}

// ExpiryClock is a clock a cell controls the era and the steps of: it reads the
// wall clock displaced by an offset, so time passes at it as it passes at the
// system clock, and the cell moves it in one step when it needs to.
//
// Two of the refusal cell's questions need the offset. The plan records that a
// store whose clock reads an instant before the Unix epoch cannot keep the hint
// that spares a refused write its look over the shards, so the era is an axis
// of the cell, and only an injected clock can be given one. And a bounded store
// under expiry churn needs its entries to come due when the cell says rather
// than when the wall clock says, or the mix of refusals and admissions in a
// cell would depend on how fast the machine happened to be.
//
// It runs rather than standing still because of the gate a refusal reads. On a
// coarse clock that gate holds for one tick, and the coarse clock's ticker
// refreshes its word from this clock on wall time; a clock that stood still
// left the word where it was, so the gate that should have held for a tick
// held for the whole cell, and the coarse clock's row was the precise clock's
// row under a second name. A step is still a step: the offset moves by exactly
// what was asked, on top of whatever wall time has passed.
//
// It is safe to read from the store's clock goroutine while the cell advances
// it: the offset is one atomic word.
type ExpiryClock struct {
	offset atomic.Int64
	era    string
}

// ExpiryClockInEra returns a clock reading the start of the named era at the
// moment of the call: "now" is the wall clock itself, and "1900" is the wall
// clock displaced to the first instant of that year, which is before the epoch
// and so reads as a negative instant for as long as any cell runs.
func ExpiryClockInEra(era string) (*ExpiryClock, error) {
	c := &ExpiryClock{era: era}
	switch era {
	case "now":
	case "1900":
		start := time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC).UnixNano()
		c.offset.Store(start - time.Now().UnixNano())
	default:
		return nil, errors.New("harness: no clock era called " + strconv.Quote(era))
	}
	return c, nil
}

// Now returns the wall clock displaced by every step the cell has made.
func (c *ExpiryClock) Now() time.Time { return time.Unix(0, time.Now().UnixNano()+c.offset.Load()) }

// Advance moves the clock forward by d, on top of the wall time that passes on
// its own.
func (c *ExpiryClock) Advance(d time.Duration) { c.offset.Add(int64(d)) }

// Era returns the label the clock was built with.
func (c *ExpiryClock) Era() string { return c.era }

// ExpiryLatencies keeps a ring of sampled operation latencies, so that a cell
// can report a tail as well as the mean the benchmark framework reports.
//
// A ring rather than a growing slice, because a cell does not know how many
// operations it will run before it runs them, and the framework's calibration
// may run it several times. When the ring wraps, the oldest samples go, and
// [ExpiryLatencies.Kept] says how many the percentiles were taken over.
type ExpiryLatencies struct {
	ns    []int64
	next  int
	total int
}

// ExpiryLatencyRing returns a ring holding at most capacity samples.
func ExpiryLatencyRing(capacity int) *ExpiryLatencies {
	return &ExpiryLatencies{ns: make([]int64, 0, capacity)}
}

// Add records one sample.
func (l *ExpiryLatencies) Add(ns int64) {
	l.total++
	if len(l.ns) < cap(l.ns) {
		l.ns = append(l.ns, ns)
		return
	}
	l.ns[l.next] = ns
	l.next++
	if l.next == len(l.ns) {
		l.next = 0
	}
}

// Kept returns how many samples the ring holds.
func (l *ExpiryLatencies) Kept() int { return len(l.ns) }

// Total returns how many samples were added, including those the ring has
// since dropped.
func (l *ExpiryLatencies) Total() int { return l.total }

// Percentiles returns the given percentiles, in the order asked for, from a
// sorted copy of the ring. It is called once, after timing, so the sort is
// not what is measured.
func (l *ExpiryLatencies) Percentiles(ps ...float64) []int64 {
	out := make([]int64, len(ps))
	if len(l.ns) == 0 {
		return out
	}
	sorted := slices.Clone(l.ns)
	slices.Sort(sorted)
	for i, p := range ps {
		idx := int(p / 100 * float64(len(sorted)))
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		if idx < 0 {
			idx = 0
		}
		out[i] = sorted[idx]
	}
	return out
}

// ExpiryObservation is one change the observer saw: the wall time at which a
// poll first returned the value.
type ExpiryObservation struct {
	At    time.Time
	Value int64
}

// ExpiryObserver polls a count on its own goroutine and records each change
// with the wall time it was first seen.
//
// It is how reclamation lag is measured. The store reports its physical entry
// count, an expired entry leaves that count only when something reclaims it,
// and the moment the count moves is the moment the space was given back. What
// the observer records is therefore a sampled measurement at the poll's
// resolution, and a cell that reports a lag from it says what it sampled.
type ExpiryObserver struct {
	mu   sync.Mutex
	seen []ExpiryObservation
	stop chan struct{}
	done chan struct{}
	poll time.Duration
}

// ExpiryObserve begins polling read every poll interval, stopping on its
// own once until reports true for a value or when Stop is called. The first
// poll is taken before it returns, so the value at the start is always
// recorded.
func ExpiryObserve(poll time.Duration, read func() int64, until func(int64) bool) *ExpiryObserver {
	o := &ExpiryObserver{stop: make(chan struct{}), done: make(chan struct{}), poll: poll}
	o.record(read())
	go func() {
		defer close(o.done)
		ticker := time.NewTicker(poll)
		defer ticker.Stop()
		for {
			select {
			case <-o.stop:
				return
			case <-ticker.C:
				v := read()
				o.record(v)
				if until(v) {
					return
				}
			}
		}
	}()
	return o
}

// record appends the value if it differs from the last one seen.
func (o *ExpiryObserver) record(v int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if n := len(o.seen); n > 0 && o.seen[n-1].Value == v {
		return
	}
	o.seen = append(o.seen, ExpiryObservation{At: time.Now(), Value: v})
}

// Stop ends the polling and waits for the goroutine to leave.
func (o *ExpiryObserver) Stop() {
	select {
	case <-o.stop:
	default:
		close(o.stop)
	}
	<-o.done
}

// Done reports whether the observer has stopped, whether because until was
// satisfied or because it was told to.
func (o *ExpiryObserver) Done() bool {
	select {
	case <-o.done:
		return true
	default:
		return false
	}
}

// Poll returns the interval the observer sampled at.
func (o *ExpiryObserver) Poll() time.Duration { return o.poll }

// FirstAt returns the wall time at which a poll first returned a value for
// which pred holds, and whether any did.
func (o *ExpiryObserver) FirstAt(pred func(int64) bool) (time.Time, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, s := range o.seen {
		if pred(s.Value) {
			return s.At, true
		}
	}
	return time.Time{}, false
}

// Last returns the most recent observation.
func (o *ExpiryObserver) Last() ExpiryObservation {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.seen[len(o.seen)-1]
}

// ExpiryResources is a reading of what the process was using at one moment.
//
// The CPU figures come from the runtime's own accounting rather than from the
// operating system, because the development module is built on every platform
// the repository supports and the system call that reports process CPU time
// is not the same call on all of them. The runtime describes its figures as
// estimates that are comparable only with one another, and it refreshes them
// at a garbage collection, so a reading forces one first. That is why a
// reading is taken outside the timed region and never inside it.
type ExpiryResources struct {
	// At is the wall time of the reading.
	At time.Time
	// User is the runtime's estimate of CPU seconds spent running Go code,
	// which for a cell is its own goroutine, the store's sweeper and the
	// observer together.
	User float64
	// GC is the runtime's estimate of CPU seconds spent collecting garbage.
	GC float64
	// HeapInuse is the bytes of heap spans in use after the collection the
	// reading forced.
	HeapInuse uint64
}

// ExpiryResourcesNow forces a collection and takes a reading.
func ExpiryResourcesNow() ExpiryResources {
	runtime.GC()
	samples := []metrics.Sample{
		{Name: "/cpu/classes/user:cpu-seconds"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
	}
	metrics.Read(samples)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r := ExpiryResources{At: time.Now(), HeapInuse: ms.HeapInuse}
	if samples[0].Value.Kind() == metrics.KindFloat64 {
		r.User = samples[0].Value.Float64()
	}
	if samples[1].Value.Kind() == metrics.KindFloat64 {
		r.GC = samples[1].Value.Float64()
	}
	return r
}

// CoresSince returns the CPU seconds per wall second between an earlier
// reading and this one, for Go code and for the collector, which is the
// number of processors each kept busy on average.
func (r ExpiryResources) CoresSince(earlier ExpiryResources) (user, gc float64) {
	wall := r.At.Sub(earlier.At).Seconds()
	if wall <= 0 {
		return 0, 0
	}
	return (r.User - earlier.User) / wall, (r.GC - earlier.GC) / wall
}

// ExpiryResidentBytes returns the process's resident set size, and whether
// the platform reports one the way this reads it.
//
// It reads the Linux process file, which is where the reference machines
// report it; elsewhere it reports nothing rather than a number from somewhere
// else, so a table never mixes two definitions of resident. It is the whole
// process, and so includes whatever earlier cells left mapped: it is reported
// beside the heap figure rather than instead of it.
func ExpiryResidentBytes() (int64, bool) {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return pages * int64(os.Getpagesize()), true
}
