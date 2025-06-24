package harness

import (
	"errors"
	"strconv"
	"strings"
	"time"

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
