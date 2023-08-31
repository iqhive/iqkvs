// Package memory provides the in-process key-value engines.
//
// Two engines rather than one, with predictable behaviour rather than adaptive
// behaviour:
//
//   - [NewReadMostly] targets workloads that read far more than they write, on
//     the order of a hundred thousand reads per write: configuration, feature
//     flags, identifier lookups. Its read path takes no lock and writes nothing
//     to shared memory, so readers do not interfere with one another. Its writes
//     cost the size of a shard.
//   - [NewBalanced] targets workloads around ten reads per write: sessions,
//     rate limits, deduplication. Its writes cost the same at any size, and its
//     reads take a read lock, which is itself a write to a shared cache line.
//
// The crossover between them is a measurement, not a matter of taste, and it is
// published rather than left for people to discover. An adaptive engine that
// switched between the two would be convenient and would introduce a pause
// nobody asked for at a moment nobody chose, which is why there are two.
package memory

import (
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/hash"
)

// Clock supplies time to a store. Injecting one makes expiry tests immediate
// and exact instead of slow and occasionally flaky.
type Clock = clock.Clock

// Hasher supplies the hash. Supplying your own is how a workload with unusual
// keys can be given a hash that suits them, and how the hash bake-off selects
// between candidates.
type Hasher = hash.Hasher

// EngineKind selects the table structure.
//
// The design proposes eleven designs for the read-dominated engine and
// eight for the balanced one, to be measured rather than argued about. They are
// selected here, so that a bake-off is a configuration change rather than a
// fork, and so that a default can be revisited when hardware or Go changes.
type EngineKind uint8

// The table structures.
const (
	// EngineDefault selects the current default for the store being created.
	// It is what almost every caller should use: the default is whatever the
	// measurements chose, and it changes when they do.
	EngineDefault EngineKind = iota

	// EngineCOW is sharded copy-on-write maps, RM-B in the register. One atomic
	// load and one map lookup to read, a shard clone to write. The
	// read-dominated engine's default, and its permanent fallback: it
	// keeps shipping whatever wins, because its correctness argument fits in a
	// paragraph.
	EngineCOW

	// EngineStriped is sharded maps under read-write mutexes, B-A in the
	// register. Writes cost the same at any size; reads take a read lock, which
	// is a write to a shared cache line. The balanced engine's default.
	EngineStriped
)

// String returns the engine kind's name.
func (e EngineKind) String() string {
	switch e {
	case EngineCOW:
		return "cow"
	case EngineStriped:
		return "striped"
	case EngineDefault:
		return "default"
	default:
		return "engine(unknown)"
	}
}

// StatsMode says how much read-side accounting a store does.
//
// Counting a read means writing to shared memory on the path that exists not
// to, so this is off by default. When it is off the read-side figures in
// [iqkvs.Stats] are zero and mean unknown, which [iqkvs.Stats.ReadAccounting]
// says explicitly.
type StatsMode uint8

// The statistics modes.
const (
	// StatsOff counts nothing on the read path. The default.
	StatsOff StatsMode = iota
	// StatsExact counts every read, in exchange for a shared write per read.
	StatsExact
)

// String returns the mode's name.
func (s StatsMode) String() string {
	if s == StatsExact {
		return "exact"
	}
	return "off"
}

// ExpirationConfig configures expiry.
type ExpirationConfig struct {
	// Disabled removes expiry support entirely, and the store stops advertising
	// it. Use it when nothing in the workload expires and the descriptor should
	// say so.
	Disabled bool

	// ClockResolution is how coarsely time is tracked on the read path. Zero
	// selects one millisecond; a negative value selects an exact clock read per
	// operation, which is more precise and considerably more expensive.
	//
	// Expiries round up to this, never down, so a coarse clock can only ever
	// keep a value alive slightly too long.
	ClockResolution time.Duration

	// SweepInterval is how often the store looks for expired entries to
	// reclaim. Zero selects one second.
	//
	// Reclamation affects memory, not correctness: an expired entry is
	// invisible from the moment it expires, whether or not anything has
	// reclaimed it yet.
	SweepInterval time.Duration

	// SweepBudget bounds how many entries one sweep removes from one shard, so
	// that reclaiming a large number of simultaneous expiries does not stall
	// writers.  Zero selects a reasonable default.
	SweepBudget int
}

// Config configures a store.
//
// The zero value is usable. Every field that affects behaviour rather than
// performance is reported in the descriptor, so that a caller can see what they
// configured without reading the configuration back.
type Config struct {
	// ExpectedEntries sizes the store's initial tables, so that filling it does
	// not repeatedly grow and rehash them.
	ExpectedEntries int

	// Shards is the number of independently written partitions. Zero selects a
	// default.
	//
	// More shards mean cheaper writes for the copy-on-write engine and less
	// contention for the striped one, at the cost of memory and of spreading
	// each scan over more places.
	Shards int

	// MaxKeyBytes and MaxValueBytes reject oversized items before storing them.
	// Zero means no limit, which is reported honestly rather than as a very
	// large number.
	MaxKeyBytes   int
	MaxValueBytes int

	// MaxEntries rejects writes that would exceed a size, with
	// [iqkvs.ErrCapacity]. Zero means unbounded.
	//
	// Unbounded is the default because it is what callers expect, and it is a
	// memory leak whenever the key space is unbounded. The production checklist
	// in the documentation says so; this field is how you act on it.
	MaxEntries int64

	// Clock supplies time. A nil clock means the system clock.
	Clock Clock

	// Hasher supplies the hash. A nil hasher means a randomly seeded one, which
	// is what makes a key set that floods one process useless against another.
	Hasher Hasher

	// Expiration configures expiry.
	Expiration ExpirationConfig

	// Stats selects how much read-side accounting to do.
	Stats StatsMode

	// CheckContext makes every operation check its context before starting.
	//
	// It defaults to on. An in-process store is exactly where honouring
	// cancellation is cheapest, and a store that ignored it would make a
	// cancelled request's remaining work invisible. Turn it off if the
	// measurement on your machine says the check is worth avoiding; the
	// criterion that settles the default is criterion 4.
	CheckContext *bool

	// Engine selects the table structure. Leave it as the default unless you
	// are running a bake-off.
	Engine EngineKind

	// WatchBuffer is how many events a subscriber may fall behind by before its
	// oldest are dropped. Zero selects [iqkvs.DefaultWatchBuffer].
	WatchBuffer int

	// Name appears in the descriptor, so that two stores in one process can be
	// told apart in diagnostics.
	Name string
}

// checkContext reports whether contexts are checked, applying the default.
func (c Config) checkContext() bool {
	if c.CheckContext == nil {
		return true
	}
	return *c.CheckContext
}

// Validate reports whether the configuration is usable.
//
// The constructors panic on a configuration that cannot work, because that is a
// programming error and finding it at the first failing operation would be far
// worse. This function is for callers who would rather have the error.
func (c Config) Validate(forEngine EngineKind) error {
	switch {
	case c.ExpectedEntries < 0:
		return configErr("ExpectedEntries must not be negative")
	case c.Shards < 0:
		return configErr("Shards must not be negative")
	case c.MaxKeyBytes < 0:
		return configErr("MaxKeyBytes must not be negative")
	case c.MaxValueBytes < 0:
		return configErr("MaxValueBytes must not be negative")
	case c.MaxEntries < 0:
		return configErr("MaxEntries must not be negative")
	case c.Expiration.SweepInterval < 0:
		return configErr("Expiration.SweepInterval must not be negative")
	case c.Expiration.SweepBudget < 0:
		return configErr("Expiration.SweepBudget must not be negative")
	case c.WatchBuffer < 0:
		return configErr("WatchBuffer must not be negative")
	}

	// A table meant for one engine used in the other is a configuration
	// mistake worth naming, rather than a store that quietly performs unlike
	// the one its constructor promised.
	if c.Engine != EngineDefault {
		switch forEngine {
		case EngineCOW:
			if c.Engine != EngineCOW {
				return configErr("this store is read-mostly, so Engine must be EngineDefault or EngineCOW, not " + c.Engine.String())
			}
		case EngineStriped:
			if c.Engine != EngineStriped {
				return configErr("this store is balanced, so Engine must be EngineDefault or EngineStriped, not " + c.Engine.String())
			}
		case EngineDefault:
		}
	}
	return nil
}

func configErr(msg string) error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpOpen,
		Driver:    "memory",
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       configError{msg},
	}
}

type configError struct{ msg string }

func (e configError) Error() string { return "memory: " + e.msg }
func (e configError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// defaults fills in the values a zero configuration leaves unset.
func (c Config) defaults() Config {
	if c.Shards <= 0 {
		// Enough that a handful of writers rarely collide, few enough that the
		// directory stays small. The calibrated value is criterion 5 and
		// 28; this is the placeholder those measurements will replace.
		c.Shards = 64
	}
	if c.Expiration.ClockResolution == 0 {
		c.Expiration.ClockResolution = time.Millisecond
	}
	if c.Expiration.SweepInterval == 0 {
		c.Expiration.SweepInterval = time.Second
	}
	if c.Expiration.SweepBudget == 0 {
		c.Expiration.SweepBudget = 128
	}
	if c.WatchBuffer == 0 {
		c.WatchBuffer = iqkvs.DefaultWatchBuffer
	}
	return c
}
