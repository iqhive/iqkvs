package generic

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
)

// Descriptor is a store's honest description of itself and of the types it was
// given.
//
// It is not an [iqkvs.Descriptor]. That type states what a store can do in
// terms of the portable byte interface, and this store does not implement that
// interface: a description phrased in capabilities the caller cannot reach
// would be describing a store nobody can get. What a caller needs here is what
// the entries cost, which the byte descriptor has nowhere to put.
type Descriptor struct {
	// Implementation names the engine, the structure and both types in one
	// line, for a log line or a test failure.
	Implementation string

	// Name is [memory.Config.Name], so that two stores in one process can be
	// told apart.
	Name string

	// Engine is "read-mostly" or "balanced".
	Engine string

	// Structure names the table structure underneath.
	Structure string

	// Key and Value report what the two types cost the collector.
	Key, Value TypeDescriptor

	// GCPointersPerEntry is how many pointers the collector traces per entry:
	// the key's plus the value's.
	//
	// It excludes the map's own bookkeeping, which is the same convention the
	// byte engines report under, so that the two numbers can be compared. The
	// number that matters is how it scales: two per entry over ten million
	// entries is twenty million pointers chased on every mark phase, and zero
	// is zero however many entries there are.
	GCPointersPerEntry float64

	// BytesPerEntry is the size of a key and a value stored inline, excluding
	// anything either of them points at and excluding the map's own overhead.
	BytesPerEntry int

	// Shards is the number of independently written partitions.
	Shards int

	// MaxEntries is the bound, or zero for unbounded. A store at its bound
	// rejects with [iqkvs.ErrCapacity]; nothing here evicts.
	MaxEntries int64

	// Snapshot reports whether the store can produce a point-in-time view.
	Snapshot bool

	// Ordered reports whether a walk visits keys in a defined order. Neither
	// structure here does.
	Ordered bool

	// Expires reports whether a time-to-live may be set at all.
	Expires bool

	// Sweeper is [memory.ExpirationConfig.Sweeper], or empty for the pass over
	// every shard on [memory.ExpirationConfig.SweepInterval] that this store
	// makes by default. It is here because two stores that differ only in this
	// field differ in whether anything ever gives their memory back, and a
	// description that omitted it described both of them as the same store.
	Sweeper string

	// Expiration says how an expired entry stops being visible and whether
	// anything frees it.
	//
	// It is the vocabulary of [iqkvs.ExpirationModel] rather than a word of
	// this package's own, because it is the same question the byte store
	// answers in its own descriptor and a caller comparing the two should not
	// have to translate. A store whose strategy reclaims nothing of its own
	// accord is [iqkvs.LogicallyEnforced]: every read still filters against the
	// clock, so it is as correct as any other, and the memory stays until
	// something asks for it. Otherwise it is [iqkvs.NativeCoarse], or
	// [iqkvs.NativeExact] where the clock is read rather than ticked.
	Expiration iqkvs.ExpirationModel

	// Stats is [memory.Config.Stats]: how the read path accounts for itself,
	// and so what the read-side figures of [iqkvs.Stats] are. Off means they
	// are not there and [iqkvs.Stats.ReadAccounting] says so; exact means
	// every read was counted; sampled means they are estimates, multiplied
	// back from one read in a power of two, and [iqkvs.Stats.Sampled] says
	// so. It is here because two stores that differ only in this field differ
	// in what every read costs and in whether Hits is a count, and a
	// description that omitted it described both as the same store. The
	// notes say what the figures are in words, for the modes that count, and
	// for the sampled mode the note names the factor the store was built
	// with, which is [memory.Config.StatsSampleShift]'s doing rather than the
	// package's default whenever a caller set it.
	Stats memory.StatsMode

	// Notes are what a caller has to do differently, in prose, for the things no
	// field of this descriptor carries. It is empty for a store with nothing to
	// say.
	//
	// The slice belongs to whoever was handed the descriptor: it is copied out
	// on the way, so writing to it changes nothing the store will report to
	// anybody else. It is the one field here that is not a value, and so the
	// one that needed saying.
	Notes []string

	// ClonesValues reports whether [Config.CloneValue] was supplied, and so
	// whether a stored value is the caller's or the store's.
	ClonesValues bool

	// Hasher names the route a K takes to its hash: "maphash" for hash/maphash's
	// comparable hashing, which is the default and is what a
	// [memory.Config.Hasher] of the internal hash package's Maphash type
	// selects under its own seed, or "mix64" for the splitmix64 finaliser,
	// which a Mix64Hasher there selects for a key whose type is a builtin
	// integer. The names are the ones the bake-off's hash suite records its
	// candidates under. It is here because two stores that differ only in this
	// field differ in what every read pays to find its shard and in whether a
	// key set that floods one of them carries to the other, and a description
	// that omitted it described both as the same store.
	Hasher string
}

// describeStore builds the description once, at construction.
//
// It is built here rather than assembled on demand because a description is a
// string, and a store that built one per call would be inviting a hot path to
// pay for it.
//
// What is kept is therefore shared by every caller that ever asks, which is
// safe for a value and is not safe for a slice. The notes are the only slice in
// it, and the store hands out a copy of them rather than its own; see
// [genericStore.Descriptor].
func describeStore[V any](
	cfg Config[V], engine string, tr traits, key, value TypeDescriptor, counters memstats.Counters,
	hasher string,
) Descriptor {
	d := Descriptor{
		Hasher:             hasher,
		Name:               cfg.Memory.Name,
		Engine:             engine,
		Structure:          tr.name,
		Key:                key,
		Value:              value,
		GCPointersPerEntry: float64(key.Pointers + value.Pointers),
		BytesPerEntry:      key.Size + value.Size,
		Shards:             cfg.Memory.Shards,
		MaxEntries:         cfg.Memory.MaxEntries,
		Snapshot:           tr.snapshot,
		Ordered:            tr.ordered,
		Expires:            !cfg.Memory.Expiration.Disabled,
		Stats:              cfg.Memory.Stats,
		ClonesValues:       cfg.CloneValue != nil,
	}

	impl := engine + " generic (" + tr.name + "): K=" + key.String() + ", V=" + value.String() +
		"; " + pointerCount(key.Pointers+value.Pointers) + " traced per entry"
	if d.Expires {
		d.Sweeper = cfg.Memory.Expiration.Sweeper
		switch {
		case !reclaimsInBackground(d.Sweeper):
			d.Expiration = iqkvs.LogicallyEnforced
			// What a caller has to do differently is in no field above, so it is
			// said here. The model tells them nothing reclaims; this tells them
			// what to do about it.
			d.Notes = append(d.Notes, "expiry is enforced on read only: the configured "+
				"reclamation strategy never frees an expired entry by itself, so memory is "+
				"returned when the key is overwritten, when Sweep is called, or when a bound "+
				"would otherwise have refused a write")
			// And it is in the implementation line as well, because that line is
			// what reaches a log, and two stores that differ in whether anything
			// reclaims used to log the same sentence.
			impl += "; expiry " + d.Expiration.String() + " (" + d.Sweeper + ")"
		case cfg.Memory.Expiration.ClockResolution < 0:
			// The clock is read at every comparison rather than ticked, so an
			// entry stops being visible at the moment it was asked to.
			d.Expiration = iqkvs.NativeExact
		default:
			// The clock ticks rather than being read, so an expiry is honoured
			// to within one tick while the tick keeps time. A deadline is
			// measured from a reading taken at the write and rounds up, so
			// the imprecision can only keep a value alive too long.
			d.Expiration = iqkvs.NativeCoarse
		}
	}
	if note := counters.Note(); note != "" {
		// What a caller who reads Stats gets on the read side is in the field
		// above as a mode and here in words, because the field says which mode
		// and not what that does to the figures: a sampled Hits read as a
		// count is the misreading the note exists to prevent. A store with
		// statistics off carries no note, because it reports nothing and
		// Stats.ReadAccounting already says so.
		d.Notes = append(d.Notes, note)
		// And it is in the implementation line, because that line is what
		// reaches a log, and two stores that differ in what every read pays
		// should not log the same sentence.
		impl += "; read accounting " + counters.Mode()
	}
	if hasher != hasherMaphash {
		// The route a key takes to its hash is in the field above by name and
		// here in the line that reaches a log, because two stores that differ
		// in what every read pays to find its shard should not log the same
		// sentence. The default is not written out: a store that took the
		// route every store took before there was a choice describes itself
		// as it always has.
		impl += "; keys hashed by " + hasher
	}
	if d.Name != "" {
		impl = d.Name + ": " + impl
	}
	d.Implementation = impl
	return d
}

// checkPointerFree reports why a store cannot satisfy
// [Config.RequirePointerFree], naming the type and the field rather than the
// requirement, because the field is the thing the caller has to change.
func checkPointerFree(key, value TypeDescriptor) error {
	switch {
	case !value.PointerFree:
		return configErr("RequirePointerFree is set and the value type " + value.String() +
			" is not: the collector would trace " + pointerCount(value.Pointers) +
			" for every entry")
	case !key.PointerFree:
		return configErr("RequirePointerFree is set and the key type " + key.String() +
			" is not: a pointer-free value under such a key still costs " +
			pointerCount(key.Pointers) + " traced per entry")
	default:
		return nil
	}
}

// defaults fills in what a zero configuration leaves unset.
//
// The values repeat [memory.Config]'s own defaults, which are unexported there.
// Repeating them is the lesser of two evils: the alternative is a store whose
// shard count and sweep interval differ from the byte engines' for no reason a
// reader could discover, and the numbers themselves are placeholders that
// criteria 5 and 24 will replace on both sides at once.
func (c Config[V]) defaults() Config[V] {
	if c.Memory.Shards <= 0 {
		c.Memory.Shards = defaultShards
	}
	if c.Memory.Expiration.ClockResolution == 0 {
		c.Memory.Expiration.ClockResolution = defaultClockResolution
	}
	if c.Memory.Expiration.SweepInterval == 0 {
		c.Memory.Expiration.SweepInterval = defaultSweepInterval
	}
	if c.Memory.Expiration.SweepBudget == 0 {
		c.Memory.Expiration.SweepBudget = defaultSweepBudget
	}
	return c
}

// String renders the descriptor as its implementation line.
func (d Descriptor) String() string { return d.Implementation }
