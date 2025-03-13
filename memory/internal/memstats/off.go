package memstats

import "github.com/iqhive/iqkvs"

// Off counts nothing.
//
// Every recording method has an empty body and a value receiver on an empty
// struct, so the compiler inlines each call away and a read touches no shared
// memory at all. This is the mode a store picks when it would rather have the
// read path than the numbers.
//
// A zero read-side figure in a snapshot taken from Off means UNKNOWN, not none.
// Nothing was counted, so nothing can be concluded: a caller who reads a zero
// hit count as "this store served no hits" has been misled, and would alert on
// a cache that is in fact working perfectly. [iqkvs.Stats.ReadAccounting] is
// how that distinction is carried, [Off.Snapshot] sets it false, and
// [iqkvs.Stats.HitRatio] returns -1 rather than 0 for the same reason.
type Off struct{}

// NewOff returns counters that count nothing.
func NewOff() Off { return Off{} }

// Hit records nothing.
func (Off) Hit() {}

// Miss records nothing.
func (Off) Miss() {}

// Batch records nothing.
func (Off) Batch(hits, misses uint64) {}

// Snapshot reports that nothing was counted. It writes the read-side fields it
// owns to their zero values rather than leaving them alone, because a Stats
// value reused across snapshots must not carry a stale claim, or a stale
// figure, from a mode that counted. Every other field of dst is left as the
// store filled it, so a fresh [iqkvs.Stats] keeps its zeroes.
func (Off) Snapshot(dst *iqkvs.Stats) {
	dst.ReadAccounting = false
	dst.Sampled = false
	dst.Gets = 0
	dst.Hits = 0
	dst.Misses = 0
	dst.ObservedReadWriteRatio = 0
}

// Mode returns "off".
func (Off) Mode() string { return "off" }

// Note returns nothing to say: a snapshot from this mode reports no read-side
// figure, and says so through [iqkvs.Stats.ReadAccounting].
func (Off) Note() string { return "" }
