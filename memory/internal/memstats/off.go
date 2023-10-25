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
//
// Off counts writes no more than it counts reads. The claim that write-side
// accounting is free holds for the modes that count at all; a store that wants
// exact write counts and no read cost wants [Exact], whose write-side methods
// are what it would have written by hand.
type Off struct{}

// NewOff returns counters that count nothing.
func NewOff() Off { return Off{} }

// Hit records nothing.
func (Off) Hit() {}

// Miss records nothing.
func (Off) Miss() {}

// Write records nothing.
func (Off) Write() {}

// Delete records nothing.
func (Off) Delete() {}

// Expire records nothing.
func (Off) Expire() {}

// Evict records nothing.
func (Off) Evict() {}

// Snapshot reports that nothing was counted and leaves every counter of dst
// untouched, so a fresh [iqkvs.Stats] keeps its zeroes.
//
// It writes the two flags rather than leaving them alone, because a Stats value
// reused across snapshots must not carry a stale claim that its read-side
// figures mean something.
func (Off) Snapshot(dst *iqkvs.Stats) {
	dst.ReadAccounting = false
	dst.Sampled = false
}

// Mode returns "off".
func (Off) Mode() string { return "off" }
