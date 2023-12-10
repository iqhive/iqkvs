package iqkvs

import "time"

// Stats is a snapshot of a store's own counters.
//
// Not every store fills every field, and a zero read-side field means unknown
// rather than none: read accounting is off by default on the memory engines,
// because counting a read means writing to shared memory on the path that
// exists not to. Which fields are populated is documented by each store, and
// [Stats.ReadAccounting] says whether the read-side numbers mean anything.
type Stats struct {
	// ReadAccounting says whether the read-side traffic fields below are
	// meaningful. When false they are zero because nothing was counted, not
	// because nothing happened.
	ReadAccounting bool
	// Sampled says that read-side figures are extrapolated from a sample rather
	// than counted exactly.
	Sampled bool

	// Traffic.
	Gets, Hits, Misses uint64
	Sets, Deletes      uint64
	Batches, BatchKeys uint64

	// Lifecycle.
	Expired  uint64
	Evicted  uint64
	Rejected uint64 // writes refused because a capacity limit was reached

	// Size, logical and physical.
	Entries    int64
	KeyBytes   int64
	ValueBytes int64
	IndexBytes int64
	ArenaBytes int64
	ArenaWaste int64

	// GCPointersPerEntry is how many pointers the garbage collector must trace
	// per entry, for the layout in use.
	//
	// It is computed from the layout rather than observed at run time, because
	// Go exposes no way to count them, and it is reported because it decides
	// how mark time scales: a layout with none is invisible to the collector no
	// matter how many entries it holds.
	GCPointersPerEntry float64

	// ObservedReadWriteRatio is reads divided by writes as this store actually
	// saw them, so that a caller can tell whether the engine they chose matches
	// the workload they have. It is zero when read accounting is off.
	ObservedReadWriteRatio float64

	// Read-mostly engine.
	//
	// The three publication counters are separate because a read-mostly engine
	// that splits its writes by class is claiming those classes cost different
	// amounts, and a benchmark cannot check that claim if two of them share a
	// counter. StructuralPublications counts writes that change the set of
	// keys, PayloadPublications writes that store new value bytes under an
	// existing key, and MetadataPublications writes that change only an
	// entry's bookkeeping, such as an expiry, or rewrite a value with what is
	// already stored. An engine that does not distinguish them leaves the ones
	// it does not count at zero.
	Publications           uint64
	StructuralPublications uint64
	PayloadPublications    uint64
	MetadataPublications   uint64
	Compactions            uint64
	OverlayEntries         uint64
	OverlayHits            uint64
	RebuildNanosTotal      uint64
	RebuildNanosMax        uint64
	PeakRebuildBytes       int64

	// SupersededTablesLive is the number of replaced tables still held alive by
	// a reader, a snapshot or a zero-copy result.
	//
	// It exists to make the retention hazard observable. A zero-copy read keeps
	// its whole backing table alive, so a caller holding one for a long time
	// can pin far more memory than the value's size suggests. Without this
	// number that shows up only as unexplained memory growth.
	SupersededTablesLive int64
	// SupersededRetainedNanosMax is the longest a replaced table has stayed
	// alive.
	SupersededRetainedNanosMax uint64

	// Balanced engine.
	Resizes              uint64
	ShardLockContentions uint64
	OverflowBuckets      uint64
	ProbeLengthSum       uint64
	Tombstones           uint64

	// Expiry.
	SweepRuns      uint64
	SweepReclaimed uint64
	ExpiryBacklog  int64

	// Watches.
	Watchers        int64
	EventsDelivered uint64
	EventsDropped   uint64

	// Generic stores.
	//
	// PointerFreeValues reports whether the value type contains no pointers. A
	// pointer-free layout is only invisible to the garbage collector if the
	// values stored in it are too, and a single pointer-bearing field
	// reintroduces the full cost.
	PointerFreeValues bool

	// Latency, when the store is configured to measure it.
	GetP50, GetP99, GetP999 time.Duration
	SetP50, SetP99          time.Duration
}

// HitRatio returns hits divided by gets, or -1 when read accounting is off and
// the answer is therefore unknown.
//
// It returns -1 rather than 0 because zero is a legitimate hit ratio, and a
// caller that cannot tell "no hits" from "not counted" will eventually alert on
// the wrong one.
func (s Stats) HitRatio() float64 {
	if !s.ReadAccounting || s.Gets == 0 {
		return -1
	}
	return float64(s.Hits) / float64(s.Gets)
}
