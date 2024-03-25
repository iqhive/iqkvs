package bounded

import (
	"fmt"
	"reflect"
)

// ShardTypeForTest exposes the shard's layout to the package's external test.
func ShardTypeForTest() reflect.Type { return reflect.TypeFor[shard]() }

// EntryTypeForTest exposes the type a shard's table stores, so that the
// external test can count what the collector traces rather than trust a
// constant.
func EntryTypeForTest() reflect.Type { return reflect.TypeFor[entry]() }

// OwnerTypeForTest exposes the identifier map's value type, for the same
// counting.
func OwnerTypeForTest() reflect.Type { return reflect.TypeFor[owner]() }

// ClaimedGCPointersPerEntry is what Traits reports, exposed so that the layout
// test can hold the claim to the structures it is a claim about.
const ClaimedGCPointersPerEntry = gcPointersPerEntry

// CheckInvariantsForTest reports the first way in which a shard's table, its
// identifier map, its eviction policy and its bound have stopped agreeing.
//
// The three have to be kept in step by hand on every path that adds or removes
// an entry, and a divergence is silent: the store keeps answering, and the
// policy starts choosing victims that are not there or refusing to name ones
// that are. This is what the churn and concurrency tests assert against.
func (t *Table) CheckInvariantsForTest() error {
	for i := range t.shards {
		s := &t.shards[i]
		s.mu.RLock()
		n, keys, pol, capacity := s.tbl.Len(), len(s.keys), s.pol.Len(), s.capacity
		var missing string
		s.tbl.Range(func(k string, e entry) bool {
			o, ok := s.keys[e.id]
			if !ok || o.key != k {
				missing = k
				return false
			}
			return true
		})
		s.mu.RUnlock()

		switch {
		case n != keys:
			return fmt.Errorf("shard %d holds %d entries and %d identifiers", i, n, keys)
		case n != pol:
			return fmt.Errorf("shard %d holds %d entries and its policy tracks %d", i, n, pol)
		case int64(n) > capacity:
			return fmt.Errorf("shard %d holds %d entries with a capacity of %d", i, n, capacity)
		case missing != "":
			return fmt.Errorf("shard %d holds key %q under an identifier the map does not resolve", i, missing)
		}
	}
	return nil
}

// SamplingForTest reports how far the shards' read sampling has advanced, added
// up, so that the external test can see whether a read wrote anything at all.
func (t *Table) SamplingForTest() uint64 {
	var n uint64
	for i := range t.shards {
		n += t.shards[i].sampling.Load()
	}
	return n
}

// FilterEstimateForTest reports what a key's shard's admission filter makes of
// that key, so that the external test can count the sightings a write path
// recorded rather than infer them from whether a later write was admitted.
//
// It returns zero for a store with no filter, and for a filter that keeps no
// estimate, because neither can answer the question and neither is what a test
// of the counting is built on.
func (t *Table) FilterEstimateForTest(h uint64) uint32 {
	a := t.admissionFor(h)
	if a == nil {
		return 0
	}
	est, ok := a.filter.(interface{ Estimate(uint64) uint32 })
	if !ok {
		return 0
	}
	return est.Estimate(h)
}
