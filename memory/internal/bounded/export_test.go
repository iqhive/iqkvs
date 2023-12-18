package bounded

import (
	"fmt"
	"reflect"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// ShardTypeForTest exposes the shard's layout to the package's external test.
func ShardTypeForTest() reflect.Type { return goutil.TypeFor[shard]() }

// EntryTypeForTest exposes the type a shard's table stores, so that the
// external test can count what the collector traces rather than trust a
// constant.
func EntryTypeForTest() reflect.Type { return goutil.TypeFor[entry]() }

// OwnerTypeForTest exposes the identifier map's value type, for the same
// counting.
func OwnerTypeForTest() reflect.Type { return goutil.TypeFor[owner]() }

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
		i := i
		{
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
	}
	return nil
}
