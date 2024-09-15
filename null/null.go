// Package null provides a store that keeps nothing.
//
// Writes succeed and reads always miss. It exists so that caching can be turned
// off by configuration rather than by a branch at every call site: a program
// that reaches for a cache through an interface can be handed this one and
// behaves correctly, just without a cache.
//
// It is also the sharpest test of whether calling code treats a miss as an
// ordinary outcome. Code that works against this store works when a real cache
// is cold, evicts, or is restarted.
package null

import (
	"context"
	"iter"
	"time"

	"github.com/iqhive/iqkvs"
)

// Store keeps nothing.
type Store struct{}

// New returns a store that keeps nothing.
func New() Store { return Store{} }

// Descriptor describes the store honestly: it accepts writes, it evicts them
// immediately, and it is not durable in any sense.
func (Store) Descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch |
		iqkvs.CapScan | iqkvs.CapLen | iqkvs.CapExactLen |
		iqkvs.CapBytes | iqkvs.CapExactBytes | iqkvs.CapClear | iqkvs.CapFlush |
		iqkvs.CapEmptyKey | iqkvs.CapBinaryKey

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}

	return iqkvs.Descriptor{
		Driver:         "null",
		Implementation: "discards every write",
		Profile:        iqkvs.ProfileCache,
		Capabilities:   caps,
		Support:        support,
		Probed:         true,
		// The one field that matters here: everything written is discarded at
		// once, which is eviction taken to its limit. A caller who requires no
		// eviction is correctly turned away.
		Retention:   iqkvs.MayEvict,
		Durability:  iqkvs.Volatile,
		Consistency: iqkvs.ProcessLinearizable,
		Atomicity:   iqkvs.SingleKey,
		Ordering:    iqkvs.Unordered,
		Expiration:  iqkvs.NativeExact,
		TTL:         iqkvs.TTLDescriptor{Resolution: time.Nanosecond},
		// An empty enumeration is trivially sorted and trivially a point in
		// time, and this used to say both beside a capability set with
		// neither and an unordered ordering. It now says neither, like the
		// capability set, nor that an enumeration resumes from a cursor, and
		// a scan refuses all three.
		Scan:  iqkvs.ScanDescriptor{},
		Watch: iqkvs.WatchDescriptor{Tier: iqkvs.WatchUnsupported},
	}
}

// Get always reports a miss.
func (Store) Get(context.Context, string) ([]byte, bool, error) { return nil, false, nil }

// Set discards the value and reports success.
func (Store) Set(context.Context, string, []byte) error { return nil }

// Delete succeeds, there being nothing to remove.
func (Store) Delete(context.Context, string) error { return nil }

// SetTTL discards the value and reports success.
func (Store) SetTTL(_ context.Context, _ string, _ []byte, ttl time.Duration) error {
	// The expiry is still validated. A store that accepted an invalid one would
	// let a bug through that every other store rejects, which defeats the point
	// of being able to substitute it.
	return iqkvs.ValidateTTL(ttl)
}

// Exists always reports absent.
func (Store) Exists(context.Context, string) (bool, error) { return false, nil }

// GetMany reports every key absent.
func (Store) GetMany(_ context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	for _, k := range keys {
		dst = append(dst, iqkvs.GetResult{Key: k})
	}
	return dst, nil
}

// SetMany discards every item.
func (Store) SetMany(_ context.Context, items []iqkvs.SetItem) error {
	for _, it := range items {
		if it.TTL < 0 {
			return iqkvs.ValidateTTL(it.TTL)
		}
	}
	return nil
}

// DeleteMany succeeds.
func (Store) DeleteMany(context.Context, []string) error { return nil }

// Scan yields nothing. It refuses a range, a reverse walk, a consistent walk
// and a resumption from a cursor, none of which [Store.Descriptor] offers.
func (Store) Scan(_ context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	if err := checkScan(o); err != nil {
		return iqkvs.ScanError(err)
	}
	return func(func(iqkvs.ScanEntry, error) bool) {}
}

// Keys yields nothing. It refuses a range, a reverse walk, a consistent walk
// and a resumption from a cursor, none of which [Store.Descriptor] offers.
func (Store) Keys(_ context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	if err := checkScan(o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return func(func(string, error) bool) {}
}

// checkScan refuses an invalid enumeration, and one asking for an order, a
// single point in time or a resumption from a cursor, none of which this store
// advertises.
//
// The memory engines and drivers that enumerate without an order refuse a
// range and a reverse walk, those that enumerate without a single point in
// time refuse a consistent walk, and every driver whose scans are not
// resumable refuses a cursor. This one answered all of them with nothing, so
// code that asks an unordered store for a range, or hands a store a cursor
// another store produced, passed against it and failed against the store it
// stood in for, which is the one thing substituting it must not do.
func checkScan(o iqkvs.ScanOptions) error {
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Direction == iqkvs.Reverse || o.Start != "" || o.End != "" || o.Consistent || o.Cursor != "" {
		return &iqkvs.OpError{
			Operation: iqkvs.OpScan, Driver: "null", Kind: iqkvs.KindUnsupported,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
		}
	}
	return nil
}

// Len reports zero.
func (Store) Len(context.Context) (int64, error) { return 0, nil }

// Bytes reports zero.
func (Store) Bytes(context.Context) (int64, error) { return 0, nil }

// Clear succeeds.
func (Store) Clear(context.Context) error { return nil }

// Flush succeeds.
func (Store) Flush(context.Context) error { return nil }

// Ping succeeds.
func (Store) Ping(context.Context) error { return nil }

// Stats reports a store holding nothing.
func (Store) Stats() iqkvs.Stats { return iqkvs.Stats{} }
