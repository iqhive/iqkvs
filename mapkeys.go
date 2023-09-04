package iqkvs

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

// KeyMapper transforms keys on their way to and from a store.
//
// It exists for backends whose key rules a program's natural keys do not
// satisfy: one that forbids spaces, or caps keys at 250 bytes, or accepts only
// a restricted alphabet. Rather than force every call site to encode, the
// mapping happens once, in one place.
type KeyMapper interface {
	// To converts a caller's key into the stored form.
	To(key string) (string, error)

	// From converts a stored key back. It reports false for a key this mapper
	// did not produce, which a scan uses to skip keys that are not its own.
	//
	// A mapper that cannot reverse its transformation, such as a hash, returns
	// false always. That is honest and it costs the store its enumeration: a
	// scan cannot return keys it cannot express.
	From(stored string) (string, bool)

	// Name identifies the mapping, for the descriptor.
	Name() string
}

// MappedStore is a store whose keys pass through a [KeyMapper].
type MappedStore struct {
	inner  Store
	mapper KeyMapper
	desc   Descriptor

	// features is what callers see; innerFeatures is what this wrapper
	// forwards through. Forwarding through its own set would call itself.
	features      FeatureSet
	innerFeatures FeatureSet
	// reversible records whether the mapper can recover a caller's key. When it
	// cannot, enumeration is not offered rather than returning keys the caller
	// cannot use.
	reversible bool
}

// MapKeys returns a store whose keys are transformed by mapper.
func MapKeys(inner Store, mapper KeyMapper) *MappedStore {
	switch {
	case inner == nil:
		panic("iqkvs: MapKeys requires a store")
	case mapper == nil:
		panic("iqkvs: MapKeys requires a mapper")
	}

	// Probed once, with a key the mapper is certain to accept, rather than
	// asked: a mapper that says it is reversible and is not would produce a
	// store whose scans return unusable keys.
	const probe = "iqkvs-reversibility-probe"
	reversible := false
	if stored, err := mapper.To(probe); err == nil {
		if back, ok := mapper.From(stored); ok && back == probe {
			reversible = true
		}
	}

	rebuild := Rebuild{Wrapper: "mapkeys(" + mapper.Name() + ")"}
	if !reversible {
		// Enumeration would yield stored keys the caller cannot map back, and
		// prefix operations would apply to the transformed keyspace rather than
		// the caller's, where a prefix may mean nothing at all.
		rebuild.Drop = CapScan | CapOrderedScan | CapConsistentScan |
			CapWatch | CapWatchValues | CapWatchPrev |
			CapPrefixDelete | CapPrefixLen | CapImage
	} else {
		// Even a reversible mapping need not preserve order or prefixes.
		rebuild.Drop = CapOrderedScan | CapPrefixDelete | CapPrefixLen | CapImage
	}

	m := &MappedStore{inner: inner, mapper: mapper, reversible: reversible}
	m.desc = RebuildDescriptor(inner, rebuild)
	m.innerFeatures = FeaturesOf(inner)
	m.features = FeatureSetOf(m).Without(^m.desc.Capabilities)
	return m
}

// Descriptor describes the mapped store.
func (m *MappedStore) Descriptor() Descriptor { return m.desc }

// Features returns the optional interfaces this store still offers.
func (m *MappedStore) Features() FeatureSet { return m.features }

// Unwrap returns the store underneath, whose keys are the transformed ones.
func (m *MappedStore) Unwrap() Store { return m.inner }

// Get returns the value stored under key.
func (m *MappedStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	mapped, err := m.mapper.To(key)
	if err != nil {
		return nil, false, m.mapErr(OpGet, err)
	}
	return m.inner.Get(ctx, mapped)
}

// Set stores value under key.
func (m *MappedStore) Set(ctx context.Context, key string, value []byte) error {
	mapped, err := m.mapper.To(key)
	if err != nil {
		return m.mapErr(OpSet, err)
	}
	return m.inner.Set(ctx, mapped, value)
}

// Delete removes key.
func (m *MappedStore) Delete(ctx context.Context, key string) error {
	mapped, err := m.mapper.To(key)
	if err != nil {
		return m.mapErr(OpDelete, err)
	}
	return m.inner.Delete(ctx, mapped)
}

// Close closes the store underneath, if it owns anything.
func (m *MappedStore) Close() error { return Close(m.inner) }

// SetTTL stores value under key with an expiry.
func (m *MappedStore) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := m.innerFeatures.TTLWriter()
	if !ok {
		return m.unsupported(OpSet)
	}
	mapped, err := m.mapper.To(key)
	if err != nil {
		return m.mapErr(OpSet, err)
	}
	return w.SetTTL(ctx, mapped, value, ttl)
}

// Exists reports whether key is present.
func (m *MappedStore) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := m.innerFeatures.Exister()
	if !ok {
		return false, m.unsupported(OpExists)
	}
	mapped, err := m.mapper.To(key)
	if err != nil {
		return false, m.mapErr(OpExists, err)
	}
	return e.Exists(ctx, mapped)
}

// Increment adds delta to the value under key.
func (m *MappedStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := m.innerFeatures.Counter()
	if !ok {
		return 0, m.unsupported(OpIncrement)
	}
	mapped, err := m.mapper.To(key)
	if err != nil {
		return 0, m.mapErr(OpIncrement, err)
	}
	return c.Increment(ctx, mapped, delta, ttl)
}

// Scan yields entries whose keys map back into the caller's keyspace.
func (m *MappedStore) Scan(ctx context.Context, o ScanOptions) PairVisitor[ScanEntry, error] {
	sc, ok := m.innerFeatures.Scanner()
	if !ok {
		return ScanError(m.unsupported(OpScan))
	}
	// The caller's prefix has no meaning in the transformed keyspace, so it is
	// applied after mapping back rather than passed through.
	callerPrefix := o.Prefix
	o.Prefix = ""

	inner := sc.Scan(ctx, o)
	return func(yield func(ScanEntry, error) bool) {

		advance, finish := sequtil.Pull2(inner)
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			if err != nil {
				yield(ScanEntry{}, err)
				return
			}
			key, ok := m.mapper.From(entry.Key)
			if !ok {
				continue
			}
			if callerPrefix != "" && !hasPrefix(key, callerPrefix) {
				continue
			}
			entry.Key = key
			if !yield(entry, nil) {
				return
			}

		}
		finish(

		// Keys yields the keys that map back into the caller's keyspace.
		)

	}
}

func (m *MappedStore) Keys(ctx context.Context, o ScanOptions) PairVisitor[string, error] {
	sc, ok := m.innerFeatures.Scanner()
	if !ok {
		return KeyScanError(m.unsupported(OpScan))
	}
	callerPrefix := o.Prefix
	o.Prefix = ""

	inner := sc.Keys(ctx, o)
	return func(yield func(string, error) bool) {

		advance2, finish2 := sequtil.Pull2(inner)
		defer finish2()
		for {
			stored, err, available2 := advance2()
			if !available2 {
				break
			}

			if err != nil {
				yield("", err)
				return
			}
			key, ok := m.mapper.From(stored)
			if !ok {
				continue
			}
			if callerPrefix != "" && !hasPrefix(key, callerPrefix) {
				continue
			}
			if !yield(key, nil) {
				return
			}

		}
		finish2(

		// Ping reports whether the backend responds.
		)

	}
}

func (m *MappedStore) Ping(ctx context.Context) error {
	p, ok := m.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

func (m *MappedStore) mapErr(op Operation, err error) error {
	return &OpError{
		Operation: op, Driver: m.desc.Driver, Kind: KindInvalid,
		Retry: RetryNever, Err: err,
	}
}

func (m *MappedStore) unsupported(op Operation) error {
	return &OpError{
		Operation: op, Driver: m.desc.Driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
