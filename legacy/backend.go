package legacy

import (
	"time"

	"github.com/iqhive/iqkvs"
)

// Backend names which of the incumbent's three implementations is underneath
// an imported store.
//
// It exists because a descriptor has to answer questions the interface cannot:
// whether reads may be stale, whether data outlives the process, whether the
// store discards entries on its own. The three incumbent backends answer those
// differently, and [GenericKVStore] is the same nine methods whichever one it
// is, so the only way to publish the truth is for the caller to say which they
// have. A caller that does not say gets the weakest answer that is true of all
// three, which is what an honest descriptor says when it does not know.
type Backend uint8

// The incumbent's backends.
const (
	// BackendUnknown is the default: no claim beyond what is true of all three.
	BackendUnknown Backend = iota
	// BackendMemory is KVSMemory, over patrickmn/go-cache in this process.
	BackendMemory
	// BackendRedis is KVSRedis, over redigo with a hand-written pool.
	BackendRedis
	// BackendBigtable is KVSBigTable, over cloud.google.com/go/bigtable.
	BackendBigtable
)

// String returns the backend's name, which is also the implementation name the
// descriptor reports.
func (b Backend) String() string {
	switch b {
	case BackendMemory:
		return "kvsmemory"
	case BackendRedis:
		return "kvsredis"
	case BackendBigtable:
		return "kvsbigtable"
	case BackendUnknown:
		return "incumbent"
	default:
		return "incumbent"
	}
}

// guarantees returns the descriptor fields that depend on which backend is
// underneath.
//
// Each line is a fact about that backend and not a preference. The unknown case
// is the weakest of the three in every field, because a descriptor that claimed
// more than the store underneath could deliver would be worse than one that
// claimed nothing.
func (b Backend) guarantees() (p iqkvs.Profile, r iqkvs.Retention, d iqkvs.Durability, c iqkvs.Consistency, e iqkvs.ExpirationModel) {
	switch b {
	case BackendMemory:
		// go-cache holds everything in this process, discards nothing except
		// by expiry or by request, and filters expired entries on read while a
		// janitor reclaims them later.
		return iqkvs.ProfileVolatileKV, iqkvs.NoEviction, iqkvs.ProcessLocal,
			iqkvs.ProcessLinearizable, iqkvs.LogicallyEnforced

	case BackendRedis:
		// A Redis server may evict under maxmemory, which is a server setting
		// this adapter does not read, and expires keys itself.
		return iqkvs.ProfileCache, iqkvs.RetentionBackendConfigured, iqkvs.OSBuffered,
			iqkvs.Linearizable, iqkvs.NativeExact

	case BackendBigtable:
		// Bigtable is replicated and durable, and StorageExpire returns
		// "Not implemented (Not practical with bigtable)" for every key
		// (storage_bigtable.go:215), so there is no expiry at all.
		return iqkvs.ProfileDurableKV, iqkvs.NoEviction, iqkvs.Replicated,
			iqkvs.Eventual, iqkvs.ExpirationUnsupported

	default:
		// True of all three: a cache may evict, nothing survives the process,
		// a read may be stale, and an expiry happens near the time asked for.
		return iqkvs.ProfileCache, iqkvs.MayEvict, iqkvs.Volatile,
			iqkvs.Eventual, iqkvs.ApproximateExpiration
	}
}

// capabilities returns what an imported store of this backend can do.
//
// Only Bigtable differs, and it differs in one thing: its StorageExpire always
// fails, so a TTL capability over it would be a capability that is never
// honoured, which is the exact defect the descriptor contract exists to remove.
func (b Backend) capabilities() iqkvs.Capability {
	base := iqkvs.CapExists | iqkvs.CapCounter
	if b == BackendBigtable {
		return base
	}
	return base | iqkvs.CapTTL
}

// expireHidesAMiss reports whether StorageExpire may return nil for a key that
// is not there.
//
// KVSRedis does, because EXPIRE reports an absent key as a zero rather than as
// an error (storage_redis.go:198). A backend nobody named may be KVSRedis.
func (b Backend) expireHidesAMiss() bool {
	return b == BackendRedis || b == BackendUnknown
}

// ttl returns the expiries an imported store of this backend accepts.
func (b Backend) ttl() iqkvs.TTLDescriptor {
	if b == BackendBigtable {
		return iqkvs.TTLDescriptor{}
	}
	// StorageExpire takes a whole number of seconds and nothing finer can be
	// asked for, so an expiry is rounded up to the next second.
	return iqkvs.TTLDescriptor{Min: time.Second, Resolution: time.Second}
}
