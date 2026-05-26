package nats

import (
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// descriptor describes the store from the bucket's configuration, which Open
// read from the server.
func (s *Store) descriptor() iqkvs.Descriptor {
	info := s.stream.CachedInfo()
	caps := iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter | iqkvs.CapSwap |
		iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapPersistent | iqkvs.CapDistributed
	if s.ttl {
		caps |= iqkvs.CapTTL
	}
	if s.enc != nil {
		caps |= iqkvs.CapBinaryKey
	}
	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	// A read and a publish conditioned on the revision the read saw: the
	// server refuses the publish if anything was written in between, so each
	// of these is atomic, and each is composed.
	for _, c := range []iqkvs.Capability{iqkvs.CapValueCAS, iqkvs.CapCounter, iqkvs.CapSwap} {
		support[c] = iqkvs.EmulatedStrong
	}

	notes := []string{
		"a key's version is its revision, the stream sequence of its last message",
		"value compare-and-swap, counters and swap are a read and a publish conditioned on the revision read",
		keyNote(s.enc),
		"a scan is the bucket's key list, unordered, with each value read as it is yielded",
	}
	durability := iqkvs.OSBuffered
	switch {
	case info.Config.Storage == jetstream.MemoryStorage:
		durability = iqkvs.Volatile
		notes = append(notes, "the bucket is held in memory and does not survive a server restart")
	case info.Config.Replicas > 1:
		durability = iqkvs.Replicated
	default:
		notes = append(notes, "a single-replica file bucket is synced on the server's interval, not on every write")
	}
	retention := iqkvs.NoEviction
	if info.Config.MaxAge > 0 || info.Config.MaxBytes > 0 || info.Config.MaxMsgs > 0 {
		retention = iqkvs.RetentionBackendConfigured
		notes = append(notes, "the bucket has an age, size or count limit, so the server may remove keys nobody deleted")
	}

	expiration := iqkvs.ExpirationUnsupported
	var ttl iqkvs.TTLDescriptor
	switch {
	case s.ttl:
		expiration = iqkvs.NativeCoarse
		ttl = iqkvs.TTLDescriptor{Min: s.minTTL, Resolution: time.Second}
		notes = append(notes, "an expiry is the message's own TTL, rounded up to a second; touching or persisting a key writes it again with a new revision")
		if s.minTTL > time.Second {
			notes = append(notes, "the bucket keeps history with delete markers, so the server raises every expiry to the marker TTL, "+
				s.minTTL.String()+"; a shorter one is kept for that long")
		}
	default:
		notes = append(notes, "the bucket does not allow per-message TTLs, or keeps history without delete markers, so there is no per-key expiry")
	}

	implementation := "nats (" + s.cfg.Bucket + ")"
	if s.cfg.Name != "" {
		implementation = s.cfg.Name + ": " + implementation
	}
	return iqkvs.Descriptor{
		Driver:          driverName,
		Implementation:  implementation,
		Profile:         iqkvs.ProfileCoordinationKV,
		Capabilities:    caps,
		Support:         support,
		Probed:          true,
		Notes:           notes,
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.TxnNone,
		Retention:       retention,
		Durability:      durability,
		Consistency:     iqkvs.Linearizable,
		Atomicity:       iqkvs.SingleKey,
		Ordering:        iqkvs.Unordered,
		Expiration:      expiration,
		TTL:             ttl,
		Scan:            iqkvs.ScanDescriptor{MayMiss: true, ServerSide: true},
		Watch: iqkvs.WatchDescriptor{
			Tier:                iqkvs.WatchRevisioned,
			ValueBearing:        true,
			SubjectToCompaction: true,
		},
		Limits: s.limits(),
	}
}

// Features returns the interfaces this store offers, which excludes the
// expiry interfaces over a bucket that cannot expire a key.
func (s *Store) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
}

func keyNote(enc driverutil.KeyEncoder) string {
	if enc == nil {
		return "keys are subject tokens: letters, digits and -/_=. only, checked before anything is sent"
	}
	return "keys are encoded with unpadded url-safe base64, so any bytes are a key and other clients see the encoding"
}
