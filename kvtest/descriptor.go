package kvtest

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/iqhive/iqkvs"
)

// Descriptor rendering, for anything that writes a store's description down.
//
// Shared rendering prevents snapshots and live inspection tools from assigning
// different meanings to the same fields. A capture describes its own backend
// and configuration; deployment-dependent properties require inspecting the
// actual store.
//
// Every enumerated field is written as a word rather than as a number, so that
// a file committed for years does not change meaning when a constant is
// inserted above another, and every duration is written as text, because a
// number of nanoseconds in a committed file is read by a person.

// DescriptorDoc is a descriptor in the shape it is written down in.
type DescriptorDoc struct {
	Driver         string            `json:"driver"`
	Implementation string            `json:"implementation"`
	Revision       string            `json:"revision,omitempty"`
	Profile        string            `json:"profile"`
	Probed         bool              `json:"probed"`
	Capabilities   map[string]string `json:"capabilities"`

	CounterEncoding string `json:"counter_encoding"`
	TxnIsolation    string `json:"txn_isolation"`
	Retention       string `json:"retention"`
	Durability      string `json:"durability"`
	Consistency     string `json:"consistency"`
	Atomicity       string `json:"atomicity"`
	Ordering        string `json:"ordering"`
	Expiration      string `json:"expiration"`

	TTL    TTLDoc    `json:"ttl"`
	Scan   ScanDoc   `json:"scan"`
	Watch  WatchDoc  `json:"watch"`
	Limits LimitsDoc `json:"limits"`

	Notes []string `json:"notes,omitempty"`
}

// TTLDoc is the expiry record.
//
// It and [ScanDoc], [WatchDoc] and [LimitsDoc] mirror the descriptor's nested
// records. The durations are rendered as text for the reason the enumerations
// are: a number of nanoseconds in a committed file is read by a person.
type TTLDoc struct {
	Min        string `json:"min"`
	Max        string `json:"max"`
	Resolution string `json:"resolution"`
}

// ScanDoc is the enumeration record.
type ScanDoc struct {
	Ordered      bool `json:"ordered"`
	Snapshot     bool `json:"snapshot"`
	MayDuplicate bool `json:"may_duplicate"`
	MayMiss      bool `json:"may_miss"`
	Resumable    bool `json:"resumable"`
	ServerSide   bool `json:"server_side"`
}

// WatchDoc is the subscription record.
type WatchDoc struct {
	Tier                string `json:"tier"`
	ValueBearing        bool   `json:"value_bearing"`
	PrevBearing         bool   `json:"prev_bearing"`
	SubjectToCompaction bool   `json:"subject_to_compaction"`
}

// LimitsDoc is the published limits.
type LimitsDoc struct {
	MaxKeyBytes     int   `json:"max_key_bytes"`
	MaxValueBytes   int   `json:"max_value_bytes"`
	MaxBatchOps     int   `json:"max_batch_ops"`
	MaxBatchBytes   int   `json:"max_batch_bytes"`
	MaxTxnOps       int   `json:"max_txn_ops"`
	MaxEntries      int64 `json:"max_entries"`
	ConfigDependent bool  `json:"config_dependent"`
}

// Describe renders a live descriptor into the shape that is written down.
func Describe(d iqkvs.Descriptor) DescriptorDoc {
	caps := map[string]string{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if d.Capabilities&bit == 0 {
			continue
		}
		caps[bit.String()] = d.SupportFor(bit).String()
	}
	return DescriptorDoc{
		Driver:          d.Driver,
		Implementation:  d.Implementation,
		Revision:        d.Revision,
		Profile:         d.Profile.String(),
		Probed:          d.Probed,
		Capabilities:    caps,
		CounterEncoding: d.CounterEncoding.String(),
		TxnIsolation:    d.TxnIsolation.String(),
		Retention:       d.Retention.String(),
		Durability:      d.Durability.String(),
		Consistency:     d.Consistency.String(),
		Atomicity:       d.Atomicity.String(),
		Ordering:        d.Ordering.String(),
		Expiration:      d.Expiration.String(),
		TTL: TTLDoc{
			Min:        descriptorDuration(d.TTL.Min),
			Max:        descriptorDuration(d.TTL.Max),
			Resolution: descriptorDuration(d.TTL.Resolution),
		},
		Scan: ScanDoc{
			Ordered:      d.Scan.Ordered,
			Snapshot:     d.Scan.Snapshot,
			MayDuplicate: d.Scan.MayDuplicate,
			MayMiss:      d.Scan.MayMiss,
			Resumable:    d.Scan.Resumable,
			ServerSide:   d.Scan.ServerSide,
		},
		Watch: WatchDoc{
			Tier:                d.Watch.Tier.String(),
			ValueBearing:        d.Watch.ValueBearing,
			PrevBearing:         d.Watch.PrevBearing,
			SubjectToCompaction: d.Watch.SubjectToCompaction,
		},
		Limits: LimitsDoc{
			MaxKeyBytes:     d.Limits.MaxKeyBytes,
			MaxValueBytes:   d.Limits.MaxValueBytes,
			MaxBatchOps:     d.Limits.MaxBatchOps,
			MaxBatchBytes:   d.Limits.MaxBatchBytes,
			MaxTxnOps:       d.Limits.MaxTxnOps,
			MaxEntries:      d.Limits.MaxEntries,
			ConfigDependent: d.Limits.ConfigDependent,
		},
		Notes: append([]string(nil), d.Notes...),
	}
}

// descriptorDuration renders a descriptor's time field. Zero is left as a word rather
// than as "0s", because in every one of these fields zero means that nothing
// was stated rather than that the answer is no time at all.
func descriptorDuration(d time.Duration) string {
	if d == 0 {
		return "unstated"
	}
	return d.String()
}

// Level reads back the support level a rendering recorded for a capability.
//
// A capability the store does not have is absent from the map, which is
// [iqkvs.Unsupported] and is rendered as such.
func (d DescriptorDoc) Level(name string) string {
	if got, ok := d.Capabilities[name]; ok {
		return got
	}
	return iqkvs.Unsupported.String()
}

// Has reports whether the store performs the named capability at all.
func (d DescriptorDoc) Has(name string) bool {
	_, ok := d.Capabilities[name]
	return ok
}

// DescriptorJSON renders a descriptor as indented JSON.
//
// It is what an operator tool prints. The indentation is for a person reading a
// terminal; the field order is the struct's, which is the order a reader of the
// the descriptor contract meets them in.
func DescriptorJSON(d iqkvs.Descriptor) ([]byte, error) {
	out, err := json.MarshalIndent(Describe(d), "", "  ")
	if err != nil {
		return nil, fmt.Errorf("kvtest: rendering a descriptor: %w", err)
	}
	return append(out, '\n'), nil
}
