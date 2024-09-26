package kvtest

import (
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
)

// The Descriptor case and the sixth item of the driver report each list
// what a descriptor must state, and every store either of them runs over
// states all of it, so most of those checks had only ever passed. Each store
// here is the model under its own descriptor with one statement taken out or
// contradicted, and each check that is about that statement must refuse it
// with the message that names it. The model under its own descriptor must pass
// both, which is what shows that the refusals are about the statement taken
// out and not about the model.
func TestTheDescriptorChecksRefuseWhatADescriptorLeavesOut(t *testing.T) {
	cases := []struct {
		name       string
		redescribe func(*iqkvs.Descriptor)
		// descriptorCase and itemSix are what the Descriptor case and the
		// sixth item must say. Empty means the case is not about that check,
		// except for the model's own descriptor, which both must pass.
		descriptorCase string
		itemSix        string
	}{
		{name: "TheModel"},
		{
			name: "ACapabilityImplementedAndNotAdvertised",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Capabilities &^= iqkvs.CapSwap
				delete(d.Support, iqkvs.CapSwap)
			},
			descriptorCase: "swap is implemented by the store but missing from the descriptor",
		},
		{
			name: "AnIsolationWithoutTransactions",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Capabilities &^= iqkvs.CapTxn
				delete(d.Support, iqkvs.CapTxn)
			},
			descriptorCase: "the transaction isolation is serializable, and it does not advertise transactions",
			itemSix:        "the transaction isolation is serializable, and it does not advertise transactions",
		},
		{
			name:           "NoProfile",
			redescribe:     func(d *iqkvs.Descriptor) { d.Profile = iqkvs.ProfileUnknown },
			descriptorCase: "the descriptor declares no profile",
			itemSix:        "the descriptor declares no profile",
		},
		{
			name:           "NoConsistency",
			redescribe:     func(d *iqkvs.Descriptor) { d.Consistency = iqkvs.ConsistencyUnknown },
			descriptorCase: "the descriptor declares no read consistency",
			itemSix:        "the descriptor declares no consistency",
		},
		{
			name:           "NoDurability",
			redescribe:     func(d *iqkvs.Descriptor) { d.Durability = iqkvs.DurabilityUnknown },
			descriptorCase: "the descriptor declares no durability",
			itemSix:        "the descriptor declares no durability",
		},
		{
			name:       "NoRetention",
			redescribe: func(d *iqkvs.Descriptor) { d.Retention = iqkvs.RetentionUnknown },
			itemSix:    "the descriptor declares no retention",
		},
		{
			name:       "NoAtomicity",
			redescribe: func(d *iqkvs.Descriptor) { d.Atomicity = iqkvs.AtomicityUnknown },
			itemSix:    "the descriptor declares no atomicity scope",
		},
		{
			name:       "NoOrdering",
			redescribe: func(d *iqkvs.Descriptor) { d.Ordering = iqkvs.OrderingUnknown },
			itemSix:    "the descriptor declares no ordering",
		},
		{
			name:           "ACapabilityWithNoSupportLevel",
			redescribe:     func(d *iqkvs.Descriptor) { delete(d.Support, iqkvs.CapTTL) },
			descriptorCase: "ttl is advertised without a support level",
		},
		{
			name:           "ACapabilitySupportedAsUnsupported",
			redescribe:     func(d *iqkvs.Descriptor) { d.Support[iqkvs.CapTTL] = iqkvs.Unsupported },
			descriptorCase: "ttl is advertised and its support level says unsupported",
		},
		{
			name:           "CountersWithNoEncoding",
			redescribe:     func(d *iqkvs.Descriptor) { d.CounterEncoding = iqkvs.CounterEncodingNone },
			descriptorCase: "the store has counters but declares no counter encoding",
			itemSix:        "the store has counters and declares no counter encoding",
		},
		{
			name:           "ExpiryWithNoModel",
			redescribe:     func(d *iqkvs.Descriptor) { d.Expiration = iqkvs.ExpirationUnsupported },
			descriptorCase: "the store accepts expiries but declares no expiration model",
			itemSix:        "the store accepts expiries and declares no expiration model",
		},
		{
			name:       "ExpiryWithNoPrecision",
			redescribe: func(d *iqkvs.Descriptor) { d.TTL.Resolution = 0 },
			itemSix:    "the store accepts expiries and declares no precision for them",
		},
		{
			name:           "WatchesWithNoTier",
			redescribe:     func(d *iqkvs.Descriptor) { d.Watch.Tier = iqkvs.WatchUnsupported },
			descriptorCase: "the store has watches but declares no watch tier",
			itemSix:        "the store has watches and declares no watch tier",
		},
		{
			name:       "TransactionsWithNoIsolation",
			redescribe: func(d *iqkvs.Descriptor) { d.TxnIsolation = iqkvs.TxnNone },
			itemSix:    "the store has transactions and declares no isolation",
		},
		{
			name:           "APointInTimeThatMayMissAKey",
			redescribe:     func(d *iqkvs.Descriptor) { d.Scan.MayMiss = true },
			descriptorCase: "the scan descriptor claims one point in time and also that a key may be missed or yielded twice",
			itemSix:        "the scan descriptor claims one point in time and also that a key may be missed or yielded twice",
		},
		{
			name:       "LimitsNeverProbed",
			redescribe: func(d *iqkvs.Descriptor) { d.Probed = false },
			itemSix:    "the store was not probed and its limits are not marked as depending on backend configuration",
		},
		{
			name: "AnUnknownSupportLevelNeverProbed",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Probed = false
				d.Support[iqkvs.CapTTL] = iqkvs.Unknown
			},
			itemSix: "ttl is unknown, the store was not probed, and the limits are not marked as depending on backend configuration",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			factory := func(testing.TB) iqkvs.Store {
				m := NewModel(NewClock())
				d := m.Descriptor().Clone()
				if c.redescribe != nil {
					c.redescribe(&d)
				}
				return misdescribed{Model: m, desc: d}
			}
			checks := []struct {
				name string
				want string
				run  func(testing.TB)
			}{
				{"the Descriptor case", c.descriptorCase, func(tb testing.TB) { (&suite{}).checkDescriptor(tb, factory(tb)) }},
				{"the sixth item", c.itemSix, func(tb testing.TB) { item6Complete(tb, Subject{Factory: factory}) }},
			}
			for _, check := range checks {
				rec := &checkRecorder{TB: t}
				check.run(rec)
				switch {
				case c.redescribe == nil:
					for _, f := range rec.failures {
						t.Errorf("%s failed the model under its own descriptor: %s", check.name, f)
					}
				case check.want != "" && !anyContains(rec.failures, check.want):
					t.Errorf("%s did not say %q; it said %q", check.name, check.want, rec.failures)
				}
			}
		})
	}
}

// inconstant is the model under a descriptor that names a different driver
// each time it is asked.
type inconstant struct {
	*Model
	calls *atomic.Int64
}

func (s inconstant) Descriptor() iqkvs.Descriptor {
	d := s.Model.Descriptor()
	if s.calls.Add(1)%2 == 0 {
		d.Driver += "-again"
	}
	return d
}

// The Descriptor case asks for the descriptor twice and requires the same
// driver and capability set, because a descriptor is a constant of the
// store's lifetime; item 6's DescriptorIsConstantAndPerformsNoIO compares the
// rest.
func TestTheDescriptorCaseRefusesADescriptorThatChanges(t *testing.T) {
	rec := &checkRecorder{TB: t}
	(&suite{}).checkDescriptor(rec, inconstant{Model: NewModel(NewClock()), calls: new(atomic.Int64)})
	if want := "two calls to Descriptor returned different answers"; !anyContains(rec.failures, want) {
		t.Errorf("the Descriptor case did not say %q of a descriptor naming a new driver on every call; it said %q",
			want, rec.failures)
	}
}

// anyContains reports whether any of messages contains want.
func anyContains(messages []string, want string) bool {
	for _, m := range messages {
		if strings.Contains(m, want) {
			return true
		}
	}
	return false
}
