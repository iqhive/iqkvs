package kvtest

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// misdescribed is the reference model published under a descriptor the test
// changed. Unlike a wrapper around the portable interface it keeps every
// method the model has, so the only thing wrong with it is what it says.
type misdescribed struct {
	*Model
	desc iqkvs.Descriptor
}

func (m misdescribed) Descriptor() iqkvs.Descriptor { return m.desc }

// The order a store enumerates in is stated three times, in CapOrderedScan, in
// the scan descriptor and in the ordering, and a single point in time twice.
// Only the sixth item of the driver report compared them, and that report
// runs over the drivers, the memory engines, the example skeleton and the fake
// withholding nothing. The conformance suite did not, while its scan cases
// steered by the scan descriptor alone, and the null store, the fake
// withholding a qualifier and every wrapper are run through the suite and are
// not subjects of the report. Each store here says one thing in one place and
// another elsewhere, and both the Descriptor case and the sixth item must
// refuse it; the stores that say the same thing everywhere, including the fake
// withholding either qualifier, must pass both.
func TestTheDescriptorCaseRefusesAScanThatContradictsItself(t *testing.T) {
	cases := []struct {
		name string
		// redescribe changes the model's descriptor; nil keeps it.
		redescribe func(*iqkvs.Descriptor)
		// withhold builds the fake withholding these instead of the model.
		withhold iqkvs.Capability
		want     string
	}{
		{name: "TheModel"},
		{name: "TheFakeWithoutAnOrder", withhold: iqkvs.CapOrderedScan},
		{name: "TheFakeWithoutAPointInTime", withhold: iqkvs.CapConsistentScan},
		{
			// The null store's descriptor: the capability gone and the scan
			// descriptor still saying keys arrive sorted. The fake withholding
			// the order said the same and kept a bytewise ordering besides.
			name: "AnOrderInTheScanDescriptorOnly",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Capabilities &^= iqkvs.CapOrderedScan
				delete(d.Support, iqkvs.CapOrderedScan)
				d.Ordering = iqkvs.Unordered
			},
			want: "the scan descriptor says enumeration is ordered and the store does not advertise an ordered scan",
		},
		{
			name: "AnOrderedScanTheScanDescriptorDenies",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Scan.Ordered = false
				d.Ordering = iqkvs.Unordered
			},
			want: "the store advertises an ordered scan and its scan descriptor says enumeration is unordered",
		},
		{
			name: "AnOrderingWithNoOrderedScan",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Capabilities &^= iqkvs.CapOrderedScan
				delete(d.Support, iqkvs.CapOrderedScan)
				d.Scan.Ordered = false
			},
			want: "the descriptor's ordering is bytewise and its scan descriptor says enumeration is unordered",
		},
		{
			name:       "AnOrderedScanWithNoOrdering",
			redescribe: func(d *iqkvs.Descriptor) { d.Ordering = iqkvs.Unordered },
			want:       "the descriptor's ordering is unordered",
		},
		{
			// The null store's other half, and the fake's descriptor when it
			// withheld the point in time.
			name: "APointInTimeInTheScanDescriptorOnly",
			redescribe: func(d *iqkvs.Descriptor) {
				d.Capabilities &^= iqkvs.CapConsistentScan
				delete(d.Support, iqkvs.CapConsistentScan)
			},
			want: "the scan descriptor says enumeration observes one point in time and the store does not advertise a consistent scan",
		},
		{
			name:       "AConsistentScanTheScanDescriptorDenies",
			redescribe: func(d *iqkvs.Descriptor) { d.Scan.Snapshot = false },
			want:       "the store advertises a consistent scan and its scan descriptor says enumeration observes no point in time",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			factory := func(testing.TB) iqkvs.Store {
				if c.withhold != 0 {
					return NewFake(FakeOptions{Clock: NewClock(), Withhold: c.withhold})
				}
				m := NewModel(NewClock())
				if c.redescribe == nil {
					return m
				}
				d := m.Descriptor().Clone()
				c.redescribe(&d)
				return misdescribed{Model: m, desc: d}
			}

			checks := map[string]func(testing.TB){
				"the Descriptor case": func(tb testing.TB) { (&suite{}).checkDescriptor(tb, factory(tb)) },
				"the sixth item":      func(tb testing.TB) { item6Complete(tb, Subject{Factory: factory}) },
			}
			for name, check := range checks {
				rec := &checkRecorder{TB: t}
				check(rec)
				if c.want == "" {
					for _, f := range rec.failures {
						t.Errorf("%s failed a store whose statements about its enumeration agree: %s", name, f)
					}
					continue
				}
				found := false
				for _, f := range rec.failures {
					found = found || strings.Contains(f, c.want)
				}
				if !found {
					t.Errorf("%s passed a store saying %q; it failed with %q", name, c.want, rec.failures)
				}
			}
		})
	}
}

// The scan cases decide whether a range must be answered or refused by the
// contract's order, and the rule they enforce is stated in the capability:
// Reverse requires CapOrderedScan. The contract read the scan descriptor, so a
// store whose scan descriptor claimed an order its capability set did not
// carry was held to answering ranges, as the fake withholding the order was.
// The null store claimed one too, but its run skips the scan cases.
func TestTheContractReadsTheOrderFromTheCapability(t *testing.T) {
	d := NewModel(NewClock()).Descriptor()
	if !ContractOf(d).Ordered {
		t.Fatal("the model advertises an ordered scan and its contract is unordered")
	}
	d.Capabilities &^= iqkvs.CapOrderedScan
	delete(d.Support, iqkvs.CapOrderedScan)
	if ContractOf(d).Ordered {
		t.Error("a store that does not advertise an ordered scan was held to answering ranges because its scan descriptor says ordered")
	}
}

// helperCounter is a recorder that also counts the calls marking the caller a
// helper, which a recorder cannot otherwise observe.
type helperCounter struct {
	checkRecorder
	helpers int
}

func (h *helperCounter) Helper() { h.helpers++ }

// The Descriptor case is where a driver author first meets the suite, and it
// is not a helper, so each failure it finds is reported at a line inside
// checkDescriptor: a check written there at its own line, and the consistency
// check, the claims and the scan agreement rules each at the one line that
// prints what they return, told apart by the message. Marking it a helper
// would report every failure, from the consistency check to the scan
// agreement, at the Descriptor case's one call; this holds it to not being
// one.
func TestTheDescriptorCaseIsNotAHelper(t *testing.T) {
	m := NewModel(NewClock())
	d := m.Descriptor().Clone()
	d.Driver = ""
	d.Capabilities &^= iqkvs.CapOrderedScan
	delete(d.Support, iqkvs.CapOrderedScan)
	d.Ordering = iqkvs.Unordered

	rec := &helperCounter{checkRecorder: checkRecorder{TB: t}}
	(&suite{}).checkDescriptor(rec, misdescribed{Model: m, desc: d})
	if len(rec.failures) < 2 {
		t.Fatalf("the Descriptor case found %q in a store with no driver name and an order in its scan descriptor only", rec.failures)
	}
	if rec.helpers != 0 {
		t.Errorf("the Descriptor case marked itself a helper %d times, so its %d failures were reported at its caller's line, not at the lines in it that print them",
			rec.helpers, len(rec.failures))
	}
}
