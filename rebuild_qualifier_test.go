package iqkvs_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
)

// Dropping one of enumeration's two qualifiers used to take only the bit. Only
// a dropped CapScan cleared the scan descriptor, so a wrapper, or the fake,
// withholding the order kept a scan descriptor saying keys arrive sorted and an
// ordering saying bytewise, and one withholding the single point in time kept
// a scan descriptor saying every enumeration observes one. Require reads the
// bits, and the conformance suite read the scan descriptor, so the two were
// asked different questions about the same store and gave different answers.
func TestDroppingAScanQualifierTakesWhatTheDescriptorSaidAboutIt(t *testing.T) {
	full := iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan
	inner := func() *minimal {
		s := innerStore(full, iqkvs.Native)
		s.desc.Scan = iqkvs.ScanDescriptor{Ordered: true, Snapshot: true, Resumable: true, ServerSide: true}
		s.desc.Ordering = iqkvs.Bytewise
		return s
	}

	for _, entry := range rebuildEntryPoints() {
		t.Run(entry.name, func(t *testing.T) {
			d := entry.apply(inner(), iqkvs.Rebuild{Wrapper: "unordering", Drop: iqkvs.CapOrderedScan})
			if d.Scan.Ordered || d.Ordering != iqkvs.Unordered {
				t.Errorf("dropping the order left the scan descriptor ordered=%v and the ordering %v",
					d.Scan.Ordered, d.Ordering)
			}
			if !d.Scan.Snapshot || !d.Scan.Resumable || !d.Scan.ServerSide {
				t.Errorf("dropping the order took more of the scan descriptor than the order: %+v", d.Scan)
			}

			d = entry.apply(inner(), iqkvs.Rebuild{Wrapper: "unpinned", Drop: iqkvs.CapConsistentScan})
			if d.Scan.Snapshot {
				t.Error("dropping the consistent scan left the scan descriptor claiming one point in time")
			}
			if !d.Scan.Ordered || d.Ordering != iqkvs.Bytewise {
				t.Errorf("dropping the consistent scan took the order too: ordered=%v, ordering %v",
					d.Scan.Ordered, d.Ordering)
			}
		})
	}

	// An intersection removes a qualifier by taking what every member has, and
	// the combination of an ordered member with one whose order was withheld
	// is not ordered either.
	unordered := inner()
	unordered.desc.Capabilities &^= iqkvs.CapOrderedScan
	delete(unordered.desc.Support, iqkvs.CapOrderedScan)
	combined := iqkvs.IntersectDescriptors(iqkvs.Inspect(unordered), iqkvs.Inspect(inner()))
	if combined.Scan.Ordered || combined.Ordering != iqkvs.Unordered {
		t.Errorf("an intersection without an ordered scan says ordered=%v and ordering %v",
			combined.Scan.Ordered, combined.Ordering)
	}

	// An ordering nobody declared stays undeclared rather than becoming a
	// claim that there is none.
	undeclared := inner()
	undeclared.desc.Ordering = iqkvs.OrderingUnknown
	d := iqkvs.RebuildDescriptor(undeclared, iqkvs.Rebuild{Wrapper: "unordering", Drop: iqkvs.CapOrderedScan})
	if d.Ordering != iqkvs.OrderingUnknown {
		t.Errorf("dropping the order declared the ordering %v where the store declared none", d.Ordering)
	}
}

// Dropping enumeration itself takes its order with it. A dropped CapScan
// cleared the scan descriptor and both qualifier bits and kept the ordering,
// so a wrapper that took enumeration away from a bytewise store still said its
// keys came back in bytewise order, and the fake withholding CapScan said the
// same of its model. An intersection reaches the same code, but a member
// without CapScan whose descriptor Claims accepts has no CapOrderedScan either,
// so the combination lacks the order as well, and the missing order takes the
// ordering on its own; a Rebuild dropping CapScan alone is what shows the scan
// taking it.
func TestDroppingTheScanTakesTheOrderingWithIt(t *testing.T) {
	full := iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan
	inner := func(ordering iqkvs.Ordering) *minimal {
		s := innerStore(full, iqkvs.Native)
		s.desc.Scan = iqkvs.ScanDescriptor{Ordered: true, Snapshot: true, Resumable: true, ServerSide: true}
		s.desc.Ordering = ordering
		return s
	}

	for _, entry := range rebuildEntryPoints() {
		t.Run(entry.name, func(t *testing.T) {
			for _, c := range []struct {
				declared, want iqkvs.Ordering
			}{
				{iqkvs.Bytewise, iqkvs.Unordered},
				{iqkvs.CustomOrder, iqkvs.Unordered},
				// An ordering nobody declared stays undeclared rather
				// than becoming a claim that there is none.
				{iqkvs.OrderingUnknown, iqkvs.OrderingUnknown},
			} {
				d := entry.apply(inner(c.declared), iqkvs.Rebuild{Wrapper: "unenumerating", Drop: iqkvs.CapScan})
				if d.Ordering != c.want {
					t.Errorf("dropping the scan from a store declaring the ordering %v left the ordering %v, want %v",
						c.declared, d.Ordering, c.want)
				}
				if d.Scan != (iqkvs.ScanDescriptor{}) {
					t.Errorf("dropping the scan left the scan descriptor %+v", d.Scan)
				}
				if left := d.Capabilities & full; left != 0 {
					t.Errorf("dropping the scan left %v", left)
				}
				for _, c := range []iqkvs.Capability{iqkvs.CapScan, iqkvs.CapOrderedScan, iqkvs.CapConsistentScan} {
					if level, ok := d.Support[c]; ok {
						t.Errorf("dropping the scan left %v the support level %v", c, level)
					}
				}
			}
		})
	}
}

// Two members that enumerate in different orders share none. The
// intersection made the ordering Unordered when the members' orderings
// differed and kept CapOrderedScan and an ordered scan descriptor from the
// members that each had them, so a combination of a bytewise store and one
// ordered some other way advertised a sorted enumeration beside an ordering
// that names no order, and Require granted it. Two custom orders, or two
// ordered scans whose order nobody declared, compared equal whichever drivers
// stated them, although a custom order is the one its driver documents, so two
// stores from different drivers kept an ordered scan nothing said they share.
func TestAnIntersectionOfTwoOrdersHasNoOrder(t *testing.T) {
	full := iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan
	type member struct {
		driver   string
		ordering iqkvs.Ordering
	}
	inspect := func(m member) iqkvs.Descriptor {
		s := innerStore(full, iqkvs.Native)
		s.desc.Driver = m.driver
		s.desc.Scan = iqkvs.ScanDescriptor{Ordered: true, Snapshot: true}
		s.desc.Ordering = m.ordering
		return iqkvs.Inspect(s)
	}
	var (
		bytewise        = member{"sorted", iqkvs.Bytewise}
		otherBytewise   = member{"alsosorted", iqkvs.Bytewise}
		custom          = member{"bylength", iqkvs.CustomOrder}
		otherCustom     = member{"reversebytes", iqkvs.CustomOrder}
		unnamedCustom   = member{"", iqkvs.CustomOrder}
		undeclared      = member{"bylength", iqkvs.OrderingUnknown}
		otherUndeclared = member{"reversebytes", iqkvs.OrderingUnknown}
	)

	for _, c := range []struct {
		name     string
		a, b     member
		ordering iqkvs.Ordering
	}{
		{"BytewiseBesideCustom", bytewise, custom, iqkvs.Unordered},
		{"CustomBesideBytewise", custom, bytewise, iqkvs.Unordered},
		{"UndeclaredBesideBytewise", undeclared, bytewise, iqkvs.Unordered},
		{"BytewiseBesideUndeclared", bytewise, undeclared, iqkvs.Unordered},
		{"CustomOrdersOfTwoDrivers", custom, otherCustom, iqkvs.Unordered},
		{"CustomOrdersOfNoNamedDriver", unnamedCustom, unnamedCustom, iqkvs.Unordered},
		// Nobody declared either order, so the combination declares none
		// either; what it loses is the ordered scan.
		{"UndeclaredOrdersOfTwoDrivers", undeclared, otherUndeclared, iqkvs.OrderingUnknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := iqkvs.IntersectDescriptors(inspect(c.a), inspect(c.b))
			if d.Capabilities.Has(iqkvs.CapOrderedScan) {
				t.Error("the combination advertises an ordered scan")
			}
			if level, ok := d.Support[iqkvs.CapOrderedScan]; ok {
				t.Errorf("the combination gives the ordered scan the support level %v", level)
			}
			if d.Scan.Ordered {
				t.Error("the combination's scan descriptor says enumeration is ordered")
			}
			if d.Ordering != c.ordering {
				t.Errorf("the combination's ordering is %v, want %v", d.Ordering, c.ordering)
			}
			// Only the order goes: both members enumerate and both at one
			// point in time.
			if !d.Capabilities.Has(iqkvs.CapScan|iqkvs.CapConsistentScan) || !d.Scan.Snapshot {
				t.Errorf("the combination lost more than the order: %v, %+v", d.Capabilities, d.Scan)
			}
			if err := iqkvs.Require(&minimal{d}, iqkvs.Requirements{Capabilities: iqkvs.CapOrderedScan}); err == nil {
				t.Error("Require granted an ordered scan to the combination")
			}
		})
	}

	// Members taken to share an order keep it: bytewise ones whatever their
	// drivers, and custom or undeclared ones from one driver.
	for _, c := range []struct {
		name string
		a, b member
	}{
		{"BytewiseOfTwoDrivers", bytewise, otherBytewise},
		{"CustomOfOneDriver", custom, custom},
		{"UndeclaredOfOneDriver", undeclared, undeclared},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := iqkvs.IntersectDescriptors(inspect(c.a), inspect(c.b))
			if !d.Capabilities.Has(iqkvs.CapOrderedScan) || !d.Scan.Ordered || d.Ordering != c.a.ordering {
				t.Errorf("two members ordered the same way combine to ordered scan %v, ordered=%v, ordering %v",
					d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered, d.Ordering)
			}
			if err := iqkvs.Require(&minimal{d}, iqkvs.Requirements{Capabilities: iqkvs.CapOrderedScan}); err != nil {
				t.Errorf("Require refused the ordered scan the members share: %v", err)
			}
		})
	}

	// Every member is held to the first one's driver, so a third custom order
	// from another driver takes the order from two that shared one.
	t.Run("CustomOrdersOfOneDriverAndAThird", func(t *testing.T) {
		d := iqkvs.IntersectDescriptors(inspect(custom), inspect(custom), inspect(otherCustom))
		if d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered || d.Ordering != iqkvs.Unordered {
			t.Errorf("two members of one custom order and a third of another combine to ordered scan %v, ordered=%v, ordering %v",
				d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered, d.Ordering)
		}
	})
}
