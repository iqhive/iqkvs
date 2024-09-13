package kvtest

import (
	"fmt"
	"io"
	"strings"
)

// Tier is a driver's maintenance tier, which decides what the project promises
// about it rather than what it can do.
//
// It is here because the driver report's eleventh item is defined by tier and by
// nothing else: the same benchmark is owed on every release by one driver and
// on a schedule by another, so a report that did not know the tier could not
// say what the item asks of this driver. See the driver contract and the driver tier policy.
type Tier uint8

// The maintenance tiers.
const (
	// TierUnstated means the driver did not say, which is itself a failure of
	// item 15: a driver with no tier has no stated obligations.
	TierUnstated Tier = iota
	// Tier1 is maintained by the project and gated on every release.
	Tier1
	// Tier2 is maintained by the project and gated on conformance, with
	// benchmarks on a schedule.
	Tier2
	// TierCommunity is maintained outside the project and listed only while it
	// passes the public conformance suite.
	TierCommunity
)

// String returns the tier's name.
func (t Tier) String() string {
	switch t {
	case Tier1:
		return "Tier 1"
	case Tier2:
		return "Tier 2"
	case TierCommunity:
		return "Community"
	case TierUnstated:
		return "tier unstated"
	default:
		return "tier(" + itoa(uint64(t)) + ")"
	}
}

// BenchmarkCadence returns what item 11 obliges at this tier, in words a report
// can print beside the item.
func (t Tier) BenchmarkCadence() string {
	switch t {
	case Tier1:
		return "the raw-client-versus-adapter benchmark is owed on every release"
	case Tier2:
		return "the raw-client-versus-adapter benchmark is owed on a schedule rather than per release"
	case TierCommunity:
		return "no benchmark is owed, and the listing lasts only while conformance passes"
	case TierUnstated:
		return "the obligation cannot be stated because the driver declares no tier"
	default:
		return "the obligation cannot be stated because the tier is not one this toolkit knows"
	}
}

// ItemStatus is what the report says about one of the driver report's fifteen items.
//
// The distinction that matters is between [ItemPassed] and [ItemUnchecked]. A
// checklist that reports fifteen passes when it ran nine checks is worse than
// no checklist, because it converts ignorance into a claim, so an item nobody
// mechanised is never reported as passing.
type ItemStatus uint8

// The item statuses.
const (
	// ItemUnchecked means no program decided this item here. It is not a pass
	// and it is not a failure: it is an item somebody still has to settle.
	ItemUnchecked ItemStatus = iota
	// ItemPassed means every clause of the item that this toolkit mechanises
	// ran and held.
	ItemPassed
	// ItemPassedInPart means what ran held, and a named clause of the item did
	// not run, either because it needs a backend or because no program decides
	// it.
	ItemPassedInPart
	// ItemFailed means a mechanised clause of the item did not hold.
	ItemFailed
)

// String returns the status as it is printed in the report.
func (s ItemStatus) String() string {
	switch s {
	case ItemPassed:
		return "pass"
	case ItemPassedInPart:
		return "pass in part"
	case ItemFailed:
		return "FAIL"
	case ItemUnchecked:
		return "unchecked"
	default:
		return "status(" + itoa(uint64(s)) + ")"
	}
}

// Item is one of the driver report's fifteen items as one run of the report saw it.
type Item struct {
	// Number is the item's position in the driver report, from one to fifteen.
	Number int
	// Title is the item in a line, in the driver report's own terms.
	Title string
	// Status is what this run can say about the item.
	Status ItemStatus
	// DecidedBy names the checks that ran, so that a reader of the report can
	// go and read the check rather than trust the word "pass".
	DecidedBy []string
	// Undecided names the clauses nothing decided here, each with who or what
	// would decide it. An item with an entry here is never a plain pass.
	Undecided []string
}

// Report is one driver's driver report.
//
// It is a value rather than printed output so that a caller can assert on it,
// and it renders itself through [Report.WriteTo] so that a test can log it and
// a run can keep it as a file. Both halves matter: the assertion is what fails
// a build, and the rendering is what a person reads when deciding whether a
// driver is done.
type Report struct {
	// Driver is the name the store's descriptor gives, not the name the caller
	// passed, because the descriptor is what a user of the driver reads.
	Driver string
	// Tier is the maintenance tier the driver declares.
	Tier Tier
	// Connected records whether a live backend was available, because the
	// same report means different things with and without one.
	Connected bool
	// Items is all fifteen, in the driver report's order, whether or not anything
	// decided them.
	Items []Item
}

// ItemNumber returns the item with that number, and whether there is one.
func (r Report) ItemNumber(n int) (Item, bool) {
	for _, item := range r.Items {
		if item.Number == n {
			return item, true
		}
	}
	return Item{}, false
}

// Failed reports whether any mechanised item failed. It is the condition that
// fails a build, and an unchecked item is deliberately not part of it.
func (r Report) Failed() bool {
	for _, item := range r.Items {
		if item.Status == ItemFailed {
			return true
		}
	}
	return false
}

// Counts returns how many items hold each status, in the order passed, passed
// in part, failed, unchecked.
func (r Report) Counts() (passed, inPart, failed, unchecked int) {
	for _, item := range r.Items {
		switch item.Status {
		case ItemPassed:
			passed++
		case ItemPassedInPart:
			inPart++
		case ItemFailed:
			failed++
		case ItemUnchecked:
			unchecked++
		}
	}
	return passed, inPart, failed, unchecked
}

// WriteTo renders the report as text.
//
// Every one of the fifteen items is printed whatever happened to it, because
// the value of the report is in the items nobody checked rather than in the
// ones that passed.
func (r Report) WriteTo(w io.Writer) (int64, error) {
	var b strings.Builder

	backend := "no backend connection, so the checks that need one did not run"
	if r.Connected {
		backend = "a backend connection was available"
	}
	fmt.Fprintf(&b, "the driver report, the definition of done for a production driver\n")
	fmt.Fprintf(&b, "driver %q, %s, %s\n\n", r.Driver, r.Tier, backend)

	for _, item := range r.Items {
		fmt.Fprintf(&b, "%2d  %-12s %s\n", item.Number, item.Status, item.Title)
		for _, by := range item.DecidedBy {
			fmt.Fprintf(&b, "      decided by  %s\n", by)
		}
		for _, un := range item.Undecided {
			fmt.Fprintf(&b, "      undecided   %s\n", un)
		}
	}

	passed, inPart, failed, unchecked := r.Counts()
	fmt.Fprintf(&b, "\n%d passed, %d passed in part, %d failed, %d unchecked, of 15.\n",
		passed, inPart, failed, unchecked)
	b.WriteString("An unchecked item is not a passed one. It is an item a person still has to judge,\n")
	b.WriteString("or one another checkpoint owes, and the driver is not done until somebody settles it.\n")

	n, err := io.WriteString(w, b.String())
	return int64(n), err
}

// String renders the report as text.
func (r Report) String() string {
	var b strings.Builder
	// WriteTo fails only when the writer does, and a strings.Builder does not.
	_, _ = r.WriteTo(&b)
	return b.String()
}

// itoa renders a small unsigned number without pulling in a formatter, matching
// the core package's own helper so that a status name costs nothing.
func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
