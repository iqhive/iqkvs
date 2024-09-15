package kvtest

import (
	"errors"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// item6Complete checks that the descriptor states everything the driver report's sixth
// item lists. It takes a testing.TB rather than the *testing.T every check is
// run with, so that a test can hand it a recorder and prove it fails a
// descriptor it must refuse, which a real test could only show by failing.
func item6Complete(t testing.TB, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	d := iqkvs.Inspect(st)

	if d.Driver == "" {
		t.Error("the descriptor names no driver")
	}
	if d.Profile == iqkvs.ProfileUnknown {
		t.Error("the descriptor declares no profile")
	}
	if d.Retention == iqkvs.RetentionUnknown {
		t.Error("the descriptor declares no retention, so a caller cannot tell whether data disappears")
	}
	if d.Durability == iqkvs.DurabilityUnknown {
		t.Error("the descriptor declares no durability")
	}
	if d.Consistency == iqkvs.ConsistencyUnknown {
		t.Error("the descriptor declares no consistency")
	}
	if d.Atomicity == iqkvs.AtomicityUnknown {
		t.Error("the descriptor declares no atomicity scope")
	}
	if d.Ordering == iqkvs.OrderingUnknown {
		t.Error("the descriptor declares no ordering")
	}
	if d.Capabilities.Has(iqkvs.CapTTL) {
		if d.Expiration == iqkvs.ExpirationUnsupported {
			t.Error("the store accepts expiries and declares no expiration model")
		}
		if d.TTL.Resolution <= 0 {
			t.Error("the store accepts expiries and declares no precision for them")
		}
	}
	// Every field still speaking for a capability the set does not carry, not
	// only the expiry ones this started as. The rule is the core's, so a driver
	// is held to the same one the wrappers are built under rather than to a
	// copy of it here that could fall behind.
	for _, claim := range d.Claims() {
		t.Error(claim)
	}
	if d.Capabilities.Has(iqkvs.CapWatch) && d.Watch.Tier == iqkvs.WatchUnsupported {
		t.Error("the store has watches and declares no watch tier")
	}
	if d.Capabilities.Has(iqkvs.CapCounter) && d.CounterEncoding == iqkvs.CounterEncodingNone {
		t.Error("the store has counters and declares no counter encoding")
	}
	if d.Capabilities.Has(iqkvs.CapTxn) && d.TxnIsolation == iqkvs.TxnNone {
		t.Error("the store has transactions and declares no isolation")
	}

	// The scan descriptor, the capability bits and the ordering are three
	// statements about the same enumeration, and a caller reads whichever it
	// happens to look at. A program cannot tell whether any of them is true of
	// the backend, which is named as undecided beside the item, but it can
	// tell when they contradict each other, and a contradiction means at least
	// one of them is false. The rule is shared with the conformance suite's
	// Descriptor case; see [scanDisagreements].
	for _, disagreement := range scanDisagreements(d) {
		t.Error(disagreement)
	}

	// The limits are the other list item 6 names. Whether the numbers are the
	// backend's real ones is beyond a program, but the descriptor contract's rule about
	// them is not: a store that read nothing from the backend is publishing
	// limits it did not verify, and it owes the caller that admission rather
	// than a number presented as a fact.
	if !d.Probed && !d.Limits.ConfigDependent {
		t.Error("the store was not probed and its limits are not marked as depending on backend configuration, so it publishes as facts sizes it never read")
	}

	// The probed-or-unknown rule of the descriptor contract, from the other end: whatever
	// was not verified must be reported as unknown, and a strict requirement
	// must then refuse the store rather than proceed on an unverified claim.
	for _, e := range capabilityNames() {
		if !d.Capabilities.Has(e.capability) {
			continue
		}
		if d.SupportFor(e.capability) != iqkvs.Unknown {
			continue
		}
		if !d.Limits.ConfigDependent && !d.Probed {
			t.Errorf("%s is unknown, the store was not probed, and the limits are not marked as depending on backend configuration", e.name)
		}
		err := iqkvs.Require(st, iqkvs.Requirements{Capabilities: e.capability, Strict: true})
		if err == nil {
			t.Errorf("a strict requirement for %s was met although its support level is unknown", e.name)
		}
	}
}

// scanDisagreements returns each way a descriptor's statements about its
// enumeration contradict one another, for a store that enumerates.
//
// An order is stated three times, in [iqkvs.CapOrderedScan], in
// [iqkvs.ScanDescriptor.Ordered] and in the descriptor's [iqkvs.Ordering], and a
// single point in time twice, in [iqkvs.CapConsistentScan] and in
// [iqkvs.ScanDescriptor.Snapshot]. [iqkvs.Require] reads the bits, a page
// renders the fields, and a store may be refused a range by one and promised it
// by the other. A store without enumeration is [iqkvs.Descriptor.Claims]'s to
// judge, which refuses the qualifier bits and any scan descriptor there.
//
// Two callers share it so that the rule has one copy: the sixth item of the
// driver report, and the conformance suite's Descriptor case, which runs
// over many stores no report covers, the null store and the fake withholding a
// qualifier among them. Both of those contradicted themselves. The suite's scan
// cases steer by these statements, so a store that does is held to whichever
// one the suite reads: the fake withholding the order was held to the order its
// scan descriptor still claimed. The null store's scan cases do not run,
// because its run skips every optional group, so only this rule reaches it.
func scanDisagreements(d iqkvs.Descriptor) []string {
	if !d.Capabilities.Has(iqkvs.CapScan) {
		return nil
	}
	var out []string
	ordered := d.Capabilities.Has(iqkvs.CapOrderedScan)
	switch {
	case ordered && !d.Scan.Ordered:
		out = append(out, "the store advertises an ordered scan and its scan descriptor says enumeration is unordered")
	case !ordered && d.Scan.Ordered:
		out = append(out, "the scan descriptor says enumeration is ordered and the store does not advertise an ordered scan")
	}
	switch {
	case d.Scan.Ordered && d.Ordering == iqkvs.Unordered:
		out = append(out, "the scan descriptor says enumeration is ordered and the descriptor's ordering is unordered, "+
			"so a caller cannot know what the order is")
	case !d.Scan.Ordered && (d.Ordering == iqkvs.Bytewise || d.Ordering == iqkvs.CustomOrder):
		out = append(out, "the descriptor's ordering is "+d.Ordering.String()+
			" and its scan descriptor says enumeration is unordered")
	}
	consistent := d.Capabilities.Has(iqkvs.CapConsistentScan)
	switch {
	case consistent && !d.Scan.Snapshot:
		out = append(out, "the store advertises a consistent scan and its scan descriptor says enumeration observes no point in time")
	case !consistent && d.Scan.Snapshot:
		out = append(out, "the scan descriptor says enumeration observes one point in time and the store does not advertise a consistent scan")
	}
	if d.Scan.Snapshot && (d.Scan.MayMiss || d.Scan.MayDuplicate) {
		out = append(out, "the scan descriptor claims one point in time and also that a key may be missed or yielded twice, "+
			"which cannot both be true")
	}
	return out
}

// item6Constant checks that the descriptor never changes and never talks to
// anything.
//
// the descriptor contract says Descriptor performs no input or output, and nothing checked
// it. A method that did perform input or output would have to do it against a
// backend, and a store that has been closed has no backend to reach, so a
// descriptor that is still the same value after Close is the strongest evidence
// a portable check can produce.
//
// Every read of the descriptor after the first is compared with the read
// before it. A difference across a write, a Ping or a Close is reported of that
// step, and one across two reads with nothing done between them as the two
// calls disagreeing. So each change is reported once, of where it happened:
// one a write made is not reported of the Ping and the Close after it as well,
// and one with nothing done is not reported of the next step.
func item6Constant(t *testing.T, s Subject) {
	st := s.Factory(t)

	last := iqkvs.Inspect(st)
	// reread reads the descriptor again and returns what differs from the read
	// before it, or "" if nothing does.
	reread := func() string {
		d := iqkvs.Inspect(st)
		diff := describeDescriptorDifference(last, d)
		last = d
		return diff
	}
	// steady rereads it with nothing done since the read before, so any
	// difference is the descriptor changing by itself.
	steady := func() {
		if diff := reread(); diff != "" {
			t.Errorf("two calls to Descriptor disagreed: %s", diff)
		}
	}
	steady()

	// Writing changes the store and must not change its description.
	steady()
	if err := st.Set(testutil.CleanupContext(t), "driver-report/descriptor", []byte("v")); err != nil {
		t.Fatalf("writing: %v", err)
	}
	if diff := reread(); diff != "" {
		t.Errorf("the descriptor changed after a write: %s", diff)
	}

	if p, ok := iqkvs.FeaturesOf(st).Pinger(); ok {
		// A Pinger may re-probe, and the descriptor contract forbids it from writing what
		// it learns into the descriptor.
		steady()
		_ = p.Ping(testutil.CleanupContext(t))
		if diff := reread(); diff != "" {
			t.Errorf("Ping changed the descriptor, which section 4 forbids: %s", diff)
		}
	}

	steady()
	closeStore(t, st)
	if diff := reread(); diff != "" {
		t.Errorf("the descriptor changed after Close, so something in it depends on a live backend: %s", diff)
	}
}

// valueBeyondTheLimitIsUnaffordable says why item 7 cannot build a value one
// byte beyond the published limit on this machine, or nothing when it can.
//
// Large contiguous allocations can fail unrecoverably when the operating
// system commits their memory. The check must refuse unsafe allocations
// while reporting that a limit case was left untested.
//
// It is one function because two places act on its answer, the check that
// leaves the value half out and the report that says the half was left out,
// and the two must not disagree about when.
func valueBeyondTheLimitIsUnaffordable(d iqkvs.Descriptor) string {
	const ceiling = 1 << 30
	if runtime.GOOS != "windows" || d.Limits.MaxValueBytes < ceiling {
		return ""
	}
	return "that a value beyond the published limit of " + strconv.Itoa(d.Limits.MaxValueBytes) +
		" bytes is refused is not decided on Windows, which charges the whole of a value to the machine as it is allocated, " +
		"and a value that size is more than this check will ask of it; the key half of the item is decided as usual"
}

// item7Limits checks that a published limit is enforced by name.
func item7Limits(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	d := iqkvs.Inspect(st)
	ctx := testutil.CleanupContext(t)

	if limit := d.Limits.MaxKeyBytes; limit > 0 {
		err := st.Set(ctx, strings.Repeat("k", limit+1), []byte("v"))
		if !errors.Is(err, iqkvs.ErrKeyTooLarge) {
			t.Errorf("a key one byte beyond the published limit gave %v rather than ErrKeyTooLarge", err)
		}
		if iqkvs.IsRetryable(err) {
			t.Error("the refusal of an oversized key is marked retryable, so a caller will send it again")
		}
	}
	if limit := d.Limits.MaxValueBytes; limit > 0 && valueBeyondTheLimitIsUnaffordable(d) == "" {
		err := st.Set(ctx, "driver-report/oversized", make([]byte, limit+1))
		if !errors.Is(err, iqkvs.ErrValueTooLarge) {
			t.Errorf("a value one byte beyond the published limit gave %v rather than ErrValueTooLarge", err)
		}
		if iqkvs.IsRetryable(err) {
			t.Error("the refusal of an oversized value is marked retryable, so a caller will send it again")
		}
	}
}
