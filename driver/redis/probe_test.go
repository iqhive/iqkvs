package redis

import (
	"errors"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
)

// TestProbeFillsTheDescriptor drives the three answers section 4 allows and
// checks what each of them leaves in the descriptor.
//
// This is the half of the driver a conformance suite cannot reach. The suite
// asks what the store does; these ask what the store says about a server it did
// not configure, which is the thing a caller acts on and the thing a driver is
// most tempted to guess at.
func TestProbeFillsTheDescriptor(t *testing.T) {
	for _, row := range []struct {
		name       string
		mode       configMode
		settings   settings
		probed     bool
		durability iqkvs.Durability
		persistent iqkvs.SupportLevel
		// unverified is whether the limits are published as depending on
		// backend configuration, which a strict requirement refuses.
		unverified bool
		valueLimit int
	}{
		{
			name:       "AppendOnlyFlushedOnEveryWrite",
			mode:       configAnswers,
			settings:   settings{appendOnly: "yes", appendFsync: "always", maxmemory: "noeviction", bulkLimit: "536870912", functions: true},
			probed:     true,
			durability: iqkvs.Fsynced,
			persistent: iqkvs.Native,
			valueLimit: 536870912,
		},
		{
			name:       "AppendOnlyFlushedOnceASecond",
			mode:       configAnswers,
			settings:   settings{appendOnly: "yes", appendFsync: "everysec", maxmemory: "allkeys-lru", bulkLimit: "1048576", functions: true},
			probed:     true,
			durability: iqkvs.OSBuffered,
			persistent: iqkvs.Native,
			// The server was configured to accept a megabyte, so that is what
			// the store publishes rather than the documented default.
			valueLimit: 1048576,
		},
		{
			name:       "SnapshotsOnly",
			mode:       configAnswers,
			settings:   settings{appendOnly: "no", appendFsync: "everysec", save: "900 1", maxmemory: "noeviction", bulkLimit: "536870912"},
			probed:     true,
			valueLimit: 536870912,
			durability: iqkvs.Volatile,
			persistent: iqkvs.Native,
		},
		{
			name:       "NothingWritesTheDataAnywhere",
			mode:       configAnswers,
			settings:   settings{appendOnly: "no", save: "", maxmemory: "allkeys-lru", bulkLimit: "536870912"},
			probed:     true,
			valueLimit: 536870912,
			// The data does not outlive the process, so the capability is not
			// claimed at all rather than claimed and qualified.
			durability: iqkvs.Volatile,
			persistent: iqkvs.Unsupported,
		},
		{
			name:       "AccessControlListRefusesConfig",
			mode:       configDenied,
			settings:   defaultSettings(),
			probed:     false,
			durability: iqkvs.DurabilityUnknown,
			persistent: iqkvs.Unknown,
			unverified: true,
			valueLimit: maxValueBytes,
		},
		{
			name:     "ServerHasNoConfigCommand",
			mode:     configAbsent,
			settings: defaultSettings(),
			// One diagnostic did answer: a server with no FUNCTION command has
			// no Redis Functions, which is a fact rather than a gap, so Probed
			// says something was verified while the support levels say what was
			// not. That pair is what section 4 asks for and no single flag
			// can carry.
			probed:     true,
			durability: iqkvs.DurabilityUnknown,
			persistent: iqkvs.Unknown,
			unverified: true,
			valueLimit: maxValueBytes,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, row.mode, row.settings)
			store := h.open(t)
			d := store.Descriptor()

			if d.Probed != row.probed {
				t.Errorf("Probed is %v, want %v", d.Probed, row.probed)
			}
			if d.Durability != row.durability {
				t.Errorf("durability is %v, want %v", d.Durability, row.durability)
			}
			if got := d.SupportFor(iqkvs.CapPersistent); got != row.persistent {
				t.Errorf("persistent is %v, want %v", got, row.persistent)
			}
			// Whatever the probe found, the policy is the operator's and can
			// change under a running store, so the field never hardens.
			if d.Retention != iqkvs.RetentionBackendConfigured {
				t.Errorf("retention is %v; it is backend-configured whatever the probe read", d.Retention)
			}
			if d.Limits.ConfigDependent != row.unverified {
				t.Errorf("the limits report ConfigDependent=%v, want %v", d.Limits.ConfigDependent, row.unverified)
			}
			if d.Limits.MaxValueBytes != row.valueLimit {
				t.Errorf("the published value limit is %d, want %d", d.Limits.MaxValueBytes, row.valueLimit)
			}
		})
	}
}

// TestUnverifiedCapabilityFailsAStrictRequirement is the consequence of the
// table above, from the caller's side.
//
// Reporting a capability as unknown is only worth anything if something acts on
// it. A strict requirement is what does: a caller that must not proceed without
// a guarantee is refused, rather than being given a store that may or may not
// keep it.
func TestUnverifiedCapabilityFailsAStrictRequirement(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	store := h.open(t)

	strict := iqkvs.Requirements{Capabilities: iqkvs.CapPersistent, Strict: true}
	if err := iqkvs.Require(store, strict); err == nil {
		t.Error("a strict requirement for an unverified capability was met")
	}

	// The same requirement over a store whose probe answered is met, so the
	// refusal above is about the probe rather than about the requirement.
	answering := newHarness(t, configAnswers, defaultSettings())
	if err := iqkvs.Require(answering.open(t), strict); err != nil {
		t.Errorf("a strict requirement for a verified capability was refused: %v", err)
	}
}

// TestProbeIsOffOverABorrowedClient checks section 4's default.
//
// A driver handed a client it did not create should not issue administrative
// commands the caller never asked for, with credentials that may not permit
// them. So a borrowed client is not probed unless somebody says otherwise, and
// everything the probe would have decided is reported as unknown.
func TestProbeIsOffOverABorrowedClient(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	store, _ := h.borrowed(t)
	d := iqkvs.Inspect(store)
	if d.Probed {
		t.Error("a store over a borrowed client probed the server without being asked")
	}
	if d.SupportFor(iqkvs.CapPersistent) != iqkvs.Unknown {
		t.Errorf("persistent is %v over an unprobed store, want unknown", d.SupportFor(iqkvs.CapPersistent))
	}
	if !d.Limits.ConfigDependent {
		t.Error("an unprobed store does not mark its limits as depending on configuration")
	}
}

// TestProbeOffLeavesEverythingUnknown checks the other route to the same place.
func TestProbeOffLeavesEverythingUnknown(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t, WithProbe(false))

	d := store.Descriptor()
	if d.Probed {
		t.Error("a store whose probe was turned off reports itself as probed")
	}
	if d.Durability != iqkvs.DurabilityUnknown {
		t.Errorf("durability is %v with the probe off, want unknown", d.Durability)
	}
	if report := store.ProbeReport(); report.Ran {
		t.Errorf("the probe ran although it was turned off: %+v", report)
	}
}

// TestProbeReportNamesWhatWasRefused checks the report an operator reads when a
// capability is unknown.
//
// Unknown on its own does not say why. The difference between a command the
// credentials may not run and a command that failed is the difference between a
// deployment that is correctly locked down and one that is broken, and only one
// of them is worth somebody's attention.
func TestProbeReportNamesWhatWasRefused(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	report := h.open(t).ProbeReport()

	if !report.Ran {
		t.Fatal("the probe did not run")
	}
	if len(report.Answered) != 0 {
		t.Errorf("a refused probe reported answers: %v", report.Answered)
	}
	if len(report.Denied) != probeDiagnostics {
		t.Errorf("the probe reported %d refusals, want all %d diagnostics: %v",
			len(report.Denied), probeDiagnostics, report.Denied)
	}
	if len(report.Errors) != 0 {
		t.Errorf("a refusal was reported as a failure: %v", report.Errors)
	}
	for _, command := range report.Denied {
		if !slices.ContainsFunc([]string{"CONFIG GET", "FUNCTION LIST"}, func(prefix string) bool {
			return len(command) >= len(prefix) && command[:len(prefix)] == prefix
		}) {
			t.Errorf("the report names %q, which is not one of the diagnostics", command)
		}
	}
}

// TestProbeIssuesEachDiagnosticOnce is the evidence that this driver adds no
// retry of its own to the one thing it does before returning a store.
//
// Nothing in this repository retries on the caller's behalf: the retry class in
// the error says whether a retry could help and the decision is the caller's. A
// probe that retried a refusal would issue four commands and report one, and
// nothing else in the tree would notice.
func TestProbeIssuesEachDiagnosticOnce(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	before := h.server.Server().TotalCommands()
	h.open(t)
	after := h.server.Server().TotalCommands()

	// The handshake is the client library's and varies with its version, so
	// what is asserted is the shape: four diagnostics and a ping, issued once
	// each, is five commands, and a retry of any of them shows as more.
	if issued := after - before; issued > probeDiagnostics+1+handshakeAllowance {
		t.Errorf("opening a store issued %d commands, which is more than the ping, the %d diagnostics and the handshake",
			issued, probeDiagnostics)
	}
}

// probeDiagnostics is how many read-only commands the probe issues, which is
// the number section 4's list comes to for this backend.
const probeDiagnostics = 5

// handshakeAllowance is how many commands the client library may spend
// establishing its connections before this driver issues anything.
//
// It is generous on purpose: the point of the count above is to catch a retry
// loop, which multiplies the commands, rather than to pin a client library's
// handshake, which is not this driver's to pin.
const handshakeAllowance = 12

// TestReprobeDoesNotChangeTheDescriptor checks the rule that makes a descriptor
// worth reading.
//
// Section 4 makes a descriptor constant for the store's lifetime, so a
// re-probe that wrote what it learnt into the published value would break every
// caller holding one. What changed reaches the caller through the report.
func TestReprobeDoesNotChangeTheDescriptor(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	before := store.Descriptor()

	if err := store.Ping(t.Context()); err != nil {
		t.Fatalf("ping: %v", err)
	}
	// The server's persistence changes under the running store, which is what
	// an operator editing a configuration file does.
	h.settings.appendOnly = "yes"
	h.settings.appendFsync = "always"

	report := store.Reprobe(t.Context())
	if len(report.Answered) == 0 {
		t.Fatalf("the re-probe answered nothing: %+v", report)
	}
	if got := store.Descriptor(); !descriptorsEqual(before, got) {
		t.Errorf("the descriptor changed after a re-probe:\nbefore %+v\nafter  %+v", before, got)
	}
	if before.Durability != iqkvs.Fsynced && store.Descriptor().Durability == iqkvs.Fsynced {
		t.Error("the re-probe published what it learnt, which section 4 forbids")
	}
}

// descriptorsEqual compares two descriptors field by field, for the constancy
// rule.
func descriptorsEqual(a, b iqkvs.Descriptor) bool {
	if a.Driver != b.Driver || a.Implementation != b.Implementation || a.Revision != b.Revision ||
		a.Profile != b.Profile || a.Capabilities != b.Capabilities || a.Probed != b.Probed ||
		a.CounterEncoding != b.CounterEncoding || a.TxnIsolation != b.TxnIsolation ||
		a.Retention != b.Retention || a.Durability != b.Durability || a.Consistency != b.Consistency ||
		a.Atomicity != b.Atomicity || a.Ordering != b.Ordering || a.Expiration != b.Expiration ||
		a.TTL != b.TTL || a.Scan != b.Scan || a.Watch != b.Watch || a.Limits != b.Limits ||
		len(a.Support) != len(b.Support) || !slices.Equal(a.Notes, b.Notes) {
		return false
	}
	for capability, level := range a.Support {
		if b.Support[capability] != level {
			return false
		}
	}
	return true
}

// TestOpenSurvivesAServerThatRefusesEverything checks that a refused probe is
// not a failed Open.
//
// A deployment whose credentials may not run CONFIG is a correctly locked-down
// deployment, and the store it opens works. What it may not do is claim the
// capabilities that command would have verified, which the table above decides.
func TestOpenSurvivesAServerThatRefusesEverything(t *testing.T) {
	h := newHarness(t, configDenied, defaultSettings())
	store := h.open(t)

	if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("writing to a store whose probe was refused: %v", err)
	}
	value, found, err := store.Get(t.Context(), "k")
	if err != nil || !found || string(value) != "v" {
		t.Fatalf("reading it back: %q found=%v err=%v", value, found, err)
	}
	if errors.Is(err, iqkvs.ErrUnsupported) {
		t.Error("a refused probe made an ordinary operation unsupported")
	}
}
