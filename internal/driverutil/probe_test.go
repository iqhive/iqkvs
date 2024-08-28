package driverutil_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// probedStore publishes a descriptor and nothing else, which is all Require
// reads.
type probedStore struct {
	iqkvs.Store
	d iqkvs.Descriptor
}

func (s probedStore) Descriptor() iqkvs.Descriptor { return s.d }

// watchingDescriptor is the descriptor of a store whose watch and whose
// maximum value both depend on how somebody else configured the backend.
//
// It carries a note because Support and Notes are the descriptor's only
// reference fields, and a re-probe that worked on the caller's descriptor
// rather than on a copy of it would show in those two and in no others.
func watchingDescriptor() iqkvs.Descriptor {
	return iqkvs.Descriptor{
		Driver:       "scripted",
		Capabilities: iqkvs.CapWatch | iqkvs.CapTTL,
		Support: map[iqkvs.Capability]iqkvs.SupportLevel{
			iqkvs.CapWatch: iqkvs.EmulatedWeak,
			iqkvs.CapTTL:   iqkvs.Native,
		},
		Notes: []string{"the watch tier is whatever the backend was configured for"},
	}
}

// answering is the scripted responder that answers, denying is the one whose
// credentials may not run the command, and slow is the one that is slower than
// the bound. They are the three backends this step has to behave correctly
// against, and none of them is a backend.
func answering() driverutil.Diagnostic {
	return driverutil.Diagnostic{
		Name:         "CONFIG GET notify-keyspace-events",
		Capabilities: iqkvs.CapWatch,
		Run: func(_ context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
			// Every one of these differs from what watchingDescriptor holds,
			// and the two that go through a map and a slice are written in
			// place. A responder that wrote back the value already there would
			// leave a re-probe over the caller's own descriptor looking exactly
			// like a re-probe over a copy of it.
			d.Watch.Tier = iqkvs.WatchBestEffort
			d.Support[iqkvs.CapWatch] = iqkvs.Native
			if len(d.Notes) > 0 {
				d.Notes[0] = "the backend reports keyspace notifications"
			}
			d.Limits.MaxValueBytes = 1 << 20
			return map[string]string{"notify-keyspace-events": "KEA"}, nil
		},
	}
}

func denying(err error) driverutil.Diagnostic {
	return driverutil.Diagnostic{
		Name:         "CONFIG GET notify-keyspace-events",
		Capabilities: iqkvs.CapWatch,
		Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
			return nil, driverutil.Denied("CONFIG GET", err)
		},
	}
}

func slow() driverutil.Diagnostic {
	return driverutil.Diagnostic{
		Name:         "CONFIG GET notify-keyspace-events",
		Capabilities: iqkvs.CapWatch,
		Run: func(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Minute):
				return nil, nil
			}
		},
	}
}

// A probe that answered has verified the fields it was issued for, and the
// descriptor may say so.
func TestAProbeThatAnswersFillsTheDescriptor(t *testing.T) {
	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:      "scripted",
		Ownership:   driverutil.Owned,
		Ping:        func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{answering()},
	}

	report, err := check.Run(testutil.CleanupContext(t), &d)
	if err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	if !d.Probed {
		t.Error("a probe that answered left the descriptor unprobed")
	}
	if d.Watch.Tier != iqkvs.WatchBestEffort {
		t.Errorf("the watch tier is %v", d.Watch.Tier)
	}
	if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Native {
		t.Errorf("the capability the probe verified is %v", got)
	}
	if d.Limits.ConfigDependent {
		t.Error("everything was verified and the limits are still marked as unread")
	}
	if !report.Ran || report.Fields["notify-keyspace-events"] != "KEA" {
		t.Errorf("the report does not carry what the backend said: %+v", report)
	}
	if len(report.Answered) != 1 || report.Answered[0] != "CONFIG GET notify-keyspace-events" {
		t.Errorf("the report does not name the command that answered: %+v", report)
	}
	if len(report.Denied) != 0 || len(report.Errors) != 0 {
		t.Errorf("a probe that answered reported trouble: %+v", report)
	}
}

// A refusal is not a failure: the store is usable and what it may not do is
// claim the capability the refused command would have verified.
func TestADeniedProbeLeavesTheCapabilityUnknown(t *testing.T) {
	refusal := errors.New("NOPERM this user has no permissions to run the config command")
	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:      "scripted",
		Ownership:   driverutil.Owned,
		Ping:        func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{denying(refusal)},
	}

	report, err := check.Run(testutil.CleanupContext(t), &d)
	if err != nil {
		t.Fatalf("a refused diagnostic failed the whole check: %v", err)
	}
	// Probed is documented as server-dependent fields verified against the live
	// backend, and this probe verified none: every command it had was refused.
	// An operator running describe against a locked-down deployment is told
	// that rather than told the descriptor was checked.
	if d.Probed {
		t.Error("a probe whose every command was refused left the descriptor claiming it was verified")
	}
	if len(report.Answered) != 0 {
		t.Errorf("a refused command was reported as answered: %+v", report)
	}
	if !report.Ran {
		t.Error("the report says no probe ran, and one did")
	}
	if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Unknown {
		t.Errorf("the refused capability is %v rather than unknown", got)
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.Native {
		t.Errorf("an unrelated capability changed to %v", got)
	}
	if !d.Limits.ConfigDependent {
		t.Error("the limits are not marked as depending on configuration nobody read")
	}
	if len(report.Denied) != 1 || report.Denied[0] != "CONFIG GET notify-keyspace-events" {
		t.Errorf("the report does not name the refused command: %+v", report)
	}
	if len(report.Errors) != 0 {
		t.Errorf("a refusal was reported as a failure: %+v", report)
	}

	// This is what the Unknown is for: a caller who says it needs a watch and
	// will not accept an unverified one is refused the store at startup.
	store := probedStore{d: d}
	err = iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapWatch, Strict: true})
	if err == nil {
		t.Error("a strict requirement accepted an unverified capability")
	}
	if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
		t.Errorf("the refusal is %v", err)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapWatch}); err != nil {
		t.Errorf("a caller who did not ask for strict checking was refused: %v", err)
	}
}

// The bound is the portable API contract item 8's, and the point of it is that Open returns.
func TestAProbeSlowerThanTheBoundFailsInsideIt(t *testing.T) {
	const bound = 50 * time.Millisecond

	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:      "scripted",
		Health:      driverutil.HealthConfig{Timeout: bound},
		Ownership:   driverutil.Owned,
		Ping:        func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{slow()},
	}

	start := time.Now()
	_, err := check.Run(testutil.CleanupContext(t), &d)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("a backend that never answered the diagnostics produced no error")
	}
	if elapsed > 20*bound {
		t.Errorf("the check took %v, which is not bounded by %v", elapsed, bound)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindTimeout {
		t.Errorf("the failure is not a timeout: %v", err)
	}
	if d.Probed {
		t.Error("a probe that ran out of time left the descriptor claiming it was verified")
	}
	if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Unknown {
		t.Errorf("the capability the probe never learnt is %v", got)
	}
}

// The ping and the probe are one bounded check rather than two, so a ping that
// spends half the bound leaves the probe the remainder rather than starting a
// fresh one.
//
// The deadline each of them was handed is what decides this, and not how long
// the whole check took. A second fresh bound finishes quickly too: it is a
// constructor whose running time is no longer held to the one bound section
// 2 item 8 allows, which is invisible in the elapsed time of a check whose
// backend answers at all. The elapsed time is still asserted, for the other
// defect: a probe given no deadline at all.
//
// The timing bound leaves scheduling headroom so a delayed ping does not
// consume the probe's entire opportunity to run.
func TestTheHealthCheckAndTheProbeShareOneBound(t *testing.T) {
	const bound = 500 * time.Millisecond

	var pingDeadline, probeDeadline time.Time
	var pingBounded, probeBounded, probeRan bool

	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Health:    driverutil.HealthConfig{Timeout: bound},
		Ownership: driverutil.Owned,
		Ping: func(ctx context.Context) error {
			pingDeadline, pingBounded = ctx.Deadline()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(bound / 20):
				return nil
			}
		},
		Diagnostics: []driverutil.Diagnostic{{
			Name:         "CONFIG GET notify-keyspace-events",
			Capabilities: iqkvs.CapWatch,
			Run: func(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
				probeRan = true
				probeDeadline, probeBounded = ctx.Deadline()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Minute):
					return nil, nil
				}
			},
		}},
	}

	start := time.Now()
	_, err := check.Run(testutil.CleanupContext(t), &d)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("no error")
	}
	if !pingBounded {
		t.Fatal("the liveness check was given no deadline")
	}
	if !probeRan {
		t.Fatalf("the probe never ran: the check took %v and the bound of %v was spent before it", elapsed, bound)
	}
	if !probeBounded {
		t.Fatal("the probe was given no deadline, so the constructor is not bounded at all")
	}
	if probeDeadline.After(pingDeadline) {
		t.Errorf("the probe was given until %v and the liveness check until %v, so the probe started a second bound rather than spending what was left of the first",
			probeDeadline.Sub(start), pingDeadline.Sub(start))
	}
	if elapsed > 10*bound {
		t.Errorf("the check took %v, which is longer than one bound of %v", elapsed, bound)
	}
}

// A driver handed a client it did not create should not issue commands the
// caller did not ask for, and a capability nobody verified is unknown whether
// the probe was refused or never ran.
func TestAProbeThatDoesNotRunLeavesTheCapabilityUnknown(t *testing.T) {
	cases := []struct {
		name  string
		check driverutil.OpenCheck
	}{
		{
			"a borrowed client",
			driverutil.OpenCheck{Ownership: driverutil.Borrowed},
		},
		{
			"probing turned off",
			driverutil.OpenCheck{Ownership: driverutil.Owned, Mode: driverutil.ProbeOff},
		},
		{
			"a disabled health check",
			driverutil.OpenCheck{
				Ownership: driverutil.Owned,
				Health:    driverutil.HealthConfig{Disabled: true},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			issued := 0
			check := tc.check
			check.Driver = "scripted"
			check.Ping = func(context.Context) error { return nil }
			check.Diagnostics = []driverutil.Diagnostic{{
				Name:         "CONFIG GET notify-keyspace-events",
				Capabilities: iqkvs.CapWatch,
				Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
					issued++
					return nil, nil
				},
			}}

			d := watchingDescriptor()
			report, err := check.Run(testutil.CleanupContext(t), &d)
			if err != nil {
				t.Fatalf("the check failed: %v", err)
			}
			if issued != 0 {
				t.Error("a diagnostic was issued")
			}
			if report.Ran {
				t.Error("the report says a probe ran")
			}
			if d.Probed {
				t.Error("the descriptor claims its server-dependent fields were verified")
			}
			if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Unknown {
				t.Errorf("the unverified capability is %v", got)
			}
			if !d.Limits.ConfigDependent {
				t.Error("the limits are not marked as depending on configuration nobody read")
			}
		})
	}
}

// A disabled check is a caller asking Open to perform no input or output, and
// the diagnostics are input and output.
func TestADisabledCheckPingsNothing(t *testing.T) {
	pinged := 0
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Health:    driverutil.HealthConfig{Disabled: true},
		Ownership: driverutil.Owned,
		Ping:      func(context.Context) error { pinged++; return errors.New("unreachable") },
	}

	d := watchingDescriptor()
	if _, err := check.Run(testutil.CleanupContext(t), &d); err != nil {
		t.Fatalf("a disabled check failed: %v", err)
	}
	if pinged != 0 {
		t.Error("a disabled check pinged the backend")
	}
}

// descriptorDifference names the first field in which two descriptors differ,
// which is the comparison the green condition asks for written as one: a
// reader told that a descriptor changed needs to know which part of it did.
func descriptorDifference(before, after iqkvs.Descriptor) string {
	b, a := reflect.ValueOf(before), reflect.ValueOf(after)
	t := b.Type()
	for i := range t.NumField() {
		if !reflect.DeepEqual(b.Field(i).Interface(), a.Field(i).Interface()) {
			return fmt.Sprintf("%s: before %v, after %v", t.Field(i).Name, b.Field(i), a.Field(i))
		}
	}
	return ""
}

// the descriptor contract says Ping never mutates the descriptor, and the descriptor contract says a
// descriptor is constant for the store's lifetime. Taking the descriptor by
// value and probing a clone of it is how both are kept by construction.
//
// The responder this drives writes a different support level, a different
// watch tier, a different limit and a different note, and it writes the note
// and the level in place through the slice and the map the caller's descriptor
// holds. That is what makes this decide anything: a descriptor passed by value
// protects the fields that are values on its own, and the two reference fields
// are the whole of what the clone is for.
func TestReprobeNeverMutatesTheDescriptor(t *testing.T) {
	d := watchingDescriptor()
	d.Probed = true
	before := d.Clone()

	check := driverutil.OpenCheck{
		Driver:      "scripted",
		Ownership:   driverutil.Owned,
		Diagnostics: []driverutil.Diagnostic{answering()},
	}

	report := check.Reprobe(testutil.CleanupContext(t), d)
	if !report.Ran || report.Fields["notify-keyspace-events"] != "KEA" {
		t.Errorf("the re-probe learnt nothing: %+v", report)
	}
	if diff := descriptorDifference(before, d); diff != "" {
		t.Errorf("the caller's descriptor changed in %s", diff)
	}

	// The responder has to be one that would have been seen, or the comparison
	// above holds whether the descriptor was cloned or not.
	scratch := d.Clone()
	if _, err := (driverutil.OpenCheck{
		Driver:      "scripted",
		Ownership:   driverutil.Owned,
		Diagnostics: []driverutil.Diagnostic{answering()},
	}).Run(testutil.CleanupContext(t), &scratch); err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	if descriptorDifference(before, scratch) == "" {
		t.Error("the responder changes nothing, so a re-probe over the caller's own descriptor would look the same as one over a copy")
	}

	// A caller who turned probing off said so about the store rather than
	// about its constructor.
	check.Mode = driverutil.ProbeOff
	if quiet := check.Reprobe(testutil.CleanupContext(t), d); quiet.Ran {
		t.Error("a re-probe ran with probing turned off")
	}
}

// A probe that answered one command and was refused another verified
// something, and the pair of facts a caller needs is the flag for what was
// verified and the support level for what was not.
func TestAPartlyRefusedProbeIsStillAProbe(t *testing.T) {
	d := watchingDescriptor()
	d.Capabilities |= iqkvs.CapWatchValues
	d.Support[iqkvs.CapWatchValues] = iqkvs.Native

	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Ownership: driverutil.Owned,
		Ping:      func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{
			answering(),
			{
				Name:         "FUNCTION LIST",
				Capabilities: iqkvs.CapWatchValues,
				Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
					return nil, driverutil.Denied("FUNCTION LIST", errors.New("NOPERM"))
				},
			},
		},
	}

	report, err := check.Run(testutil.CleanupContext(t), &d)
	if err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	if !d.Probed {
		t.Error("a probe with one command answered left the descriptor unprobed")
	}
	if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Native {
		t.Errorf("the capability the answered command verified is %v", got)
	}
	if got := d.SupportFor(iqkvs.CapWatchValues); got != iqkvs.Unknown {
		t.Errorf("the capability the refused command would have decided is %v", got)
	}
	if len(report.Answered) != 1 || len(report.Denied) != 1 {
		t.Errorf("the report does not separate what answered from what was refused: %+v", report)
	}
}

// the telemetry contract says a credential never reaches a log, and a probe report is
// written for a person to read. A driver is expected to ask the backend a
// narrow question; this is the net under one that asked a broad one.
func TestTheReportCarriesNoCredentialTheBackendSentBack(t *testing.T) {
	const secret = "hunter2-the-server-password"

	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Ownership: driverutil.Owned,
		Ping:      func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{{
			Name:         "CONFIG GET *",
			Capabilities: iqkvs.CapWatch,
			Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
				return map[string]string{
					"notify-keyspace-events": "KEA",
					"requirepass":            secret,
					"masterauth":             secret,
					"maxmemory-policy":       "noeviction",
				}, nil
			},
		}},
	}

	report, err := check.Run(testutil.CleanupContext(t), &d)
	if err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	// Neither failure prints what it found. Both fire exactly when the
	// backend's password survived into the report, and a message that quoted
	// the report would put that password into a test log, which is read by
	// more people than a production log. The setting's name and the length are
	// what a reader needs; the password is the constant above.
	if printed := fmt.Sprintf("%+v", report); strings.Contains(printed, secret) {
		t.Errorf("the report carries the backend's password, in %d bytes of %%+v that are not printed here", len(printed))
	}
	for _, name := range []string{"requirepass", "masterauth"} {
		if got := report.Fields[name]; got != driverutil.RedactedText {
			t.Errorf("the setting %s is reported as %d bytes that are not the redaction marker, and they are not printed here because this fires when what they hold is the password", name, len(got))
		}
	}
	// The redaction is a net over the names that read like a credential and
	// not a refusal to report anything, which would make it useless.
	for name, want := range map[string]string{
		"notify-keyspace-events": "KEA",
		"maxmemory-policy":       "noeviction",
	} {
		if got := report.Fields[name]; got != want {
			t.Errorf("the setting %s the probe exists to read is reported as %q", name, got)
		}
	}
}

// backendRefusal stands in for the client library's own error type, which is
// what a caller reaches for when it wants the backend's own reason rather than
// a sentence about it.
type backendRefusal struct{ code string }

func (e *backendRefusal) Error() string { return e.code }

// Denied wraps the backend's refusal rather than replacing it, and both halves
// of that were documented and decided by nothing.
//
// A caller that knows the client library reaches its type through errors.As,
// and one that does not reads a sentence naming the command. The command is
// the command and not the command with its arguments, which is a driver's
// discipline and not something this can decide; what it can decide is that the
// refusal carries the name back out unchanged, so that a driver which put an
// argument in it would be visible in the report rather than swallowed.
func TestARefusalKeepsTheBackendsOwnError(t *testing.T) {
	inner := &backendRefusal{code: "NOPERM this user has no permissions to run the config command"}
	err := driverutil.Denied("CONFIG GET", inner)

	var reached *backendRefusal
	if !errors.As(err, &reached) {
		t.Fatalf("errors.As does not reach the client library's type: %v", err)
	}
	if reached != inner {
		t.Errorf("errors.As reached %v rather than the error the backend gave", reached)
	}
	var denied *driverutil.DeniedError
	if !errors.As(err, &denied) || denied.Command != "CONFIG GET" {
		t.Errorf("the refusal does not carry the command: %v", err)
	}
	if got := err.Error(); !strings.Contains(got, "CONFIG GET") || !strings.Contains(got, inner.code) {
		t.Errorf("the refusal reads %q, which does not name both the command and the reason", got)
	}

	// A backend that refused without saying why still reads as a sentence
	// rather than as one that stops at a colon.
	bare := driverutil.Denied("CONFIG GET", nil)
	if got := bare.Error(); !strings.Contains(got, "CONFIG GET") || strings.HasSuffix(got, ": ") {
		t.Errorf("a refusal with no reason reads %q", got)
	}
	if errors.Unwrap(bare) != nil {
		t.Errorf("a refusal with no reason unwraps to %v", errors.Unwrap(bare))
	}
}

// A report a person cannot read is a report that decides nothing, so every
// refused command is named by the best name there is for it.
//
// The three rows are the three there are, and the last is the one that matters:
// a driver that named neither the diagnostic nor the command it sent leaves a
// report with an entry in it, and an entry with an empty name reads as though
// the report itself were broken.
func TestTheReportNamesEveryRefusedCommandItCan(t *testing.T) {
	cases := []struct {
		name     string
		diag     string
		refusal  string
		wantName string
	}{
		{"the driver named the diagnostic", "CONFIG GET notify-keyspace-events", "CONFIG GET", "CONFIG GET notify-keyspace-events"},
		{"only the refusal named the command", "", "CONFIG GET", "CONFIG GET"},
		{"nothing named either", "", "", "an unnamed diagnostic"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			check := driverutil.OpenCheck{
				Driver:    "scripted",
				Ownership: driverutil.Owned,
				Ping:      func(context.Context) error { return nil },
				Diagnostics: []driverutil.Diagnostic{{
					Name:         tc.diag,
					Capabilities: iqkvs.CapWatch,
					Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
						return nil, driverutil.Denied(tc.refusal, errors.New("NOPERM"))
					},
				}},
			}

			d := watchingDescriptor()
			report, err := check.Run(testutil.CleanupContext(t), &d)
			if err != nil {
				t.Fatalf("the check failed: %v", err)
			}
			if len(report.Denied) != 1 || report.Denied[0] != tc.wantName {
				t.Errorf("the report names the refused command %q, wanted %q", report.Denied, tc.wantName)
			}
		})
	}
}

// A driver that passes no descriptor has a defect in it, and the defect
// reaching the caller as a panic inside Open is worse than the defect.
func TestACheckWithNoDescriptorDoesNotPanic(t *testing.T) {
	issued := 0
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Ownership: driverutil.Owned,
		Ping:      func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{{
			Name:         "CONFIG GET notify-keyspace-events",
			Capabilities: iqkvs.CapWatch,
			Run: func(_ context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
				issued++
				if d == nil {
					t.Error("the diagnostic was handed no descriptor to write into")
					return nil, nil
				}
				d.Watch.Tier = iqkvs.WatchBestEffort
				return map[string]string{"notify-keyspace-events": "KEA"}, nil
			},
		}},
	}

	report, err := check.Run(testutil.CleanupContext(t), nil)
	if err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	if issued != 1 {
		t.Errorf("the diagnostic was issued %d times", issued)
	}
	if len(report.Answered) != 1 {
		t.Errorf("the report does not say the command answered: %+v", report)
	}
}

// the descriptor contract names a ProbeServer flag on each driver's Config, and a plain
// bool cannot express the default it also names.
func TestProbeServerModeReconcilesTheConfigurationFlag(t *testing.T) {
	on, off := true, false

	cases := []struct {
		name      string
		flag      *bool
		owned     bool
		wantProbe bool
	}{
		{"unset over an owned client", nil, true, true},
		{"unset over a borrowed client", nil, false, false},
		{"on over a borrowed client", &on, false, true},
		{"off over an owned client", &off, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mode := driverutil.ProbeServerMode(tc.flag)
			if got := mode.Resolve(tc.owned); got != tc.wantProbe {
				t.Errorf("the mode resolved to %v", got)
			}
		})
	}
}

// A diagnostic that names several capabilities marks each of them, because a
// support map keyed by a mask has an entry no lookup will find.
func TestADiagnosticMarksEveryCapabilityItNames(t *testing.T) {
	d := iqkvs.Descriptor{
		Capabilities: iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapTTL,
		Support: map[iqkvs.Capability]iqkvs.SupportLevel{
			iqkvs.CapWatch:       iqkvs.Native,
			iqkvs.CapWatchValues: iqkvs.Native,
			iqkvs.CapTTL:         iqkvs.Native,
		},
	}
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Ownership: driverutil.Owned,
		Diagnostics: []driverutil.Diagnostic{{
			Name:         "CONFIG GET notify-keyspace-events",
			Capabilities: iqkvs.CapWatch | iqkvs.CapWatchValues,
			Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
				return nil, driverutil.Denied("CONFIG GET", errors.New("NOPERM"))
			},
		}},
	}

	if _, err := check.Run(testutil.CleanupContext(t), &d); err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	for _, c := range []iqkvs.Capability{iqkvs.CapWatch, iqkvs.CapWatchValues} {
		if got := d.SupportFor(c); got != iqkvs.Unknown {
			t.Errorf("a capability the refused command decided is %v", got)
		}
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.Native {
		t.Errorf("an unrelated capability changed to %v", got)
	}
}

// A backend that fails the liveness check has no store to hand back, which is
// the whole of the portable API contract item 8.
func TestAFailedPingStopsTheProbe(t *testing.T) {
	issued := 0
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Ownership: driverutil.Owned,
		Ping:      func(context.Context) error { return errors.New("connection refused") },
		Diagnostics: []driverutil.Diagnostic{{
			Name: "CONFIG GET",
			Run: func(context.Context, *iqkvs.Descriptor) (map[string]string, error) {
				issued++
				return nil, nil
			},
		}},
	}

	d := watchingDescriptor()
	if _, err := check.Run(testutil.CleanupContext(t), &d); err == nil {
		t.Fatal("an unreachable backend produced no error")
	}
	if issued != 0 {
		t.Error("the diagnostics were issued after the liveness check failed")
	}
}

// A driver that named no diagnostics probed nothing, so there is nothing the
// flag could be claiming.
func TestProbedIsNotClaimedWithNothingToProbe(t *testing.T) {
	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:    "scripted",
		Ownership: driverutil.Owned,
		Ping:      func(context.Context) error { return nil },
	}

	report, err := check.Run(testutil.CleanupContext(t), &d)
	if err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	if !report.Ran {
		t.Error("the report says no probe ran")
	}
	if d.Probed {
		t.Error("the descriptor claims its server-dependent fields were verified")
	}
}

// A diagnostic with no command is a driver saying it cannot verify these
// capabilities, which is the same answer as a refusal.
func TestADiagnosticTheDriverCannotIssueLeavesTheCapabilityUnknown(t *testing.T) {
	d := watchingDescriptor()
	check := driverutil.OpenCheck{
		Driver:      "scripted",
		Ownership:   driverutil.Owned,
		Ping:        func(context.Context) error { return nil },
		Diagnostics: []driverutil.Diagnostic{{Name: "FUNCTION LIST", Capabilities: iqkvs.CapWatch}},
	}

	if _, err := check.Run(testutil.CleanupContext(t), &d); err != nil {
		t.Fatalf("the check failed: %v", err)
	}
	if got := d.SupportFor(iqkvs.CapWatch); got != iqkvs.Unknown {
		t.Errorf("a capability no command decided is %v", got)
	}
	if !d.Limits.ConfigDependent {
		t.Error("the limits are not marked as depending on configuration nobody read")
	}
}
