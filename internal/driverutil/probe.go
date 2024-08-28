package driverutil

import (
	"context"
	"errors"

	"github.com/iqhive/iqkvs"
)

// Diagnostic is one read-only command the probe issues, and what the driver
// concludes from the answer.
//
// the descriptor contract names the commands: CONFIG GET, stats settings, Status and
// MemberList, a table or family describe. What they have in common is that
// they read the backend's own configuration and change nothing, which is
// the read-only diagnostics rule and is the reason a driver is allowed to issue them at all.
type Diagnostic struct {
	// Name identifies the command in the report, for a person reading it. It
	// is the command rather than its arguments, and it carries no key, no
	// value and no credential.
	Name string

	// Capabilities are the descriptor bits this command decides. When the
	// command does not run, or runs and is refused, they are reported as
	// Unknown rather than guessed, and the limits are marked as depending on
	// configuration nobody read.
	//
	// It may name none, for a command that decides a limit rather than a
	// capability: the limits are marked either way.
	Capabilities iqkvs.Capability

	// Run issues the command, writes what it learnt into the descriptor and
	// returns the backend's answers for the report.
	//
	// It must honour the context, because the context is the bound: section
	// 2 item 8 allows Open one bounded check and this runs inside it, so a
	// command that ignores its context is a constructor that does not return.
	//
	// A refusal is returned through [Denied], which is what separates a
	// credential that may not run a command from a backend that failed to
	// answer. Both leave the capabilities Unknown; only one of them is worth a
	// reader's attention.
	Run func(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error)
}

// DeniedError reports a diagnostic the backend refused.
//
// A refusal is not a failure. A driver whose credentials may not run CONFIG
// GET is a driver in a correctly locked-down deployment, and the store it
// opens is usable; what it may not do is claim the capabilities that command
// would have verified.
type DeniedError struct {
	// Command names the diagnostic that was refused.
	//
	// It is the command rather than its arguments, for the reason
	// [Diagnostic.Name] gives: the name reaches a report and a log, and a
	// command written out with its arguments is a place a credential travels.
	Command string
	// Err is the backend's own refusal, preserved so that errors.As reaches
	// the client library's type.
	Err error
}

// Error describes the refusal, naming the command and the backend's reason.
func (e *DeniedError) Error() string {
	msg := "iqkvs: the backend refused the diagnostic " + e.Command
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the backend's error, which is the error chain's meaning of
// the name rather than a driver's escape hatch.
func (e *DeniedError) Unwrap() error { return e.Err }

// Denied marks a backend's refusal of a diagnostic, so that the probe can tell
// it apart from a command that failed.
func Denied(command string, err error) error {
	return &DeniedError{Command: command, Err: err}
}

// ProbeServerMode turns the descriptor contract's ProbeServer configuration field into a
// mode.
//
// the descriptor contract gives each driver's Config a ProbeServer flag whose default is
// true for Open and false for New over a borrowed client. A plain bool cannot
// express that: its zero value is false, so a caller who left the field alone
// is indistinguishable from one who turned probing off, and Open would stop
// probing for everybody who did not say otherwise. A driver therefore carries
// a pointer, and this turns its three states into the three modes.
func ProbeServerMode(probeServer *bool) ProbeMode {
	switch {
	case probeServer == nil:
		return ProbeDefault
	case *probeServer:
		return ProbeOn
	default:
		return ProbeOff
	}
}

// OpenCheck is the one bounded check a remote driver's Open is allowed to
// perform, and the probe of the descriptor contract inside it.
//
// It is one type because the two are one deadline. the portable API contract item 8 allows
// Open exactly one bounded check, and a driver that pinged inside a bound and
// then probed inside a second one would have doubled the time its constructor
// can take while appearing to obey the rule.
type OpenCheck struct {
	// Driver names the driver, for the error a failure becomes.
	Driver string

	// Health bounds the check and can disable it.
	Health HealthConfig

	// Ownership says whether Open built the client or New borrowed it, which
	// is what [ProbeDefault] resolves on.
	Ownership Ownership

	// Mode says whether to probe. Its zero value follows ownership.
	Mode ProbeMode

	// Ping is the liveness command, the one call that decides whether Open
	// returns a store or an error. A driver with nothing to ping leaves it
	// nil, and the probe still runs.
	Ping func(context.Context) error

	// Diagnostics are the read-only commands of the descriptor contract. The capabilities
	// they name are the store's configuration-dependent ones, and they are
	// reported as Unknown whenever the commands do not run, which is what
	// makes the list worth stating even for a driver that never probes.
	Diagnostics []Diagnostic
}

// Run performs the check and fills in the descriptor.
//
// It returns an error for the two things that mean Open has no store to
// return: a backend that failed the liveness check, and a bound that expired
// while the diagnostics were running. It returns no error for a diagnostic
// that was refused or that failed on its own terms, because those say
// something about the credentials or about one command rather than about
// whether the store works, and the descriptor contract answers them by reporting the
// affected fields as Unknown.
//
// The descriptor's Probed is set when a diagnostic answered, because that is
// what the field is documented to mean: server-dependent fields were verified
// against the live backend. A command the backend refused verified nothing, so
// a probe whose every command was refused leaves the flag false and an
// operator reading a descriptor from a locked-down deployment is told the
// truth about it.
//
// A probe that answered one command and was refused another sets the flag and
// leaves the refused command's capabilities Unknown. That is the pair of facts
// a caller needs and that no single flag can carry: the flag says something
// was verified, the support levels say what, and a caller that must not act on
// an unverified capability reads the levels, which is what Require does.
func (c OpenCheck) Run(ctx context.Context, d *iqkvs.Descriptor) (ProbeReport, error) {
	if d == nil {
		// A nil descriptor is a defect in the driver. Running against a
		// scratch one keeps that defect from reaching the caller as a panic
		// inside Open.
		d = &iqkvs.Descriptor{}
	}

	probing := !c.Health.Disabled && c.Mode.Resolve(c.Ownership.OwnsClient())
	if !probing {
		// Nothing was verified, so nothing may be claimed. This is the same
		// answer the descriptor contract gives for a denied command, reached by the other
		// route.
		for _, diag := range c.Diagnostics {
			markUnknownMask(d, diag.Capabilities)
		}
		d.Probed = false
	}

	var report ProbeReport
	if c.Health.Disabled {
		// A disabled check is a caller asking Open to perform no input or
		// output, and the diagnostics are input and output.
		return report, nil
	}

	timeout := c.Health.Timeout
	if timeout <= 0 {
		timeout = DefaultHealthTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if err := pingWithin(ctx, c.Driver, c.Ping); err != nil {
		return report, err
	}
	if !probing {
		return report, nil
	}

	report = c.probe(ctx, d)
	if err := ctx.Err(); err != nil {
		return report, Wrap(iqkvs.OpOpen, c.Driver, err, Classify(err, false, false))
	}
	d.Probed = len(report.Answered) > 0
	return report, nil
}

// Reprobe issues the diagnostics again and reports what they answered, for a
// driver's Ping.
//
// It takes the descriptor by value and works on a clone of it, which is how
// the descriptor contract's rule that Ping never mutates the descriptor is kept by
// construction rather than by everybody remembering it. What the diagnostics
// learnt reaches the caller through the report's fields; what the store
// publishes stays what it published at Open, because a descriptor that changed
// under a caller would break the other half of the same rule, that a
// descriptor is constant for the store's lifetime.
//
// It honours the mode for the reason Open does: a caller who turned probing
// off said so about the store rather than about its constructor. It ignores
// Health.Disabled, which is about what Open may do before returning a store
// and not about a call the caller made deliberately afterwards.
func (c OpenCheck) Reprobe(ctx context.Context, current iqkvs.Descriptor) ProbeReport {
	if !c.Mode.Resolve(c.Ownership.OwnsClient()) {
		return ProbeReport{}
	}

	timeout := c.Health.Timeout
	if timeout <= 0 {
		timeout = DefaultHealthTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	scratch := current.Clone()
	return c.probe(ctx, &scratch)
}

// probe issues the diagnostics under the bound already on the context.
func (c OpenCheck) probe(ctx context.Context, d *iqkvs.Descriptor) ProbeReport {
	report := ProbeReport{Ran: true}

	for _, diag := range c.Diagnostics {
		if err := ctx.Err(); err != nil {
			// The bound is spent. The remaining commands are not attempted,
			// because attempting them is what a bound exists to stop.
			report.Errors = append(report.Errors, err)
			markUnknownMask(d, diag.Capabilities)
			continue
		}
		if diag.Run == nil {
			// A diagnostic with no command is a driver saying it cannot verify
			// these capabilities, which is a legitimate thing to say and is
			// the same answer as a refusal.
			markUnknownMask(d, diag.Capabilities)
			continue
		}

		fields, err := diag.Run(ctx, d)
		for name, value := range fields {
			if report.Fields == nil {
				report.Fields = make(map[string]string, len(fields))
			}
			report.Fields[name] = redactedSetting(name, value)
		}
		if err == nil {
			report.Answered = append(report.Answered, diagnosticName(diag, ""))
			continue
		}

		var denied *DeniedError
		switch {
		case errors.As(err, &denied):
			report.Denied = append(report.Denied, diagnosticName(diag, denied.Command))
		default:
			report.Errors = append(report.Errors, err)
		}
		markUnknownMask(d, diag.Capabilities)
	}
	return report
}

// diagnosticName names a diagnostic for the report, preferring the driver's
// own name and falling back to whatever the backend's refusal named, so that a
// driver which left the name empty still produces a report a person can read.
func diagnosticName(d Diagnostic, fallback string) string {
	switch {
	case d.Name != "":
		return d.Name
	case fallback != "":
		return fallback
	default:
		return "an unnamed diagnostic"
	}
}

// markUnknownMask marks every capability in a mask as unverified.
func markUnknownMask(d *iqkvs.Descriptor, mask iqkvs.Capability) {
	MarkUnknown(d, splitCapabilities(mask)...)
}

// splitCapabilities turns a mask into the bits it is made of.
//
// The support map is keyed by a single capability, so an entry written under a
// mask of two is an entry no lookup will ever find, and the capability it was
// meant to describe would keep whatever level it had.
func splitCapabilities(mask iqkvs.Capability) []iqkvs.Capability {
	var out []iqkvs.Capability
	for mask != 0 {
		bit := mask &^ (mask - 1)
		out = append(out, bit)
		mask &^= bit
	}
	return out
}
