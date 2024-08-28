package driverutil

import (
	"context"
	"time"

	"github.com/iqhive/iqkvs"
)

// HealthConfig bounds the check a driver performs when it opens a store.
type HealthConfig struct {
	// Timeout bounds the check. Zero selects [DefaultHealthTimeout].
	Timeout time.Duration
	// Disabled skips the check entirely.
	//
	// For a program that must start even when its backend is down, and that has
	// its own way of coping. It trades a clear failure at startup for an
	// unclear one at the first operation.
	Disabled bool
}

// DefaultHealthTimeout bounds an open when no timeout is configured.
const DefaultHealthTimeout = 5 * time.Second

// HealthCheck verifies that a backend responds, once, when a store is opened.
//
// The rule it enforces is that Open returns either a usable store or an error,
// never a store that will fail later. The pattern it replaces is a constructor
// that logs a warning and returns something unusable, where the first symptom
// is a nil dereference somewhere else entirely.
//
// It is one bounded check, not a retry loop: a driver that retried here would
// turn a five-second startup into an indefinite one.
func HealthCheck(ctx context.Context, driver string, cfg HealthConfig, ping func(context.Context) error) error {
	if cfg.Disabled || ping == nil {
		return nil
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultHealthTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	return pingWithin(ctx, driver, ping)
}

// pingWithin issues the liveness command under a bound the caller has already
// set, and turns a failure into the portable error Open returns.
//
// It is separate from [HealthCheck] because [OpenCheck] runs the probe under
// the same bound as the ping, which means it owns the deadline and cannot call
// a function that makes its own.
func pingWithin(ctx context.Context, driver string, ping func(context.Context) error) error {
	if ping == nil {
		return nil
	}
	if err := ping(ctx); err != nil {
		return Wrap(iqkvs.OpOpen, driver, err, Classify(err, false, false))
	}
	return nil
}

// ProbeMode says whether a driver should inspect the backend's configuration
// when it opens a store.
type ProbeMode uint8

// The probe modes.
const (
	// ProbeDefault probes when the driver owns the connection and does not when
	// it borrowed one.
	//
	// A driver that opened its own connection is entitled to ask the backend
	// about itself. One handed a client it did not create should not issue
	// commands the caller did not expect, particularly administrative ones that
	// their credentials may not permit.
	ProbeDefault ProbeMode = iota
	// ProbeOn probes regardless.
	ProbeOn
	// ProbeOff never probes, leaving configuration-dependent capabilities
	// reported as unknown.
	ProbeOff
)

// Resolve decides whether to probe.
func (m ProbeMode) Resolve(ownsConnection bool) bool {
	switch m {
	case ProbeOn:
		return true
	case ProbeOff:
		return false
	case ProbeDefault:
		return ownsConnection
	default:
		return ownsConnection
	}
}

// ProbeReport records what a probe found and what it could not.
type ProbeReport struct {
	// Ran reports whether the probe was performed at all.
	Ran bool
	// Answered names the commands the backend answered.
	//
	// It is what the descriptor's Probed is set from, because a probe that
	// issued three commands and had all three refused verified nothing, and a
	// flag set on the strength of having tried would tell an operator the
	// opposite of what happened.
	Answered []string
	// Denied names the commands the backend refused, usually for lack of
	// permission. A denied probe is not a failure: the driver carries on and
	// reports the affected capabilities as unknown.
	Denied []string
	// Errors are the failures encountered, which are informational for the
	// same reason.
	Errors []error
	// Fields are what was learned, for diagnostics.
	//
	// A value whose setting name reads like a credential is replaced with
	// [RedactedText] as it is collected rather than as it is printed, so that a
	// report handed to a logger or to fmt carries none either. A driver is
	// expected to ask the backend a narrow question; this is the net under one
	// that asked CONFIG GET with a pattern and got the server's password back
	// beside the settings it wanted.
	Fields map[string]string
}

// MarkUnknown records that a capability's support could not be verified.
//
// Unknown rather than absent, and unknown rather than present. A strict
// requirement check treats it as absent, which is the safe reading: a
// capability nobody verified is not a capability anybody should depend on.
func MarkUnknown(d *iqkvs.Descriptor, caps ...iqkvs.Capability) {
	if d.Support == nil {
		d.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}
	for _, c := range caps {
		if d.Capabilities&c != 0 {
			d.Support[c] = iqkvs.Unknown
		}
	}
	d.Limits.ConfigDependent = true
}
