package redis

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The settings the probe reads, named once so that the diagnostic, the report
// and the documentation cannot disagree about what was asked for.
const (
	settingAppendOnly    = "appendonly"
	settingAppendFsync   = "appendfsync"
	settingSave          = "save"
	settingMaxmemory     = "maxmemory-policy"
	settingNotifyEvents  = "notify-keyspace-events"
	settingBulkLimit     = "proto-max-bulk-len"
	settingRedisFunction = "redis-functions"
)

// diagnostics are the read-only commands of section 4 that this driver
// issues inside the one bounded check Open performs.
//
// Each of them reads the server's own configuration and changes nothing, which
// is the read-only diagnostics rule and the reason a driver is allowed to issue them at all. A
// command the credentials may not run leaves the fields it would have decided
// unknown; that is a correctly locked-down deployment rather than a failure,
// and the store it opens is usable.
func (s *Store) diagnostics() []driverutil.Diagnostic {
	// The compare-and-swap strategies add their own, and only the mode that
	// needs one issues it: a diagnostic is a command on somebody's server, and
	// a store that will never call a function has no business asking whether
	// one is loaded.
	return append([]driverutil.Diagnostic{
		{
			Name: "CONFIG GET " + settingAppendOnly + " " + settingAppendFsync + " " + settingSave,
			// Whether the data outlives the process is what the persistence
			// settings decide, so this is the command that either confirms the
			// capability or removes it.
			Capabilities: iqkvs.CapPersistent,
			Run:          s.probePersistence,
		},
		{
			Name: "CONFIG GET " + settingMaxmemory,
			// It decides no capability. Retention stays backend-configured
			// whatever this reads, because an operator can change the policy
			// while the store runs and a descriptor cannot change with it.
			// What the answer is worth is in the report and in the note.
			Run: s.probeEviction,
		},
		{
			Name: "CONFIG GET " + settingNotifyEvents,
			// It decides the watch capability, and the capability is claimed
			// only where this answers that the server publishes the keyspace
			// channel with the events this driver reads. The store [Open]
			// returns has no watch whatever it says; what the answer decides is
			// whether [OpenWatching] can build one at all.
			Run: s.probeNotifications,
		},
		{
			Name: "CONFIG GET " + settingBulkLimit,
			// It decides no capability and one limit, which is why it is here
			// rather than left to a published constant: proto-max-bulk-len is
			// the largest value the server will accept, an operator can lower
			// it, and a driver that published the documented default as a fact
			// would validate against a number this server does not use.
			Run: s.probeValueLimit,
		},
		{
			Name: "FUNCTION LIST",
			// Redis Functions are a server capability rather than a
			// configuration parameter, which is why they are a separate
			// command. What uses the answer is the function mode of criterion 34,
			// which asks for its own library by name in a diagnostic of its
			// own; this one reports whether the server has functions at all.
			Run: s.probeFunctions,
		},
	}, s.casDiagnostics()...)
}

// probePersistence reads the persistence settings and turns them into the
// descriptor's durability.
//
// The mapping is the conservative one, because durability is a promise and an
// over-stated promise is worse than none. Only an append-only file flushed on
// every write puts a returned write on the disk; an append-only file flushed
// once a second, or a periodic snapshot, means the operating system has it and
// a power loss may not; and a server with neither loses a returned write when
// the process ends.
func (s *Store) probePersistence(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingAppendOnly, settingAppendFsync, settingSave)
	if err != nil {
		return nil, err
	}

	appendOnly := strings.EqualFold(fields[settingAppendOnly], "yes")
	fsyncAlways := strings.EqualFold(fields[settingAppendFsync], "always")
	snapshots := strings.TrimSpace(fields[settingSave]) != ""

	switch {
	case appendOnly && fsyncAlways:
		d.Durability = iqkvs.Fsynced
	case appendOnly:
		d.Durability = iqkvs.OSBuffered
	case snapshots:
		// A snapshot taken every so often is not a write that reached
		// anything: the write returned, and the process can end before the
		// next snapshot with that write in nothing but memory.
		d.Durability = iqkvs.Volatile
	default:
		d.Durability = iqkvs.Volatile
	}

	if d.Durability == iqkvs.Volatile && !snapshots {
		// Nothing writes this data anywhere, so the store does not outlive the
		// process and must not claim that it does.
		d.Capabilities &^= iqkvs.CapPersistent
	}
	return fields, nil
}

// probeEviction reads the eviction policy.
//
// It changes no field. Retention is published as backend-configured whatever
// this reads, because an operator can change maxmemory-policy with one command
// while this store runs and a descriptor is constant for the store's lifetime.
// What the policy was at Open is worth knowing, so it is reported and noted.
func (s *Store) probeEviction(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingMaxmemory)
	if err != nil {
		return nil, err
	}
	policy := fields[settingMaxmemory]
	if policy == "" {
		return fields, nil
	}
	if strings.EqualFold(policy, "noeviction") {
		d.Notes = append(d.Notes,
			"At Open the server's maxmemory-policy was noeviction, so it discards nothing of its own accord. The policy is one command away from changing, which is why retention is published as backend-configured rather than as no-eviction.")
		return fields, nil
	}
	d.Notes = append(d.Notes,
		"At Open the server's maxmemory-policy was an evicting one, so a value can disappear without anybody deleting it.")
	return fields, nil
}

// probeValueLimit reads the largest value the server accepts.
//
// It is what makes the published limits facts rather than defaults. A limit
// nobody read is published with Limits.ConfigDependent set, which a strict
// requirement refuses; reading it is how a store that was probed stops refusing
// every strict caller for a reason that has nothing to do with its
// capabilities.
func (s *Store) probeValueLimit(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingBulkLimit)
	if err != nil {
		return nil, err
	}
	limit, err := strconv.Atoi(fields[settingBulkLimit])
	if err != nil || limit <= 0 {
		// The server answered with something that is not a size. Leaving the
		// published default in place and marking the limits unverified is the
		// honest outcome, and it is what a denial produces too.
		return fields, driverutil.Denied("CONFIG GET "+settingBulkLimit, errBulkLimitNotASize)
	}
	d.Limits.MaxValueBytes = limit
	if d.Limits.MaxKeyBytes > limit {
		// A key is a bulk string like any other, so a server that accepts less
		// than this driver's own key limit is the binding one.
		d.Limits.MaxKeyBytes = limit
	}
	return fields, nil
}

// probeNotifications reads the keyspace notification configuration, which is
// what a watch is built from.
//
// The answer is recorded on every path, including the two that leave the
// capability unknown. A store whose probe was refused must not be able to build
// a watch, and the only way to be sure of that is for the refusal to be written
// down: an absent record read as a no would be a watch advertised on the
// strength of nobody having asked.
func (s *Store) probeNotifications(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingNotifyEvents)
	if err == nil {
		s.recordNotifications(notifyAnswered, fields[settingNotifyEvents])
		return fields, nil
	}
	if errors.As(err, new(*driverutil.DeniedError)) {
		// The server declined to say, which an access control list does and a
		// proxy without the command does. Both are working servers this driver
		// has no answer from.
		s.recordNotifications(notifyRefused, "")
		return nil, err
	}
	// Something else went wrong, and the advice for it is not the advice for a
	// refusal.
	s.recordNotifications(notifyUnreadable, "")
	return nil, err
}

// probeFunctions reports whether the server has Redis Functions.
//
// A server that does not have the command has answered the question: there are
// no functions on it, and that is a fact rather than a gap. A server whose
// credentials may not run the command has not answered it, and the difference
// matters because only the second leaves anything unverified. Nothing in this
// checkpoint uses the answer; criterion 34 chooses between the
// compare-and-swap strategies that would.
func (s *Store) probeFunctions(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	err := s.client.Do(ctx, s.client.B().FunctionList().Build()).Error()
	switch {
	case err == nil:
		return map[string]string{settingRedisFunction: "available"}, nil
	case commandAbsent(err):
		return map[string]string{settingRedisFunction: "unavailable"}, nil
	case refusedByPermission(err):
		return map[string]string{settingRedisFunction: "unknown"}, driverutil.Denied("FUNCTION LIST", s.cfg.scrub(err))
	default:
		return nil, s.cfg.scrub(err)
	}
}

// configGet issues one CONFIG GET and returns the settings it named.
//
// A server that refuses the command, or has none, is reported through
// [driverutil.Denied], which is what separates credentials that may not run a
// command from a server that failed to answer. Both leave the fields unknown;
// only one of them is worth an operator's attention.
func (s *Store) configGet(ctx context.Context, names ...string) (map[string]string, error) {
	result := s.client.Do(ctx, s.client.B().ConfigGet().Parameter(names...).Build())
	if err := result.Error(); err != nil {
		// The probe's report is printed by operators, so the error goes into it
		// with the credentials taken out, for the same reason the ping's does:
		// a connection that authenticates lazily can answer any command with
		// the handshake's own failure.
		if deniedByServer(err) {
			return nil, driverutil.Denied("CONFIG GET "+strings.Join(names, " "), s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}
	fields, err := result.AsStrMap()
	if err != nil {
		return nil, err
	}
	// A setting the server did not return is a setting this driver did not
	// learn, and the empty string it would otherwise read as is a value.
	out := make(map[string]string, len(names))
	for _, name := range names {
		if value, ok := fields[name]; ok {
			out[name] = value
		}
	}
	if len(out) == 0 {
		return nil, driverutil.Denied("CONFIG GET "+strings.Join(names, " "), errNoSettingReturned)
	}
	return out, nil
}

// deniedByServer reports whether the server declined to answer a diagnostic, as
// opposed to failing to.
//
// Two shapes mean the same thing to a diagnostic that reads a setting. An
// access control list that does not permit the command answers NOPERM, and a
// server, proxy or emulator that does not have the command answers that the
// command is unknown. In both cases the server is working and this driver does
// not have the answer, which section 4 treats as a field left unknown rather
// than as an Open that failed.
func deniedByServer(err error) bool {
	return refusedByPermission(err) || commandAbsent(err)
}

// refusedByPermission reports the credentials being insufficient, which is what
// a correctly locked-down deployment answers.
func refusedByPermission(err error) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	return strings.HasPrefix(text, "NOPERM") || strings.Contains(text, "is disabled")
}

// commandAbsent reports the server not having the command at all.
//
// For a setting that is a refusal like any other: a setting that cannot be read
// is unknown however it came to be unreadable. For a server capability it is
// the answer rather than a refusal, because a server without the command is a
// server without the capability.
func commandAbsent(err error) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	for _, prefix := range []string{"ERR unknown command", "ERR unknown subcommand", "ERR Unknown subcommand"} {
		if strings.HasPrefix(text, prefix) {
			return true
		}
	}
	return strings.Contains(text, "unknown command")
}
