package goredis

import (
	"context"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The settings the probe reads, named once so that the diagnostic, the report
// and the documentation cannot disagree about what was asked for.
//
// They are the same settings the other Redis driver reads, in the same
// commands, because the probe asks the server about itself and the answer does
// not depend on which library carried the question. Two drivers that probed
// differently would publish two descriptions of one server.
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
	return []driverutil.Diagnostic{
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
			// It decides the watch capability, which this driver does not
			// claim, so nothing here acts on the answer. It is issued all the
			// same, because the report is what an operator reads to find out
			// whether a watching store could be built against this server at
			// all, and because a probe that asked different questions from the
			// other driver's would produce a report a reader could not compare.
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
			// command. Nothing in this driver uses the answer; it is reported
			// so that an operator can tell whether the compare-and-swap
			// strategies of criterion 34 would have a server to run on.
			Run: s.probeFunctions,
		},
	}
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

// probeNotifications reads the keyspace notification configuration.
//
// This driver publishes no watch, so nothing branches on the answer. It is read
// because the report is what an operator consults before building a watching
// store, and because the two Redis drivers ask the server the same questions:
// a report from one that was missing a line the other's carries would be a
// report nobody could compare.
func (s *Store) probeNotifications(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	return s.configGet(ctx, settingNotifyEvents)
}

// probeFunctions reports whether the server has Redis Functions.
//
// A server that does not have the command has answered the question: there are
// no functions on it, and that is a fact rather than a gap. A server whose
// credentials may not run the command has not answered it, and the difference
// matters because only the second leaves anything unverified.
func (s *Store) probeFunctions(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	err := s.client.FunctionList(ctx, redis.FunctionListQuery{}).Err()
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
// It is the generic command rather than the client library's ConfigGet, which
// takes one parameter at a time. Three settings read one at a time are three
// round trips inside a bounded health check, and they are three chances for the
// answers to describe different moments of a server somebody is reconfiguring.
// The other Redis driver asks for them in one command, so asking for them in
// one command here is also what keeps the two probes comparable.
//
// A server that refuses the command, or has none, is reported through
// [driverutil.Denied], which is what separates credentials that may not run a
// command from a server that failed to answer. Both leave the fields unknown;
// only one of them is worth an operator's attention.
func (s *Store) configGet(ctx context.Context, names ...string) (map[string]string, error) {
	args := make([]any, 0, len(names)+2)
	args = append(args, "config", "get")
	for _, name := range names {
		args = append(args, name)
	}

	reply, err := s.client.Do(ctx, args...).Result()
	if err != nil {
		// The probe's report is printed by operators, so the error goes into it
		// with the credentials taken out, for the same reason the ping's does:
		// a connection that authenticates lazily can answer any command with
		// the handshake's own failure.
		if deniedByServer(err) {
			return nil, driverutil.Denied("CONFIG GET "+strings.Join(names, " "), s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}

	fields, err := configFields(reply)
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

// configFields reads a CONFIG GET reply into settings.
//
// The protocol has two shapes for it and which one arrives depends on the
// protocol version the connection negotiated, which is the client library's
// business and not this driver's: the older one is a flat array of alternating
// names and values, and the newer one is a map. Reading only the shape this
// driver expected would make the probe fail on a server that is working,
// against a client library that is behaving, for a reason nobody could act on.
func configFields(reply any) (map[string]string, error) {
	switch v := reply.(type) {
	case map[any]any:
		out := make(map[string]string, len(v))
		for name, value := range v {
			out[configText(name)] = configText(value)
		}
		return out, nil
	case map[string]any:
		out := make(map[string]string, len(v))
		for name, value := range v {
			out[name] = configText(value)
		}
		return out, nil
	case []any:
		if len(v)%2 != 0 {
			// A flat array of pairs with an odd length has lost an element, so
			// every setting after the loss would be read under the name of the
			// one before it.
			return nil, errConfigReplyShape
		}
		out := make(map[string]string, len(v)/2)
		for i := 0; i < len(v); i += 2 {
			out[configText(v[i])] = configText(v[i+1])
		}
		return out, nil
	default:
		return nil, errConfigReplyShape
	}
}

// configText renders one element of a CONFIG GET reply.
//
// Settings arrive as strings and a few arrive as numbers, because the protocol
// lets a server answer with whichever it has. Rendering the number rather than
// discarding it is what keeps proto-max-bulk-len readable on a server that
// answers it as an integer.
func configText(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	case int64:
		return strconv.FormatInt(t, 10)
	case int:
		return strconv.Itoa(t)
	case nil:
		return ""
	default:
		return ""
	}
}
