package redis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// integrationACLVar names a Redis whose access control list denies CONFIG.
//
// It is a variable of its own rather than another entry in the server matrix,
// because it is not another version of the same deployment: every table in that
// matrix expects a server that answers the probe, and this one exists to be the
// server that does not. A run pointed at it by mistake would fail every
// descriptor assertion the matrix makes, which is the right outcome and a
// confusing one.
//
// The stack publishes it on 16383. It is read here rather than through
// dev/integration's resolver for the reason the rest of this package's
// integration tables give: the resolver lives in the development module and a
// driver module must not require it.
const integrationACLVar = "IQKVS_REDIS_ACL_ADDR"

// TestIntegrationAProbeTheServerRefusesLeavesItsFieldsUnknown is the clause
// 3.2a owed and answered against a double.
//
// Section 4 says that a diagnostic the backend refuses leaves the fields it
// would have decided Unknown, marks the published limits as depending on
// configuration nobody read, and that a strict requirement then refuses the
// store. Every other test of that in this package drives it through a responder
// this repository wrote, which answers CONFIG the way this repository expected
// a locked-down server to answer it. That decides this driver's handling of the
// answer and nothing about the answer.
//
// The server behind IQKVS_REDIS_ACL_ADDR refuses it for real: its default user
// is granted every command except CONFIG, so CONFIG GET comes back as the
// server's own NOPERM and every other command works. What that makes checkable
// is the whole chain at once, and one link of it is a fact about the server
// rather than about the driver: the server is configured with keyspace
// notifications on, and the driver must still not advertise a watch, because
// what it has is a setting it could not read rather than a setting that is off.
// An honest Unknown is worth more than a correct guess, and a correct guess is
// what a driver reaching for a default would have made here.
func TestIntegrationAProbeTheServerRefusesLeavesItsFieldsUnknown(t *testing.T) {
	addr := integrationACLAddr(t)

	store, err := Open(t.Context(), integrationConfig(addr))
	if err != nil {
		t.Fatalf("a server that refuses one diagnostic is a working server and must open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	})

	report := store.ProbeReport()
	desc := store.Descriptor()

	// What the server refused, in its own words. The report names commands
	// rather than arguments, so the words are in the errors beside it.
	if len(report.Denied) == 0 {
		t.Fatalf("the probe recorded no refusal against a server whose access control list denies CONFIG, so either the command got through or the refusal was read as a failure; answered %v, errors %v",
			report.Answered, report.Errors)
	}
	for _, command := range report.Denied {
		if !strings.HasPrefix(command, "CONFIG GET ") {
			t.Errorf("the probe recorded %q as refused, and the only command this server denies is CONFIG", command)
		}
	}
	refusal := integrationTheServersOwnRefusal(t, store)
	t.Logf("the server refuses CONFIG GET in these words: %q", refusal)
	if !strings.Contains(refusal, "NOPERM") {
		t.Errorf("the server did not answer CONFIG GET with a permission error, so this run is not deciding what it was written to decide: %q", refusal)
	}

	// The report names the command and drops the reply, which is a rule about
	// credentials and has never until now been held to a real refusal. A
	// server's refusal quotes the user it refused and can quote the arguments
	// of the command it refused, and the probe's report is the thing an
	// operator prints; this driver therefore keeps the command's name and
	// throws the server's text away. The text is in hand two lines above, so
	// the report can be searched for it.
	if printed := fmt.Sprint(report); strings.Contains(printed, refusal) {
		t.Errorf("the probe report carries the server's own refusal text, which is the thing that quotes whatever the server chose to quote; the report printed %d bytes and is not printed here", len(printed))
	}

	// The fields that command would have decided.
	if desc.Durability != iqkvs.DurabilityUnknown {
		t.Errorf("the persistence settings could not be read and the descriptor publishes Durability=%v; an unread setting is unknown rather than a default", desc.Durability)
	}
	if got := desc.SupportFor(iqkvs.CapPersistent); got != iqkvs.Unknown {
		t.Errorf("persistence is published as %v although the command that decides it was refused", got)
	}
	if !desc.Limits.ConfigDependent {
		t.Errorf("the published limits are not marked as depending on configuration, although proto-max-bulk-len was never read")
	}
	if desc.Limits.MaxValueBytes != maxValueBytes {
		t.Errorf("the published value limit is %d and nothing read one from the server, so it must be this driver's own documented default of %d",
			desc.Limits.MaxValueBytes, maxValueBytes)
	}
	// Retention never hardens whatever the probe read, so the refusal must not
	// move it either.
	if desc.Retention != iqkvs.RetentionBackendConfigured {
		t.Errorf("retention is %v; it is backend-configured whatever the probe read or failed to read", desc.Retention)
	}

	// One command did answer, and the difference is the pair of facts no single
	// flag carries: the flag says something was verified, the support levels
	// say what was not.
	if !desc.Probed {
		t.Errorf("Probed is false although FUNCTION LIST answered; the commands this server denies are CONFIG and nothing else, so something was verified: answered %v", report.Answered)
	}

	// And the consequence a caller acts on.
	strict := iqkvs.Requirements{Capabilities: iqkvs.CapPersistent, Strict: true}
	switch err := iqkvs.Require(store, strict); {
	case err == nil:
		t.Error("a strict requirement for a capability nobody could verify was granted, which is the whole of what marking a field unknown is for")
	case !errors.Is(err, iqkvs.ErrRequirementsNotMet):
		t.Errorf("the strict refusal is not a requirements failure, so a caller cannot tell it from the store being down: %v", err)
	default:
		// Both reasons rather than the first, because they are two different
		// facts about this server and a caller fixing one would still be
		// refused for the other.
		for _, want := range []string{
			"persistent support is unknown",
			"limits depend on unverified backend configuration",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not say %q, so it does not tell the caller what to change: %v", want, err)
			}
		}
	}

	// The same requirement without Strict is granted, which is what makes the
	// flag mean something: a caller who has decided that an unverified
	// capability is good enough still gets their store.
	if err := iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapPersistent}); err != nil {
		t.Errorf("a requirement that did not ask for strict checking was refused, so unknown is being read as absent: %v", err)
	}

	// The store still works, which is the other half of section 4: a
	// correctly locked-down deployment is a deployment, not a failure.
	prefix := kvtest.UniquePrefix(t)
	key := prefix + "written-against-a-locked-down-server"
	if err := store.Set(t.Context(), key, []byte("value")); err != nil {
		t.Fatalf("a store whose probe was refused cannot write, so the refusal was treated as a failure after all: %v", err)
	}
	t.Cleanup(func() {
		// A context of its own, because the test's is cancelled before a
		// cleanup runs and a sweep under a cancelled context removes nothing
		// while reporting why.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), integrationSweepTimeout)
		defer cancel()
		if err := store.DeletePrefix(ctx, prefix); err != nil {
			t.Errorf("removing this run's prefix: %v", err)
		}
	})
	if value, found, err := store.Get(t.Context(), key); err != nil || !found || string(value) != "value" {
		t.Errorf("reading back what was just written to a locked-down server: found=%v err=%v", found, err)
	}
}

// integrationTheServersOwnRefusal asks the server the question the probe asked
// and returns the refusal in the server's own words.
//
// It goes through the escape hatch rather than through the report, and that is
// the point rather than a shortcut. The report records a refused diagnostic by
// the name of the command and drops the server's reply, because a server's
// refusal quotes whatever the server chose to quote and the report is printed
// by operators. So the words a record quotes when it says the probe was refused
// have to come from somewhere the rule does not apply, which is a test issuing
// the command itself.
//
// The command is the one the plan names, CONFIG GET maxmemory-policy, so that
// what this logs is comparable with what an operator gets from redis-cli.
func integrationTheServersOwnRefusal(t *testing.T, store *Store) string {
	t.Helper()
	client := store.Client()
	err := client.Do(t.Context(),
		client.B().ConfigGet().Parameter(settingMaxmemory).Build()).Error()
	if err == nil {
		t.Fatalf("the server behind %s answered CONFIG GET, so it is not the server whose access control list denies it and nothing here is deciding anything", integrationACLVar)
	}
	return err.Error()
}

// TestIntegrationAWatchIsNotAdvertisedOnASettingNobodyCouldRead is the half of
// the refusal that a default would have got right by accident.
//
// The server behind IQKVS_REDIS_ACL_ADDR is started with keyspace notifications
// on, and the driver cannot read that, because reading it is CONFIG GET. A
// driver that assumed the common case would advertise a watch here and be
// right; this one refuses, and being refused by a server that would in fact
// have delivered the events is exactly the shape of honesty section 4 asks
// for. The alternative is a capability advertised on the strength of nobody
// having asked, which is a promise a caller plans around and that no run can
// falsify until the day the setting is off.
func TestIntegrationAWatchIsNotAdvertisedOnASettingNobodyCouldRead(t *testing.T) {
	addr := integrationACLAddr(t)

	cfg := integrationConfig(addr)
	watching, err := OpenWatching(t.Context(), cfg)
	if err == nil {
		t.Cleanup(func() { _ = watching.Close() })
		t.Fatalf("a watch was built on a server whose notify-keyspace-events this driver was not permitted to read; the descriptor says %+v",
			watching.Descriptor().Watch)
	}
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Fatalf("the refusal to build a watch is not an unsupported operation, so a caller cannot tell it from the server being down: %v", err)
	}
	t.Logf("the watch was refused in these words: %q", err.Error())

	// The same server, asked the same question through the plain store, must
	// not claim the capability either.
	store, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if got := store.Descriptor().SupportFor(iqkvs.CapWatch); got == iqkvs.Native {
		t.Errorf("the descriptor claims a native watch on a server whose notification setting was never read")
	}
}

// integrationACLAddr returns the address of the Redis that denies CONFIG, or
// skips.
func integrationACLAddr(tb testing.TB) string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a container", integrationEnabled)
	}
	addr := strings.TrimSpace(os.Getenv(integrationACLVar))
	if addr == "" {
		tb.Skipf("%s is unset; the stack's Redis whose access control list denies CONFIG is published on 16383, and without it the probe's refusal is decided by a responder this repository wrote", integrationACLVar)
	}
	return addr
}
