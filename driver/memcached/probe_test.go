package memcached

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestProbingFillsTheItemSizeLimit decides that the published value limit is
// what the server reported rather than what this driver assumed.
func TestProbingFillsTheItemSizeLimit(t *testing.T) {
	const twoMebibytes = 2 * 1024 * 1024
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			h.server.SetItemSizeMax(twoMebibytes)
			store := h.open(t)
			desc := store.Descriptor()

			if !desc.Probed {
				t.Error("the descriptor does not report that it was probed")
			}
			if desc.Limits.MaxValueBytes != twoMebibytes {
				t.Errorf("the published value limit is %d and the server reported %d",
					desc.Limits.MaxValueBytes, twoMebibytes)
			}
			if desc.Limits.ConfigDependent {
				t.Error("the limits are marked as depending on configuration nobody read, and the probe read them")
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{Strict: true}); err != nil {
				t.Errorf("a strict requirement refuses a probed store: %v", err)
			}
		})
	}
}

// TestProbingOffLeavesTheLimitUnverified decides the other half of section
// 4's rule: what nobody read is published as unverified, and a strict caller
// is refused rather than given a guess.
func TestProbingOffLeavesTheLimitUnverified(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			h.server.SetItemSizeMax(2 * 1024 * 1024)
			store := h.open(t, WithProbe(false))
			desc := store.Descriptor()

			if desc.Probed {
				t.Error("the descriptor reports that it was probed and probing was off")
			}
			if !desc.Limits.ConfigDependent {
				t.Fatal("the limits are not marked as depending on configuration nobody read")
			}
			if desc.Limits.MaxValueBytes != DefaultMaxValueBytes {
				t.Errorf("the published value limit is %d and nothing read one, so it should be the documented default of %d",
					desc.Limits.MaxValueBytes, DefaultMaxValueBytes)
			}
			err := iqkvs.Require(store, iqkvs.Requirements{Strict: true})
			if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
				t.Fatalf("a strict requirement accepted a store whose limits nobody verified: %v", err)
			}
			if !strings.Contains(err.Error(), "unverified") {
				t.Errorf("the refusal does not say why: %v", err)
			}
		})
	}
}

// TestTheProbeReportSaysWhatItAsked decides that an operator reading a
// descriptor field as unknown can find out why.
func TestTheProbeReportSaysWhatItAsked(t *testing.T) {
	h := newHarness(t, ProtocolMeta)
	store := h.open(t)

	report := store.ProbeReport()
	if !report.Ran {
		t.Fatal("the report says the probe did not run")
	}
	want := map[string]bool{"stats settings": true, "mg": true}
	for _, answered := range report.Answered {
		delete(want, answered)
	}
	if len(want) != 0 {
		t.Errorf("the probe did not answer %v; it answered %v and was denied %v", want, report.Answered, report.Denied)
	}

	// Reprobe asks again and must not change what the store publishes, because
	// a descriptor is constant for the store's lifetime and a setting is not.
	before := store.Descriptor()
	again := store.Reprobe(t.Context())
	if !again.Ran {
		t.Error("a re-probe did not run")
	}
	if store.Descriptor().String() != before.String() {
		t.Error("a re-probe changed the descriptor")
	}
}

// TestAServerWithoutTheMetaProtocolRefusesToOpen decides the rule this
// checkpoint took where the design left the question open.
//
// A silent fall-back to another protocol would change the capability set under
// a caller whose code was written against the one they asked for, and a store
// that opened and then failed on its first command would be worse. So Open
// fails, and the error names the protocol and the parameter that selects
// another.
func TestAServerWithoutTheMetaProtocolRefusesToOpen(t *testing.T) {
	h := newHarness(t, ProtocolMeta)
	h.server.DisableMeta()

	store, err := Open(t.Context(), h.config())
	if err == nil {
		_ = store.Close()
		t.Fatal("a store opened on a protocol the server does not have")
	}
	if store != nil {
		t.Error("Open returned a store and an error")
	}
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("the refusal is %v, which does not wrap ErrUnsupported", err)
	}
	if !strings.Contains(err.Error(), "meta") {
		t.Errorf("the refusal does not name the protocol: %v", err)
	}
	if !strings.Contains(err.Error(), "protocol parameter") {
		t.Errorf("the refusal does not name how to choose another: %v", err)
	}
}

// TestTheClassicProtocolsOpenAgainstAServerWithoutMeta decides that the refusal
// above is about the protocol a caller chose rather than about the server, and
// that what the three classic variants lose by opening anyway is published
// rather than discovered.
//
// They must still open: every memcached has the classic text protocol, the
// config's own reason for the text variant is a deployment that speaks nothing
// else, and refusing there would delete the variant rather than describe it.
// What they lose is the remaining-expiry read, which is the helper's meta get,
// and with it Expiration and a Replace that preserves an expiry. The probe has
// already asked the question and has the answer, so a descriptor that went on
// reporting the TTL family at native would be stating as verified something the
// same probe refuted. Unknown is what it reports instead, a strict Require then
// refuses the store, and the two calls that cannot work say so with the
// unsupported sentinel rather than with an internal error nobody can branch on.
func TestTheClassicProtocolsOpenAgainstAServerWithoutMeta(t *testing.T) {
	for _, protocol := range []Protocol{ProtocolAdapter, ProtocolText, ProtocolBinary} {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			h.server.DisableMeta()
			ctx := t.Context()

			store, err := Open(ctx, h.config())
			if err != nil {
				t.Fatalf("opening against a server without the meta commands: %v", err)
			}
			defer func() { _ = store.Close() }()

			// The classic protocol's own commands still work, which is the
			// reason this store opened at all.
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Errorf("writing: %v", err)
			}
			if err := store.SetTTL(ctx, "k", []byte("v"), time.Minute); err != nil {
				t.Errorf("writing with an expiry: %v", err)
			}
			if _, err := store.Touch(ctx, "k", time.Hour); err != nil {
				t.Errorf("touching: %v", err)
			}

			desc := store.Descriptor()
			for _, capability := range []iqkvs.Capability{iqkvs.CapTTL, iqkvs.CapConditional} {
				if level := desc.SupportFor(capability); level != iqkvs.Unknown {
					t.Errorf("%v is published as %v against a server the probe found has no meta commands", capability, level)
				}
			}
			if !desc.Limits.ConfigDependent {
				t.Error("the descriptor does not report that it depends on backend configuration")
			}
			if !anyNoteMentions(desc.Notes, "does not have the meta commands") {
				t.Error("the descriptor carries no note saying what this store cannot do")
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{
				Capabilities: iqkvs.CapTTL,
				Strict:       true,
			}); err == nil {
				t.Error("a strict requirement accepted a store whose expiry read the server cannot answer")
			}

			// The two calls that need the command the server does not have.
			// Both must name the fact a caller branches on.
			_, err = store.Expiration(ctx, "k")
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("reading an expiry from a server with no meta commands answered %v", err)
			}
			// The kind as well as the sentinel, because the two are read by
			// different callers: one branches on errors.Is and one switches on
			// the kind, and an internal error would send the second looking for
			// a fault that is not there.
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindUnsupported {
				t.Errorf("that refusal is classified %v", err)
			}
			var unknown *UnknownCommandError
			ok := errors.As(err, &unknown)
			switch {
			case !ok:
				t.Errorf("the server's own answer for a command it does not have did not survive errors.As: %v", err)
			case unknown.Protocol == "":
				t.Error("the missing command is not attributed to a protocol")
			}
			if _, err := store.Replace(ctx, "k", []byte("w"), writeOptionsPreservingTTL()); !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("a replace that preserves an expiry answered %v", err)
			}
		})
	}
}

// anyNoteMentions reports whether one of a descriptor's notes carries a phrase.
func anyNoteMentions(notes []string, phrase string) bool {
	for _, note := range notes {
		if strings.Contains(note, phrase) {
			return true
		}
	}
	return false
}

// TestASmallerServerBindsTheLimit decides what a store publishes when its
// servers were started with different item size limits.
//
// The smallest, because a value larger than that is one that would be refused
// whenever its key happened to land on the smaller server, and a limit that is
// true of only some of the servers is not a limit a caller can act on.
func TestASmallerServerBindsTheLimit(t *testing.T) {
	first := newFakeServer(t)
	second := newFakeServer(t)
	first.SetItemSizeMax(4 * 1024 * 1024)
	second.SetItemSizeMax(1024)

	store, err := Open(t.Context(), Config{
		Addrs:    []string{first.Addr(), second.Addr()},
		Protocol: ProtocolMeta,
		Timeout:  testTimeout,
	})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	defer func() { _ = store.Close() }()

	desc := store.Descriptor()
	if desc.Limits.MaxValueBytes != 1024 {
		t.Errorf("the published value limit is %d and the smaller server reported 1024", desc.Limits.MaxValueBytes)
	}
	if !desc.Limits.ConfigDependent {
		t.Error("the servers disagreed about a setting this store publishes and the limits are not marked as unverified")
	}
	found := false
	for _, note := range desc.Notes {
		if strings.Contains(note, "different item size limits") {
			found = true
		}
	}
	if !found {
		t.Error("the descriptor carries no note about the servers disagreeing")
	}
}

// TestProbingOffLeavesTheProtocolQuestionUnverified decides the second half of
// what section 4 makes probe-dependent for this backend.
//
// Two facts here are the server's: the item size limit, which the test above
// covers, and whether the server has the meta commands. The second decides
// capabilities rather than a limit, and a store that did not ask has not
// learnt that the answer is yes. So the capabilities that depend on it are
// published as unknown, which a strict Require refuses, and the ones that do
// not depend on it are left alone: a driver that marked everything would be
// reporting as unverified things the question was never about.
func TestProbingOffLeavesTheProtocolQuestionUnverified(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t, WithProbe(false))
			desc := store.Descriptor()

			if desc.Probed {
				t.Error("a store that did not probe reports that it did")
			}
			for _, capability := range []iqkvs.Capability{iqkvs.CapTTL, iqkvs.CapConditional} {
				if level := desc.SupportFor(capability); level != iqkvs.Unknown {
					t.Errorf("%v is published as %v by a store that never asked the server whether it has the command that capability needs", capability, level)
				}
			}
			// The two sizes come from a stats read, which is the classic
			// command every memcached has, so the meta question says nothing
			// about them.
			if level := desc.SupportFor(iqkvs.CapLen); level == iqkvs.Unknown {
				t.Error("the count is published as unknown, and nothing the probe could not ask decides it")
			}
			if err := iqkvs.Require(store, iqkvs.Requirements{
				Capabilities: iqkvs.CapTTL,
				Strict:       true,
			}); err == nil {
				t.Error("a strict requirement accepted a store that verified nothing")
			}
		})
	}
}

// TestReprobingFromSeveralGoroutinesAtOnce decides that the diagnostics a
// caller can issue whenever they like are safe to issue from wherever they
// like.
//
// [Store.Reprobe] and the Ping that shares its machinery take a context and no
// lock, so nothing stops a program calling them from several goroutines, and a
// health check on a timer beside a request handler doing the same is the
// ordinary way that happens. What the probe writes down for the store is the
// server's answer about its meta commands, and two answers written at once are
// a data race whose result is that nobody can say what the store believes
// afterwards. The race detector is what decides this, so it is worth saying
// that this test proves nothing when it is run without one.
func TestReprobingFromSeveralGoroutinesAtOnce(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)

			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					report := store.Reprobe(t.Context())
					if len(report.Errors) != 0 {
						t.Errorf("re-probing: %v", report.Errors)
					}
				})
			}
			wg.Wait()

			// The descriptor is the other half of section 4's rule: a
			// re-probe reports what it learnt and never changes what the store
			// publishes.
			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Errorf("after re-probing: %v", err)
			}
		})
	}
}
