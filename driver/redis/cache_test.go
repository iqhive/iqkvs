package redis

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
)

// acceptTracking makes the in-process Redis answer the two CLIENT subcommands
// the client library's cache is built on, and records what arrives.
//
// It is a scripted answer rather than an implementation. The emulator has
// neither subcommand, so without this the option cannot be configured at all;
// with it the client library turns its cache on and this driver's cached read
// path runs. What the scripted server does not do is send an invalidation when
// a key changes, which is the half that needs a real server: everything here
// decides where a read is answered from and nothing decides how long a stale
// answer can last.
func acceptTracking(tb testing.TB, h *harness) *recorder {
	tb.Helper()
	return h.recordAnswering(tb, func(c *server.Peer, cmd string, args []string) bool {
		if cmd != "CLIENT" || len(args) == 0 {
			return false
		}
		switch strings.ToUpper(args[0]) {
		case "TRACKING", "CACHING":
			c.WriteOK()
			return true
		}
		return false
	})
}

// TestClientSideCacheAnswersFromThisProcess is what the option buys and what it
// costs.
//
// Both halves are the same fact. A read answered here is a read that did not
// cost a round trip, and it is a read of a value the server may already have
// changed. The descriptor has to say the second, because a caller who requires
// linearizable reads branches on that field and would otherwise be handed a
// store this driver's own note describes as serving stale values.
func TestClientSideCacheAnswersFromThisProcess(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	sent := acceptTracking(t, h)
	store := h.open(t, WithClientSideCache(time.Minute))
	ctx := t.Context()

	desc := store.Descriptor()
	if desc.Consistency != iqkvs.Eventual {
		t.Errorf("a store with client-side caching reports %v consistency", desc.Consistency)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{MinConsistency: iqkvs.Linearizable}); err == nil {
		t.Error("a caller requiring linearizable reads was given a store that answers some of them from a cache")
	}
	cached := false
	for _, note := range desc.Notes {
		if strings.Contains(note, "Client-side caching is on") {
			cached = true
		}
	}
	if !cached {
		t.Error("the descriptor carries no note saying where a read may be answered from")
	}

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	// The first read fills the cache, and is the one that costs a round trip.
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	sent.take()

	for range 3 {
		value, found, err := store.Get(ctx, "k")
		if err != nil || !found || string(value) != "v" {
			t.Fatalf("a cached read returned %q, %v, %v", value, found, err)
		}
	}
	// Append is the same read with a different buffer discipline, so it is
	// answered from the same place. Two single-key reads of one key that went
	// to different places would disagree with each other, and a caller has no
	// way to reason about which of the two they are holding.
	buffer, found, err := store.Append(ctx, "k", nil)
	if err != nil || !found || string(buffer) != "v" {
		t.Fatalf("a cached append returned %q, %v, %v", buffer, found, err)
	}

	for _, cmd := range sent.take() {
		if cmd[0] == "GET" {
			t.Errorf("a read reached the server after the cache was filled: %v", cmd)
		}
	}
}

// TestClientSideCacheNeedsTheServerToAgree pins what happens against a server
// that cannot do it.
//
// The client library's cache is server-assisted: the server tracks what this
// connection has read and tells it when a key changes. A server that does not
// speak RESP3, or whose access control list refuses CLIENT TRACKING, cannot do
// that, and there is no honest way to carry on. Opening without the cache would
// leave a caller paying for round trips they believe they have avoided, so Open
// fails and says which command the server refused.
func TestClientSideCacheNeedsTheServerToAgree(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store, err := Open(t.Context(), h.config(), WithClientSideCache(time.Minute))
	if err == nil {
		store.Close()
		t.Fatal("a store was opened with a cache against a server that cannot track what it reads")
	}
	if !strings.Contains(strings.ToUpper(err.Error()), "TRACKING") {
		t.Errorf("the refusal does not name the command the server would not run: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpOpen {
		t.Errorf("the refusal is not an *OpError naming the constructor: %v", err)
	}
}
