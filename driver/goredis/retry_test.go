package goredis

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
)

// TestOpenTurnsTheClientLibrarysRetriesOff decides the position rather than
// describing it.
//
// go-redis's own default is three retries. Section 6 forbids adapter-level
// retry beyond what the native client unavoidably does, so a store this driver
// built must have them off, and the setting is read back off the client the
// store is holding rather than off the configuration that was meant to set it.
// The distinction matters because the library's value for "none" is minus one
// and its value for "the default" is zero: a driver that wrote zero meaning none
// would be retrying three times while its documentation said it retried nothing,
// which is the shape of mistake this reads back to catch.
func TestOpenTurnsTheClientLibrarysRetriesOff(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	policy := store.RetryPolicy()
	if !policy.Known {
		t.Fatal("a store that built its own client cannot read its own retry policy")
	}
	if policy.Retries {
		t.Errorf("Open built a client that retries %d times", policy.Attempts)
	}
	if !policy.HonoursContext {
		t.Error("Open built a client that ignores the deadline on the caller's context, so an operation is bounded by the client's own read timeout rather than by what the caller asked for")
	}

	client, ok := store.Client().(*redis.Client)
	if !ok {
		t.Fatalf("the store holds a %T rather than the single-server client this configuration names", store.Client())
	}
	if got := client.Options().MaxRetries; got > 0 {
		t.Errorf("the client the store is holding retries %d times; the library's value for none is negative and its value for the default is zero", got)
	}
}

// TestTheAdapterAddsNoRetryOfItsOwn is the checkable half of section 6's
// no-hidden-retry rule.
//
// The rule is about the whole path a command takes, and a test can see one end
// of it: how many commands reached the server for one call the caller made. So
// the server answers every command with a failure a retrying client resends,
// and the count is what decides it. A driver that looped, or a client left with
// the library's default, would show three or four where this shows one.
//
// It is one write and one read rather than only a write, because the rule is
// about both: a retried read costs a caller nothing but a stale answer, and a
// retried write is the ambiguity nobody was told about. Both are counted so
// that a retry added to either path fails here.
func TestTheAdapterAddsNoRetryOfItsOwn(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	// LOADING is the answer a server gives while it is reading its dataset
	// from disk. It is a failure a client is entitled to retry, which is
	// exactly why it is the one used here: a client that retries anything
	// retries this.
	rec := h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		switch cmd {
		case "SET", "GET", "UNLINK", "DEL":
			peer.WriteError("LOADING Redis is loading the dataset in memory")
			return true
		default:
			return false
		}
	})

	for _, row := range []struct {
		name    string
		command string
		call    func() error
	}{
		{
			name:    "AWrite",
			command: "SET",
			call:    func() error { return store.Set(ctx, "k", []byte("v")) },
		},
		{
			name:    "ARead",
			command: "GET",
			call: func() error {
				_, _, err := store.Get(ctx, "k")
				return err
			},
		},
		{
			name:    "ARemoval",
			command: "UNLINK",
			call:    func() error { return store.Delete(ctx, "k") },
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			rec.take()
			if err := row.call(); err == nil {
				t.Fatal("the server refused the command and the call succeeded")
			}
			if got := rec.count(row.command); got != 1 {
				t.Errorf("one call sent %d %s commands; nothing between the caller and the server may resend a command they made once", got, row.command)
			}
		})
	}
}

// TestARetryingBorrowedClientIsReportedRatherThanCorrected decides the other
// half of the position.
//
// [New] borrows a client somebody else built. Rewriting their option would be
// this driver reaching into an object it does not own, and refusing the client
// would be refusing the thing New exists to accept, so what is left is to say
// so. This decides that it is said in the two places a caller could look: the
// descriptor a caller reads before relying on the store, and the method that
// reports the policy.
//
// The note is held to naming the rule rather than to its exact wording, because
// a note is prose and the thing that must not change is that there is one.
func TestARetryingBorrowedClientIsReportedRatherThanCorrected(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())

	client := redis.NewClient(&redis.Options{
		Addr:     h.server.Addr(),
		PoolSize: 1,
		// What a caller who wants retries writes, and what a caller who wrote
		// nothing gets: the library's default is three.
		MaxRetries: 3,
	})
	t.Cleanup(func() { _ = client.Close() })

	store, err := New(t.Context(), client, Config{Name: "lent"})
	if err != nil {
		t.Fatalf("opening a store over a borrowed client: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	policy := store.RetryPolicy()
	if !policy.Retries || policy.Attempts != 3 {
		t.Errorf("the store reports %+v for a client built with three retries", policy)
	}
	if client.Options().MaxRetries != 3 {
		t.Error("the driver changed the caller's client, which it does not own")
	}

	if !hasNoteMentioning(store.Descriptor().Notes, "retries") {
		t.Error("the descriptor of a store over a retrying client says nothing about it, so a caller reading the descriptor would not know that a write may be applied twice")
	}
	if !hasNoteMentioning(store.Descriptor().Notes, "ContextTimeoutEnabled") {
		t.Error("the descriptor says nothing about the borrowed client ignoring the caller's context deadline, which is the other decision this driver cannot make for a client it borrowed")
	}
	if store.Descriptor().Consistency != iqkvs.ConsistencyUnknown {
		t.Error("a store over a borrowed client states a consistency, which would be stating what Open would have built rather than what this client is")
	}
}

// hasNoteMentioning reports whether any note carries the given word.
func hasNoteMentioning(notes []string, word string) bool {
	for _, note := range notes {
		if strings.Contains(note, word) {
			return true
		}
	}
	return false
}
