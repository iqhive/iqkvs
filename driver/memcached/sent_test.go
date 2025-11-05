package memcached

import (
	"strings"
	"testing"
	"time"
)

// TestNothingIsRetriedBehindTheCaller decides section 6's no-hidden-retry
// claim by counting what the server received.
//
// A driver that retried would be telling a caller their write happened once
// when it happened twice, and the error model's whole point is that a caller
// decides whether to retry from the retry class in the error. The count is
// taken at the server because that is the only place a retry is visible: from
// inside the driver a retried call and a single call look the same.
//
// The three clients written here are expected to send exactly one command per
// operation. The adapter is somebody else's code, so its count is compared with
// a recorded expectation rather than asserted from first principles, and a
// change in it fails rather than passing quietly.
func TestNothingIsRetriedBehindTheCaller(t *testing.T) {
	type expectation struct {
		get int
		set int
	}
	// One command per operation, for every variant. The adapter's row is a
	// record of what the pinned client does rather than a rule it was held to.
	expected := map[Protocol]expectation{
		ProtocolAdapter: {get: 1, set: 1},
		ProtocolText:    {get: 1, set: 1},
		ProtocolBinary:  {get: 1, set: 1},
		ProtocolMeta:    {get: 1, set: 1},
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			// The connection is opened by the health check at Open, so the
			// first operation of the test is not paying for one.
			if err := store.Set(ctx, "warm", []byte("v")); err != nil {
				t.Fatal(err)
			}

			before := len(h.server.Commands())
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			sets := h.server.Commands()[before:]
			if len(sets) != expected[protocol].set {
				t.Errorf("one Set sent %d commands and %d were expected: %v", len(sets), expected[protocol].set, sets)
			}

			before = len(h.server.Commands())
			if _, _, err := store.Get(ctx, "k"); err != nil {
				t.Fatal(err)
			}
			gets := h.server.Commands()[before:]
			if len(gets) != expected[protocol].get {
				t.Errorf("one Get sent %d commands and %d were expected: %v", len(gets), expected[protocol].get, gets)
			}
		})
	}
}

// TestReplaceKeepingTheExpiryCostsExactlyTwoCommands pins the one operation in
// this driver that puts two requests on the wire.
//
// It is worth pinning because section 3 budgets a remote adapter in round
// trips, and because the second command is what makes the option work at all:
// every memcached storage command carries an expiry that replaces whatever the
// item had, so keeping one means reading it first.
func TestReplaceKeepingTheExpiryCostsExactlyTwoCommands(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			if err := store.SetTTL(ctx, "k", []byte("first"), time.Minute); err != nil {
				t.Fatal(err)
			}

			before := len(h.server.Commands())
			replaced, err := store.Replace(ctx, "k", []byte("second"), writeOptionsPreservingTTL())
			if err != nil || !replaced {
				t.Fatalf("replaced=%v err=%v", replaced, err)
			}
			sent := h.server.Commands()[before:]
			if len(sent) != 2 {
				t.Errorf("a replace that keeps the expiry sent %d commands: %v", len(sent), sent)
			}
			if !strings.HasPrefix(sent[0], "mg ") {
				t.Errorf("the first command is %q, and the expiry read is a meta get on every variant", sent[0])
			}

			// The expiry survived, which is the whole point.
			h.server.Advance(61 * time.Second)
			if _, found, _ := store.Get(ctx, "k"); found {
				t.Error("the replace cleared the expiry, which is the failure this path exists to prevent")
			}
		})
	}
}

// TestAnOrdinaryReplaceCostsOneCommand is the other half: the option is what
// costs the second command, not the operation.
func TestAnOrdinaryReplaceCostsOneCommand(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			if err := store.Set(t.Context(), "k", []byte("first")); err != nil {
				t.Fatal(err)
			}
			before := len(h.server.Commands())
			if _, err := store.Replace(ctx, "k", []byte("second"), iqkvsWriteOptions()); err != nil {
				t.Fatal(err)
			}
			if sent := h.server.Commands()[before:]; len(sent) != 1 {
				t.Errorf("an ordinary replace sent %d commands: %v", len(sent), sent)
			}
		})
	}
}

// TestABatchOfTenKeysIsOneCommandWhereTheProtocolAllows pins what a batch costs
// on each variant.
//
// It is one command on the two protocols whose multi-key get is one command,
// and a pipelined run ended by a no-op on the two that pipeline. What it must
// never be is one round trip per key, which is what a driver that looped would
// produce and what nothing but a count at the server would reveal.
func TestABatchOfTenKeysIsOneCommandWhereTheProtocolAllows(t *testing.T) {
	// The classic protocols put every key of one server in one command. The
	// meta and binary protocols send one command per key and one to end the
	// batch, which is what pipelining is, and the round trip is still one.
	expected := map[Protocol]int{
		ProtocolAdapter: 1,
		ProtocolText:    1,
		ProtocolBinary:  11,
		ProtocolMeta:    11,
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			keys := make([]string, 0, 10)
			for i := range 10 {
				key := "batch/" + string(rune('a'+i))
				keys = append(keys, key)
				if err := store.Set(ctx, key, []byte(key)); err != nil {
					t.Fatal(err)
				}
			}

			before := len(h.server.Commands())
			results, err := store.GetMany(ctx, keys, nil)
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range results {
				if !r.Found || string(r.Value) != keys[i] {
					t.Fatalf("result %d is %+v", i, r)
				}
			}
			if sent := len(h.server.Commands()) - before; sent != expected[protocol] {
				t.Errorf("a batch of ten keys sent %d commands and %d were expected", sent, expected[protocol])
			}
		})
	}
}
