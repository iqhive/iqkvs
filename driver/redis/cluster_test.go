package redis

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// clusterHarness is the in-process Redis addressed as a cluster.
//
// The emulator answers CLUSTER SLOTS, SHARDS and NODES as a single node owning
// every slot, so the client library builds a genuine cluster client and this
// driver's cluster paths run: the slot grouping, the same-slot rule, the walk
// over the node set and the summed DBSIZE. What it is not is several nodes, so
// what a real cluster still decides is a command reaching the node that owns
// its keys, a slot moving while an enumeration runs, and a replica.
func clusterHarness(tb testing.TB) (*harness, *Store) {
	tb.Helper()
	h := newHarness(tb, configAnswers, defaultSettings())
	cfg := h.config()
	cfg.Cluster = true
	store, err := Open(tb.Context(), cfg)
	if err != nil {
		tb.Fatalf("opening a store in cluster mode: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the store: %v", err)
		}
	})
	return h, store
}

// TestClusterModeSendsOneCommandPerSlot is the mapping rule that only exists on
// a cluster.
//
// A command reaches the node that owns its keys, and a command whose keys are
// on two nodes reaches neither, so a batch is grouped by slot before it is
// built. Grouping is visible only in what arrived: two MGETs and one MGET
// return the same values to the caller.
func TestClusterModeSendsOneCommandPerSlot(t *testing.T) {
	h, store := clusterHarness(t)
	ctx := t.Context()
	h.warm(t, store)

	spread := []string{"one", "two"}
	if slotOf(spread[0]) == slotOf(spread[1]) {
		t.Fatalf("%v are in one slot, so this test decides nothing", spread)
	}
	together := []string{"{pair}one", "{pair}two"}
	if slotOf(together[0]) != slotOf(together[1]) {
		t.Fatalf("%v are not in one slot, so the hash tag is not doing what it says", together)
	}

	for _, key := range append(append([]string{}, spread...), together...) {
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}

	for _, row := range []struct {
		name string
		keys []string
		want int
	}{
		{name: "TwoSlotsAreTwoCommands", keys: spread, want: 2},
		{name: "OneSlotIsOneCommand", keys: together, want: 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			sent := h.record(t)
			results, err := store.GetMany(ctx, row.keys, nil)
			if err != nil {
				t.Fatalf("reading %v: %v", row.keys, err)
			}
			for i, result := range results {
				if !result.Found || string(result.Value) != row.keys[i] {
					t.Errorf("%q came back as %q, %v", row.keys[i], result.Value, result.Found)
				}
			}
			gets := 0
			for _, cmd := range sent.take() {
				if cmd[0] == "MGET" {
					gets++
				}
			}
			if gets != row.want {
				t.Errorf("the server received %d MGETs, want %d", gets, row.want)
			}
		})
	}
}

// TestClusterModeRefusesACrossSlotIndivisibleBatch holds the refusal to the
// deployment that makes it necessary.
//
// On one server every key is in the scope and the rule never fires. On a
// cluster it is the whole of what multi-key-scoped atomicity means, and the
// refusal is a type rather than a message so that a caller can tell it from
// every other invalid argument: it is the one a hash tag fixes.
func TestClusterModeRefusesACrossSlotIndivisibleBatch(t *testing.T) {
	_, store := clusterHarness(t)
	ctx := t.Context()

	spread := []iqkvs.SetItem{{Key: "one", Value: []byte("1")}, {Key: "two", Value: []byte("2")}}
	err := store.AtomicSetMany(ctx, spread)
	if !errors.As(err, new(*crossSlotError)) {
		t.Fatalf("a cross-slot indivisible batch returned %v, want the refusal a hash tag fixes", err)
	}
	for _, item := range spread {
		if _, found, _ := store.Get(ctx, item.Key); found {
			t.Errorf("%q was written by a batch that was refused", item.Key)
		}
	}

	// The ordinary batch promises nothing about indivisibility and has no such
	// rule, which is the alternative the refusal names.
	if err := store.SetMany(ctx, spread); err != nil {
		t.Errorf("the ordinary batch refused a cross-slot write: %v", err)
	}
}

// TestConformanceInClusterMode runs the portable contract over a cluster
// client.
//
// Every key shares one hash tag, which is what the refusal above tells a caller
// to do and what lets the suite's indivisible batches be legal here. Without
// the tag the suite fails exactly one case, AsConfigured/AtomicBatch, on a
// cross-slot batch this driver is right to refuse; a store whose keys are in
// one slot is the configuration in which the whole contract holds, and running
// it is what puts the slot grouping, the same-slot rule and the per-node walk
// through every case the suite has.
//
// The namespace wrapper is the tag. It also drops the length capability,
// because this driver does not claim a prefix count, so the suite's own
// capability gate skips what a prefixed store cannot answer.
func TestConformanceInClusterMode(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	cfg := h.config()
	cfg.Cluster = true

	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		h.server.FlushAll()
		store, err := Open(tb.Context(), cfg)
		if err != nil {
			tb.Fatalf("opening a store in cluster mode: %v", err)
		}
		tb.Cleanup(func() {
			if err := store.Close(); err != nil {
				tb.Errorf("closing the store: %v", err)
			}
		})
		return namespace.Prefix(store, "{slot}")
	}, kvtest.WithClock(clock{server: h.server}))
}

// TestAnIncrementCarryingAnExpiryFollowsAMovedSlot holds the transaction to what
// the single command it replaced did.
//
// A slot that moves is the cluster working, and the client library follows it
// for every command. A transaction has to be followed whole: half of it at the
// new node would be a counter with no expiry or an expiry with no counter.
func TestAnIncrementCarryingAnExpiryFollowsAMovedSlot(t *testing.T) {
	h, store := clusterHarness(t)
	h.warm(t, store)
	owner := newHarness(t, configAnswers, defaultSettings())
	moved := "MOVED " + strconv.Itoa(int(slotOf("counter"))) + " " + owner.server.Addr()
	redirected := false
	h.recordAnswering(t, func(c *server.Peer, cmd string, _ []string) bool {
		switch cmd {
		case "MULTI":
			c.WriteOK()
		case "SET", "INCRBY":
			redirected = true
			c.WriteError(moved)
		case "EXEC":
			c.WriteError("EXECABORT Transaction discarded because of previous errors.")
		default:
			return false
		}
		return true
	})

	value, err := store.Increment(t.Context(), "counter", 5, time.Minute)
	if err != nil {
		t.Fatalf("a counter whose slot moved: %v", err)
	}
	if !redirected {
		t.Fatal("nothing was redirected, so this decided nothing")
	}
	if held, _ := owner.server.Get("counter"); value != 5 || held != "5" {
		t.Errorf("the increment answered %d and the new owner holds %q, want 5 in both", value, held)
	}
	if owner.server.TTL("counter") <= 0 {
		t.Error("the new owner's counter has no expiry")
	}
}
