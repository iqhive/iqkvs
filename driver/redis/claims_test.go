package redis

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestAtomicityIsTheScopeTheServerCommitsIn decides the descriptor field a
// caller reads before it relies on an indivisible batch.
//
// The field can be given any of four values with every other test in this
// package still green, so this drives what it claims. Two keys written by one
// command are indivisible because the server applies one command at a time,
// which is what multi-key means; a batch whose keys are not in one scope is
// refused rather than applied in parts, which is what scoped means and is the
// difference between this value and the one above it.
func TestAtomicityIsTheScopeTheServerCommitsIn(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	sent := h.record(t)
	items := []iqkvs.SetItem{{Key: "{one}a", Value: []byte("1")}, {Key: "{one}b", Value: []byte("2")}}
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("an indivisible batch within one scope: %v", err)
	}
	if got := commandNames(sent.take()); !slices.Equal(got, []string{"MSET"}) {
		t.Errorf("two keys reached the server as %v; several keys are indivisible here because one command applies them", got)
	}
	for _, item := range items {
		if value, found, _ := store.Get(ctx, item.Key); !found || string(value) != string(item.Value) {
			t.Errorf("%q is %q, found=%v", item.Key, value, found)
		}
	}

	// The scope is the other half of the word. On one server every key is in
	// it; on a cluster a command commits within one hash slot, so a batch
	// spanning two is refused rather than split, which is what stops this from
	// being the unscoped value.
	clustered := h.open(t)
	clustered.cfg.Cluster = true
	if err := clustered.AtomicSetMany(ctx, []iqkvs.SetItem{
		{Key: "one", Value: []byte("1")}, {Key: "two", Value: []byte("2")},
	}); err == nil {
		t.Error("a batch spanning two scopes was accepted, which is the unscoped claim and not this one")
	}

	desc := store.Descriptor()
	if desc.Atomicity != iqkvs.MultiKeyScoped {
		t.Errorf("the descriptor reports %v atomicity, and what ran above is several keys within a scope", desc.Atomicity)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{MinAtomicity: iqkvs.MultiKeyScoped}); err != nil {
		t.Errorf("a caller requiring what the descriptor reports was refused: %v", err)
	}
	if err := iqkvs.Require(store, iqkvs.Requirements{MinAtomicity: iqkvs.MultiKey}); err == nil {
		t.Error("a caller requiring indivisibility regardless of placement was accepted")
	}
}

// TestExpiryIsTheServersAndPreciseToAMillisecond decides the expiration model
// and the two precision fields beside it.
//
// Native rather than logically enforced means the server removes the key
// without this driver reading it, so the key is looked for through a second
// connection that has issued no command against it. Exact rather than coarse
// means what the caller asked for is what the server keeps, which is decided by
// asking for an expiry that is not a whole number of seconds and reading back a
// remainder that is not one either: a store whose precision was a second could
// not produce it.
func TestExpiryIsTheServersAndPreciseToAMillisecond(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()
	desc := store.Descriptor()

	if err := store.SetTTL(ctx, "expiring", []byte("v"), 1500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	h.server.FastForward(1400 * time.Millisecond)

	info, err := store.Expiration(ctx, "expiring")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		t.Fatalf("the key is %v with a hundred milliseconds of its expiry left", info.State)
	}
	if info.Remaining <= 0 || info.Remaining > time.Second {
		t.Fatalf("the server reports %v remaining, and this test needs a remainder shorter than a second to decide anything", info.Remaining)
	}
	// The precision the descriptor publishes has to be fine enough to express
	// what the backend just reported. A resolution of a second cannot.
	if desc.TTL.Resolution <= 0 || info.Remaining%desc.TTL.Resolution != 0 {
		t.Errorf("the descriptor publishes a resolution of %v and the server reported %v remaining, which that resolution cannot express",
			desc.TTL.Resolution, info.Remaining)
	}
	if desc.Expiration != iqkvs.NativeExact {
		t.Errorf("the descriptor reports %v expiration, and the server kept the expiry the caller asked for to the millisecond", desc.Expiration)
	}

	// And the server is what removes it: nothing here reads the key until
	// after the clock has passed its expiry, and it is gone from the
	// emulator's own keyspace rather than filtered by this driver on read.
	h.server.FastForward(200 * time.Millisecond)
	if h.server.Exists("expiring") {
		t.Error("the key is still in the server's keyspace after its expiry, so the expiry is not the server's")
	}

	// The smallest expiry the store accepts is what Min may claim, and no
	// more. It is driven rather than asserted, because a Min inflated to a
	// second is a store that would refuse this call and does not.
	smallest := desc.TTL.Min
	if smallest <= 0 {
		t.Fatalf("the descriptor publishes a minimum expiry of %v", smallest)
	}
	sent := h.record(t)
	if err := store.SetTTL(ctx, "smallest", []byte("v"), time.Millisecond); err != nil {
		t.Fatalf("an expiry of a millisecond was refused, and the descriptor publishes a minimum of %v: %v", smallest, err)
	}
	if smallest > time.Millisecond {
		t.Errorf("the descriptor publishes a minimum expiry of %v and the store accepted one of a millisecond", smallest)
	}
	// What arrived says the same thing in the other direction: the expiry
	// reached the server as whole milliseconds rather than being rounded to
	// something the descriptor would have to call coarse.
	var found bool
	for _, cmd := range sent.take() {
		if cmd[0] != "SET" {
			continue
		}
		found = true
		if at := slices.Index(cmd, "PX"); at < 0 || at+1 >= len(cmd) || cmd[at+1] != strconv.Itoa(1) {
			t.Errorf("the expiry reached the server as %v, want PX 1", cmd)
		}
	}
	if !found {
		t.Error("no write reached the server, so this test decides nothing")
	}
}

// TestAPrefixScanIsFilteredAtTheServer decides the scan descriptor's ServerSide.
//
// The field says that a prefix enumeration does not transfer the keys it
// discards, which is a claim about where the filter runs and therefore about
// what the command carried. A driver that enumerated everything and filtered
// here would answer the caller identically and cost the network the whole
// keyspace, so what decides it is the command rather than the result.
func TestAPrefixScanIsFilteredAtTheServer(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	if err := store.Set(ctx, "wanted:1", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for i := range 64 {
		if err := store.Set(ctx, "other:"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	sent := h.record(t)
	var keys []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Prefix: "wanted:", Unbounded: true}) {
		if err != nil {
			t.Fatalf("enumerating: %v", err)
		}
		keys = append(keys, key)
	}
	if !slices.Equal(keys, []string{"wanted:1"}) {
		t.Errorf("the enumeration yielded %v, want the one key under the prefix", keys)
	}

	scans := 0
	for _, cmd := range sent.take() {
		if cmd[0] != "SCAN" {
			continue
		}
		scans++
		at := slices.Index(cmd, "MATCH")
		if at < 0 || at+1 >= len(cmd) {
			t.Fatalf("the enumeration sent %v, which carries no filter and therefore transfers every key", cmd)
		}
		if cmd[at+1] != "wanted:*" {
			t.Errorf("the filter reached the server as %q, want the caller's prefix", cmd[at+1])
		}
	}
	if scans == 0 {
		t.Fatal("no enumeration reached the server, so this test decides nothing")
	}
	if !store.Descriptor().Scan.ServerSide {
		t.Error("the scan descriptor says the filter is not applied by the server, and the command above carried one")
	}
}

// TestTheScanDescriptorAgreesWithWhatTheEnumerationRefuses ties the three
// remaining scan claims to behaviour.
//
// Each field is a promise about an option: a resumable enumeration takes a
// cursor, an ordered one takes a direction, and one with a snapshot takes the
// consistency flag. This driver refuses all three by name, so each field must
// say so; a descriptor that claimed one while the option was refused would send
// a caller down a path that always fails.
func TestTheScanDescriptorAgreesWithWhatTheEnumerationRefuses(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	scan := store.Descriptor().Scan
	ctx := t.Context()

	for _, row := range []struct {
		name    string
		claimed bool
		options iqkvs.ScanOptions
	}{
		{name: "Resumable", claimed: scan.Resumable, options: iqkvs.ScanOptions{Limit: 10, Cursor: "42"}},
		{name: "Ordered", claimed: scan.Ordered, options: iqkvs.ScanOptions{Limit: 10, Direction: iqkvs.Reverse}},
		{name: "Snapshot", claimed: scan.Snapshot, options: iqkvs.ScanOptions{Limit: 10, Consistent: true}},
	} {
		t.Run(row.name, func(t *testing.T) {
			_, err := store.NewIterator(ctx, row.options)
			refused := err != nil
			if refused == row.claimed {
				t.Errorf("the scan descriptor claims %s=%v and the option is refused=%v: %v",
					row.name, row.claimed, refused, err)
			}
			if refused && !strings.Contains(err.Error(), "redis:") {
				t.Errorf("the refusal does not say which backend refused: %v", err)
			}
		})
	}
}
