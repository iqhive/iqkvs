package redis

import (
	"errors"
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"github.com/redis/rueidis"
	"slices"
	"strings"
	"testing"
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
	if _, ok := errutil.AsType[*crossSlotError](err); !ok {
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

// TestThereIsNoUnscopedClear is the test the prefix question was settled by.
//
// The question the design leaves open is whether this driver's Config
// carries a key prefix of its own. It does not: prefixing is the namespace
// wrapper's job, there is one implementation of it, and a second one here would
// be a second place for the scope of Clear and of Len to be decided. The
// consequence is that this store's scope is the logical database it selected,
// which it shares, so Len is honestly DBSIZE and a Clear of the scope would
// remove keys this store never wrote.
//
// Rather than do that behind a method whose name sounds tidy, the driver
// implements no Clearer at all. This is the whole of that decision: the
// interface is absent, the capability is not advertised, and the two views
// agree with each other, which is what stops a caller from checking the
// capability and taking a path that would have emptied somebody else's
// database.
func TestThereIsNoUnscopedClear(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	var store iqkvs.Store = h.open(t)

	if _, ok := store.(iqkvs.Clearer); ok {
		t.Error("the store implements Clearer, and the only clear it could perform empties a database it shares")
	}
	if store.(*Store).Descriptor().Capabilities.Has(iqkvs.CapClear) {
		t.Error("the descriptor advertises clear")
	}
	if _, ok := iqkvs.FeaturesOf(store).Clearer(); ok {
		t.Error("the feature set offers a clear")
	}
	if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
		t.Errorf("the descriptor and the method set disagree: %v", err)
	}
	// And a caller who needs one is refused rather than given something else.
	if err := iqkvs.Require(store, iqkvs.Requirements{Capabilities: iqkvs.CapClear}); err == nil {
		t.Error("a caller requiring a clear was accepted by a store that has none")
	}
}

// TestDeletePrefixLeavesWhatItWasNotToldToRemove is the scoped removal, over a
// database somebody else is using.
//
// This is the assertion the checkpoint owes whichever way the prefix question
// was settled: a key the store does not own survives. The key that survives is
// on the same database as the one that goes, written by a second store through
// a second connection, because a key on another database survives by
// construction and would pass this test with the scoping removed.
func TestDeletePrefixLeavesWhatItWasNotToldToRemove(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()

	ours := h.open(t)
	theirs := h.open(t)

	if err := ours.Set(ctx, "ours:one", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := ours.Set(ctx, "ours:two", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := theirs.Set(ctx, "someone-elses-key", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if err := ours.DeletePrefix(ctx, "ours:"); err != nil {
		t.Fatalf("removing our own prefix: %v", err)
	}
	for _, key := range []string{"ours:one", "ours:two"} {
		if _, found, _ := ours.Get(ctx, key); found {
			t.Errorf("%q survived the removal of its own prefix", key)
		}
	}
	if _, found, err := theirs.Get(ctx, "someone-elses-key"); err != nil || !found {
		t.Errorf("a key on the same database that this store never wrote was removed: found=%v err=%v", found, err)
	}
}

// TestDeletePrefixRefusesTheEmptyPrefix closes the other route to the same
// outcome.
//
// The empty prefix matches every key, so a removal under it is the database
// rather than a scope within it. Refusing it by name is what keeps the gate in
// front of FLUSHDB from being decoration, because a caller who wanted the
// database emptied could otherwise reach it through the method that needs no
// permission.
func TestDeletePrefixRefusesTheEmptyPrefix(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()

	for _, allowFlush := range []bool{false, true} {
		name := "WithoutAllowFlush"
		var opts []Option
		if allowFlush {
			name, opts = "EvenWithAllowFlush", []Option{WithAllowFlush()}
		}
		t.Run(name, func(t *testing.T) {
			store := h.open(t, opts...)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			err := store.DeletePrefix(ctx, "")
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("the empty prefix returned %v, want an invalid-argument error", err)
			}
			if !strings.Contains(err.Error(), "FlushDB") {
				t.Errorf("the refusal does not name what does empty a database: %v", err)
			}
			if _, found, _ := store.Get(ctx, "k"); !found {
				t.Error("the refused removal emptied the database anyway")
			}
		})
	}
}

// TestNamespacedClearLeavesEverythingElse is the clear this driver does have,
// through the wrapper that owns prefixing.
//
// The wrapper reaches DeletePrefix rather than Clear, which is why this driver
// implements it: a namespace clearing itself by enumerating in the wrapper
// would read every key in the database to throw most of them away. A namespace
// is a scope that exists, so the wrapper's descriptor advertises the clear this
// driver's own does not.
func TestNamespacedClearLeavesEverythingElse(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	ctx := t.Context()
	store := h.open(t)
	// A second connection, writing a key outside the namespace, so that what
	// survives is a key this store did not write rather than one it did.
	other := h.open(t)

	if err := store.Set(ctx, "outside", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := other.Set(ctx, "someone-elses-key", []byte("v")); err != nil {
		t.Fatal(err)
	}
	scoped := namespace.Prefix(store, "inside:")
	if err := scoped.Set(ctx, "key", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if err := scoped.Clear(ctx); err != nil {
		t.Fatalf("clearing the namespace: %v", err)
	}
	if _, found, _ := scoped.Get(ctx, "key"); found {
		t.Error("a key inside the namespace survived its Clear")
	}
	if _, found, err := store.Get(ctx, "outside"); err != nil || !found {
		t.Errorf("a key outside the namespace was removed by its Clear: found=%v err=%v", found, err)
	}
	if _, found, err := other.Get(ctx, "someone-elses-key"); err != nil || !found {
		t.Errorf("a key another client wrote was removed by this namespace's Clear: found=%v err=%v", found, err)
	}
	// What the wrapper does not do is advertise the clear it just performed.
	// Its descriptor is rebuilt from the inner store's capabilities, and the
	// branch that keeps the clear for a store with a prefix delete keeps a bit
	// that this store, the first in the repository with no Clear of its own,
	// does not set. That is the wrapper's rule to settle rather than this
	// driver's, and it is recorded rather than pinned here: asserting either
	// answer would fix in place a decision that belongs one directory up.
	if !iqkvs.Inspect(scoped).Capabilities.Has(iqkvs.CapClear) {
		t.Logf("the namespaced store performs a clear and advertises none, which is the wrapper's own accounting")
	}
}

// TestNamespacingDropsTheLengthThisDriverCannotScope checks the consequence of
// the same decision on the other side.
//
// Len is DBSIZE and this driver claims no prefix count, so a namespaced store
// cannot report its own length. The wrapper drops the capability rather than
// reporting the database's count as the namespace's, which would be somebody
// else's number.
func TestNamespacingDropsTheLengthThisDriverCannotScope(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)

	if !store.Descriptor().Capabilities.Has(iqkvs.CapLen) {
		t.Fatal("the store does not claim a length, so this test is about nothing")
	}
	scoped := iqkvs.Inspect(namespace.Prefix(store, "scoped:"))
	if scoped.Capabilities.Has(iqkvs.CapLen) {
		t.Error("a namespaced store claims a length, which would be the whole database's")
	}
	if scoped.Capabilities.Has(iqkvs.CapBytes) {
		t.Error("a namespaced store claims a size, which this driver cannot report even unscoped")
	}
}

// TestLenIsTheDatabaseAndBytesIsUnknown pins what the two sizing calls answer.
func TestLenIsTheDatabaseAndBytesIsUnknown(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	before, err := store.Len(ctx)
	if err != nil {
		t.Fatalf("Len: %v", err)
	}
	for _, key := range []string{"a", "b", "c"} {
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	after, err := store.Len(ctx)
	if err != nil {
		t.Fatalf("Len: %v", err)
	}
	if after != before+3 {
		t.Errorf("Len went from %d to %d after three writes", before, after)
	}
	// It is not claimed to be exact, because DBSIZE counts keys the server has
	// not yet reclaimed after their expiry.
	if store.Descriptor().Capabilities.Has(iqkvs.CapExactLen) {
		t.Error("the store claims an exact length, and DBSIZE is an estimate")
	}

	size, err := store.Bytes(ctx)
	if err != nil {
		t.Errorf("Bytes returned an error rather than the documented unknown: %v", err)
	}
	if size != -1 {
		t.Errorf("Bytes returned %d; this store cannot weigh its own scope and says so with minus one", size)
	}
	if level := store.Descriptor().SupportFor(iqkvs.CapBytes); level != iqkvs.Unknown {
		t.Errorf("bytes is reported as %v; a capability that always answers unknown is unknown", level)
	}
}

// registerRole attaches the ROLE command miniredis does not have, answering
// with the role the test wants that server to be playing.
//
// The reply shape is the command's own: an array whose first element is the
// role, followed by fields that differ between the two and that this driver
// does not read.
func registerRole(tb testing.TB, mr *miniredis.Miniredis, role string) {
	tb.Helper()
	err := mr.Server().Register("ROLE", func(c *server.Peer, _ string, _ []string) {
		if role == "master" {
			c.WriteLen(3)
			c.WriteBulk("master")
			c.WriteInt(0)
			c.WriteLen(0)
			return
		}
		c.WriteLen(5)
		c.WriteBulk(role)
		c.WriteBulk("127.0.0.1")
		c.WriteInt(6379)
		c.WriteBulk("connected")
		c.WriteInt(0)
	})
	if err != nil {
		tb.Fatalf("registering the scripted ROLE: %v", err)
	}
}

// replicated is a client over a primary and one replica, which is the shape
// that makes the per-server commands wrong if the replica is treated as a
// server of its own.
//
// It is two in-process servers rather than one, because a replica is not
// something a single server can be made to look like and the defect only
// exists where there is more than one connection. They are given different
// contents so that a walk over both can be told from a walk over one; a real
// replica holds a copy of its primary's keyspace, and the same defect then
// reports the truth multiplied by the replication factor.
type replicated struct {
	primary *miniredis.Miniredis
	replica *miniredis.Miniredis
	client  rueidis.Client
}

// newReplicated opens the client and closes it when the test ends.
func newReplicated(tb testing.TB, primaryRole, replicaRole string) *replicated {
	tb.Helper()
	r := &replicated{primary: miniredis.RunT(tb), replica: miniredis.RunT(tb)}
	registerRole(tb, r.primary, primaryRole)
	registerRole(tb, r.replica, replicaRole)

	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:       []string{r.primary.Addr()},
		Standalone:        rueidis.StandaloneOption{ReplicaAddress: []string{r.replica.Addr()}},
		SendToReplicas:    func(cmd rueidis.Completed) bool { return cmd.IsReadOnly() },
		DisableCache:      true,
		DisableRetry:      true,
		PipelineMultiplex: -1,
	})
	if err != nil {
		tb.Fatalf("building a client over a primary and a replica: %v", err)
	}
	tb.Cleanup(client.Close)
	r.client = client

	if nodes := len(client.Nodes()); nodes != 2 {
		tb.Fatalf("the client holds %d connections, want the primary and the replica; this test decides nothing otherwise", nodes)
	}
	return r
}

// store borrows the client, which is the only constructor that takes one.
func (r *replicated) store(tb testing.TB, opts ...Option) *Store {
	tb.Helper()
	store, err := New(tb.Context(), r.client, Config{Name: "replicated"}, opts...)
	if err != nil {
		tb.Fatalf("opening a store over the client: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the store: %v", err)
		}
	})
	return store
}

// TestAReplicasCopyIsNotCountedAgain is the rule every per-server command here
// depends on.
//
// The client library's node set is every connection it holds, and it keeps no
// role on a connection because one server can hold both. A replica answers
// DBSIZE, SCAN and FLUSHDB about its primary's keyspace, so a driver that
// issued those to every connection would count each key once per copy,
// enumerate it once per copy and be refused by the replicas for the one that
// writes. On a cluster with one replica each that is exactly twice the truth,
// and the number looks entirely plausible.
func TestAReplicasCopyIsNotCountedAgain(t *testing.T) {
	r := newReplicated(t, "master", "slave")
	store := r.store(t, WithAllowFlush())
	ctx := t.Context()

	r.primary.Set("a", "1")
	r.primary.Set("b", "2")
	r.replica.Set("a", "1")
	r.replica.Set("b", "2")
	r.replica.Set("c", "3")

	n, err := store.Len(ctx)
	if err != nil {
		t.Fatalf("Len over a replicated client: %v", err)
	}
	if n != 2 {
		t.Errorf("Len is %d, want the primary's two keys rather than every copy of them", n)
	}

	var keys []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatalf("enumerating: %v", err)
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"a", "b"}) {
		t.Errorf("the enumeration yielded %v, want the primary's keys once each", keys)
	}

	if err := store.FlushDB(ctx); err != nil {
		t.Fatalf("FlushDB over a replicated client: %v", err)
	}
	if got := len(r.primary.Keys()); got != 0 {
		t.Errorf("the primary still holds %d keys", got)
	}
	if !r.replica.Exists("c") {
		t.Error("FLUSHDB was issued at the replica, which a real one answers with READONLY")
	}
}

// TestAServerThatWillNotSayItsRoleFailsTheCall is the direction the ambiguity
// is resolved in.
//
// Counting a server whose role is unknown over-counts and dropping it
// under-counts, and both produce a number that looks right. So the operation
// fails and says so, which a caller can act on.
func TestAServerThatWillNotSayItsRoleFailsTheCall(t *testing.T) {
	r := newReplicated(t, "master", "slave")
	// One of the two answers the way a server whose access control list
	// refuses the command does. Registering it again is how this test checks
	// it is replacing an answer rather than supplying the only one: a server
	// with no ROLE at all would also fail the call, and for a different reason.
	refuse := func(c *server.Peer, _ string, _ []string) {
		c.WriteError("NOPERM this user has no permissions to run the 'role' command")
	}
	if err := r.replica.Server().Register("ROLE", refuse); err == nil {
		t.Fatal("ROLE was not registered, so this test would pass on a server that simply has no such command")
	}
	r.replica.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if cmd != "ROLE" {
			return false
		}
		refuse(c, cmd, args)
		return true
	})

	store := r.store(t)
	if _, err := store.Len(t.Context()); err == nil {
		t.Fatal("Len answered while one server would not say whether its keys are a copy")
	}
}

// TestOneServerIsAskedNothing keeps the fix off the path almost every caller
// is on.
//
// A deployment the client library gives one connection to is one server
// whatever role it is playing: its keys are held nowhere else this store can
// see, so there is nothing to tell apart and no reason to spend a round trip
// asking. The record is what decides it, because the answer is the same either
// way and only the traffic differs.
func TestOneServerIsAskedNothing(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)

	sent := h.record(t)
	if _, err := store.Len(t.Context()); err != nil {
		t.Fatalf("Len: %v", err)
	}
	for _, cmd := range sent.take() {
		if cmd[0] == "ROLE" {
			t.Error("a single server was asked which role it is playing, which costs a round trip and decides nothing")
		}
	}
}

// TestTwoPrimariesAreBothWalked is the other half of the per-node rule, and the
// half nothing in this package used to run.
//
// Every deployment in the tree gives the walk one primary: a single server, and
// a cluster the emulator answers as one node owning every slot. So the loop
// that visits each server, and the sum that adds their counts, never ran with
// two numbers in it, and a driver that visited only the first would have passed
// every test here. Two servers behind one client, each answering that it is a
// master, is that case without a cluster.
func TestTwoPrimariesAreBothWalked(t *testing.T) {
	r := newReplicated(t, "master", "master")
	store := r.store(t)
	ctx := t.Context()

	r.primary.Set("a", "1")
	r.primary.Set("b", "2")
	r.replica.Set("c", "3")
	r.replica.Set("d", "4")
	r.replica.Set("e", "5")

	n, err := store.Len(ctx)
	if err != nil {
		t.Fatalf("Len over two primaries: %v", err)
	}
	if n != 5 {
		t.Errorf("Len is %d, want the keys of both servers added together", n)
	}

	var keys []string
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatalf("enumerating: %v", err)
		}
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"a", "b", "c", "d", "e"}) {
		t.Errorf("the enumeration yielded %v, want every key of both servers", keys)
	}
}
