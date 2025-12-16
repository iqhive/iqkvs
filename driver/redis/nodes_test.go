package redis

import (
	"slices"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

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
