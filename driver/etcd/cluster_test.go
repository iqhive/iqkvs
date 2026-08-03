package etcd

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// The tests a single member cannot produce.
//
// A leader change, a member that lags, and a subscription that survives losing
// the connection it was on are all properties of a cluster rather than of a
// server, and this file is the part of checkpoint 3.5b that an embedded cluster
// can decide. What makes it worth having beside the deployment the integration
// stack now carries is the instrument rather than the question: three members
// inside the test process can be stopped, and integrationcluster_test.go may
// not stop anything, so the cases that need a quorum to go and a member to be
// held back are here and stay here. What is still owed is the fault neither
// arrangement produces, which is a cut at a chosen byte of a reply, and that
// needs the wire-fault proxy.

// putMethod is the transport's name for the write this driver issues, which is
// what a request count is taken over.
const (
	putMethod = "/etcdserverpb.KV/Put"
	txnMethod = "/etcdserverpb.KV/Txn"
)

// TestTheClusterHasThreeMembers decides that the cases below are not passing
// vacuously against one.
func TestTheClusterHasThreeMembers(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	store := newClusterHarness(members).open(t)

	list, err := store.Client().MemberList(t.Context())
	if err != nil {
		t.Fatalf("listing members: %v", err)
	}
	if len(list.Members) != 3 {
		t.Fatalf("the store is talking to %d members, so the cluster cases would pass without deciding anything", len(list.Members))
	}
}

// TestWritesAreNeverRetried decides the clause a request count decides and an
// error cannot: one portable write is one request at the transport, in health
// and through a leader change.
//
// The client library retries a request whose attempt never reached a
// connection, a write included, because an attempt that reached nothing cannot
// have been applied; a write the transport carried it does not retry. Nothing
// in this driver adds a retry of its own, and this is what says so: a driver
// that retried would make the retry class in its errors describe something that
// had already happened twice.
//
// The count is taken inside the library's own loop, so an attempt the library
// made on its own account is counted here as well, and a member stopped under
// these writes is how the balancer comes to have nothing to hand out.
// [TestIntegrationALeaderChangeCompletesOrIsAmbiguous] takes that loop out for
// exactly that reason; this case is left with the library a caller gets.
//
// The first count decides it and the second one mostly cannot, which is worth
// knowing before relying on this test. A member stopped here hands its
// leadership on before it goes, so a run of the loop below often loses no write
// at all, and a retry that fires only when a write fails is then invisible: a
// scratch copy with exactly that retry in it passed this test once and failed
// it once. What decides the failing case is
// TestIntegrationAWriteWhoseConnectionIsCutIsNotRetried, which takes the
// connection away under a write in flight and fails whenever the retry is
// there.
func TestWritesAreNeverRetried(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	ctx := t.Context()

	client, _, count := countingClientByMethod(t, endpointsOf(members))
	store, err := New(ctx, client, Config{Prefix: uniquePrefix()})
	if err != nil {
		t.Fatalf("opening over a counting client: %v", err)
	}

	const writes = 50
	before := count(putMethod)
	for i := range writes {
		if err := store.Set(ctx, fmt.Sprintf("k%03d", i), []byte("v")); err != nil {
			t.Fatalf("writing: %v", err)
		}
	}
	if got := count(putMethod) - before; got != writes {
		t.Errorf("%d portable writes became %d requests", writes, got)
	}

	// And through a leader change, where the interesting failures are.
	leader := leaderOf(members)
	if leader == nil {
		t.Skip("the cluster reported no leader, so there is none to take away")
	}

	attempted, requests := 0, count(putMethod)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		time.Sleep(100 * time.Millisecond)
		leader.stop()
	}()

	deadline := time.Now().Add(6 * time.Second)
	ambiguous := 0
	for time.Now().Before(deadline) {
		attempted++
		err := store.Set(ctx, fmt.Sprintf("during%04d", attempted), []byte("v"))
		if err == nil {
			continue
		}
		var opErr *iqkvs.OpError
		ok := errors.As(err, &opErr)
		if !ok {
			t.Fatalf("a failure during a leader change is not an *OpError: %v", err)
		}
		if opErr.Ambiguous {
			ambiguous++
			if opErr.Retry != iqkvs.RetryUnsafe {
				t.Errorf("an ambiguous write is classified %v, want a retry class that forbids retrying it", opErr.Retry)
			}
		}
		if attempted > 2000 {
			break
		}
	}
	<-stopped

	if got := count(putMethod) - requests; got != int64(attempted) {
		t.Errorf("%d writes through a leader change became %d requests, so something retried", attempted, got)
	}
	t.Logf("%d writes through a leader change, %d of them ambiguous", attempted, ambiguous)
}

// TestALeaderChangeCompletesOrIsAmbiguous decides what section 35 asks of a
// write in flight when the leader goes: it either completes or is classified as
// possibly applied, and it is never quietly retried.
//
// Two phases, because an embedded member's shutdown is graceful and transfers
// leadership before it goes, so the first phase mostly shows writes completing.
// The second takes the quorum away, which is the failure a caller has to be
// told about honestly: the request reached the cluster and nobody can say
// whether it was applied.
func TestALeaderChangeCompletesOrIsAmbiguous(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	store := newClusterHarness(members).open(t)
	ctx := t.Context()

	leader := leaderOf(members)
	if leader == nil {
		t.Skip("the cluster reported no leader, so there is none to take away")
	}

	type outcome struct {
		key string
		err error
	}
	check := func(results []outcome) (succeeded, failed, ambiguous int) {
		for _, r := range results {
			if r.err == nil {
				succeeded++
				switch _, found, err := store.Get(ctx, r.key); {
				case err != nil:
					t.Fatalf("reading back: %v", err)
				default:
					if !found {
						t.Errorf("a write that returned success is not there: %q", r.key)
					}
				}
				continue
			}
			failed++
			var opErr *iqkvs.OpError
			if !errors.As(r.err, &opErr) {
				t.Fatalf("a failure during a leader change is not an *OpError: %v", r.err)
			}
			if opErr.Ambiguous {
				ambiguous++
			}
			if opErr.Retry == iqkvs.RetryUnsafe && !opErr.Ambiguous {
				t.Errorf("a write classified as unsafe to retry is not marked ambiguous: %v", r.err)
			}
			if !opErr.Ambiguous && opErr.Retry == iqkvs.RetryImmediate {
				t.Errorf("a write that may have reached the cluster invites an immediate retry: %v", r.err)
			}
		}
		return succeeded, failed, ambiguous
	}

	t.Run("TheLeaderGoes", func(t *testing.T) {
		results := make([]outcome, 0, 200)
		for i := range 200 {
			key := fmt.Sprintf("k%04d", i)
			results = append(results, outcome{key, store.Set(ctx, key, []byte("v"))})
			if i == 20 {
				leader.stop()
			}
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(2 * time.Second)
		succeeded, failed, ambiguous := check(results)
		t.Logf("%d writes succeeded, %d failed, %d of the failures may have been applied", succeeded, failed, ambiguous)
		if succeeded == 0 {
			t.Error("no write completed through the leader change, so the case decided nothing about the ones that do")
		}
		if failed == 0 {
			t.Log("no write failed: an embedded member's shutdown transfers leadership before it goes, so this phase shows completion rather than ambiguity; the phase below takes the quorum away instead, and a member killed outright needs the container stack")
		}
	})

	t.Run("TheQuorumGoes", func(t *testing.T) {
		// Two of three away leaves a member that can accept nothing, so every
		// write from here on is a write the cluster did not commit and a caller
		// must be told so in a way they can branch on.
		for _, m := range members {
			if m.etcd != nil && m != members[0] {
				m.stop()
			}
		}
		results := make([]outcome, 0, 5)
		for i := range 5 {
			key := fmt.Sprintf("q%04d", i)
			bounded, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			results = append(results, outcome{key, store.Set(bounded, key, []byte("v"))})
			cancel()
		}
		failedCount, ambiguousCount := 0, 0
		for _, r := range results {
			if r.err == nil {
				continue
			}
			failedCount++
			var opErr *iqkvs.OpError
			if !errors.As(r.err, &opErr) {
				t.Fatalf("a failure without a quorum is not an *OpError: %v", r.err)
			}
			switch opErr.Kind {
			case iqkvs.KindNotAvailable, iqkvs.KindTimeout:
			default:
				t.Errorf("a write without a quorum is classified %v", opErr.Kind)
			}
			if opErr.Retry == iqkvs.RetryImmediate {
				t.Errorf("a write that may have reached the cluster invites an immediate retry: %v", r.err)
			}
			// The ambiguity itself, asserted here rather than counted. Until
			// this line the only place the classification was held to anything
			// was over the writes of the phase above, and that phase produces
			// no failure at all against an embedded member, whose shutdown
			// hands the leadership on before it goes. So a driver that stopped
			// marking a write as possibly applied passed a test whose name is
			// about exactly that, which a mutation in a scratch copy showed.
			switch {
			case !opErr.Ambiguous:
				t.Errorf("a write the cluster could not commit and could not deny is not marked as possibly applied: %v", r.err)
			default:
				ambiguousCount++
			}
		}
		if failedCount == 0 {
			t.Error("every write succeeded without a quorum, so the cluster was not actually short of one")
		}
		t.Logf("%d of %d writes failed without a quorum and %d of them may have been applied", failedCount, len(results), ambiguousCount)
	})
}

// TestSerialisableAndLinearizableReadsDiffer decides the difference between the
// two read levels, which is observable only on a cluster.
//
// It is taken at the moment the difference is starkest rather than by waiting
// for a member to lag. A linearizable read asks the cluster to confirm that the
// member answering is up to date, which needs a quorum; a serialisable read
// answers from whatever that member has applied, which does not. So with the
// quorum gone the serialisable store still answers and the linearizable one
// cannot, and that is exactly the property a caller trades away.
//
// A member that is behind rather than a cluster that is short of a quorum is
// the other half of the same fact, and it is attempted afterwards: the window
// is short and a quick machine closes it, so failing to observe it is reported
// rather than treated as a defect.
func TestSerialisableAndLinearizableReadsDiffer(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	ctx := t.Context()

	writer := newClusterHarness(members).open(t)
	prefix := writer.Prefix()
	if err := writer.Set(ctx, "k", []byte("written")); err != nil {
		t.Fatal(err)
	}

	survivor := members[0]
	oneMember := &harness{endpoints: []string{survivor.Endpoint()}}
	strict := oneMember.openAt(t, prefix)
	relaxed := oneMember.openAt(t, prefix, WithSerializableReads())

	// Both agree while the cluster is whole.
	for _, st := range []*Store{strict, relaxed} {
		value, found, err := st.Get(ctx, "k")
		if err != nil || !found || string(value) != "written" {
			t.Fatalf("a read against a healthy cluster returned %q (found=%v err=%v)", value, found, err)
		}
	}

	for _, m := range members[1:] {
		m.stop()
	}
	// The surviving member needs a moment to notice it has lost its peers.
	time.Sleep(2 * time.Second)

	bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	value, found, err := relaxed.Get(bounded, "k")
	if err != nil || !found || string(value) != "written" {
		t.Errorf("a serialisable read without a quorum returned %q (found=%v err=%v); it should be answered from the member", value, found, err)
	}

	switch _, _, err := strict.Get(bounded, "k"); {
	case err != nil:
		if !errors.As(err, new(*iqkvs.OpError)) {
			t.Errorf("the refusal is not an *OpError: %v", err)
		}
		t.Logf("a linearizable read without a quorum: %v", err)
	default:
		t.Error("a linearizable read was answered without a quorum, so it is not taking the round trip it claims")
	}
}

// TestWatchResumesAcrossAConnectionLoss decides that a subscription resumed
// after the connection it was on went away loses nothing between the two
// revisions and keeps per-key order.
//
// The cut here is a member being stopped, which is the bluntest form of one. A
// cut at a chosen byte needs the wire-fault proxy and the container stack, and
// is reported as owed.
func TestWatchResumesAcrossAConnectionLoss(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	ctx := t.Context()

	writer := newClusterHarness(members).open(t)
	prefix := writer.Prefix()
	if err := writer.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatal(err)
	}
	vv, _, err := writer.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}

	// A store over two members: the one that will go, which is the connection
	// lost, and one that stays, which is where the resumption has to land.
	victim, survivor := victimAndSurvivor(members, leaderOf(members))
	watcher := (&harness{endpoints: []string{victim.Endpoint(), survivor.Endpoint()}}).openAt(t, prefix)

	const writes = 30
	for i := range writes {
		if err := writer.Set(ctx, "k", fmt.Appendf(nil, "v%03d", i)); err != nil {
			t.Fatal(err)
		}
		if i == writes/2 {
			victim.stop()
		}
	}

	// A store that could reach no member would fail below exactly as a
	// resumption that ignored its version does, with nothing delivered by the
	// deadline, so the store is asked first whether it still reaches one.
	reach, cancel := context.WithTimeout(ctx, watchDeadline)
	_, _, err = watcher.Get(reach, "k")
	cancel()
	if err != nil {
		t.Fatalf("the watching store reaches no member after the stop, so the resumption cannot be decided: %v", err)
	}

	events := collectEvents(t, subscribe(watcher, iqkvs.WatchOptions{
		FromVersion: vv.Version,
		WithValues:  true,
	}), writes)
	if len(events) != writes {
		t.Fatalf("a resumption across a lost connection delivered %d events, want %d", len(events), writes)
	}
	for i, e := range events {
		if want := fmt.Sprintf("v%03d", i); string(e.Value) != want {
			t.Fatalf("event %d carried %q, want %q; the order or the completeness is wrong", i, e.Value, want)
		}
	}
}

// victimAndSurvivor picks the member [TestWatchResumesAcrossAConnectionLoss]
// stops and a different member for the resumption to land on. The one stopped
// is a follower whenever the leader is known, so that the writes around the
// stop wait on no election.
//
// It chooses by role and never by position, because [startCluster] lists the
// members in the order they became ready, and that order only usually puts the
// leader first. The test used to stop the last member, or the first when the
// last was the leader, and resume through the first. When the leader was the
// last to become ready, the member stopped and the member to resume through
// were the same one, the store was left with no member to talk to, and the
// subscription waited out its deadline and delivered nothing: a failure that
// read as a watch not surviving a lost connection, when it had been given no
// connection to survive on.
func victimAndSurvivor(members []*server, leader *server) (victim, survivor *server) {
	for _, m := range members {
		if m != leader {
			victim = m
		}
	}
	for _, m := range members {
		if m != victim {
			survivor = m
			break
		}
	}
	return victim, survivor
}

// TestTheConnectionLossCaseKeepsAMemberToResumeOn decides the selection above
// for every place the leader can be listed, which a cluster decides only when
// its election happens to put the leader there.
func TestTheConnectionLossCaseKeepsAMemberToResumeOn(t *testing.T) {
	t.Parallel()
	members := []*server{{name: "member-0"}, {name: "member-1"}, {name: "member-2"}}
	for _, leader := range append([]*server{nil}, members...) {
		name := "no leader"
		if leader != nil {
			name = "leader " + leader.name
		}
		victim, survivor := victimAndSurvivor(members, leader)
		switch {
		case victim == nil || survivor == nil:
			t.Errorf("%s: no member was picked to stop or to stay", name)
		case victim == survivor:
			t.Errorf("%s: %s is both the member stopped and the member the resumption lands on, so the store has nothing left to resume through", name, victim.name)
		case leader != nil && victim == leader:
			t.Errorf("%s: the member stopped is the leader, so the writes wait out an election", name)
		}
	}
}

// TestCompactionPastALiveWatcherOnACluster decides the same fact the
// single-member case does, with the cluster's own compaction.
func TestCompactionPastALiveWatcherOnACluster(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	store := newClusterHarness(members).open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatal(err)
	}
	vv, _, err := store.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if err := store.Set(ctx, "k", fmt.Appendf(nil, "v%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	head, err := store.Client().Get(ctx, store.native("k"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Client().Compact(ctx, head.Header.Revision); err != nil {
		t.Fatalf("compacting: %v", err)
	}

	events := collectEvents(t, subscribe(store, iqkvs.WatchOptions{FromVersion: vv.Version}), 1)
	if len(events) != 1 || events[0].Type != iqkvs.EventResyncRequired || !events[0].Compacted {
		t.Fatalf("a resumption from a compacted revision delivered %+v", events)
	}
}

// TestAMemberThatWasAwayCatchesUp is the other half of the read-level
// difference: a member that has been away is behind for a moment when it comes
// back, and a serialisable read directed at it answers from what it has.
//
// The window is short and a quiet machine closes it before the test can look,
// so observing the staleness is reported and not required. What is required is
// that the member rejoins and that the two levels agree again afterwards,
// because a serialisable read that stayed stale for ever would be a different
// and much worse fact.
func TestAMemberThatWasAwayCatchesUp(t *testing.T) {
	t.Parallel()
	members := startCluster(t, 3)
	ctx := t.Context()

	leader := leaderOf(members)
	if leader == nil {
		t.Skip("the cluster reported no leader")
	}
	var follower *server
	for _, m := range members {
		if m != leader {
			follower = m
			break
		}
	}

	writer := newClusterHarness(members).open(t)
	prefix := writer.Prefix()
	if err := writer.Set(ctx, "k", []byte("before")); err != nil {
		t.Fatal(err)
	}

	follower.stop()
	for i := range 200 {
		if err := writer.Set(ctx, "k", fmt.Appendf(nil, "after%03d", i)); err != nil {
			t.Fatalf("writing while a member is away: %v", err)
		}
	}
	if err := follower.restart(); err != nil {
		t.Skipf("the member would not rejoin: %v", err)
	}

	oneMember := &harness{endpoints: []string{follower.Endpoint()}}
	strict := oneMember.openAt(t, prefix)
	relaxed := oneMember.openAt(t, prefix, WithSerializableReads())

	stale, agreed := false, false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		want, _, err := strict.Get(ctx, "k")
		if err != nil {
			continue
		}
		got, _, err := relaxed.Get(ctx, "k")
		if err != nil {
			continue
		}
		if string(got) != string(want) {
			stale = true
			t.Logf("a serialisable read answered %q where a linearizable one answered %q", got, want)
			continue
		}
		agreed = true
		break
	}
	if !agreed {
		t.Error("a member that rejoined never caught up, so a serialisable read against it is stale for ever rather than briefly")
	}
	if !stale {
		t.Log("the member caught up before a serialisable read could be shown to differ; the difference is real and this machine was too quick to show it")
	}
}
