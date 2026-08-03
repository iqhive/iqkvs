package etcd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// The cases of checkpoint 3.5b that need three members, decided against the
// three-member deployment in dev/integration/compose.yml rather than against
// the three embedded members of cluster_test.go.
//
// The two files ask the same questions and may not use the same instruments,
// and that is the whole of what distinguishes them. An embedded cluster is
// three raft nodes inside the test process, so that file produces a failure by
// closing the object that is a member and takes a quorum away by closing two of
// them. A deployment is shared with everybody else working on this tree, so
// nothing here may stop any part of it: every failure below is produced through
// the cluster's own interfaces, which is leadership transfer and compaction, or
// through the one thing this process does own, which is the connection it
// dials. What that buys is what the embedded arrangement cannot offer. The
// members are separate processes with separate clocks, separate schedulers and
// a network between them, which is the deployment this driver's error model is
// a claim about.
//
// What it costs is the quorum. Two members of three going away is the sharpest
// form of the read-level difference and of an ambiguous write, and producing it
// means stopping members, so the serialisable case below decides less than its
// embedded counterpart and says so where it decides less. A write nobody can
// account for is still reached here, by a term that keeps moving and by a
// connection that goes away, which are what the cluster's interfaces and this
// process's own socket allow.

// integrationCluster returns the three-member deployment, or skips.
//
// The skip is separate from [integrationEndpoints] because the two answer
// different questions: a run may be pointed at the single nodes without naming
// a cluster, and a case that needs three members is then not run rather than
// failed. What it reports is a run that named no cluster and not a backend
// nobody has provided, because dev/integration's stack publishes a three-member
// service and the cases below have been decided against it.
func integrationCluster(tb testing.TB) []string {
	tb.Helper()
	if os.Getenv(integrationEnabled) == "" {
		tb.Skipf("%s is unset, so nothing here talks to a container", integrationEnabled)
	}
	endpoints := endpointsFrom(tb, etcdClusterVar, false)
	if endpoints == nil {
		tb.Skipf("%s is unset, so the cases that need three members did not run; the compose stack has a three-member service in it and this variable is how a run names its endpoints", etcdClusterVar)
	}
	if len(endpoints) < 3 {
		tb.Fatalf("%s names %d endpoint(s); the cases that need a leader to move and a member to lag cannot decide anything against fewer than three", etcdClusterVar, len(endpoints))
	}
	return endpoints
}

// memberAt returns the identifier of the member answering at one endpoint and
// the identifier it currently believes is the leader.
func memberAt(tb testing.TB, endpoint string) (member, leader uint64) {
	tb.Helper()
	member, leader, err := statusOf(tb.Context(), rawClient(tb, []string{endpoint}), endpoint)
	if err != nil {
		tb.Fatalf("asking %s for its status: %v", endpoint, err)
	}
	return member, leader
}

// statusOf asks one member the same question and returns the failure instead of
// ending the case.
//
// It is separate from [memberAt] because [keepMovingTheLeadership] asks from a
// goroutine of its own, where a test may not be failed, and because a member
// that answers late while the term is moving is ordinary there rather than a
// defect.
func statusOf(ctx context.Context, client *clientv3.Client, endpoint string) (member, leader uint64, err error) {
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	status, err := client.Status(bounded, endpoint)
	if err != nil {
		return 0, 0, err
	}
	return status.Header.MemberId, status.Leader, nil
}

// clusterLeader returns the endpoint the cluster's leader answers at, with the
// rest of the endpoints beside it.
//
// It asks every member rather than one, because a member that is behind reports
// a leader that has already gone and the cases below would then move a
// leadership nobody holds.
func clusterLeader(tb testing.TB, endpoints []string) (leader string, followers []string) {
	tb.Helper()
	for _, endpoint := range endpoints {
		member, believed := memberAt(tb, endpoint)
		if member == believed {
			leader = endpoint
			continue
		}
		followers = append(followers, endpoint)
	}
	if leader == "" {
		tb.Skipf("no member of %v reported itself the leader, so there is no leadership to move", endpoints)
	}
	return leader, followers
}

// sweep empties a store's own keyspace when the case ends.
//
// The deployment is shared and nothing else here enumerates it, so a case that
// left its keys behind would leave them for good: memcached's excuse, that the
// backend cannot enumerate, does not apply to this one. The prefix is the
// store's own, which is what Clear refuses to act without.
func sweep(tb testing.TB, store *Store) {
	tb.Helper()
	tb.Cleanup(func() {
		if err := store.Clear(context.WithoutCancel(tb.Context())); err != nil {
			tb.Logf("the case could not empty its own keyspace, which leaves keys on a shared cluster: %v", err)
		}
	})
}

// TestIntegrationALeaderChangeCompletesOrIsAmbiguous decides what section 35
// asks of a write in flight when the leadership moves: it completes, or it is
// classified as possibly applied, and it is never quietly retried.
//
// The leadership is moved through the cluster's own MoveLeader call rather than
// by stopping the leader, which is the instrument a shared stack leaves. A
// single transfer is gentle, and this case as it first stood moved the term
// once and then judged whichever failures the run happened to produce: on a run
// where no write failed, nothing was ever asked about a write that could not be
// accounted for, and the judgement the name is about was decided nowhere. A
// scratch copy with that judgement reverted everywhere it is made passed here
// and failed in [TestIntegrationAWriteWhoseConnectionIsCutIsNotRetried], which
// is what a case whose subject may not occur is worth.
//
// So the term is moved again and again while the writes run, and a failure of
// the kind the clause is about is required rather than counted. A cluster whose
// term keeps moving spends part of its time with nobody to propose to, and a
// write issued into that window outlives the bound its caller gave it: the
// request reached the cluster, nobody can say whether it was applied, and that
// is the failure the classification exists for. The writes stop as soon as one
// of them has been judged, which leaves a deployment other people are sharing
// in a moving term no longer than this case needs.
//
// The request count is the half an error cannot decide. One portable write is
// one Put at the transport, through the changes as well as either side of them,
// and a driver that retried would be reporting a retry class about something
// that had already happened twice.
func TestIntegrationALeaderChangeCompletesOrIsAmbiguous(t *testing.T) {
	endpoints := integrationCluster(t)
	ctx := t.Context()

	// The client library's own retry loop is taken out, because the count below
	// is about this driver. The library sends a mutable request again when its
	// attempt never left the process, which is safe and which a term that keeps
	// moving produces: a balancer with no connection to hand out is exactly what
	// a member losing the leadership leaves behind. Counted at the interceptor,
	// which sits inside that loop, such an attempt is indistinguishable from a
	// driver that sent the same write twice.
	client, _, count := countingClientByMethod(t, endpoints, func(cfg *clientv3.Config) {
		cfg.MaxUnaryRetries = 1
	})
	store, err := New(ctx, client, Config{Prefix: kvtest.UniquePrefix(t)})
	if err != nil {
		t.Fatalf("opening over a counting client: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	sweep(t, store)

	type outcome struct {
		key string
		err error
	}

	moving := keepMovingTheLeadership(t, endpoints)

	// The bound each write carries is the caller's half of an ambiguous write.
	// It is long enough that a cluster with a leader answers well inside it and
	// short enough that a write waiting for a term to settle gives up while the
	// term is still moving, which is what makes the failure this case needs a
	// failure of the leadership change rather than of the case's patience.
	const bound = 500 * time.Millisecond

	before := count(putMethod)
	results := make([]outcome, 0, 512)
	succeeded, failed, ambiguous := 0, 0, 0
	deadline := time.Now().Add(20 * time.Second)
	// The loop ends when both halves of what this case needs have happened: the
	// term has moved, and a write has failed in the way the clause is about. A
	// failure before the first transfer completed is not one of those, so it is
	// judged like any other and the writes go on.
	for time.Now().Before(deadline) && len(results) < 50000 && (ambiguous == 0 || moving.moved() == 0) {
		key := fmt.Sprintf("k%05d", len(results))
		bounded, cancel := context.WithTimeout(ctx, bound)
		err := store.Set(bounded, key, []byte("v"))
		cancel()
		results = append(results, outcome{key, err})
		if err == nil {
			succeeded++
			continue
		}
		failed++
		var opErr *iqkvs.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("a failure during a leadership change is not an *OpError: %v", err)
		}
		if opErr.Ambiguous {
			ambiguous++
			if opErr.Retry != iqkvs.RetryUnsafe {
				t.Errorf("an ambiguous write is classified %v, want a retry class that forbids retrying it", opErr.Retry)
			}
		}
		if opErr.Retry == iqkvs.RetryUnsafe && !opErr.Ambiguous {
			t.Errorf("a write classified as unsafe to retry is not marked ambiguous: %v", err)
		}
		if !opErr.Ambiguous && opErr.Retry == iqkvs.RetryImmediate {
			t.Errorf("a write that may have reached the cluster invites an immediate retry: %v", err)
		}
	}
	moves, lastRefusal := moving.stopMoving()

	if moves == 0 {
		t.Fatalf("the term never moved under %d writes, so none of them was in flight through a leadership change and this case decided nothing: the last attempt to move it reported %v", len(results), lastRefusal)
	}
	if got, want := count(putMethod)-before, int64(len(results)); got != want {
		t.Errorf("%d portable writes through %d leadership change(s) became %d requests, so something retried", want, moves, got)
	}
	if succeeded == 0 {
		t.Error("no write completed through the leadership changes, so the case decided nothing about the ones that do")
	}
	// Required rather than counted, which is the whole of what this case turns
	// on. A driver that had stopped marking a write it cannot account for would
	// report every failure here as one the cluster refused, and a caller reading
	// that would write it again.
	if ambiguous == 0 {
		t.Fatalf("%d leadership change(s) under %d writes, of which %d failed and none was marked as possibly applied, so the half of the clause this case is named for was never applied to anything", moves, len(results), failed)
	}

	present := keysPresent(t, store)
	for _, r := range results {
		if r.err == nil && !present[r.key] {
			t.Errorf("a write that returned success is not there: %q", r.key)
		}
	}
	t.Logf("%d leadership change(s), %d writes succeeded, %d failed and %d of the failures may have been applied", moves, succeeded, failed, ambiguous)
}

// keysPresent reads back every key the store holds, in one enumeration rather
// than a read for each key.
//
// A case that writes for as long as it takes to catch a term moving does not
// know beforehand how many keys it will leave behind, and a read for each of
// them would be another round trip apiece for a fact one range answers.
func keysPresent(tb testing.TB, store *Store) map[string]bool {
	tb.Helper()
	ctx, cancel := context.WithTimeout(tb.Context(), 30*time.Second)
	defer cancel()
	present := make(map[string]bool)
	for key, err := range store.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			tb.Fatalf("reading back what the case wrote: %v", err)
		}
		present[key] = true
	}
	return present
}

// pauseBetweenTransfers is how long a term is left where it was put before it is
// moved again.
//
// It is a pause rather than a tight loop because the deployment is shared: a
// term that is never allowed to settle answers nobody's writes, and what a case
// here needs is a window that opens often rather than one that never closes.
const pauseBetweenTransfers = 250 * time.Millisecond

// movingLeadership hands the cluster's term from the member holding it to a
// member that is not, again and again, until it is stopped.
//
// It exists because one transfer is a weak instrument. A transfer hands the term
// to a member that is already up to date, so a run of writes across a single one
// can go by without a write failing at all, and a case that judges only the
// failures then judges nothing. Moving the term repeatedly is still produced
// entirely through the cluster's own interface, which is all a case against a
// deployment nobody may stop is allowed, and it leaves the cluster without a
// leader to propose to often enough that a write lands in that window.
type movingLeadership struct {
	moves atomic.Int64
	halt  sync.Once
	stop  chan struct{}
	done  chan error
	last  error
}

// keepMovingTheLeadership starts the transfers and stops them at the latest when
// the case that started them ends.
func keepMovingTheLeadership(tb testing.TB, endpoints []string) *movingLeadership {
	tb.Helper()
	clients := make(map[string]*clientv3.Client, len(endpoints))
	for _, endpoint := range endpoints {
		clients[endpoint] = rawClient(tb, []string{endpoint})
	}
	m := &movingLeadership{stop: make(chan struct{}), done: make(chan error, 1)}
	ctx := tb.Context()
	move := func() error {
		leader, target, err := leadershipAndTarget(ctx, clients, endpoints)
		if err != nil {
			return err
		}
		bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_, err = clients[leader].MoveLeader(bounded, target)
		return err
	}
	go func() {
		var last error
		for stopped := false; !stopped; {
			switch err := move(); {
			case err != nil:
				last = err
			default:
				m.moves.Add(1)
			}
			select {
			case <-m.stop:
				stopped = true
			case <-time.After(pauseBetweenTransfers):
			}
		}
		m.done <- last
	}()
	tb.Cleanup(func() { m.stopMoving() })
	return m
}

// moved reports how many times the term has changed hands so far, which is what
// lets a write loop stop as soon as its subject has occurred.
//
// A transfer this call has counted is a transfer the cluster completed, because
// the member asked to give the term up answers only once somebody else holds it.
func (m *movingLeadership) moved() int64 { return m.moves.Load() }

// stopMoving ends the transfers, waits for the one in flight and reports how
// many completed and what the last attempt that did not complete said.
//
// The last failure is kept rather than reported when it happens, because a
// transfer refused by a member that has just stopped being the leader is how
// this loop finds the new one, and only a run where nothing moved at all needs
// to say why. It may be called more than once, because the case calls it and so
// does the cleanup that guarantees it.
func (m *movingLeadership) stopMoving() (int64, error) {
	m.halt.Do(func() {
		close(m.stop)
		m.last = <-m.done
	})
	return m.moves.Load(), m.last
}

// leadershipAndTarget asks every member which of them holds the term and names
// one that does not, which is the pair a transfer takes.
//
// Every member is asked rather than one, because a member that is behind names a
// leader that has already gone and the transfer would then be asked of somebody
// who cannot perform it.
func leadershipAndTarget(ctx context.Context, clients map[string]*clientv3.Client, endpoints []string) (string, uint64, error) {
	var (
		leader string
		target uint64
		last   error
	)
	for _, endpoint := range endpoints {
		member, believed, err := statusOf(ctx, clients[endpoint], endpoint)
		if err != nil {
			last = err
			continue
		}
		if member == believed {
			leader = endpoint
			continue
		}
		if target == 0 {
			target = member
		}
	}
	switch {
	case last != nil && (leader == "" || target == 0):
		return "", 0, fmt.Errorf("asking the members which of them holds the term: %w", last)
	case leader == "":
		return "", 0, errors.New("no member reported itself the leader, which is what a term in the middle of moving looks like")
	case target == 0:
		return "", 0, errors.New("every member reported itself the leader, so there is nobody to move the term to")
	}
	return leader, target, nil
}

// cuttableRelay is a listener in front of one member that this test can take
// away, which is how a connection is lost to a deployment nothing may stop.
//
// It is a few lines of net rather than the compose stack's proxy for two
// reasons that are both about running beside other people. The proxy publishes
// three listeners on fixed ports and every driver in this tree wants them, so a
// test that claimed one would fail whenever another agent's run held it; and a
// relay inside the test process cuts at a moment this test chooses rather than
// at one an HTTP call arrives at, which is what a resumption case needs. What
// it does not offer is a fault the proxy does offer, which is a cut at a chosen
// byte of a reply, and the cases that want one are owed.
type cuttableRelay struct {
	listener net.Listener
	upstream string

	mu    sync.Mutex
	live  []io.Closer
	shut  bool
	total int
}

// newCuttableRelay starts a relay in front of one address.
func newCuttableRelay(tb testing.TB, upstream string) *cuttableRelay {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening for the relay: %v", err)
	}
	r := &cuttableRelay{listener: listener, upstream: upstream}
	go r.serve()
	tb.Cleanup(r.close)
	return r
}

// Addr is the address a client dials to reach the member through the relay.
func (r *cuttableRelay) Addr() string { return r.listener.Addr().String() }

// serve accepts connections and joins each to one of its own upstream.
func (r *cuttableRelay) serve() {
	for {
		down, err := r.listener.Accept()
		if err != nil {
			return
		}
		up, err := net.Dial("tcp", r.upstream)
		if err != nil {
			_ = down.Close()
			continue
		}
		r.mu.Lock()
		if r.shut {
			r.mu.Unlock()
			_ = down.Close()
			_ = up.Close()
			return
		}
		r.live = append(r.live, down, up)
		r.total++
		r.mu.Unlock()

		go func() {
			_, _ = io.Copy(up, down)
			_ = up.Close()
		}()
		go func() {
			_, _ = io.Copy(down, up)
			_ = down.Close()
		}()
	}
}

// cut closes every connection the relay currently holds and reports how many
// pairs went, so that a test can say whether there was anything to cut.
//
// The listener stays open, because what is being tested is a client losing the
// connection it had and not a server that has gone: the second is the embedded
// file's case and needs a member somebody may stop.
func (r *cuttableRelay) cut() int {
	r.mu.Lock()
	live := r.live
	r.live = nil
	r.mu.Unlock()
	for _, c := range live {
		_ = c.Close()
	}
	return len(live) / 2
}

// connections reports how many connections the relay has accepted, which is how
// a test sees that a client reconnected rather than never having gone away.
func (r *cuttableRelay) connections() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.total
}

// close stops the relay.
func (r *cuttableRelay) close() {
	r.mu.Lock()
	r.shut = true
	r.mu.Unlock()
	_ = r.listener.Close()
	r.cut()
}

// TestIntegrationWatchResumesAcrossAConnectionLoss decides that a subscription
// whose connection went away loses nothing between the two revisions and keeps
// per-key order.
//
// Two halves, because the clause has two halves. The first is written before
// anybody is watching, so that the subscription begins by replaying from the
// version it was given; the second is written after the connection has been
// taken away under a stream that was running, so that what arrives afterwards
// is a resumption rather than a subscription that had not started. The watcher
// is given the relay as its only endpoint, which is what makes the cut a loss
// rather than a change of member: a client with three endpoints answers a
// broken connection by sending the request to another member, and that is a
// different fact from the one this case is about.
func TestIntegrationWatchResumesAcrossAConnectionLoss(t *testing.T) {
	endpoints := integrationCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	writer := integrationStore(t, endpoints, kvtest.UniquePrefix(t)).(*Store)
	sweep(t, writer)
	if err := writer.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatalf("writing the value the subscription starts from: %v", err)
	}
	from, _, err := writer.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatalf("reading the version the subscription starts from: %v", err)
	}

	relay := newCuttableRelay(t, endpoints[len(endpoints)-1])
	watcher := integrationStore(t, []string{relay.Addr()}, writer.Prefix()).(*Store)

	// The first half is written before anybody is watching, so that what the
	// subscription does first is replay from the version it was given. Without
	// that the case would decide only that a live stream survives a cut, and a
	// driver that accepted a resumption point and ignored it would pass.
	const writes = 30
	for i := range writes / 2 {
		if err := writer.Set(ctx, "k", fmt.Appendf(nil, "v%03d", i)); err != nil {
			t.Fatalf("writing before the subscription: %v", err)
		}
	}

	events, wait := iqkvs.WatchChan(ctx, watcher.Watch(ctx, iqkvs.WatchOptions{
		FromVersion: from.Version,
		WithValues:  true,
	}), 64)

	got := make([]iqkvs.Event, 0, writes)
	collect := func(upTo int) {
		for len(got) < upTo {
			select {
			case e, ok := <-events:
				if !ok {
					t.Fatalf("the subscription ended after %d of %d events", len(got), writes)
				}
				got = append(got, e)
			case <-ctx.Done():
				t.Fatalf("the subscription delivered %d of %d events before the deadline", len(got), writes)
			}
		}
	}

	collect(writes / 2)

	dialled := relay.connections()
	pairs := relay.cut()
	if pairs == 0 {
		t.Fatal("the relay held no connection to cut, so the subscription was not running through it and this case decided nothing")
	}

	for i := writes / 2; i < writes; i++ {
		if err := writer.Set(ctx, "k", fmt.Appendf(nil, "v%03d", i)); err != nil {
			t.Fatalf("writing after the cut: %v", err)
		}
	}
	collect(writes)

	for i, e := range got {
		if want := fmt.Sprintf("v%03d", i); string(e.Value) != want {
			t.Fatalf("event %d carried %q, want %q, so the resumption lost an event or delivered them out of order", i, e.Value, want)
		}
	}
	if relay.connections() <= dialled {
		t.Errorf("the relay accepted no connection after the cut, so the second half of the events arrived on a connection this test thought it had taken away")
	}
	t.Logf("%d connection(s) were cut under a running subscription, the client dialled again and %d event(s) arrived in order across the two revisions", pairs, len(got))
	cancel()
	_ = wait()
}

// TestIntegrationCompactionPastALiveWatcher decides that a resumption from a
// revision the cluster has discarded arrives as an event saying so rather than
// as silence or as a short answer.
//
// It compacts the cluster's history, and that is a property of the whole
// deployment rather than of a keyspace: everything watching this cluster from
// an older revision is told to resynchronise. The three-member service is the
// only place this may be done, because it is the deployment no other suite in
// this tree enumerates from, and it is why this case names the cluster variable
// rather than running against either single node beside it.
func TestIntegrationCompactionPastALiveWatcher(t *testing.T) {
	endpoints := integrationCluster(t)
	ctx := t.Context()
	store := integrationStore(t, endpoints, kvtest.UniquePrefix(t)).(*Store)
	sweep(t, store)

	if err := store.Set(ctx, "k", []byte("zero")); err != nil {
		t.Fatalf("writing the value the subscription starts from: %v", err)
	}
	from, _, err := store.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatalf("reading the version the subscription starts from: %v", err)
	}
	for i := range 10 {
		if err := store.Set(ctx, "k", fmt.Appendf(nil, "v%02d", i)); err != nil {
			t.Fatalf("writing: %v", err)
		}
	}

	head, err := store.Client().Get(ctx, store.native("k"))
	if err != nil {
		t.Fatalf("reading the head revision: %v", err)
	}
	if _, err := store.Client().Compact(ctx, head.Header.Revision); err != nil {
		t.Fatalf("compacting: %v", err)
	}

	events := collectEvents(t, subscribe(store, iqkvs.WatchOptions{FromVersion: from.Version}), 1)
	if len(events) != 1 || events[0].Type != iqkvs.EventResyncRequired || !events[0].Compacted {
		t.Fatalf("a resumption from a compacted revision delivered %+v", events)
	}
}

// serializableFlags records, per read, whether the request the driver put on
// the wire asked to be answered without a quorum round trip.
//
// It is the half of the read-level difference that does not depend on catching
// a member behind: whatever the two reads return, one of them asked for a
// serialisable answer and the other did not, and this is what says so. A driver
// whose option stopped reaching the request would return the same values and
// fail here.
func serializableFlags(tb testing.TB, endpoints []string) (*clientv3.Client, func() (serialisable, linearizable int)) {
	tb.Helper()

	var (
		mu       sync.Mutex
		relaxed  int
		strictly int
	)
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 10 * time.Second,
		Logger:      nopLogger(),
		DialOptions: []grpc.DialOption{
			grpc.WithUnaryInterceptor(func(
				ctx context.Context, method string, req, reply any,
				cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
			) error {
				if r, ok := req.(*etcdserverpb.RangeRequest); ok {
					mu.Lock()
					switch {
					case r.Serializable:
						relaxed++
					default:
						strictly++
					}
					mu.Unlock()
				}
				return invoker(ctx, method, req, reply, cc, opts...)
			}),
		},
	})
	if err != nil {
		tb.Fatalf("building a client that reads the range requests: %v", err)
	}
	tb.Cleanup(func() { _ = client.Close() })
	return client, func() (int, int) {
		mu.Lock()
		defer mu.Unlock()
		return relaxed, strictly
	}
}

// TestIntegrationSerialisableAndLinearizableReadsDiffer decides the read-level
// difference as far as a deployment nobody may stop allows.
//
// Three things are asserted and one is reported, and the split is the finding
// rather than a hedge. What is asserted is that the two levels reach the wire
// as two different requests, that they agree while the cluster is whole, and
// that the linearizable read never fails to see a write that completed before
// it began, which is the property a caller buys with the round trip.
//
// What is reported is the staleness itself. A serialisable read is answered
// from what the member it reached has applied, so a member that has not yet
// applied the newest write answers with the one before it, and whether that
// window is open when the read arrives is a race with three loopback sockets.
// Requiring it would need a member that is behind because somebody held it
// back, which means taking the quorum away or stopping a member, and this stack
// is shared. TestSerialisableAndLinearizableReadsDiffer in cluster_test.go is
// where that is decided, against members this process started and may stop.
func TestIntegrationSerialisableAndLinearizableReadsDiffer(t *testing.T) {
	endpoints := integrationCluster(t)
	ctx := t.Context()

	leader, followers := clusterLeader(t, endpoints)
	writer := integrationStore(t, []string{leader}, kvtest.UniquePrefix(t)).(*Store)
	sweep(t, writer)
	prefix := writer.Prefix()

	// Both read levels over one member, which is the arrangement in which the
	// difference is about the read and not about which member answered.
	behind := followers[len(followers)-1]
	client, flags := serializableFlags(t, []string{behind})
	strict, err := New(ctx, client, Config{Prefix: prefix})
	if err != nil {
		t.Fatalf("opening the linearizable store: %v", err)
	}
	t.Cleanup(func() { _ = strict.Close() })
	relaxed, err := New(ctx, client, Config{Prefix: prefix}, WithSerializableReads())
	if err != nil {
		t.Fatalf("opening the serialisable store: %v", err)
	}
	t.Cleanup(func() { _ = relaxed.Close() })

	if err := writer.Set(ctx, "k", []byte("written")); err != nil {
		t.Fatalf("writing: %v", err)
	}

	for _, read := range []struct {
		what  string
		store *Store
	}{{"linearizable", strict}, {"serialisable", relaxed}} {
		value, found, err := read.store.Get(ctx, "k")
		if err != nil || !found || string(value) != "written" {
			t.Errorf("a %s read against a healthy cluster returned %q (found=%v err=%v)", read.what, value, found, err)
		}
	}

	// The window in which a member has not applied the newest write is open
	// only while there is a newer write for it to apply, so the sampling below
	// runs beside a writer rather than after one.
	writing, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			select {
			case <-writing:
				return
			default:
			}
			if err := writer.Set(ctx, "k", fmt.Appendf(nil, "v%06d", i)); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(writing)
		<-stopped
	})

	// Each round takes the linearizable revision first and the serialisable one
	// second, which is what makes a lower second answer a proof rather than a
	// coincidence: the serialisable read began after a read the cluster had
	// already answered from a quorum, so a member reporting an older revision
	// had not applied what the cluster had already committed.
	// The counts are taken across the loop rather than over the whole run,
	// because a store's own health check reads with the serialisable flag set
	// whatever the caller configured, and a total that included it would be
	// non-zero for a driver that had stopped setting the flag at all.
	serialisableBefore, linearizableBefore := flags()

	const rounds = 300
	lagging, highest := 0, uint64(0)
	for i := range rounds {
		strictRevision, found, err := strict.Revision(ctx, "k")
		if err != nil || !found {
			t.Fatalf("a linearizable read failed against a healthy cluster: found=%v err=%v", found, err)
		}
		if strictRevision < highest {
			t.Fatalf("a linearizable read at round %d reported a revision older than one an earlier linearizable read had already returned, so it was answered from a member rather than from the cluster", i)
		}
		highest = strictRevision

		relaxedRevision, found, err := relaxed.Revision(ctx, "k")
		if err != nil || !found {
			t.Fatalf("a serialisable read failed against a healthy cluster: found=%v err=%v", found, err)
		}
		if relaxedRevision < strictRevision {
			lagging++
		}
	}
	stale := lagging

	serialisableAfter, linearizableAfter := flags()
	serialisable := serialisableAfter - serialisableBefore
	linearizable := linearizableAfter - linearizableBefore
	if serialisable != rounds {
		t.Errorf("%d of the %d reads through the serialisable store asked the cluster to answer without the quorum round trip, so the option is not reaching the request", serialisable, rounds)
	}
	if linearizable != rounds {
		t.Errorf("%d of the %d reads through the default store asked the cluster to answer with the quorum round trip, so the default is not what the driver documents", linearizable, rounds)
	}
	t.Logf("%d of %d serialisable reads were answered from a member that had not yet applied the write before them; %d requests asked for a serialisable answer and %d did not",
		stale, rounds, serialisable, linearizable)
	if stale == 0 {
		t.Log("the member kept up with every write, so this run saw the difference only on the wire; requiring the stale answer needs a member held back, which needs a cluster the test may stop")
	}
}

// TestIntegrationAWriteWhoseConnectionIsCutIsNotRetried decides the no-retry
// clause against the one failure a cluster's own interfaces cannot produce,
// which is a request lost on the way rather than refused by a cluster.
//
// A write that succeeds is easy to count and the leadership case counts one. A
// write that fails is the one a retry would be invisible in, and the two kinds
// of failure differ in what reaches the caller: a cluster with nobody to
// propose to answers, late or not at all, and a connection that has gone away
// answers nothing ever. The second is produced here, by taking away the
// connection the write is travelling on. The request reached the socket, nobody
// can say whether the cluster applied it, and what must not happen is a second
// request carrying the same write.
//
// The store is given the relay as its only endpoint, because a client with
// another member to reach answers a broken connection by sending the request
// there, and that is a failover rather than a retry and is the library's
// business rather than this driver's.
func TestIntegrationAWriteWhoseConnectionIsCutIsNotRetried(t *testing.T) {
	endpoints := integrationCluster(t)
	ctx := t.Context()

	leader, _ := clusterLeader(t, endpoints)
	relay := newCuttableRelay(t, leader)

	client, _, count := countingClientByMethod(t, []string{relay.Addr()})
	store, err := New(ctx, client, Config{Prefix: kvtest.UniquePrefix(t)})
	if err != nil {
		t.Fatalf("opening over a counting client: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	sweep(t, store)

	// Cutting again and again while the writes run, rather than once: the gap
	// between one write returning and the next being sent is short and a cut
	// that lands in it takes nothing away, so one cut would make this case a
	// race between the test and its own subject.
	stop, cuts := make(chan struct{}), make(chan int, 1)
	go func() {
		pairs := 0
		for {
			select {
			case <-stop:
				cuts <- pairs
				return
			case <-time.After(150 * time.Millisecond):
				pairs += relay.cut()
			}
		}
	}()

	before := count(putMethod)
	attempted, failed, ambiguous := 0, 0, 0
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && attempted < 2000 && failed == 0 {
		bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := store.Set(bounded, fmt.Sprintf("k%04d", attempted), []byte("v"))
		cancel()
		attempted++
		if err == nil {
			continue
		}
		failed++
		var opErr *iqkvs.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("a failure on a cut connection is not an *OpError: %v", err)
		}
		// Required rather than counted. This driver reports every failed write
		// as one the cluster may have applied, because it cannot know
		// otherwise, and a connection taken away under a request in flight is
		// the case that claim exists for. Counting it instead would pass
		// against a driver that had stopped making the claim at all.
		if !opErr.Ambiguous {
			t.Errorf("a write whose connection went away is not marked as possibly applied, so a caller cannot tell it from one the cluster refused: %v", err)
			continue
		}
		ambiguous++
		if opErr.Retry != iqkvs.RetryUnsafe {
			t.Errorf("an ambiguous write is classified %v, want a retry class that forbids retrying it", opErr.Retry)
		}
	}
	close(stop)
	pairs := <-cuts
	if pairs == 0 {
		t.Fatal("the relay held no connection to cut, so no write was on a wire that went away and this case decided nothing")
	}
	if failed == 0 {
		t.Fatalf("%d connection(s) were cut under %d writes and none of them failed, so either every cut landed between two writes or a failure was retried away, and either way nothing here decided what happens to a write that fails",
			pairs, attempted)
	}
	if got, want := count(putMethod)-before, int64(attempted); got != want {
		t.Errorf("%d portable writes, of which %d failed, became %d requests, so something retried one of them", want, failed, got)
	}
	t.Logf("%d writes over a connection that was cut, %d of them failed and %d were classified as possibly applied", attempted, failed, ambiguous)
}
