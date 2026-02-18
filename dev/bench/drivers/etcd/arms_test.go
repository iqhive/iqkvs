package etcdbench

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/etcd"
)

// The two arms of the etcd overhead cells.
//
// The raw arm is go.etcd.io/etcd/client/v3 driven directly, which is the client
// this driver adapts and the only one there is for this backend. The adapter arm
// is the driver over a client this file built, through the constructor it offers
// for a client the caller owns, so that the store is measured over the same
// client it is measured against. Section 8 asks for exactly that pairing, and
// one function builds both arms' clients so that a change to any of it is a
// change to both: the dial options, the bounds and the logger the adapter is
// measured over are the ones it is measured against, and a configuration that
// moved on one arm and not the other would be an overhead that is partly the
// difference between two clients.
//
// What the shape counts at the seam, and where each figure comes from.
//
// The request and round trip counts are taken at the transport rather than at
// the call, which is the one place this suite departs from the Redis and
// memcached arms and the reason it can assert anything at all here. A store
// surface call is not a request: the batched read of criterion 42 is one
// call and is as many transactions as the chunking makes, so a handle that
// counted one request where the caller called once would report the same figure
// however the store had been configured, and the comparison between the two arms
// would pass whatever either of them did. A statistics handler counts where the
// remote procedure calls begin, and the handle that made them is found through
// the context the call carried, so each figure is still attributed to the
// goroutine that asked for the work. That is the seam driver/etcd's own
// connection counter names when it says the request count is the benchmark's to
// take at its own interceptor.
//
// The connection count is the client's and is counted where the transport opens
// one, for the reason the other drivers' arms give: a pool is a property of a
// client, and an arm that answered with a literal would satisfy the comparison
// between the two arms by construction rather than by counting anything. It is a
// total since the arm was opened, including what the preparation dialled, which
// is what the shape asks of a transport.
//
// The byte count is a model and the cells say so. Both arms speak one protocol,
// which is the condition section 8 puts on comparing the bytes, but what an
// etcd reply carries beside the value is the key's modification revision, as a
// variable-width integer, and two arms that wrote the same keys at different
// moments are answered with different revisions. A figure counted off the
// sockets is therefore not an agreement between two arms even when they held one
// conversation. So a message is charged its framing, its key and its value, the
// same way on both arms and once for every call the transport actually made, and
// the cell asserts nothing about the column.

// armFraming is what one message is charged for the framing around its key and
// its value, in bytes.
//
// It is the figure the memcached arms and the apparatus's own stand-in charge,
// kept the same on purpose: a driver's row and the apparatus's row are then
// reading one model, and a difference between them is the work rather than the
// accounting.
const armFraming = 16

// benchTimeout is the per-operation bound both arms are opened with.
//
// It is generous, because a deadline that expired under a campaign's own load
// would be a failed row rather than a measurement, and because what is being
// measured is the time an operation takes rather than the time a bound allows.
const benchTimeout = 5 * time.Second

// benchPrefix is the keyspace both arms of every cell work in.
//
// A prefix rather than the root of the cluster, because a cell writes a thousand
// keys and deletes none of them, and a benchmark that scattered those over the
// keyspace of whatever else is in the cluster would be leaving its population
// where another test enumerates. The raw arm concatenates it exactly as the
// driver does, so that both arms name one key.
const benchPrefix = "iqkvs-bench/etcd-overhead/"

// benchName is what the adapter arm's store calls itself.
//
// It is the suite rather than the driver, since the driver is in the row's name
// already, and these cells implement no identifier to be named after.
const benchName = "etcdoverhead"

// tallyKey is the context key the handle's counter travels under.
//
// A type of its own, unexported and empty, because a context value keyed by
// anything a second package could produce is a value a second package can
// overwrite.
type tallyKey struct{}

// rpcTally is what one handle has counted at the transport.
//
// The counters are atomic although the tally belongs to one handle, and the
// reason is what a store may do inside one call: the concurrent form of decision
// point criterion 42 issues the reads of one batch from several goroutines, and the
// pipelined cell's raw arm does the same by construction. What section 9
// forbids is a counter shared between the cell's goroutines, which this is not:
// one of these belongs to one of the shape's handles, and nothing outside that
// handle's own fan-out ever writes to it.
type rpcTally struct {
	requests atomic.Uint64
}

// seam is the statistics handler every client of this suite is built with, and
// it is where three of the four figures of section 10 come from.
//
// It counts connections for the client as a whole, because a connection belongs
// to the pool rather than to any one caller, and requests for whichever handle's
// tally the call's context carries, because a request belongs to the operation
// that made it. A call made with no tally in its context, which is what the
// store's own health check at open is, is counted by nothing: the figures a cell
// compares are the ones its handles took, and the handles are taken after the
// preparation.
type seam struct {
	// conns is how many connections the transport has opened since the arm was
	// opened. It is atomic because the transport dials from whichever goroutine
	// needed one, and it is never decremented: the shape asks a transport how
	// many it has opened since the arm was opened rather than how many are open
	// now.
	conns atomic.Uint64
}

// TagConn is part of the statistics interface and tags nothing.
func (s *seam) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

// HandleConn counts a connection the transport opened.
func (s *seam) HandleConn(_ context.Context, cs stats.ConnStats) {
	if _, ok := cs.(*stats.ConnBegin); ok {
		s.conns.Add(1)
	}
}

// TagRPC is part of the same interface and carries the call's context through to
// [seam.HandleRPC], which is how a request finds the handle that made it.
func (s *seam) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

// HandleRPC counts one request against the handle whose tally the call carried.
func (s *seam) HandleRPC(ctx context.Context, rs stats.RPCStats) {
	if _, ok := rs.(*stats.Begin); !ok {
		return
	}
	if tally, ok := ctx.Value(tallyKey{}).(*rpcTally); ok {
		tally.requests.Add(1)
	}
}

// transport is what the client this seam was given can say about its sockets.
//
// The byte figure is left at zero, because this suite charges its bytes to a
// model through the handles instead, for the reason the head of this file gives.
func (s *seam) transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: s.conns.Load()}
}

// newEtcdClient builds the client both arms of a cell use, over every endpoint
// the cell's topology is made of.
//
// Everything it sets is what driver/etcd sets when it builds its own, and for
// the driver's own reasons: a no-op logger, because the client library writes to
// standard error when it is given none and nothing in a benchmark should; and a
// dial timeout, so that a server that is not there refuses the arm rather than
// failing in the middle of a timed region. What it does not set is the send
// limit the driver derives from its configuration, because a borrowed client is
// dialled before the driver sees it, which is the whole reason both arms can be
// built here.
//
// The one call before the cell starts is what turns an absent server into a
// refused arm. The client dials lazily, so an arm that opened without it would
// report no connection until its first operation and would put a dial inside the
// preparation of the population rather than before it.
func newEtcdClient(ctx context.Context, s *seam, addrs []string) (*clientv3.Client, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   addrs,
		DialTimeout: benchTimeout,
		Logger:      zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithStatsHandler(s)},
	})
	if err != nil {
		return nil, err
	}
	reach, cancel := context.WithTimeout(ctx, benchTimeout)
	defer cancel()
	if _, err := client.Get(reach, benchPrefix); err != nil {
		_ = client.Close()
		return nil, err
	}
	return client, nil
}

// rawArm is the client library, driven directly.
type rawArm struct {
	client *clientv3.Client
	seam   *seam
}

// newRawArm opens the client against the cluster the cell names.
func newRawArm(ctx context.Context, addrs []string) (harness.RemoteClient, error) {
	s := &seam{}
	client, err := newEtcdClient(ctx, s, addrs)
	if err != nil {
		return nil, err
	}
	return &rawArm{client: client, seam: s}, nil
}

// Conn returns the handle one goroutine of the cell uses.
func (a *rawArm) Conn() harness.RemoteConn {
	return &rawConn{client: a.client, tally: &rpcTally{}}
}

// Transport returns what this arm's client opened.
func (a *rawArm) Transport() harness.RemoteTransport { return a.seam.transport() }

// Close releases the client this arm opened.
func (a *rawArm) Close() error { return a.client.Close() }

// rawConn is one goroutine's handle on the client library.
//
// The counts are plain fields and are written without synchronisation, because
// one of these belongs to one goroutine of the cell and nothing else touches
// them. The tally behind them is the exception and says why it is one.
type rawConn struct {
	client *clientv3.Client
	tally  *rpcTally
	counts harness.RemoteCounts
}

// Get reads one key, as the driver's own read does: a range request over the
// prefixed key, at the consistency the cluster gives by default.
func (c *rawConn) Get(ctx context.Context, key string) (int, bool, error) {
	before := c.begin()
	resp, err := c.client.Get(c.attach(ctx), benchPrefix+key)
	if err != nil {
		c.charge(before, len(key), 0)
		return 0, false, err
	}
	if len(resp.Kvs) == 0 {
		c.charge(before, len(key), 0)
		return 0, false, nil
	}
	n := len(resp.Kvs[0].Value)
	c.charge(before, len(key), n)
	return n, true, nil
}

// Set writes one key, as the driver's own write does: a put with no lease, which
// is what a write with no expiry is on this backend.
func (c *rawConn) Set(ctx context.Context, key string, value []byte) error {
	before := c.begin()
	_, err := c.client.Put(c.attach(ctx), benchPrefix+key, string(value))
	c.charge(before, len(key), len(value))
	return err
}

// GetMany reads several keys in one request, as the driver's default batched
// read does: a transaction whose branch is one range request per key, which is
// what makes a batch of any size a single observation of the keyspace.
func (c *rawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	before := c.begin()
	ops := make([]clientv3.Op, len(keys))
	keyBytes := 0
	for i, key := range keys {
		ops[i] = clientv3.OpGet(benchPrefix + key)
		keyBytes += len(key)
	}
	resp, err := c.client.Txn(c.attach(ctx)).Then(ops...).Commit()
	if err != nil {
		c.charge(before, keyBytes, 0)
		return 0, 0, err
	}
	found, bytes := 0, 0
	for _, op := range resp.Responses {
		for _, kv := range op.GetResponseRange().GetKvs() {
			found++
			bytes += len(kv.Value)
		}
	}
	c.charge(before, keyBytes, bytes)
	return found, bytes, nil
}

// Pipeline reads several keys as several requests sent together.
//
// It is a different conversation from the batch on purpose, and the shape says
// so: the batch row is one transaction carrying every key and this row is one
// range request per key, all of them written to the connection before any reply
// is read. The transport multiplexes them over the one connection the client
// holds, which is what makes this a pipeline rather than several round trips,
// and it is why the wait below is counted once however many requests it covers.
// The request counts on the two rows are what say which is which.
func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	before := c.begin()
	ctx = c.attach(ctx)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		found    int
		bytes    int
		failed   error
		keyBytes int
	)
	for _, key := range keys {
		keyBytes += len(key)
		wg.Go(func() {
			resp, err := c.client.Get(ctx, benchPrefix+key)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if failed == nil {
					failed = err
				}
				return
			}
			for _, kv := range resp.Kvs {
				found++
				bytes += len(kv.Value)
			}
		})
	}
	wg.Wait()
	// One wait, whatever the transport carried: the requests went out together
	// and the goroutines were joined once, which is the round trip this row is
	// measuring.
	c.chargeWait(before, keyBytes, bytes)
	if failed != nil {
		return 0, 0, failed
	}
	return found, bytes, nil
}

// Counts returns what this handle counted at the seam.
func (c *rawConn) Counts() harness.RemoteCounts { return c.counts }

// attach puts this handle's tally in the context, which is how the statistics
// handler attributes a request to the goroutine that asked for it.
func (c *rawConn) attach(ctx context.Context) context.Context {
	return context.WithValue(ctx, tallyKey{}, c.tally)
}

// begin reads the tally before a call, so that what the call cost can be taken
// as the difference.
func (c *rawConn) begin() uint64 { return c.tally.requests.Load() }

// charge records what one call sent, where every request it made was waited for
// in turn.
func (c *rawConn) charge(before uint64, keyBytes, valueBytes int) {
	c.count(before, keyBytes, valueBytes, false)
}

// chargeWait records what one call sent, where its requests went out together
// and were waited for once.
func (c *rawConn) chargeWait(before uint64, keyBytes, valueBytes int) {
	c.count(before, keyBytes, valueBytes, true)
}

// count is the accounting both charges share.
//
// The requests are the transport's own count of what this call made, which is
// one for an ordinary operation and one per chunk for a call the store divided.
// The round trips follow them unless the call issued its requests together, in
// which case there was one wait. The bytes are the model: one message's framing
// for every request the transport made, and the keys and the values that call
// carried once each.
func (c *rawConn) count(before uint64, keyBytes, valueBytes int, overlapped bool) {
	requests := c.tally.requests.Load() - before
	c.counts.Requests += requests
	switch {
	case overlapped:
		c.counts.RoundTrips++
	default:
		c.counts.RoundTrips += requests
	}
	c.counts.WireBytes += requests*2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

// adapterArm is the driver, opened over the client its cell's raw arm is built
// from.
//
// It holds the portable store rather than the driver's own type, because that is
// the surface the comparison is about: what a caller pays for reaching a client
// library through this repository's model. It holds the client as well, because
// a store over a borrowed client releases nothing when it is closed and this arm
// opened it.
type adapterArm struct {
	store  iqkvs.ManagedStore
	seam   *seam
	client *clientv3.Client
}

// newAdapterArm opens the driver over a client of its own.
func newAdapterArm(ctx context.Context, addrs []string) (harness.RemoteClient, error) {
	return newAdapterArmChunkedAt(ctx, addrs, 0)
}

// newAdapterArmChunkedAt is [newAdapterArm] with a stated limit on how many
// range requests one transaction carries, zero leaving the driver's own.
//
// The limit is a parameter because it is the one thing in this driver's borrowed
// configuration that changes the conversation with the cluster without changing
// a single answer the caller gets back: a batch of ten keys read as two
// transactions of five is the same work, the same values and a second round
// trip. That is exactly the divergence the cell's assertion exists to catch, so a
// knob a test can turn is how the assertion is shown to fail rather than only
// shown to pass. Every cell of the sweep leaves it at zero.
func newAdapterArmChunkedAt(ctx context.Context, addrs []string, maxTxnOps int) (harness.RemoteClient, error) {
	s := &seam{}
	client, err := newEtcdClient(ctx, s, addrs)
	if err != nil {
		return nil, err
	}
	store, err := etcd.New(ctx, client, etcd.Config{
		Prefix:    benchPrefix,
		Name:      benchName,
		MaxTxnOps: maxTxnOps,
	})
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return &adapterArm{store: store, seam: s, client: client}, nil
}

// Conn returns the handle one goroutine of the cell uses.
//
// The store is safe for several goroutines and issues its requests through the
// client's own connection, so a handle is a counter rather than a connection of
// its own. What it counts is what this goroutine asked the store for and what the
// transport made of it; the connection count is the client's and comes from
// [adapterArm.Transport].
func (a *adapterArm) Conn() harness.RemoteConn {
	return &adapterConn{store: a.store, tally: &rpcTally{}}
}

// Transport returns what this arm's client opened.
func (a *adapterArm) Transport() harness.RemoteTransport { return a.seam.transport() }

// Close closes the store and then the client it borrowed.
//
// The order matters and the second half is this arm's own work: a store over a
// borrowed client releases nothing of the caller's, which is the contract this
// driver publishes, so an arm that closed only the store would leave a
// connection open for every cell of the sweep.
func (a *adapterArm) Close() error {
	if err := a.store.Close(); err != nil {
		return err
	}
	return a.client.Close()
}

// adapterConn is one goroutine's handle on the store.
type adapterConn struct {
	store  iqkvs.ManagedStore
	tally  *rpcTally
	counts harness.RemoteCounts
	dst    []iqkvs.GetResult
}

// Get reads one key.
func (c *adapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	before := c.begin()
	value, found, err := c.store.Get(c.attach(ctx), key)
	c.charge(before, len(key), len(value))
	return len(value), found, err
}

// Set writes one key.
func (c *adapterConn) Set(ctx context.Context, key string, value []byte) error {
	before := c.begin()
	err := c.store.Set(c.attach(ctx), key, value)
	c.charge(before, len(key), len(value))
	return err
}

// GetMany reads several keys through the portable batch.
//
// What that becomes on the wire is the driver's: the form criterion 42
// leaves in force is a transaction of range requests, chunked at the cluster's
// own transaction limit. However many it makes, this handle counts what the
// transport made rather than the one call the caller made, which is what lets the
// cell hold the two arms to the same conversation.
func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	reader, ok := c.store.(iqkvs.BatchReader)
	if !ok {
		return 0, 0, errNoBatch
	}
	before := c.begin()
	keyBytes := 0
	for _, key := range keys {
		keyBytes += len(key)
	}
	out, err := reader.GetMany(c.attach(ctx), keys, c.dst[:0])
	if err != nil {
		c.charge(before, keyBytes, 0)
		return 0, 0, err
	}
	// The buffer is kept for the next call, which is what dst is for: a batch
	// that allocated a result slice per iteration would be measuring this
	// benchmark's own allocation rather than the store's.
	c.dst = out
	found, bytes := 0, 0
	for _, result := range out {
		if result.Err != nil {
			c.charge(before, keyBytes, bytes)
			return 0, 0, result.Err
		}
		if !result.Found {
			continue
		}
		found++
		bytes += len(result.Value)
	}
	c.charge(before, keyBytes, bytes)
	return found, bytes, nil
}

// Pipeline reads several keys through the surface a caller of this library
// actually has, which is the batch.
//
// The raw arm of the same cell issues one range request per key instead, and the
// two request counts are what say so. That difference is the cell rather than a
// defect in it: what a caller of the portable model can ask for is a batch, and
// what the client underneath can do is send several requests together, and the
// row exists to price the gap.
func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// Counts returns what this handle counted at the seam.
func (c *adapterConn) Counts() harness.RemoteCounts { return c.counts }

// attach puts this handle's tally in the context the store is called with, which
// is how a request the driver made is attributed to the goroutine that asked for
// it. The driver passes the caller's context to the client library unchanged,
// which is what makes this possible at all.
func (c *adapterConn) attach(ctx context.Context) context.Context {
	return context.WithValue(ctx, tallyKey{}, c.tally)
}

// begin reads the tally before a call, so that what the call cost can be taken
// as the difference.
func (c *adapterConn) begin() uint64 { return c.tally.requests.Load() }

// charge records what one call sent, on the same model and the same arithmetic
// the raw arm uses.
func (c *adapterConn) charge(before uint64, keyBytes, valueBytes int) {
	requests := c.tally.requests.Load() - before
	c.counts.Requests += requests
	c.counts.RoundTrips += requests
	c.counts.WireBytes += requests*2*armFraming + uint64(keyBytes) + uint64(valueBytes)
}

// errNoBatch reports a store that does not implement the portable batch, which
// this driver is not and which would make the batch rows measure a loop over
// single reads.
var errNoBatch = errors.New("etcdbench: the store has no batch, so a batch row would be measuring a loop over single reads")

// armCache holds the clients the overhead family's cells run on, so that a
// client is opened once for the cells that share it rather than once for every
// call the framework makes.
//
// The reason is the machine rather than the clock. The framework calls a leaf
// once at an iteration count of one, again for every step of the ramp a cell
// that fans out counts its iterations with, and again for every repeat, and the
// shape opens both arms of every cell. A family that opened a client per call
// asks the machine for a socket on every one of those calls, and the socket it
// gives back is an ephemeral port the kernel holds for as long as its recycling
// delay. This client holds a smaller pool than a pooling Redis client does, so
// this suite has not walked the range the way the memcached suite once did;
// what it does pay per call is a dial, a handshake and the health check the
// client is opened with, on a backend where every one of those is a round trip
// to a member that commits before it answers.
//
// What it keeps is one deployment's two arms. The sweep runs a topology's cells
// together, so the clients of the topology it has left are released when it
// reaches the next, which costs nothing because everything opened on the old one
// has been measured.
//
// Nothing here is locked and nothing needs to be. The framework runs one
// benchmark at a time, and every call into this is made from a cell's
// preparation.
type armCache struct {
	// endpoints is which deployment the two arms below were built for, and is
	// empty while the cache holds nothing.
	//
	// It is the addresses joined rather than the topology a row is named for,
	// because the addresses are what the constructors take: two cells reaching
	// one deployment may share a client and two cells reaching two deployments
	// may not, whatever either row is called. It is a string rather than the
	// slice so that two deployments can be compared with one comparison.
	endpoints string
	// raw is the client library driven directly, and adapter is the store over
	// a client of the same library in the same configuration.
	raw     *keptArm
	adapter *keptArm
}

// newArmCache returns the cache one run of the overhead family opens its
// clients through.
func newArmCache() *armCache { return &armCache{} }

// rawClient returns the client library a cell of this deployment is measured
// against, opening it the first time a cell of the deployment asks.
func (c *armCache) rawClient(ctx context.Context, addrs []string) (harness.RemoteClient, error) {
	if err := c.reach(addrs); err != nil {
		return nil, err
	}
	if c.raw != nil {
		return c.raw, nil
	}
	arm, err := newRawArm(ctx, addrs)
	if err != nil {
		return nil, err
	}
	c.raw = &keptArm{client: arm}
	return c.raw, nil
}

// store returns the adapter a cell of this deployment is measured on, opening
// it the first time a cell of the deployment asks.
func (c *armCache) store(ctx context.Context, addrs []string) (harness.RemoteClient, error) {
	if err := c.reach(addrs); err != nil {
		return nil, err
	}
	if c.adapter != nil {
		return c.adapter, nil
	}
	arm, err := newAdapterArm(ctx, addrs)
	if err != nil {
		return nil, err
	}
	c.adapter = &keptArm{client: arm}
	return c.adapter, nil
}

// reach releases the clients of the deployment the sweep has left, so that the
// family holds one topology's clients rather than both.
func (c *armCache) reach(addrs []string) error {
	endpoints := strings.Join(addrs, ",")
	if endpoints == c.endpoints {
		return nil
	}
	err := c.close()
	c.endpoints = endpoints
	return err
}

// close releases every client the family is holding.
//
// It is what the family calls when it ends and what [armCache.reach] calls when
// the sweep leaves a deployment, because the two want the same thing: the
// sockets go back to the machine and the members stop holding them.
func (c *armCache) close() error {
	var err error
	for _, arm := range []**keptArm{&c.raw, &c.adapter} {
		if *arm == nil {
			continue
		}
		err = errors.Join(err, (*arm).release())
		*arm = nil
	}
	return err
}

// keptArm is one of the family's clients, as the cell it is handed to sees it.
//
// The shape closes the arm it was given when its call ends, which is right for
// a client that call opened and wrong for one every cell of a topology is
// measured on. So a cell's own close answers that there was nothing to release,
// and [armCache.close] releases the client when the family leaves the
// deployment.
type keptArm struct {
	// client is the arm the family opened, which every cell of the deployment
	// takes its handles and its transport readings from.
	client harness.RemoteClient
}

// Conn returns the handle one goroutine of the cell uses, which is one the arm
// makes fresh.
//
// Three of the four figures of section 10 are counted in a handle here, two of
// them against a tally the handle owns and the transport writes into, and a cell
// takes its own handles, so nothing a previous cell of the topology did is in
// them. What the shape then subtracts is what the preparation put in them, which
// is the same subtraction over a kept client as over one this cell opened.
func (a *keptArm) Conn() harness.RemoteConn { return a.client.Conn() }

// Transport returns what the kept client opened.
//
// The connection count is a total taken where the transport dials, so a kept
// client reports what it has dialled since the family opened it rather than
// what this cell caused. The shape does not prove otherwise, and it is worth
// being exact about what it does prove, because this comment said the stronger
// thing first: it reads the count at the start of a cell and takes that as the
// cell's baseline, requires it to stop moving across its warming rounds, and
// refuses the arm if it moves again between the reading it takes into the timed
// region and the reading after the loop. Nothing looks at the interval between
// one cell's last reading and the next cell's first.
//
// That is why this suite's seam sets ConnectionsMayDiffer, and the two reasons
// compound: this client's count at construction is not deterministic, so a
// family's draw is published by every cell of the family. The byte figure is
// left at zero by the same seam whatever the client's age, for the reason the
// head of this file gives.
func (a *keptArm) Transport() harness.RemoteTransport { return a.client.Transport() }

// Close releases nothing, for the reason [keptArm] gives.
func (a *keptArm) Close() error { return nil }

// release closes the client whatever the cell that was handed it did.
func (a *keptArm) release() error { return a.client.Close() }

// benchArms returns the cache a test opens its arms through, released when the
// test ends.
//
// A test that opened an arm through the fixture and closed it would leave the
// client open, because a cell's close releases nothing; the family's does, and
// this is where a test joins the family.
func benchArms(tb testing.TB) *armCache {
	tb.Helper()
	arms := newArmCache()
	tb.Cleanup(func() {
		if err := arms.close(); err != nil {
			tb.Errorf("releasing the family's clients: %v", err)
		}
	})
	return arms
}
