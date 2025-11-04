package memcachedbench

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/memcached"
)

// The two arms of B-MC-01, which is the raw-client-versus-adapter comparison
// section 32 and the driver report's eleventh item ask of this driver.
//
// The raw arm is github.com/bradfitz/gomemcache driven directly, because it is
// the only maintained memcached client there is: the other three variants of
// Config.Protocol are this repository's own code, so a "raw" arm for them would
// be this driver measured against itself. The adapter arm is one value of
// Config.Protocol reached through the portable store surface, and the sweep
// runs it once per variant, which is the comparison criterion 35 turns
// on and the reason this driver's suite is four times the size of a driver with
// one protocol.
//
// What the shape counts at the seam, and where each figure comes from. The
// request and round trip counts are this code's own: an arm charges one request
// and one wait at the call site of each portable operation. Neither is learned
// from the client, and the round trip count is the one where that matters,
// because it is the one the cell would otherwise assert the two arms agree
// about. Two arms charging one wait for one operation report one wait for one
// operation whatever either of them put on the connection, so the fixture
// declares the figure unobserved, the cell asserts nothing about it and the
// column is printed under a name beginning model-. The meta variant is the
// plainest case of the gap: its batch pipelines one quiet command per key and
// ends the group with a no-op, and this handle charges it one wait. The
// connection count is the client's, taken from the dialler the maintained
// client is given rather than assumed, so that the figure the cell compares
// between the two arms is one somebody counted.
//
// Two things about this driver are not what the Redis suite's arms have, and
// both are stated rather than papered over. The byte count is a model here: a
// message is charged its framing, its key and its value, the same way on both
// arms, so the column moves with the work rather than with the protocol. The
// cell is told so and asserts nothing about it, which is also what section 8
// asks for on this backend for a second reason: a meta or binary adapter
// measured against a client speaking the classic text protocol is two wire
// formats, and two protocols differ in bytes for reasons that are not overhead.
// That difference is what criterion 35 is decided from and it is a
// column a reader compares rather than a figure a gate holds two arms to.
//
// The other is the connection count of the three protocols this driver
// implements itself. They dial through the driver's own dialler, which no
// configuration field or option reaches, so this package cannot count their
// dials at a seam of its own and the driver has to say. It does:
// memcached.Store.OperationDials is how many connections a store has opened
// for the operations its callers issue, which is a total counted at the dial
// and is therefore the same kind of figure as the raw arm's, and it leaves out
// the connection the two protocols that cannot read a remaining expiry keep
// for their diagnostics, which is opened once and which no operation of the
// cell goes over. Those arms report it, the shape's own check that every
// figure was counted passes, and a cell on any of the four columns is held to
// the connections both of its arms ran on. What a store cannot say is the
// count of a client somebody lent it, and an arm that met one would report
// nothing rather than a figure nobody counted.
//
// Every arm keeps one idle connection for every goroutine its cell runs, and
// opens them before the cell is timed. Both of those are about the same
// property of a pooling client: it dials when a caller finds the free list
// empty, and it closes what a caller returns once the list is full. An arm
// whose pool is narrower than its cell therefore closes a connection whenever
// one goroutine finishes while the list is full and dials whenever the next
// finds it empty, so its dialling rises with the width of the cell instead of
// stopping at the width of the pool; and because this driver's handle
// accessor opens nothing, every one of those dials lands inside the timed
// region and the sockets they leave occupy the machine's ephemeral ports for
// as long as the kernel holds a closed one. A pool as wide as the cell and
// opened in the preparation closes nothing and dials nothing once the loop
// starts, so the row is about the store under contention rather than about
// establishing connections. What the suite then costs the machine is a pool
// per preparation rather than a socket per run of operations, which is still
// one pool for every call the framework makes of every cell, and [armCache] is
// where that is brought down again to one for the cells that share it.

// armFraming is what one message is charged for the framing around its key and
// its value, in bytes.
//
// It is the figure the stand-in of the same shape charges, kept the same on
// purpose: a driver's row and the apparatus's row are then reading the same
// model, and a difference between them is the work rather than the accounting.
const armFraming = 16

// benchTimeout is the per-operation bound both arms are opened with.
//
// It is generous, because a deadline that expired under a campaign's own load
// would be a failed row rather than a measurement, and because what is being
// measured is the time an operation takes rather than the time a bound allows.
const benchTimeout = 5 * time.Second

// armWarmBudget is how long an arm may spend opening its pool before the cell
// it belongs to is timed.
//
// It is a bound rather than a target. The warm-up dials one connection per
// goroutine over a loopback and stops as soon as it has them, so what it
// ordinarily costs is a small part of a preparation the setup guard already
// holds; what this decides is how long an arm waits before it says it could
// not open the pool its cell needs. An arm that waited until the setup guard
// fired would report the budget instead of the pool, and the reason a cell
// failed would be the wrong one.
const armWarmBudget = 200 * time.Millisecond

// armWarmPoll is how often the warm-up asks how many connections the arm has
// opened.
//
// Neither client announces a dial, so the warm-up asks rather than waits. It
// is short enough that the pool is declared ready as soon as it is wide
// enough, and long enough that the goroutines doing the dialling have the
// processors rather than this loop.
const armWarmPoll = 100 * time.Microsecond

// armWarmKey is the key the warm-up reads.
//
// It is read and never written, and it is neither in the shape's keyspace nor
// among the keys its witness asks about, so warming a pool leaves the server
// exactly as it found it. Whether the key is there does not matter: what opens
// a connection is asking at all.
const armWarmKey = "B-MC-01-warm"

// seamDialer is the dialler the maintained client is given, and it is where the
// connection count of section 10 is counted.
//
// A client pools its connections behind an API that says nothing about them, so
// an arm reporting a count of its own would be reporting a literal, and a
// literal is a figure that makes the comparison between the two arms pass
// whatever either of them did. This counts where the client dials, which is not
// on the path the cell measures.
//
// It is also the barrier the warm-up opens the pool through. A client dials
// only when a caller finds its free list empty, so warm-up calls that were
// allowed to finish one at a time would hand the same connection back to the
// next caller and leave the pool one connection wide however many goroutines
// asked. Holding each dial until the cell's width of connections exists means
// every warm-up call finds the list empty, and what comes out is one
// connection per goroutine.
//
// Nothing is held outside the warm-up. The barrier is raised for it and
// lowered afterwards, because a client that dials on its own account, as the
// store's health check does over a borrowed one, would otherwise wait at it
// for a width of connections that nothing was opening.
type seamDialer struct {
	// conns is how many connections the client has opened through this
	// dialler. It is atomic because a pooling client dials from whichever
	// goroutine is asking.
	conns atomic.Uint64
	// net is the dialler underneath, holding the bound the client would
	// otherwise apply itself.
	net net.Dialer
	// width is how many connections the client is held at the barrier for,
	// which is the number of goroutines the cell runs.
	width int

	// mu guards the two fields below, which are the barrier itself.
	mu sync.Mutex
	// holding records that dials are being held, which is true only while the
	// warm-up runs.
	holding bool
	// gate is closed when the barrier is lowered, which is how the dials
	// waiting at it are let go together.
	gate chan struct{}
}

// newSeamDialer returns a dialler bounded the way every arm of this suite is.
func newSeamDialer(width int) *seamDialer {
	return &seamDialer{net: net.Dialer{Timeout: benchTimeout}, width: width}
}

// holdDials raises the barrier, which is what the warm-up does before it opens
// a pool and undoes when it is finished.
func (d *seamDialer) holdDials() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.holding = true
	d.gate = make(chan struct{})
}

// dial opens one connection and counts it.
func (d *seamDialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	c, err := d.net.DialContext(ctx, network, address)
	if err != nil {
		// A dial that failed is a connection the barrier will never see, and
		// the calls waiting there would wait out the warm-up's budget for it
		// rather than report the failure their caller has to act on.
		d.release()
		return nil, err
	}
	d.conns.Add(1)
	d.hold(ctx)
	return c, nil
}

// hold keeps one dial at the barrier until the client has dialled the width the
// cell runs, and opens the barrier for everybody when it has.
//
// The count it reads is the client's total rather than how many calls are
// waiting here, because a client that dialled for its own health check before
// the warm-up began has a connection the warm-up will not dial again, and a
// barrier counting only what waits at it would wait for one that never comes.
func (d *seamDialer) hold(ctx context.Context) {
	d.mu.Lock()
	if !d.holding {
		d.mu.Unlock()
		return
	}
	gate, enough := d.gate, d.conns.Load() >= uint64(d.width)
	d.mu.Unlock()
	if enough {
		d.release()
		return
	}
	select {
	case <-gate:
	case <-ctx.Done():
	}
}

// release lowers the barrier and lets go whatever is waiting at it.
func (d *seamDialer) release() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.holding {
		return
	}
	d.holding = false
	close(d.gate)
}

// held is how many connections the client has dialled through this dialler.
func (d *seamDialer) held() int { return int(d.conns.Load()) }

// transport is what the client this dialler built can say about its sockets.
//
// The byte figure is left at zero, because this suite charges its bytes to a
// model through the handles instead, for the reason the head of this file
// gives.
func (d *seamDialer) transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: d.conns.Load()}
}

// newMaintainedClient builds the maintained client the way both arms of an
// adapter-protocol cell use it, counting what it dials and keeping one idle
// connection for every goroutine of the cell.
//
// It does not ping. The warm-up is what turns a server that is not there into
// a refusal of the arm inside the preparation, and it does so over the same
// path the cell uses; a ping beside it would be a connection the barrier has
// to account for and would tell the caller nothing the first warm-up call does
// not.
func newMaintainedClient(addr string, seam *seamDialer, width int) *memcache.Client {
	client := memcache.New(addr)
	client.Timeout = benchTimeout
	client.MaxIdleConns = width
	client.DialContext = seam.dial
	return client
}

// warmPool opens one connection per goroutine the cell will run, before the
// cell is timed.
//
// The shape takes one handle per goroutine ahead of the loop so that no dial
// lands in the middle of a measured operation, and says so. On this backend a
// handle is a counter over a pool and opens nothing, so the arm is what has to
// open the pool, and this is where it does it. It is also this suite's
// liveness check: a server that is not there fails the first call here, which
// is a refusal of the arm inside the preparation rather than a failure in the
// middle of a timed region.
//
// As many goroutines as the cell runs work the client until it holds a
// connection for each of them, because a pool is what decides how many it
// opens: a caller takes an idle connection where there is one, so the only
// thing that makes a client open another is another caller holding the first.
// They stop as soon as the count is reached, and the count is the client's own
// rather than this package's arithmetic.
func warmPool(ctx context.Context, width int, op func(context.Context) error, held func() int) error {
	ctx, cancel := context.WithTimeout(ctx, armWarmBudget)
	defer cancel()

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	stop := make(chan struct{})
	failed := func() error {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
	for range width {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := op(ctx); err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
					return
				}
			}
		})
	}
	for held() < width && failed() == nil && ctx.Err() == nil {
		time.Sleep(armWarmPoll)
	}
	close(stop)
	wg.Wait()
	if err := failed(); err != nil {
		return fmt.Errorf("opening the pool: %w", err)
	}
	if n := held(); n < width {
		return fmt.Errorf("the arm holds %d connections for a cell that runs %d goroutines, so the cell would "+
			"have dialled the rest inside its timed region", n, width)
	}
	return nil
}

// warmClient opens the pool of a client this suite gave a dialler to, holding
// that client's dials at the barrier for as long as the warm-up runs.
func warmClient(ctx context.Context, seam *seamDialer, width int, op func(context.Context) error) error {
	seam.holdDials()
	defer seam.release()
	return warmPool(ctx, width, op, seam.held)
}

// rawArm is the maintained client, opened once for the cells that share it.
type rawArm struct {
	client *memcache.Client
	seam   *seamDialer
	tails  *tailSet
	// kept says the client belongs to the cache the family opened it through
	// rather than to the cell that was handed it, so that the cell's own close
	// releases nothing. See [armCache].
	kept bool
}

// newRawArm opens the maintained client against the server the cell names, with
// a pool as wide as the cell and open before it is timed.
func newRawArm(ctx context.Context, addr string, width int, tails *tailSet) (*rawArm, error) {
	seam := newSeamDialer(width)
	client := newMaintainedClient(addr, seam, width)
	warm := func(context.Context) error {
		_, err := client.Get(armWarmKey)
		if errors.Is(err, memcache.ErrCacheMiss) {
			// A key that is not there is an answer from the server over a
			// connection the client has opened, which is what the warm-up is
			// asking for.
			return nil
		}
		return err
	}
	if err := warmClient(ctx, seam, width, warm); err != nil {
		_ = client.Close()
		return nil, err
	}
	return &rawArm{client: client, seam: seam, tails: tails}, nil
}

// Transport returns what this arm's client opened.
func (a *rawArm) Transport() harness.RemoteTransport { return a.seam.transport() }

// held is how many connections this arm's client has opened, for a check that
// needs a count rather than a comparison between two arms.
func (a *rawArm) held() int { return a.seam.held() }

// Conn returns the handle one goroutine of the cell uses.
//
// It counts no connection of its own: a connection is the client's to count and
// this arm asks it through [rawArm.Transport].
func (a *rawArm) Conn() harness.RemoteConn {
	return &rawConn{client: a.client, tail: a.tails.next()}
}

// Close releases the client this arm opened, unless the family is keeping it.
//
// The shape closes the arm it was given when its call ends, which is right for
// a client that call opened and wrong for one every cell of a column measures.
// An arm the cache owns therefore answers that there was nothing to release,
// and [armCache.close] releases it when the family ends.
func (a *rawArm) Close() error {
	if a.kept {
		return nil
	}
	return a.release()
}

// release closes the client whatever the family is doing with the arm.
func (a *rawArm) release() error { return a.client.Close() }

// rawConn is one goroutine's handle on the maintained client.
//
// The counters are plain fields and are written without synchronisation,
// because one of these belongs to one goroutine and nothing else touches it,
// which is the rule the shape states about a counter on a measured path.
type rawConn struct {
	client *memcache.Client
	counts harness.RemoteCounts
	tail   *harness.ExpiryLatencies
}

// charge records one message carrying this key and this many bytes of value.
func (c *rawConn) charge(key string, value int) {
	c.counts.WireBytes += uint64(2*armFraming + len(key) + value)
}

// Get reads one key.
//
// The client takes no context: its methods have no ctx parameter, so what
// bounds a call is the timeout the arm was opened with. That is a property of
// somebody else's API rather than a choice here, and it is the same property
// the driver's adapter variant publishes in its descriptor notes.
func (c *rawConn) Get(_ context.Context, key string) (int, bool, error) {
	start := time.Now()
	item, err := c.client.Get(key)
	c.sample(start)
	c.counts.Requests++
	c.counts.RoundTrips++
	if errors.Is(err, memcache.ErrCacheMiss) {
		c.charge(key, 0)
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	c.charge(key, len(item.Value))
	return len(item.Value), true, nil
}

// Set writes one key.
func (c *rawConn) Set(_ context.Context, key string, value []byte) error {
	start := time.Now()
	err := c.client.Set(&memcache.Item{Key: key, Value: value})
	c.sample(start)
	c.counts.Requests++
	c.counts.RoundTrips++
	c.charge(key, len(value))
	return err
}

// GetMany reads several keys in one request.
func (c *rawConn) GetMany(_ context.Context, keys []string) (int, int, error) {
	start := time.Now()
	items, err := c.client.GetMulti(keys)
	c.sample(start)
	c.counts.Requests++
	c.counts.RoundTrips++
	if err != nil {
		return 0, 0, err
	}
	found, bytes := 0, 0
	for _, key := range keys {
		item, ok := items[key]
		if !ok {
			c.charge(key, 0)
			continue
		}
		found++
		bytes += len(item.Value)
		c.charge(key, len(item.Value))
	}
	return found, bytes, nil
}

// Pipeline reads several keys as one request as well.
//
// The maintained client has no pipeline. GetMulti is what a caller of it has
// instead, so this row and the batch row at the same depth measure the same
// call on this arm, and the request counts on the two rows are what say so. The
// pair is still worth running, because the adapter arm's pipelined variants do
// something different with it and the difference is the whole point of the
// cell.
func (c *rawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// Counts returns what this handle counted at the seam.
func (c *rawConn) Counts() harness.RemoteCounts { return c.counts }

// sample records how long one operation took, where the cell asked for a tail.
func (c *rawConn) sample(start time.Time) {
	if c.tail != nil {
		c.tail.Add(int64(time.Since(start)))
	}
}

// adapterArm is the driver, opened on one value of Config.Protocol.
type adapterArm struct {
	store memcached.Store
	// seam counts the connections of the one protocol whose client this suite
	// builds, and is nil for the three the driver dials itself.
	seam *seamDialer
	// client releases the client this arm lent the store, and is nil where the
	// store opened its own.
	client func() error
	tails  *tailSet
	// kept says the store belongs to the cache the family opened it through,
	// for the reason [rawArm] gives beside the same field.
	kept bool
}

// newAdapterArm opens a store on one protocol against the server the cell
// names, with a pool as wide as the cell and open before it is timed.
//
// The adapter protocol is opened over a client this suite built, through the
// constructor the driver offers for a client the caller owns, so that the store
// is measured over the same client its raw arm is measured against and both
// count what they dial. The other three protocols are the driver's own wire
// implementations, there is no client to lend them and no hook their dialler
// takes, so they are opened the way a caller opens them and the store is asked
// how many connections its operations opened.
//
// The pool the warm-up opens is watched at whichever seam the protocol has,
// and the two seams count the same thing. Over a borrowed client it is the
// dialler this package gave the client; over the driver's own transports it is
// the store's own count of what it dialled for its operations. Both are totals
// taken where a connection is established, so an arm that opened one for every
// goroutine of its cell reads as the cell's width on either.
func newAdapterArm(ctx context.Context, addr string, protocol memcached.Protocol, width int, tails *tailSet) (*adapterArm, error) {
	cfg := memcached.Config{
		Addrs:        []string{addr},
		Protocol:     protocol,
		Timeout:      benchTimeout,
		MaxIdleConns: width,
		Name:         "B-MC-01",
	}
	if protocol == memcached.ProtocolAdapter {
		seam := newSeamDialer(width)
		client := newMaintainedClient(addr, seam, width)
		store, err := memcached.New(ctx, client, cfg)
		if err != nil {
			_ = client.Close()
			return nil, err
		}
		arm := &adapterArm{store: store, seam: seam, client: client.Close, tails: tails}
		if err := warmClient(ctx, seam, width, arm.read); err != nil {
			return nil, errors.Join(err, arm.Close())
		}
		return arm, nil
	}
	store, err := memcached.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	arm := &adapterArm{store: store, tails: tails}
	if err := warmPool(ctx, width, arm.read, arm.held); err != nil {
		return nil, errors.Join(err, arm.Close())
	}
	return arm, nil
}

// read is the operation the warm-up opens this arm's pool with.
//
// It goes through the store rather than through whatever is underneath it, so
// that the connections it opens are the ones the cell's operations will take.
func (a *adapterArm) read(ctx context.Context) error {
	_, _, err := a.store.Get(ctx, armWarmKey)
	return err
}

// held is how many connections this arm's client has opened, for a check that
// needs a count rather than a comparison.
//
// It is the same number the arm reports to the shape, read at whichever seam
// the protocol has: this package's own dialler over a borrowed client, and the
// store's own count over the transports the driver dials itself.
func (a *adapterArm) held() int {
	if a.seam != nil {
		return a.seam.held()
	}
	return a.store.OperationDials()
}

// Transport returns what this arm's client opened.
func (a *adapterArm) Transport() harness.RemoteTransport {
	if a.seam != nil {
		return a.seam.transport()
	}
	opened := a.store.OperationDials()
	if opened < 0 {
		// A store that cannot say is one whose pool a caller lent it, which
		// this arm never opens. Reporting nothing is what makes the shape
		// refuse the cell rather than publish a figure nobody counted.
		return harness.RemoteTransport{}
	}
	return harness.RemoteTransport{Connections: uint64(opened)}
}

// Conn returns the handle one goroutine of the cell uses.
//
// The store is safe for several goroutines and pools its own connections, so a
// handle is a counter rather than a connection of its own. What it counts is
// what this goroutine asked the store for, which is the seam the request and
// round trip figures of section 10 are charged at rather than learned at; the
// connection count is the client's and comes from [adapterArm.Transport].
func (a *adapterArm) Conn() harness.RemoteConn {
	return &adapterConn{store: a.store, tail: a.tails.next()}
}

// Close closes the store and then any client this arm lent it, unless the
// family is keeping it, for the reason [rawArm.Close] gives.
func (a *adapterArm) Close() error {
	if a.kept {
		return nil
	}
	return a.release()
}

// release closes the store and then any client this arm lent it.
//
// A store over a borrowed client releases nothing of the caller's, which is the
// contract the driver publishes, so an arm that closed only the store would
// leave a connection open for every cell of the sweep.
func (a *adapterArm) release() error {
	if err := a.store.Close(); err != nil {
		return err
	}
	if a.client == nil {
		return nil
	}
	return a.client()
}

// adapterConn is one goroutine's handle on the store.
type adapterConn struct {
	store  memcached.Store
	counts harness.RemoteCounts
	dst    []iqkvs.GetResult
	tail   *harness.ExpiryLatencies
}

// charge records one message, on the same model the raw arm uses.
func (c *adapterConn) charge(key string, value int) {
	c.counts.WireBytes += uint64(2*armFraming + len(key) + value)
}

// Get reads one key.
func (c *adapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	start := time.Now()
	value, found, err := c.store.Get(ctx, key)
	c.sample(start)
	c.counts.Requests++
	c.counts.RoundTrips++
	c.charge(key, len(value))
	return len(value), found, err
}

// Set writes one key.
func (c *adapterConn) Set(ctx context.Context, key string, value []byte) error {
	start := time.Now()
	err := c.store.Set(ctx, key, value)
	c.sample(start)
	c.counts.Requests++
	c.counts.RoundTrips++
	c.charge(key, len(value))
	return err
}

// GetMany reads several keys through the portable batch.
//
// What that becomes on the wire is the protocol's: the meta variant pipelines
// one quiet command per key and ends the group with a no-op, and the other
// three send one classic multi-key get. Either way it is one request and one
// wait from this side, which is what this handle counts, and the difference
// between the two shapes is what the cell measures.
func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	start := time.Now()
	out, err := c.store.GetMany(ctx, keys, c.dst[:0])
	c.sample(start)
	c.counts.Requests++
	c.counts.RoundTrips++
	if err != nil {
		return 0, 0, err
	}
	// The buffer is kept for the next call, which is what dst is for: a batch
	// that allocated a result slice per iteration would be measuring this
	// benchmark's own allocation rather than the store's.
	c.dst = out
	found, bytes := 0, 0
	for i, result := range out {
		if result.Found {
			found++
			bytes += len(result.Value)
		}
		c.charge(keys[i], len(result.Value))
	}
	return found, bytes, nil
}

// Pipeline reads several keys as the batch, for the reason the raw arm gives.
func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// Counts returns what this handle counted at the seam.
func (c *adapterConn) Counts() harness.RemoteCounts { return c.counts }

// sample records how long one operation took, where the cell asked for a tail.
func (c *adapterConn) sample(start time.Time) {
	if c.tail != nil {
		c.tail.Add(int64(time.Since(start)))
	}
}

// tailSet hands each handle a ring of its own to record latencies in.
//
// A tail is a property of the operations one goroutine issued, and a ring
// shared between goroutines would be an atomic on the path being timed. So each
// handle takes its own and the cell reads them all once the goroutines have
// finished, which is where the percentiles are taken.
//
// A cell that does not report a tail passes no set, and every handle then takes
// a nil ring and records nothing: the sampling is two instructions on the
// measured path and the shape's own cells are about throughput, so they do not
// pay for a figure they do not print.
type tailSet struct {
	rings []*harness.ExpiryLatencies
}

// newTailSet returns a set that hands a ring to every handle taken from it.
func newTailSet() *tailSet { return &tailSet{} }

// last returns the ring handed to the handle taken most recently, which is how
// a cell reads the distribution of the one handle it timed.
func (s *tailSet) last() *harness.ExpiryLatencies {
	if s == nil || len(s.rings) == 0 {
		return nil
	}
	return s.rings[len(s.rings)-1]
}

// next returns a ring for one handle, or nil where no tail was asked for.
func (s *tailSet) next() *harness.ExpiryLatencies {
	if s == nil {
		return nil
	}
	ring := harness.ExpiryLatencyRing(tailSamples)
	s.rings = append(s.rings, ring)
	return ring
}

// tailSamples is how many latencies one handle keeps.
//
// The ring drops its oldest sample when it wraps, so this is how far back a
// percentile reaches rather than how many operations ran. It is large enough
// that a ninety-ninth percentile is taken over a hundred samples above the
// threshold rather than over one, and small enough to be a fixed cost the
// preparation pays once.
const tailSamples = 1 << 14

// armCache holds the clients the overhead family's cells run on, so that a
// pool is opened once for the cells that share it rather than once for every
// call the framework makes.
//
// The reason is the machine rather than the clock. An arm keeps one connection
// for each goroutine of its cell, the framework calls a parallel cell's body
// again for every step of its iteration ramp and again for every repeat, and
// the shape opens both arms of every cell, so a family that opened a pool per
// call spends its widest cell's width of sockets several times over on every
// one of its cells. Those sockets are the machine's ephemeral ports, the kernel
// holds each closed one for as long as its recycling delay, and a suite that
// asks for them faster than they come back walks the range: the connections it
// opens after the wrap are reset before the server has answered them, which is
// how the first campaign run of this suite ended. A client opened once and kept
// is the same pool every cell of its column measures, and what the suite then
// costs the machine is a pool per column rather than a pool per call.
//
// What it keeps is bounded on purpose, because a server accepts a bounded
// number of connections at once. The maintained client is one per width and is
// kept for the whole family, because every column is measured against it. The
// stores are one per width for one protocol at a time, and the stores of a
// protocol are released when the sweep reaches the next, which costs nothing
// because the sweep runs a protocol's cells together and everything opened on
// the protocol it has left has been measured.
//
// Nothing here is locked and nothing needs to be. The framework runs one
// benchmark at a time, and every call into this is made from a cell's
// preparation.
type armCache struct {
	addr string
	// raw is the maintained client of each width, which every column shares.
	raw map[int]*rawArm
	// protocol is which protocol the stores below speak, and stores is one for
	// each width the sweep has reached on it.
	protocol memcached.Protocol
	stores   map[int]*adapterArm
}

// newArmCache returns the cache one run of the overhead family opens its
// clients through.
func newArmCache(addr string) *armCache {
	return &armCache{addr: addr, raw: map[int]*rawArm{}, stores: map[int]*adapterArm{}}
}

// rawClient returns the maintained client a cell of this width is measured
// against, opening it the first time a cell asks.
func (c *armCache) rawClient(ctx context.Context, width int) (harness.RemoteClient, error) {
	if arm, ok := c.raw[width]; ok {
		return arm, nil
	}
	arm, err := newRawArm(ctx, c.addr, width, nil)
	if err != nil {
		return nil, err
	}
	arm.kept = true
	c.raw[width] = arm
	return arm, nil
}

// store returns the store a cell of this protocol and width is measured on,
// releasing the stores of the protocol the sweep has left.
func (c *armCache) store(ctx context.Context, protocol memcached.Protocol, width int) (harness.RemoteClient, error) {
	if protocol != c.protocol {
		if err := c.releaseStores(); err != nil {
			return nil, err
		}
		c.protocol = protocol
	}
	if arm, ok := c.stores[width]; ok {
		return arm, nil
	}
	arm, err := newAdapterArm(ctx, c.addr, protocol, width, nil)
	if err != nil {
		return nil, err
	}
	arm.kept = true
	c.stores[width] = arm
	return arm, nil
}

// releaseStores closes the stores of the protocol the sweep is leaving.
func (c *armCache) releaseStores() error {
	var err error
	for width, arm := range c.stores {
		err = errors.Join(err, arm.release())
		delete(c.stores, width)
	}
	return err
}

// close releases every client the family opened.
func (c *armCache) close() error {
	err := c.releaseStores()
	for width, arm := range c.raw {
		err = errors.Join(err, arm.release())
		delete(c.raw, width)
	}
	return err
}
