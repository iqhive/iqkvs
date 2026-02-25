package redisbench

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredisclient "github.com/redis/go-redis/v9"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// The four arms of B-RD-01.
//
// Two of them are client libraries driven directly and two are this
// repository's adapters over them. A cell pairs one library's raw arm with the
// adapter over that same library, so the overhead a row reports is the adapter's
// over its own client rather than over somebody else's; the comparison between
// the libraries is then between two cells of the same shape, taken inside one
// run, which is the only comparison the benchmark policy says this machine can make.
//
// The pairing is stronger than that and has to be. Section 8 of the plan
// asks each overhead cell to pair an adapter with the client it is built on, in
// the same configuration on both arms, and the two arms of a cell here are
// built by one function for that reason: the raw arm holds the client that
// function returned and the adapter arm holds a store borrowing another client
// from the same function, through the constructor each driver offers for a
// client the caller owns. A configuration that moved on one arm and not the
// other would be an overhead that was partly the difference between two
// clients, and the cell now fails rather than reports when it happens.
//
// What the shape counts at the seam, and where each figure comes from. The
// request and round trip counts are this code's own: an arm counts a request
// where it issues one, which is per key on a row that issues one call per key,
// and charges one wait at the call site of each portable operation. The two are
// not the same kind of figure and only one of them is used as evidence. The
// request count varies with what an arm actually issued and is reported and
// never asserted, for the reason the pipelined cell exists. The round trip
// count does not vary at all: neither client library reports how many times it
// waited, and a dialler cannot tell a wait from a write on a connection the
// multiplexing library merges callers onto, so both arms charge one wait for
// one operation and the column reads the same on both by construction. The
// fixture therefore declares it unobserved, the cell asserts nothing about it
// and it is printed under a name beginning model-.
//
// The connection count and the byte count are the client's, and both are taken
// from the dialler every client here is built with rather than assumed: a
// connection is counted where it is opened, and the bytes are counted as they
// cross the socket in either direction. Neither is a literal and neither is a
// formula, which is what makes the cell's comparison of them between the two
// arms an agreement rather than an identity.
//
// The counting costs one atomic addition per read and per write on the socket,
// which is on the measured path. It is there because the alternative is a
// figure both arms compute from one model in this file, and a model cannot
// disagree with itself: section 10 asks for the bytes a remote store put on
// the wire, and a number this file made up is not them. That is the same
// argument the round trip column loses, which is why it is a reporting column
// here and an asserted one only in the etcd suite, whose client can be asked. What section 9
// forbids is a shared counter the cell's own work is accumulated in, and the
// requests, the round trips and the payload are still counted per goroutine
// with no synchronisation at all.

// benchTimeout is the per-operation bound every arm is opened with.
//
// It is generous, because a deadline that expired under a campaign's own load
// would be a failed row rather than a measurement, and because what is being
// measured is the time an operation takes rather than the time a bound allows.
const benchTimeout = 5 * time.Second

// benchPoolSize is how many connections the pooling client of these cells may
// open.
//
// It is stated here rather than inherited from the library's default, which is
// a multiple of the processors the process was started with. Both arms of a
// cell would inherit the same default and the comparison between them would
// hold either way; what it would not do is hold between two machines, and a
// connection count is one of the figures a campaign publishes. The number is
// the processors a benchmark may take, so the widest cells of the sweep still
// meet the pool with more callers than it has connections, which is the
// behaviour those cells exist to measure.
//
// That last sentence is about the arms of the pooling library and about no
// others. The multiplexing library's arms never read this constant: they hold
// the connections its own option settles and merge concurrent callers onto
// them, so a row of theirs reports the same connection count at one goroutine
// and at the widest cell of the sweep. The two mechanisms are one word in the
// concurrency axis and a reader of the table is owed which of them a column
// belongs to, which is recorded in the Redis review and owed
// forward to the record written from this suite.
const benchPoolSize = harness.MaxProcs

// benchQuietGap is how long a client of this suite may go without its library
// speaking on its own behalf, which is what the two things either library does
// on a timer are set to.
//
// Both are set beyond the life of any client rather than left at the library's
// default, and the reason is the byte figure the cell holds its two arms to.
// The multiplexing client pings a connection nothing has spoken on for this
// long, and the pooling library's cluster client reads the slot map again once
// its copy is older than this. Either is bytes on the wire that no caller asked
// for, and a cell whose window caught one on one arm and not on the other is a
// pair the equivalence gate refuses although both arms did the same work.
//
// What the gap has to be beyond is the life of a client rather than the life of
// a cell, and that is what [armCache] changed: the family opens a client once
// and every cell of a column is measured on it, so a bound that held for an arm
// opened and closed inside one cell says nothing any more. The bound taken
// instead is the one the runner puts on a whole suite, because it kills a suite
// there. No client this package opens outlives that, so neither timer can reach
// a cell whatever order the sweep runs in.
const benchQuietGap = harness.SuiteTimeout

// library names which client library an arm speaks through.
type library string

const (
	// rueidisLibrary is the first of the two clients section 34 names, which
	// driver/redis adapts.
	rueidisLibrary library = "rueidis"
	// goredisLibrary is the second, which driver/goredis adapts.
	goredisLibrary library = "goredis"
)

// libraries returns the two, in the order every sweep runs them.
func libraries() []library { return []library{rueidisLibrary, goredisLibrary} }

// seamDialer is the dialler every client of this suite is built with, and it
// is where two of the four figures of section 10 are counted.
//
// A client library pools its connections behind an API that says nothing about
// them, so an arm that reported a connection count of its own would be
// reporting a literal. This is the one place both libraries let this code see
// the socket: it is given to the client as its dialler, it counts a connection
// where the client opens one, and it wraps what it returns so that the bytes
// are counted where they cross.
type seamDialer struct {
	// conns is how many connections the client has opened through this
	// dialler, and bytes is how many have crossed them in both directions.
	// Both are atomic because a pooling client dials and reads from whichever
	// goroutine is asking, and a multiplexing one reads on a goroutine of its
	// own.
	conns atomic.Uint64
	bytes atomic.Uint64
	// net is the dialler underneath, holding the bounds a client would
	// otherwise apply itself.
	net net.Dialer
}

// newSeamDialer returns a dialler bounded the way every arm of this suite is.
func newSeamDialer() *seamDialer {
	return &seamDialer{net: net.Dialer{Timeout: benchTimeout}}
}

// dial opens one connection and counts it.
func (d *seamDialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	c, err := d.net.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	d.conns.Add(1)
	return &countedConn{Conn: c, bytes: &d.bytes}, nil
}

// dialRueidis is the same dialler in the shape the first client library asks
// for, which hands over its own bounds and its transport security.
//
// The transport configuration is honoured rather than ignored, because a
// dialler that dropped it would be a benchmark that quietly measured a
// connection with no encryption on it while its configuration said otherwise.
// Nothing in this suite sets one today.
func (d *seamDialer) dialRueidis(ctx context.Context, address string, dialer *net.Dialer, cfg *tls.Config) (net.Conn, error) {
	if cfg != nil {
		c, err := (&tls.Dialer{NetDialer: dialer, Config: cfg}).DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		d.conns.Add(1)
		return &countedConn{Conn: c, bytes: &d.bytes}, nil
	}
	return d.dial(ctx, "tcp", address)
}

// transport is what the client this dialler built can say about its sockets.
func (d *seamDialer) transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: d.conns.Load(), Bytes: d.bytes.Load()}
}

// countedConn counts the bytes crossing one connection.
//
// Both directions are added into one figure, because section 10 asks what a
// remote store put on the wire rather than which way it went, and an adapter
// that sends a longer command or reads a larger reply is in it either way.
type countedConn struct {
	net.Conn
	bytes *atomic.Uint64
}

// Read counts what arrived.
func (c *countedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.bytes.Add(uint64(n))
	return n, err
}

// Write counts what left.
func (c *countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.bytes.Add(uint64(n))
	return n, err
}

// newRueidisClient builds the first client library the way both arms of a
// rueidis cell use it.
//
// Retries are off and the client-side cache is off, which are not choices made
// for the benchmark's sake: they are what driver/redis configures, and an arm
// whose client retried or answered a read from a cache where the other arm's
// did not would be measuring two different behaviours and reporting the
// difference as overhead. One function builds both arms' clients so that a
// change to any of it is a change to both.
func newRueidisClient(ctx context.Context, d *seamDialer, servers serverSet) (rueidis.Client, error) {
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: servers.seeds(),
		// The dialler is here for the keepalive gap on [benchQuietGap] alone,
		// which is what this library reads as the interval of its own ping.
		// Every connection of this arm is opened by the counting dialler below,
		// which carries the bounds the arm is opened with.
		Dialer: net.Dialer{Timeout: benchTimeout, KeepAlive: benchQuietGap},
		// The option that stops the client looking for a cluster follows the
		// cell's topology rather than being pinned on. A standalone cell is one
		// node and a client that asked it for a slot map would be sending a
		// command the cell is not measuring; a cluster cell needs the map,
		// because the whole of what separates it from the standalone cell is
		// which node a key belongs to.
		ForceSingleClient: !servers.Cluster,
		DisableCache:      true,
		DisableRetry:      true,
		ConnWriteTimeout:  benchTimeout,
		DialCtxFn:         d.dialRueidis,
	})
	if err != nil {
		return nil, err
	}
	if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
		client.Close()
		return nil, err
	}
	return client, nil
}

// newGoredisClient builds the second client library the way both arms of a
// go-redis cell use it.
//
// The options that are set rather than left are the ones driver/goredis settles
// and for the same reasons: retries off, because a retried write is an
// ambiguous write, and the caller's context honoured, because otherwise the
// bound on an operation is the client's own read timeout.
func newGoredisClient(ctx context.Context, d *seamDialer, servers serverSet) (goredisclient.UniversalClient, error) {
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		return d.dial(ctx, network, address)
	}
	pool := goredisPoolPerServer(servers)
	if !servers.Cluster {
		client := goredisclient.NewClient(&goredisclient.Options{
			Addr:                  servers.seeds()[0],
			MaxRetries:            -1,
			ContextTimeoutEnabled: true,
			ReadTimeout:           benchTimeout,
			WriteTimeout:          benchTimeout,
			PoolSize:              pool,
			Dialer:                dial,
		})
		return goredisReady(ctx, client, pool)
	}
	// The cluster cells are built with the library's cluster constructor rather
	// than its single-server one, because the single-server client holds one
	// address and answers a command about a key another node owns with the
	// redirection rather than with the value.
	slots, err := compatClusterSlots(ctx, dial, servers.seeds()[0])
	if err != nil {
		return nil, err
	}
	return goredisReady(ctx, goredisclient.NewClusterClient(&goredisclient.ClusterOptions{
		Addrs:                 servers.seeds(),
		MaxRetries:            -1,
		ContextTimeoutEnabled: true,
		ReadTimeout:           benchTimeout,
		WriteTimeout:          benchTimeout,
		PoolSize:              pool,
		Dialer:                dial,
		// The older client has no reload-interval option. These benchmark
		// arms share a fixed snapshot of the isolated cluster's topology,
		// so background discovery cannot enter one timed arm alone.
		ClusterSlots: slots,
	}), pool)
}

// goredisPoolPerServer is how many connections this library's client may hold
// to each server it reaches.
//
// A cluster client keeps a pool per node, so a cell on three nodes that asked
// for the whole pool at each of them would hold three times the sockets of its
// standalone twin, and the two rows of one library would differ in the width of
// the pool as well as in the topology. The pool is shared out instead, rounded
// up so that every node has at least one connection, which keeps the arm's
// total near the count on [benchPoolSize] and keeps the widest cells of the
// sweep meeting more callers than connections, which is the behaviour those
// cells exist to measure.
func goredisPoolPerServer(servers serverSet) int {
	nodes := max(len(servers.Addrs), 1)
	return (benchPoolSize + nodes - 1) / nodes
}

// goredisReady answers with the client once it has reached the server, or
// closes it and answers with why it could not.
//
// The pool is asked for its idle connections when the client is built, so the
// sockets the timed region uses are dialled here rather than by the first
// operations that find the pool empty. That is what the shape asks of an arm:
// a dial inside the timed region puts a handshake in the middle of a
// measurement of an operation and leaves the connection count saying how long
// the arm ran rather than how wide its pool is.
func goredisReady(ctx context.Context, client goredisclient.UniversalClient, perServer int) (goredisclient.UniversalClient, error) {
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := goredisOpenThePool(ctx, client, perServer); err != nil {
		_ = client.Close()
		return nil, err
	}
	return client, nil
}

// goredisOpenThePool takes every connection of every pool at once and speaks on
// each of them.
//
// This library dials a connection when a caller finds none free and performs
// the protocol handshake on it when that caller first uses it, and the two are
// not the same moment. An arm that had merely dialled its pool would still have
// a handshake to send on any connection the preparation did not happen to use,
// and that handshake lands in the byte window of the timed region: the cell
// then compares two arms whose byte counts differ by whatever each of them had
// left to say hello with, and refuses the pair although both did the same work.
//
// Every connection at once rather than one after another, because a pool hands
// the same connection back to the next caller that asks: a loop that took one
// and returned it would open one connection whatever the pool's width. The
// handles are released once all of them are held, which returns the connections
// to the pool with the handshake behind them.
func goredisOpenThePool(ctx context.Context, client goredisclient.UniversalClient, perServer int) error {
	hold := func(ctx context.Context, node *goredisclient.Client) error {
		held := make([]*goredisclient.Conn, 0, perServer)
		defer func() {
			for _, conn := range held {
				_ = conn.Close()
			}
		}()
		for range perServer {
			conn := node.Conn()
			if err := conn.Ping(ctx).Err(); err != nil {
				_ = conn.Close()
				return err
			}
			held = append(held, conn)
		}
		return nil
	}
	switch c := client.(type) {
	case *goredisclient.ClusterClient:
		// Every master, because a cluster client keeps a pool for each node and
		// the cell's keys reach all of them.
		return c.ForEachMaster(ctx, hold)
	case *goredisclient.Client:
		return hold(ctx, c)
	default:
		return errNoPool
	}
}

// errNoPool reports a client this suite built and cannot ask for its pool,
// which is a client the arm's connection count would be a guess about.
var errNoPool = errors.New("redisbench: the client is neither of the two this suite builds, so its pool cannot be opened before the cell is timed")

// rueidisRawArm is the first client library, driven directly.
type rueidisRawArm struct {
	client rueidis.Client
	seam   *seamDialer
	// cluster is whether the servers this arm opened are a cluster, which is
	// what decides how a batch is packed into requests.
	cluster bool
}

// newRueidisRawArm opens the client against the servers the cell names.
func newRueidisRawArm(ctx context.Context, servers serverSet) (harness.RemoteClient, error) {
	seam := newSeamDialer()
	client, err := newRueidisClient(ctx, seam, servers)
	if err != nil {
		return nil, err
	}
	return &rueidisRawArm{client: client, seam: seam, cluster: servers.Cluster}, nil
}

// Conn returns the handle one goroutine of the cell uses.
func (a *rueidisRawArm) Conn() harness.RemoteConn {
	return &rueidisRawConn{client: a.client, cluster: a.cluster}
}

// Transport returns what this arm's client opened and carried.
func (a *rueidisRawArm) Transport() harness.RemoteTransport { return a.seam.transport() }

// Close releases the client this arm opened.
func (a *rueidisRawArm) Close() error { a.client.Close(); return nil }

// rueidisRawConn is one goroutine's handle on the first client library.
//
// The counters are plain fields and are written without synchronisation,
// because one of these belongs to one goroutine and nothing else touches it,
// which is the rule the shape states about a counter on a measured path.
type rueidisRawConn struct {
	client rueidis.Client
	counts harness.RemoteCounts
	// cluster is whether a batch has to be grouped by slot before it is sent.
	cluster bool
}

// Get reads one key.
func (c *rueidisRawConn) Get(ctx context.Context, key string) (int, bool, error) {
	value, err := c.client.Do(ctx, c.client.B().Get().Key(key).Build()).ToString()
	c.counts.Requests++
	c.counts.RoundTrips++
	switch {
	case rueidis.IsRedisNil(err):
		return 0, false, nil
	case err != nil:
		return 0, false, err
	}
	return len(value), true, nil
}

// Set writes one key.
func (c *rueidisRawConn) Set(ctx context.Context, key string, value []byte) error {
	err := c.client.Do(ctx, c.client.B().Set().Key(key).Value(rueidis.BinaryString(value)).Build()).Error()
	c.counts.Requests++
	c.counts.RoundTrips++
	return err
}

// GetMany reads several keys in one request, which is what MGET is, and in one
// request per node when the cell is on a cluster.
func (c *rueidisRawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	if c.cluster {
		return c.getManyBySlot(ctx, keys)
	}
	messages, err := c.client.Do(ctx, c.client.B().Mget().Key(keys...).Build()).ToArray()
	c.counts.Requests++
	c.counts.RoundTrips++
	if err != nil {
		return 0, 0, err
	}
	found, bytes := 0, 0
	for _, message := range messages {
		value, itemErr := message.ToString()
		if rueidis.IsRedisNil(itemErr) {
			continue
		}
		if itemErr != nil {
			return 0, 0, itemErr
		}
		found++
		bytes += len(value)
	}
	return found, bytes, nil
}

// getManyBySlot reads a batch whose keys belong to more than one node.
//
// MGET is one command and a command reaches the node that owns its keys, so on
// a cluster a batch spread over the slots is one command per slot rather than
// one command, and a client asked for the single command answers with the
// cross-slot refusal instead of the values. The grouping is the arithmetic both
// drivers group with, [rediswire.GroupBySlot], for the reason that function's
// own comment gives: the cell asserts that its two arms held one conversation,
// and two ways of splitting one batch are two conversations.
//
// The commands are sent together, so a batch spanning three nodes is three
// requests and one wait, which is what the request and round trip columns of a
// cluster row say. The limit on how many keys one request carries is this
// driver's own default, because the adapter arm of the same cell is opened with
// the driver's default and the two have to split a group the same way.
func (c *rueidisRawConn) getManyBySlot(ctx context.Context, keys []string) (int, int, error) {
	groups := rediswire.GroupBySlot(keys, true, redis.DefaultMaxKeysPerRequest)
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, c.client.B().Mget().Key(grouped...).Build())
	}
	replies := c.client.DoMulti(ctx, commands...)
	c.counts.Requests += uint64(len(commands))
	c.counts.RoundTrips++
	if len(replies) != len(groups) {
		return 0, 0, errMisalignedPipeline
	}
	found, bytes := 0, 0
	for i, reply := range replies {
		messages, err := reply.ToArray()
		if err != nil {
			return 0, 0, err
		}
		if len(messages) != len(groups[i]) {
			return 0, 0, errMisalignedPipeline
		}
		for _, message := range messages {
			value, itemErr := message.ToString()
			if rueidis.IsRedisNil(itemErr) {
				continue
			}
			if itemErr != nil {
				return 0, 0, itemErr
			}
			found++
			bytes += len(value)
		}
	}
	return found, bytes, nil
}

// Pipeline reads several keys as several requests sent together.
//
// It is a different conversation from GetMany on purpose, and the shape says
// so: the batch row is one command and this row is one command per key written
// to the connection before any reply is read. The request counts on the two
// rows are what say which, and the pair is the client's pipelining measured
// against the surface a caller actually has. It is also why the request count
// is the one seam figure the cell reports rather than asserts on.
func (c *rueidisRawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	commands := make([]rueidis.Completed, len(keys))
	for i, key := range keys {
		commands[i] = c.client.B().Get().Key(key).Build()
	}
	replies := c.client.DoMulti(ctx, commands...)
	c.counts.Requests += uint64(len(commands))
	c.counts.RoundTrips++
	if len(replies) != len(keys) {
		return 0, 0, errMisalignedPipeline
	}
	found, bytes := 0, 0
	for _, reply := range replies {
		value, err := reply.ToString()
		if rueidis.IsRedisNil(err) {
			continue
		}
		if err != nil {
			return 0, 0, err
		}
		found++
		bytes += len(value)
	}
	return found, bytes, nil
}

// Counts returns what this handle counted at the seam.
func (c *rueidisRawConn) Counts() harness.RemoteCounts { return c.counts }

// errMisalignedPipeline reports a pipeline that answered a different number of
// commands from the number it was given, which would attribute one key's value
// to another and make every figure in the row about something else.
var errMisalignedPipeline = errors.New("redisbench: a pipeline answered a different number of commands from the number it was given")

// goredisRawArm is the second client library, driven directly.
type goredisRawArm struct {
	client goredisclient.UniversalClient
	seam   *seamDialer
	// cluster is whether the servers this arm opened are a cluster, which is
	// what decides how a batch is packed into requests.
	cluster bool
}

// newGoredisRawArm opens the client against the servers the cell names.
func newGoredisRawArm(ctx context.Context, servers serverSet) (harness.RemoteClient, error) {
	seam := newSeamDialer()
	client, err := newGoredisClient(ctx, seam, servers)
	if err != nil {
		return nil, err
	}
	return &goredisRawArm{client: client, seam: seam, cluster: servers.Cluster}, nil
}

// Conn returns the handle one goroutine of the cell uses.
func (a *goredisRawArm) Conn() harness.RemoteConn {
	return &goredisRawConn{client: a.client, cluster: a.cluster}
}

// Transport returns what this arm's client opened and carried.
func (a *goredisRawArm) Transport() harness.RemoteTransport { return a.seam.transport() }

// Close releases the client this arm opened.
func (a *goredisRawArm) Close() error { return a.client.Close() }

// goredisRawConn is one goroutine's handle on the second client library.
type goredisRawConn struct {
	client goredisclient.UniversalClient
	counts harness.RemoteCounts
	// cluster is whether a batch has to be grouped by slot before it is sent.
	cluster bool
}

// Get reads one key.
func (c *goredisRawConn) Get(ctx context.Context, key string) (int, bool, error) {
	value, err := c.client.Get(ctx, key).Result()
	c.counts.Requests++
	c.counts.RoundTrips++
	switch {
	case errors.Is(err, goredisclient.Nil):
		return 0, false, nil
	case err != nil:
		return 0, false, err
	}
	return len(value), true, nil
}

// Set writes one key.
func (c *goredisRawConn) Set(ctx context.Context, key string, value []byte) error {
	err := c.client.Set(ctx, key, value, 0).Err()
	c.counts.Requests++
	c.counts.RoundTrips++
	return err
}

// GetMany reads several keys in one request, and in one request per node when
// the cell is on a cluster.
func (c *goredisRawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	if c.cluster {
		return c.getManyBySlot(ctx, keys)
	}
	values, err := c.client.MGet(ctx, keys...).Result()
	c.counts.Requests++
	c.counts.RoundTrips++
	if err != nil {
		return 0, 0, err
	}
	found, bytes := 0, 0
	for _, value := range values {
		text, ok := value.(string)
		if !ok {
			continue
		}
		found++
		bytes += len(text)
	}
	return found, bytes, nil
}

// getManyBySlot reads a batch whose keys belong to more than one node, for the
// reason the same method on the other library's handle gives.
//
// The requests are sent through the library's pipeline, which is how this
// client sends several commands with one wait, and each of them carries the
// keys of one slot. The limit is this driver's own default, because the adapter
// arm of the same cell is opened with it.
func (c *goredisRawConn) getManyBySlot(ctx context.Context, keys []string) (int, int, error) {
	groups := rediswire.GroupBySlot(keys, true, goredis.DefaultMaxKeysPerRequest)
	pipe := c.client.Pipeline()
	commands := make([]*goredisclient.SliceCmd, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, pipe.MGet(ctx, grouped...))
	}
	_, err := pipe.Exec(ctx)
	c.counts.Requests += uint64(len(commands))
	c.counts.RoundTrips++
	if err != nil && !errors.Is(err, goredisclient.Nil) {
		return 0, 0, err
	}
	found, bytes := 0, 0
	for i, cmd := range commands {
		values, cmdErr := cmd.Result()
		if cmdErr != nil {
			return 0, 0, cmdErr
		}
		if len(values) != len(groups[i]) {
			return 0, 0, errMisalignedPipeline
		}
		for _, value := range values {
			text, ok := value.(string)
			if !ok {
				continue
			}
			found++
			bytes += len(text)
		}
	}
	return found, bytes, nil
}

// Pipeline reads several keys as several requests sent together.
func (c *goredisRawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	pipe := c.client.Pipeline()
	commands := make([]*goredisclient.StringCmd, len(keys))
	for i, key := range keys {
		commands[i] = pipe.Get(ctx, key)
	}
	replies, err := pipe.Exec(ctx)
	c.counts.Requests += uint64(len(commands))
	c.counts.RoundTrips++
	if err != nil && !errors.Is(err, goredisclient.Nil) {
		return 0, 0, err
	}
	if len(replies) != len(keys) {
		return 0, 0, errMisalignedPipeline
	}
	found, bytes := 0, 0
	for _, cmd := range commands {
		value, cmdErr := cmd.Result()
		if errors.Is(cmdErr, goredisclient.Nil) {
			continue
		}
		if cmdErr != nil {
			return 0, 0, cmdErr
		}
		found++
		bytes += len(value)
	}
	return found, bytes, nil
}

// Counts returns what this handle counted at the seam.
func (c *goredisRawConn) Counts() harness.RemoteCounts { return c.counts }

// adapterArm is one of the two drivers, opened over the client its cell's raw
// arm is built from.
//
// It holds the portable store rather than either driver's concrete type,
// because that is the surface the comparison is about: what a caller pays for
// reaching a client library through this repository's model. It holds the
// client as well, because a store that borrowed one releases nothing when it is
// closed, and the arm opened it.
type adapterArm struct {
	store  iqkvs.ManagedStore
	seam   *seamDialer
	client func() error
}

// newAdapterArm opens the driver over a client of the library the cell names.
//
// Each driver's borrowing constructor is used rather than its own, which is
// what puts the two arms of a cell on one configuration: the client here is
// built by the same function the raw arm's is, so the dial options, the retry
// policy and the caching the adapter is measured over are the ones it is
// measured against. The topology reaches the store the same way, through the
// client rather than through a field: both drivers read whether the client they
// were handed is a cluster one and group a batch by slot when it is, so a
// cluster cell's adapter arm splits the batch the way its raw arm does without
// either being told twice. The configuration carries nothing that describes how to
// dial, because both drivers refuse such a field over a borrowed client rather
// than ignoring it.
func newAdapterArm(ctx context.Context, lib library, servers serverSet) (harness.RemoteClient, error) {
	return newAdapterArmChunkedAt(ctx, lib, servers, 0)
}

// newAdapterArmChunkedAt is [newAdapterArm] with a stated limit on how many
// keys one request carries, zero leaving each driver's own.
//
// The limit is a parameter because it is the one thing in either driver's
// borrowed configuration that changes the conversation with the server without
// changing a single answer the caller gets back: a batch of ten keys sent as
// two requests of five is the same work, the same values and a different number
// of bytes on the wire. That is exactly the divergence the cell's assertion
// exists to catch, so a knob a test can turn is how the assertion is shown to
// fail rather than only shown to pass. Every cell of the sweep leaves it at
// zero.
func newAdapterArmChunkedAt(ctx context.Context, lib library, servers serverSet, maxKeysPerRequest int) (harness.RemoteClient, error) {
	seam := newSeamDialer()
	switch lib {
	case rueidisLibrary:
		client, err := newRueidisClient(ctx, seam, servers)
		if err != nil {
			return nil, err
		}
		store, err := redis.New(ctx, client, redis.Config{Name: adapterName, MaxKeysPerRequest: maxKeysPerRequest})
		if err != nil {
			client.Close()
			return nil, err
		}
		return &adapterArm{store: store, seam: seam, client: func() error { client.Close(); return nil }}, nil
	case goredisLibrary:
		client, err := newGoredisClient(ctx, seam, servers)
		if err != nil {
			return nil, err
		}
		store, err := goredis.New(ctx, client, goredis.Config{Name: adapterName, MaxKeysPerRequest: maxKeysPerRequest})
		if err != nil {
			_ = client.Close()
			return nil, err
		}
		return &adapterArm{store: store, seam: seam, client: client.Close}, nil
	default:
		return nil, errNoSuchLibrary
	}
}

// adapterName is what either driver's store calls itself, which is the suite
// the rows belong to rather than the driver, since the driver is in the row's
// name already.
const adapterName = "B-RD-01"

// errNoSuchLibrary reports a cell naming a client library this suite does not
// have, which is a cell list and a fixture that disagree.
var errNoSuchLibrary = errors.New("redisbench: no such client library")

// Conn returns the handle one goroutine of the cell uses.
//
// The store is safe for several goroutines and pools its own connections, so a
// handle is a counter rather than a connection of its own. What it counts is
// what this goroutine asked the store for, which is the seam the request and
// round trip figures of section 10 are counted at; the other two are the
// client's and come from the dialler it was built with.
func (a *adapterArm) Conn() harness.RemoteConn {
	return &adapterConn{store: a.store}
}

// Transport returns what this arm's client opened and carried.
func (a *adapterArm) Transport() harness.RemoteTransport { return a.seam.transport() }

// Close closes the store and then the client it borrowed.
//
// The order matters and the second half is this arm's own work: a store over a
// borrowed client releases nothing of the caller's, which is the contract both
// drivers publish, so a benchmark that closed only the store would leave a
// connection open for every cell of the sweep.
func (a *adapterArm) Close() error {
	if err := a.store.Close(); err != nil {
		return err
	}
	return a.client()
}

// adapterConn is one goroutine's handle on the store.
type adapterConn struct {
	store  iqkvs.ManagedStore
	counts harness.RemoteCounts
	dst    []iqkvs.GetResult
}

// Get reads one key.
func (c *adapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	value, found, err := c.store.Get(ctx, key)
	c.counts.Requests++
	c.counts.RoundTrips++
	return len(value), found, err
}

// Set writes one key.
func (c *adapterConn) Set(ctx context.Context, key string, value []byte) error {
	err := c.store.Set(ctx, key, value)
	c.counts.Requests++
	c.counts.RoundTrips++
	return err
}

// GetMany reads several keys through the portable batch, which both drivers
// send as one MGET when every key is in one scope.
func (c *adapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	reader, ok := c.store.(iqkvs.BatchReader)
	if !ok {
		return 0, 0, errNoBatch
	}
	out, err := reader.GetMany(ctx, keys, c.dst[:0])
	c.counts.Requests++
	c.counts.RoundTrips++
	if err != nil {
		return 0, 0, err
	}
	c.dst = out
	found, bytes := 0, 0
	for _, result := range out {
		if result.Err != nil {
			return 0, 0, result.Err
		}
		if !result.Found {
			continue
		}
		found++
		bytes += len(result.Value)
	}
	return found, bytes, nil
}

// Pipeline reads several keys through the surface a caller of this library
// actually has, which is the batch.
//
// The raw arm of the same cell writes one command per key instead, and the two
// request counts are what say so. That difference is the cell rather than a
// defect in it: what a caller of the portable model can ask for is a batch, and
// what the client library underneath can do is a pipeline, and the row exists
// to price the gap.
func (c *adapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

// Counts returns what this handle counted at the seam.
func (c *adapterConn) Counts() harness.RemoteCounts { return c.counts }

// errNoBatch reports a store that does not implement the portable batch, which
// neither Redis driver is and which would make the batch rows measure a loop.
var errNoBatch = errors.New("redisbench: the store has no batch, so a batch row would be measuring a loop over single reads")

// newRawArm opens the client library a cell names, driven directly.
//
// The switch is here rather than in the fixture because the family opens an arm
// as well as a cell does, and a second copy of it would be a second place for
// the two to disagree about which library a column is measured against.
func newRawArm(ctx context.Context, lib library, servers serverSet) (harness.RemoteClient, error) {
	switch lib {
	case rueidisLibrary:
		return newRueidisRawArm(ctx, servers)
	case goredisLibrary:
		return newGoredisRawArm(ctx, servers)
	default:
		return nil, errNoSuchLibrary
	}
}

// armCache holds the clients the overhead family's cells run on, so that a
// client is opened once for the cells that share it rather than once for every
// call the framework makes.
//
// The reason is the machine rather than the clock. The framework calls a leaf
// once at an iteration count of one, again for every step of the ramp a cell
// that fans out counts its iterations with, and again for every repeat; the
// shape opens both arms of every cell; and the pooling library's arms hold a
// connection for each processor a benchmark may take. A family that opened a
// client per call therefore asks the machine for that pool again on every one
// of those calls. Those sockets are the machine's ephemeral ports, the kernel
// holds each closed one for as long as its recycling delay, and a suite that
// asks for them faster than they come back walks the range, which is how the
// first campaign run of the memcached suite ended. A client opened once and
// kept is the same pool every cell of its column measures, and what the suite
// then costs the machine is a client per column rather than a client per call.
//
// What it keeps is bounded on purpose, because a server accepts a bounded
// number of connections at once and this suite has four columns over two
// libraries and two topologies. It holds the two arms of one column, and it
// releases them when the sweep reaches the next, which costs nothing because
// the sweep runs a column's cells together and everything opened on the column
// it has left has been measured. [benchCells] is where that order is decided.
//
// Nothing here is locked and nothing needs to be. The framework runs one
// benchmark at a time, and every call into this is made from a cell's
// preparation.
type armCache struct {
	// column is which library and which servers the two arms below were built
	// for, and is the zero value while the cache holds nothing.
	column armColumn
	// raw is the client library driven directly, and adapter is the store over
	// a client of the same library in the same configuration.
	raw     *keptArm
	adapter *keptArm
}

// armColumn is what decides whether two cells may be measured on one client.
//
// It is everything an arm's constructor is given: which library, because the
// two arms of a cell are one library's client and the adapter over it, and
// which servers, because a client is built for the addresses it dials and for
// whether it has been told they are a cluster. A parameter added to either
// constructor has to be added here as well, or the family would hand a cell a
// client built for a configuration the cell did not ask for, which is the one
// mistake a reader of the row could not detect.
//
// The addresses are joined into a string rather than kept as a slice so that
// two columns can be compared with one comparison, which is what the cache
// needs and what a slice does not allow.
type armColumn struct {
	lib     library
	addrs   string
	cluster bool
}

// columnOf names the column a cell of this library against these servers
// belongs to.
func columnOf(lib library, servers serverSet) armColumn {
	return armColumn{lib: lib, addrs: strings.Join(servers.Addrs, ","), cluster: servers.Cluster}
}

// newArmCache returns the cache one run of the overhead family opens its
// clients through.
func newArmCache() *armCache { return &armCache{} }

// rawClient returns the client library a cell of this column is measured
// against, opening it the first time a cell of the column asks.
func (c *armCache) rawClient(ctx context.Context, lib library, servers serverSet) (harness.RemoteClient, error) {
	if err := c.reach(columnOf(lib, servers)); err != nil {
		return nil, err
	}
	if c.raw != nil {
		return c.raw, nil
	}
	arm, err := newRawArm(ctx, lib, servers)
	if err != nil {
		return nil, err
	}
	c.raw = &keptArm{client: arm}
	return c.raw, nil
}

// store returns the adapter a cell of this column is measured on, opening it
// the first time a cell of the column asks.
func (c *armCache) store(ctx context.Context, lib library, servers serverSet) (harness.RemoteClient, error) {
	if err := c.reach(columnOf(lib, servers)); err != nil {
		return nil, err
	}
	if c.adapter != nil {
		return c.adapter, nil
	}
	arm, err := newAdapterArm(ctx, lib, servers)
	if err != nil {
		return nil, err
	}
	c.adapter = &keptArm{client: arm}
	return c.adapter, nil
}

// reach releases the clients of the column the sweep has left, so that the
// family holds one column's clients rather than every column's.
func (c *armCache) reach(column armColumn) error {
	if column == c.column {
		return nil
	}
	err := c.close()
	c.column = column
	return err
}

// close releases every client the family is holding.
//
// It is what the family calls when it ends and what [armCache.reach] calls when
// the sweep leaves a column, because the two want the same thing: the sockets
// go back to the machine and the server's accept count stops rising.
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
// a client that call opened and wrong for one every cell of a column is
// measured on. So a cell's own close answers that there was nothing to release,
// and [armCache.close] releases the client when the family leaves the column.
//
// It is a wrapper here rather than a field on each arm, which is what the
// memcached suite does with the same rule, and the difference is the number of
// arm types: that suite has two and this one has three over two libraries, so a
// field would be the same three lines written three times and a reader asking
// which arms the family keeps would have to find all three.
type keptArm struct {
	// client is the arm the family opened, which every cell of the column takes
	// its handles and its transport readings from.
	client harness.RemoteClient
}

// Conn returns the handle one goroutine of the cell uses, which is one the
// client makes fresh.
//
// The figures this suite counts for itself are counted in a handle, and a cell
// takes its own, so nothing a previous cell of the column did is in them. What
// the shape then subtracts is what the preparation put in them, which is the
// same subtraction over a kept client as over one this cell opened.
func (a *keptArm) Conn() harness.RemoteConn { return a.client.Conn() }

// Transport returns what the kept client opened and carried.
//
// The two figures behind it are read differently by the shape and a kept client
// answers both the way a client opened for this cell would. The connection
// count is a total taken where a connection is dialled, and the client dialled
// its pool when the family opened it and has dialled nothing since, so the
// count the cell is held to is the pool it is running on. The byte count is a
// running total the shape takes the difference of across the timed region, so
// what a cell reports is what crossed while its own timer ran and the traffic
// of every cell before it falls out of the subtraction.
func (a *keptArm) Transport() harness.RemoteTransport { return a.client.Transport() }

// Close releases nothing, for the reason [keptArm] gives.
func (a *keptArm) Close() error { return nil }

// release closes the client whatever the cell that was handed it did.
func (a *keptArm) release() error { return a.client.Close() }

// armBehind returns the client an arm holds, reading through the wrapper the
// family hands a cell.
//
// A test that asks what an arm was built from is asking about the client rather
// than about who owns it, and a cached arm answers with a wrapper so that a
// cell's close releases nothing. Reading through it here is what keeps such a
// test asking the same question of an arm the family keeps as of one a
// constructor returned.
func armBehind(c harness.RemoteClient) harness.RemoteClient {
	if kept, ok := c.(*keptArm); ok {
		return kept.client
	}
	return c
}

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

// compatClusterSlots snapshots a fixed verification cluster before timing.
// This is benchmark configuration only; production adapters retain their own
// native discovery behaviour. Both measured arms call this same constructor.
func compatClusterSlots(ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), address string) (func(context.Context) ([]goredisclient.ClusterSlot, error), error) {
	client := goredisclient.NewClient(&goredisclient.Options{Addr: address, MaxRetries: -1, ContextTimeoutEnabled: true, Dialer: dial, PoolSize: 1, ReadTimeout: benchTimeout, WriteTimeout: benchTimeout})
	defer client.Close()
	slots, err := client.ClusterSlots(ctx).Result()
	if err != nil {
		return nil, err
	}
	return func(context.Context) ([]goredisclient.ClusterSlot, error) { return slots, nil }, nil
}
