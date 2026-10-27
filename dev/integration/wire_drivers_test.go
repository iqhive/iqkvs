package integration

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredisclient "github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/memcached"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// wireKeyLifetime is how long a key a fault run wrote survives.
//
// Every write these subjects make is one the run does not read back, and some
// of them are writes nobody can say happened at all, which is the whole point
// of the ambiguous rows. A prefix that could be enumerated and emptied would
// still not settle those, so the server is asked to forget them instead, and
// this is long enough that a slow run is not deleting its own keys underneath
// itself.
const wireKeyLifetime = time.Minute

// wirePatience is how long a subject waits, of its own accord, for a connection
// to come up and for a reply to arrive.
//
// It has to exceed the point at which the harness cuts a connection, which is
// the hold plus the delay before the cut, and it has to exceed the hold on its
// own, because a connection opened while answers are being held has its
// handshake held too. A subject that gave up before either would have met the
// deadline row rather than the row being run, and would be graded against a
// fault other than the one that happened. Both defaults needed changing to say
// so: the memcached driver's own request bound is exactly the delay before the
// cut, and a two second dial bound is exactly the hold.
//
// Neither is a way of making a row pass. What each of them decides is which
// fault the subject meets, and a run that left them at their defaults was
// grading a race between the client's patience and the harness's timing.
const wirePatience = holdBack + 2*cutAfter

// wirePoolSize is how many connections the subject of the pool row is allowed.
//
// It is two rather than one because one connection is a pool only by courtesy:
// a client that held a single connection and refused a second call would be
// indistinguishable from one that does not pool at all, and the row is about a
// limit rather than about the absence of concurrency.
const wirePoolSize = 2

// wirePoolBound is how long that client waits for a connection to come free
// before it says it has none.
//
// It is far shorter than [holdBack], which is what makes the row decide
// anything: the connections are held for the hold, so a client whose bound
// outlasted it would be answered rather than starved. It is not a deadline the
// caller sets, and that is the point of the row: the caller waits the ordinary
// patience and the client gives up first, saying capacity rather than timeout.
const wirePoolBound = 500 * time.Millisecond

// driverSubject issues one write through a real driver and hands back the error
// the driver classified.
//
// The store is opened per address and kept, which is what [Subject] asks for and
// what the rows need: the address is the variable, so a subject holding one
// store could be held to only the rows that point at the proxy, and a subject
// that opened a store per call would meet every fault with an empty connection
// pool, which is the state of a process that has not started rather than of one
// that is running.
//
// The health check is off in every configuration below. It is not a way of
// avoiding a failure: a driver that reached its backend at Open would report an
// unreachable address there rather than at the write, and the row is about what
// a caller is told when a call fails. Turning it off also turns the probe off,
// so no run here asks a shared server about its own configuration.
type driverSubject struct {
	prefix  string
	open    func(ctx context.Context, addr string) (iqkvs.Store, error)
	counter atomic.Int64

	mu     sync.Mutex
	stores map[string]iqkvs.Store
}

// newDriverSubject builds one and closes every store it opened when the test
// ends.
func newDriverSubject(tb testing.TB, open func(ctx context.Context, addr string) (iqkvs.Store, error)) *driverSubject {
	tb.Helper()

	d := &driverSubject{
		prefix: kvtest.UniquePrefix(tb),
		open:   open,
		stores: map[string]iqkvs.Store{},
	}
	tb.Cleanup(func() { d.close(tb) })
	return d
}

// subject returns the function a wire fault run drives.
func (d *driverSubject) subject() Subject {
	return func(ctx context.Context, addr string) error {
		store, err := d.store(ctx, addr)
		if err != nil {
			// The driver could not be opened against this address, and for a
			// client library that connects when it is constructed that is where
			// an unreachable backend is reported. It is the driver's own
			// classification either way, which is what the row grades.
			return err
		}

		key := d.prefix + "wire-" + strconv.FormatInt(d.counter.Add(1), 10)
		value := wireValue()
		if expiring, ok := store.(iqkvs.TTLWriter); ok {
			return expiring.SetTTL(ctx, key, value, wireKeyLifetime)
		}
		return store.Set(ctx, key, value)
	}
}

// wireValueBytes is how large a value the subjects write.
//
// The row that cuts a connection after the request has gone up knows the
// request went up by counting bytes, and a client library's handshake goes up
// the same wire a moment earlier. A value this size cannot be mistaken for one:
// the largest handshake either Redis library sends is under two hundred bytes,
// and no client here sends anything else unprompted that approaches four
// kibibytes. It is well inside every backend's item limit, memcached's two
// mebibytes included, so it costs the other seven rows nothing.
const wireValueBytes = 4096

// wireValue returns the value the subjects write.
//
// It is a function rather than a package-level slice because a package-level
// slice is package-level state, and a row that appended to it would change what
// every later row wrote.
func wireValue() []byte { return bytes.Repeat([]byte("wire-fault-"), wireValueBytes/11+1) }

// store returns the store for an address, opening it the first time.
//
// The lock is held across the open rather than only around the map, because the
// pool row calls this from several goroutines at once and two of them opening
// two clients would be two pools where the row needs one.
func (d *driverSubject) store(ctx context.Context, addr string) (iqkvs.Store, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if store, ok := d.stores[addr]; ok {
		return store, nil
	}
	store, err := d.open(ctx, addr)
	if err != nil {
		return nil, err
	}
	d.stores[addr] = store
	return store, nil
}

// close releases every store, reporting a failure to close as a failure.
func (d *driverSubject) close(tb testing.TB) {
	tb.Helper()

	d.mu.Lock()
	defer d.mu.Unlock()

	for addr, store := range d.stores {
		managed, ok := store.(iqkvs.ManagedStore)
		if !ok {
			continue
		}
		if err := managed.Close(); err != nil {
			tb.Errorf("closing the store for %s: %v", addr, err)
		}
	}
	d.stores = nil
}

// The password these runs offer and the user they offer it for.
//
// The user does not exist on any server in the compose file, which is what makes
// the refusal happen: a Redis with an access control list refuses a user it has
// never heard of, and it refuses it without being configured to refuse anything
// in particular. The password is a literal in a test file and is therefore not
// a secret in the ordinary sense; it is the string the error must not carry,
// which is what [kvtest.AssertNoSecret] is given, and a driver that echoed the
// server's own complaint back would carry it.
const (
	wireUnknownUser     = "iqkvs-no-such-user"
	wireRefusedPassword = "wire-fault-password-not-in-any-log"
)

// The Redis driver, through the proxy, held to every row it can be held to.
//
// This is what checkpoint 3.2a's last clause asks for and what the green audit
// found was never done: the subject of a wire fault run was a stand-in that
// says in its own comment that a driver replaces it. What changes with a real
// driver is not the harness but the answer: a stand-in writes one command and
// reads one reply, and a driver has a client library between it and the socket
// that decides on its own when to redial, what a failed handshake is, and what
// it hands back when it never got a connection at all.
func TestWireFaultsAgainstTheRedisDriver(t *testing.T) {
	plain := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return redis.Open(ctx, redis.Config{
			Addrs:              []string{addr},
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			// Longer than the hold a row puts on the answer, because a subject
			// that gave up first would turn the row into the deadline row.
			WriteTimeout: wirePatience,
		})
	})
	secure := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return redis.Open(ctx, redis.Config{
			Addrs:              []string{addr},
			TLS:                driverutil.TLS{Enabled: true, InsecureSkipVerify: true},
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			// Longer than the hold a row puts on the answer, because a subject
			// that gave up first would turn the row into the deadline row.
			WriteTimeout: wirePatience,
		})
	})
	refused := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return redis.Open(ctx, redis.Config{
			Addrs:              []string{addr},
			Username:           wireUnknownUser,
			Password:           wireRefusedPassword,
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			// Longer than the hold a row puts on the answer, because a subject
			// that gave up first would turn the row into the deadline row.
			WriteTimeout: wirePatience,
		})
	})

	RunWireFaults(t, WireConfig{
		Service:              Redis7,
		ProxyName:            "iqkvs-wire-faults-driver-redis",
		Port:                 ProxyPorts()[0],
		Subject:              plain.subject(),
		Secure:               secure.subject(),
		Authenticated:        refused.subject(),
		AuthenticatedAddress: Address(t, RedisACL),
		Credentials:          []string{wireRefusedPassword},
		RequestBytes:         wireValueBytes,
		NoPool: "rueidis multiplexes every command it can pipeline onto the connections it keeps per server and takes none of them per call, " +
			"so no number of simultaneous writes is refused for want of one. Config.PoolSize sizes something else, the connections held aside " +
			"for the commands that cannot be pipelined, which in this driver is the transaction an atomic batch with expiries needs; a write is " +
			"not one of those, and a row that exhausted that pool would be exhausting a pool the subject of every other row here never reaches.",
	})
}

// The second Redis driver, held to the same rows over the same proxy.
//
// Two client libraries over one backend is the case the whole cross-driver
// comparison exists for, and a fault is where they are most likely to differ:
// one of them connects when it is constructed and the other when it is first
// used, one multiplexes a single connection and the other holds a pool, and
// neither of those choices is visible to a caller except in what an error says.
func TestWireFaultsAgainstTheGoredisDriver(t *testing.T) {
	plain := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return goredis.Open(ctx, goredis.Config{
			Addrs:              []string{addr},
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			// Longer than the hold a row puts on the answer, because a subject
			// that gave up first would turn the row into the deadline row.
			ReadTimeout:  wirePatience,
			WriteTimeout: wirePatience,
		})
	})
	secure := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return goredis.Open(ctx, goredis.Config{
			Addrs:              []string{addr},
			TLS:                driverutil.TLS{Enabled: true, InsecureSkipVerify: true},
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			// Longer than the hold a row puts on the answer, because a subject
			// that gave up first would turn the row into the deadline row.
			ReadTimeout:  wirePatience,
			WriteTimeout: wirePatience,
		})
	})
	refused := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return goredis.Open(ctx, goredis.Config{
			Addrs:              []string{addr},
			Username:           wireUnknownUser,
			Password:           wireRefusedPassword,
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			// Longer than the hold a row puts on the answer, because a subject
			// that gave up first would turn the row into the deadline row.
			ReadTimeout:  wirePatience,
			WriteTimeout: wirePatience,
		})
	})

	// The subject of the pool row, over a client this test built.
	//
	// It is the one subject here that is not opened through the driver's own
	// constructor, and the reason is a number that constructor cannot pass on.
	// go-redis takes the bound on waiting for a free connection from the bound
	// on waiting for a reply, one second later, and driver/goredis has no field
	// for it because go-redis has no option in its own Config for it either.
	// This row needs the two apart: the connections are held by answers the
	// proxy is delaying for five seconds, so a client that waited a reply's
	// patience for a connection would be served rather than starved, and one
	// that shortened its reply patience to shorten its pool patience would have
	// its holders give up first and hold nothing.
	//
	// Everything else about it is the driver. The store is driver/goredis over
	// the lent client, the write is the same write the other rows make, and the
	// error the row grades is the driver's classification of what its client
	// said. What the row therefore decides is what a caller is told when their
	// own pool is the constraint, which is the one shape of the eight that no
	// subject had ever produced.
	//
	// Retries are off. go-redis treats a pool timeout as retryable and would
	// otherwise ask again for a connection that is still held, so the row would
	// grade a later failure rather than the first one.
	pooled := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		lent := goredisclient.NewClient(&goredisclient.Options{
			Addr:                  addr,
			PoolSize:              wirePoolSize,
			PoolTimeout:           wirePoolBound,
			MaxRetries:            -1,
			ContextTimeoutEnabled: true,
			DialTimeout:           wirePatience,
			ReadTimeout:           wirePatience,
			WriteTimeout:          wirePatience,
		})
		return goredis.New(ctx, lent, goredis.Config{
			Name: "wire-faults",
			// The same two as every other subject here, and for the same
			// reason: a constructor that reached the backend would report an
			// unreachable address at the open rather than at the write, and no
			// run here asks a shared server about its own configuration.
			DisableHealthCheck: true,
			ProbeServer:        new(false),
		})
	})

	RunWireFaults(t, WireConfig{
		Service:              Redis7,
		ProxyName:            "iqkvs-wire-faults-driver-goredis",
		Port:                 ProxyPorts()[1],
		Pooled:               pooled.subject(),
		PoolSize:             wirePoolSize,
		Subject:              plain.subject(),
		Secure:               secure.subject(),
		Authenticated:        refused.subject(),
		AuthenticatedAddress: Address(t, RedisACL),
		Credentials:          []string{wireRefusedPassword},
		RequestBytes:         wireValueBytes,
	})
}

// The memcached driver, whose protocol has no handshake and whose clients this
// repository wrote.
//
// It is the third subject rather than a repetition of the first two because it
// is the one that records, as it writes, whether the request reached the socket,
// and the rows that turn on that question are the rows this run exists for.
// Credentials are absent deliberately: this driver validates them and refuses
// to open rather than sending requests unauthenticated, so there is no subject
// here for the authentication row and it skips with that reason.
func TestWireFaultsAgainstTheMemcachedDriver(t *testing.T) {
	plain := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return memcached.Open(ctx, memcached.Config{
			Addrs:              []string{addr},
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			Timeout:     wirePatience,
		})
	})
	secure := newDriverSubject(t, func(ctx context.Context, addr string) (iqkvs.Store, error) {
		return memcached.Open(ctx, memcached.Config{
			Addrs:              []string{addr},
			TLS:                driverutil.TLS{Enabled: true, InsecureSkipVerify: true},
			DisableHealthCheck: true,
			// A pointer rather than a plain false, because the field tells a
			// caller who said no from one who said nothing.
			ProbeServer: new(false),
			DialTimeout: wirePatience,
			Timeout:     wirePatience,
		})
	})

	RunWireFaults(t, WireConfig{
		Service:      Memcached,
		ProxyName:    "iqkvs-wire-faults-driver-memcached",
		Port:         ProxyPorts()[2],
		Subject:      plain.subject(),
		Secure:       secure.subject(),
		RequestBytes: wireValueBytes,
		NoPool: "this driver's pool bounds how many idle connections it keeps between calls, which is what Config.MaxIdleConns names, and not how many " +
			"calls may be in flight: a call that finds the free list empty dials one of its own. So there is no number of simultaneous calls this " +
			"client refuses, and the shape has nothing here to be about. A bound on connections in flight would be a change to the driver rather " +
			"than a configuration of it, and it is owed to whoever decides that driver's pooling rather than to this run.",
	})
}
