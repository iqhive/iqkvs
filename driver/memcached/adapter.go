package memcached

import (
	"context"
	"errors"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bradfitz/gomemcache/memcache"
)

// adapterClient is the maintained third-party text client, adapted.
//
// It is criterion 35's first variant and the only one that adds a
// requirement to this module. It comes first in the plan because it is the
// least code that can prove the seam, and because it is the one variant a
// caller can hand their own client to, which is what forces the constructor
// pair early.
//
// Two things about it are read off the pinned client rather than inherited from
// the memcached protocol choice, which recorded the adapter as having no compare-and-swap token, no
// expiry read and no existence check. At the version this module requires, the
// token is an exported field and a compare-and-swap write is a method, so the
// first of those three is wrong; the other two are right. What the client still
// has no way to express is a delete conditioned on that token, and the portable
// compare-and-swap needs both halves, so this variant claims no version anyway,
// for a different reason from the one recorded.
//
// It also takes no context. Every call bounds itself with the client's own
// timeout and nothing else, so a caller's deadline is honoured by refusing the
// call before it starts and not by interrupting one in flight. That is a
// property of somebody else's API rather than a decision taken here, and it is
// in MAPPING.md beside the rest of what this variant costs.
type adapterClient struct {
	client *memcache.Client
	// counted reports how many connections this driver dialled on the client's
	// behalf, which is possible only for a client this driver built: a borrowed
	// one was dialled before this driver saw it.
	//
	// It is nil for a borrowed client and is the only thing in this type that
	// distinguishes one. Whether a client may be closed is not recorded here:
	// checkpoint 3.1 puts that fact in the ownership value the store carries
	// and prohibits a second copy of it, and a boolean beside it would be the
	// second copy, deciding the same question with nothing holding the two in
	// step.
	counted *connectionCounter
}

// newAdapterClient builds a client of this driver's own.
func newAdapterClient(cfg Config, d dialer) *adapterClient {
	counted := &connectionCounter{}
	client := memcache.New(cfg.Addrs...)
	client.Timeout = cfg.Timeout
	client.MaxIdleConns = cfg.MaxIdleConns
	// The dial is this driver's, so that transport security, the keep-alive
	// interval and the connection count are the same here as in the three
	// clients written in this package. Counting at the dial is the only seam
	// this driver owns in the adapter, and section 10 asks a remote driver
	// for a connection count.
	client.DialContext = func(ctx context.Context, _, address string) (net.Conn, error) {
		nc, err := d.dial(ctx, address)
		if err != nil {
			return nil, err
		}
		return counted.wrap(nc), nil
	}
	return &adapterClient{client: client, counted: counted}
}

// borrowAdapterClient wraps a client the caller created and still owns.
func borrowAdapterClient(client *memcache.Client) *adapterClient {
	return &adapterClient{client: client}
}

// connectionCounter counts the connections opened through a dial function and
// not yet closed, and keeps a handle on each so that they can be released.
//
// The handle is what a count alone would not give. The maintained client's
// Close releases the connections it is holding idle at that moment, and a
// connection that was in use when Close ran is returned to the pool afterwards
// and stays open. A store whose Close has returned has released its resources,
// so whatever the client left goes here. It is the same arrangement the Redis
// driver makes at the same seam, for the same reason.
type connectionCounter struct {
	open atomic.Int64
	// dialled counts every connection opened through this dial function,
	// whether or not it is still open, for the reason [pool] gives beside the
	// same pair: a level cannot show a client that opened a socket, closed it
	// and opened another.
	dialled atomic.Int64

	mu     sync.Mutex
	live   map[*countedConn]struct{}
	closed bool
}

// wrap returns a connection that decrements the count when it is closed.
//
// A dial that finishes after the store has closed is closed at once rather than
// tracked. It is not a hypothetical: the client dials when it needs a
// connection, so a caller whose operation was racing Close can be in the middle
// of one, and a connection nobody is left to close is a socket and a goroutine
// that outlive the store. The flag is read and the connection recorded under
// one lock, so a dial either lands in the list the close is about to walk or
// finds the door shut.
func (c *connectionCounter) wrap(nc net.Conn) net.Conn {
	wrapped := &countedConn{Conn: nc, counter: c}
	// Counted before the door is tried, because the dial happened either way:
	// a connection this driver closes at once because the store has gone is
	// still a connection the client opened.
	c.dialled.Add(1)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		// Marked closed before the socket is, so that the client library
		// closing it afterwards does not take the count below zero.
		wrapped.closed.Store(true)
		_ = nc.Close()
		return wrapped
	}
	if c.live == nil {
		c.live = map[*countedConn]struct{}{}
	}
	c.live[wrapped] = struct{}{}
	c.open.Add(1)
	c.mu.Unlock()
	return wrapped
}

// forget stops tracking a connection that has closed itself.
func (c *connectionCounter) forget(wrapped *countedConn) {
	c.mu.Lock()
	delete(c.live, wrapped)
	c.mu.Unlock()
}

// closeRemaining releases every connection the client left open, and refuses to
// track any dialled afterwards.
func (c *connectionCounter) closeRemaining() {
	c.mu.Lock()
	c.closed = true
	live := make([]*countedConn, 0, len(c.live))
	for wrapped := range c.live {
		live = append(live, wrapped)
	}
	c.mu.Unlock()
	for _, wrapped := range live {
		_ = wrapped.Close()
	}
}

// count reports how many connections are open.
func (c *connectionCounter) count() int { return int(c.open.Load()) }

// dials reports how many connections have been opened altogether.
func (c *connectionCounter) dials() int { return int(c.dialled.Load()) }

// countedConn is a connection whose close is visible to the driver that
// dialled it.
type countedConn struct {
	net.Conn
	counter *connectionCounter
	closed  atomic.Bool
}

// Close closes the connection once and decrements the count once, because a
// client library is entitled to close a connection twice and a count that went
// negative would be worse than no count at all.
func (c *countedConn) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	c.counter.open.Add(-1)
	c.counter.forget(c)
	return c.Conn.Close()
}

// protocol names this implementation.
func (a *adapterClient) protocol() Protocol { return ProtocolAdapter }

// features says what the maintained client can express.
//
// It has a compare-and-swap write and no compare-and-swap delete, which is why
// no version is claimed. It cannot ask about a key without fetching it, cannot
// read an expiry, cannot create a counter in one command, and has no way to
// issue a stats command at all, so the helper does the section 4 diagnostics
// for this variant.
func (a *adapterClient) features() protocolFeatures {
	return protocolFeatures{casWrite: true}
}

// servers is not something the client discloses, which is why this driver asks
// for the addresses even when it borrows a client.
func (a *adapterClient) servers() []string { return nil }

// openConnections reports the connections this driver dialled for the client.
//
// A borrowed client returns minus one: the caller dialled, their pool is
// theirs, and a number invented here would be a number about nothing.
func (a *adapterClient) openConnections() int {
	if a.counted == nil {
		return -1
	}
	return a.counted.count()
}

// operationDials reports how many connections this driver opened for the
// client, for the same reason and with the same answer for a borrowed one.
func (a *adapterClient) operationDials() int {
	if a.counted == nil {
		return -1
	}
	return a.counted.dials()
}

// close releases the client.
//
// It closes whatever it is given and asks no question about ownership, because
// the answer is not this type's to hold: the store carries a
// [driverutil.Ownership] and releases through it, so a borrowed client never
// reaches here at all. A guard here as well would be the same decision taken
// twice, and the copy that stopped being consulted would be the one nothing
// noticed.
//
// The client's own Close is not the whole of it. It releases the connections it
// is holding idle at that moment, and a connection that was in use when Close
// ran is put back into its pool afterwards and stays open, so a store that
// stopped there would return from Close with a socket still open behind it.
// What this driver dialled, this driver closes.
func (a *adapterClient) close() error {
	err := a.client.Close()
	if a.counted != nil {
		a.counted.closeRemaining()
	}
	return err
}

// get reads one key.
func (a *adapterClient) get(_ context.Context, key string, _ bool) (item, bool, error) {
	it, err := a.client.Get(key)
	switch {
	case errors.Is(err, memcache.ErrCacheMiss):
		return item{}, false, nil
	case err != nil:
		return item{}, false, adapterError(err)
	}
	return item{key: it.Key, value: it.Value, flags: it.Flags, cas: it.CasID}, true, nil
}

// getMany reads several keys. The client groups them by server itself, with its
// own hashing, which is not this driver's and is the difference MAPPING.md
// records.
func (a *adapterClient) getMany(_ context.Context, keys []string, fn func(item)) error {
	found, err := a.client.GetMulti(keys)
	if err != nil {
		return adapterError(err)
	}
	// The caller's order is what the results are matched against, so the map
	// is walked through the request rather than iterated: a map's order is
	// deliberately not stable, and a batch whose results came back in a
	// different order every time would be a batch nobody could test.
	for _, key := range keys {
		if it, ok := found[key]; ok {
			fn(item{key: it.Key, value: it.Value, flags: it.Flags, cas: it.CasID})
		}
	}
	return nil
}

// write performs one storage command.
func (a *adapterClient) write(_ context.Context, r writeRequest) (writeOutcome, error) {
	it := &memcache.Item{
		Key:        r.key,
		Value:      r.value,
		Flags:      r.flags,
		Expiration: adapterExpiry(r.expiry),
		CasID:      r.cas,
	}
	var err error
	switch {
	case r.useCAS:
		err = a.client.CompareAndSwap(it)
	case r.mode == modeAdd:
		err = a.client.Add(it)
	case r.mode == modeReplace:
		err = a.client.Replace(it)
	default:
		err = a.client.Set(it)
	}
	switch {
	case err == nil:
		// The client returns no new token from a storage command, so none is
		// reported. This variant claims no version, so nothing reads it.
		return writeOutcome{result: writeStored}, nil
	case errors.Is(err, memcache.ErrNotStored):
		return writeOutcome{result: writeNotStored}, nil
	case errors.Is(err, memcache.ErrCASConflict):
		return writeOutcome{result: writeConflict}, nil
	case errors.Is(err, memcache.ErrCacheMiss):
		return writeOutcome{result: writeMissing}, nil
	default:
		return writeOutcome{}, adapterError(err)
	}
}

// remove deletes one key.
//
// The client has no delete conditioned on a token, which is the half of the
// portable compare-and-swap this variant is missing and the reason it claims no
// version.
func (a *adapterClient) remove(_ context.Context, key string, _ uint64, useCAS bool) (writeResult, error) {
	if useCAS {
		return writeNotStored, errUnsupportedByProtocol(ProtocolAdapter, "delete a key only when a compare-and-swap token still matches")
	}
	err := a.client.Delete(key)
	switch {
	case err == nil:
		return writeStored, nil
	case errors.Is(err, memcache.ErrCacheMiss):
		return writeMissing, nil
	default:
		return writeNotStored, adapterError(err)
	}
}

// touch sets an item's expiry without transferring it.
func (a *adapterClient) touch(_ context.Context, key string, expiry int64) (bool, error) {
	err := a.client.Touch(key, adapterExpiry(expiry))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, memcache.ErrCacheMiss):
		return false, nil
	default:
		return false, adapterError(err)
	}
}

// getAndTouch reads an item and sets its expiry in one command.
func (a *adapterClient) getAndTouch(_ context.Context, key string, expiry int64) (item, bool, error) {
	it, err := a.client.GetAndTouch(key, adapterExpiry(expiry))
	switch {
	case errors.Is(err, memcache.ErrCacheMiss):
		return item{}, false, nil
	case err != nil:
		return item{}, false, adapterError(err)
	}
	return item{key: it.Key, value: it.Value, flags: it.Flags, cas: it.CasID}, true, nil
}

// counter performs one arithmetic command.
//
// The client cannot create a key in the same command, so the store adds it
// first and increments afterwards, which is what [protocolFeatures] says by
// leaving the creating flag unset.
func (a *adapterClient) counter(_ context.Context, r counterRequest) (uint64, bool, error) {
	var (
		value uint64
		err   error
	)
	switch {
	case r.down:
		value, err = a.client.Decrement(r.key, r.delta)
	default:
		value, err = a.client.Increment(r.key, r.delta)
	}
	switch {
	case err == nil:
		return value, true, nil
	case errors.Is(err, memcache.ErrCacheMiss):
		return 0, false, nil
	default:
		return 0, false, adapterError(err)
	}
}

// exists is not something the client can answer.
func (a *adapterClient) exists(context.Context, string) (bool, error) {
	return false, errUnsupportedByProtocol(ProtocolAdapter, "ask whether a key is there without fetching it")
}

// remaining is not something the client can answer.
func (a *adapterClient) remaining(context.Context, string) (time.Duration, bool, uint64, bool, error) {
	return 0, false, 0, false, errUnsupportedByProtocol(ProtocolAdapter, "read an item's remaining expiry")
}

// stats is not something the client can issue, so the helper does it.
func (a *adapterClient) stats(context.Context, string) ([]serverStats, error) {
	return nil, errUnsupportedByProtocol(ProtocolAdapter, "issue a stats command")
}

// flushAll empties every server the client holds.
func (a *adapterClient) flushAll(context.Context) error {
	return adapterError(a.client.FlushAll())
}

// ping verifies that every server the client holds answers.
func (a *adapterClient) ping(context.Context) error {
	return adapterError(a.client.Ping())
}

// adapterExpiry narrows an exptime to the signed field the maintained client
// carries it in.
//
// The protocol's expiry is an unsigned thirty-two bit number and this client's
// field is a signed one, so the two agree up to the start of 2038 and not
// beyond it. A time past that is clamped rather than truncated: truncating it
// would produce a negative number, which memcached reads as an item that has
// already expired, so a caller asking for a very distant expiry would get an
// immediate deletion. Clamping gives them 2038 instead, which is wrong by less
// and is wrong in the direction that keeps data.
func adapterExpiry(expiry int64) int32 {
	if narrowed := expiry32(expiry); narrowed <= math.MaxInt32 {
		return int32(narrowed)
	}
	return math.MaxInt32
}

// adapterError keeps the client's own errors in the chain and gives the ones
// that mean something specific a shape this driver classifies.
//
// The client reports a malformed key and a server's refusal as ordinary errors
// with no type, so errors.As cannot reach them; wrapping the refusal in this
// driver's own type is what lets the classifier tell a server that declined
// from a connection that failed. The client's error stays in the chain either
// way, so errors.As still reaches whatever it declared.
func adapterError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, memcache.ErrServerError) {
		return errors.Join(&ServerError{Text: sanitiseServerText(err.Error())}, err)
	}
	if errors.Is(err, memcache.ErrMalformedKey) {
		return errors.Join(&ClientError{Text: "the client refused the key"}, err)
	}
	return err
}
