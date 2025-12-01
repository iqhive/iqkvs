package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/redis/rueidis"
	"net"
	"strings"
	"sync"
)

// errNoSettingReturned reports a CONFIG GET that succeeded and named none of
// the settings asked for, which a proxy that accepts the command and answers
// with an empty map does.
var errNoSettingReturned = errors.New("redis: the server answered CONFIG GET with none of the settings asked for")

// errBulkLimitNotASize reports a server whose proto-max-bulk-len is not a
// number, which a proxy answering the command without meaning it does.
var errBulkLimitNotASize = errors.New("redis: the server's proto-max-bulk-len is not a size")

// classify turns a client library error into the judgement every driver has to
// make: what kind of failure it was, whether a retry could help, and whether a
// write may have been applied anyway.
//
// The server's own errors are the part that is specific to this backend.
// Everything else, which is to say every transport failure, goes to
// [driverutil.Classify], where the ambiguity rule is written once for every
// driver in the repository.
//
// sent says whether the request had reached the connection. A caller that
// cannot tell must pass true, because a write that may have been applied must
// not be retried automatically.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	switch {
	case err == nil:
		return driverutil.Classification{}
	case errors.Is(err, rueidis.ErrClosing):
		// The client is shutting down or could not reach the server at all.
		// Nothing was applied, because nothing was accepted.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	}

	redisErr, ok := errutil.AsType[*rueidis.RedisError](err)
	if !ok {
		return driverutil.Classify(err, isWrite, sent)
	}

	// Everything below here is a reply the server sent, which means the server
	// received the command and decided. There is no ambiguity in any of them:
	// a refusal is a refusal, and the write either happened or was refused.
	switch {
	case redisErr.IsNil():
		// A nil reply is a miss, and a miss is not a failure. Reaching this
		// means a call read one without checking, so it is reported as an
		// internal defect rather than passed off as a backend problem.
		return driverutil.Classification{Kind: iqkvs.KindInternal, Retry: iqkvs.RetryNever}
	case redisErr.IsLoading():
		// The server is reading its dataset from disk and will answer shortly.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	case redisErr.IsClusterDown(), redisErr.IsTryAgain():
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	}
	if _, moved := redisErr.IsMoved(); moved {
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryImmediate}
	}
	if _, ask := redisErr.IsAsk(); ask {
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryImmediate}
	}

	text := redisErr.Error()
	switch {
	case strings.HasPrefix(text, "OOM"):
		// The server is at its memory limit with a policy that refuses writes
		// rather than evicting. The command did not take effect.
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case strings.HasPrefix(text, "READONLY"), strings.HasPrefix(text, "MASTERDOWN"):
		// A replica that was promoted away underneath this connection. The
		// write did not happen here and may happen after a failover.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	case strings.HasPrefix(text, "NOAUTH"), strings.HasPrefix(text, "WRONGPASS"),
		strings.HasPrefix(text, "NOPERM"):
		// The credentials are wrong or insufficient. Retrying with the same
		// ones cannot help, and this library has no other ones.
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case strings.HasPrefix(text, "WRONGTYPE"):
		// The key holds a Redis type this store does not manage, which is
		// somebody else's data in this store's key space.
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case strings.HasPrefix(text, "EXECABORT"):
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate}
	default:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	}
}

// counterError turns the server's refusal of an increment into the portable
// sentinel for it.
//
// The two refusals mean different things and a caller acts on the difference: a
// value that is not a number is data somebody else wrote, and an overflow is a
// counter that has reached the end of its range with its old value intact.
// Neither message carries the value, which is what the error-classification contract requires of an
// error that reaches a log.
func counterError(err error) error {
	if err == nil {
		return nil
	}
	redisErr, ok := errutil.AsType[*rueidis.RedisError](err)
	if !ok {
		return nil
	}
	text := redisErr.Error()
	switch {
	case strings.Contains(text, "not an integer"):
		return iqkvs.ErrNotAnInteger
	case strings.Contains(text, "would overflow"), strings.Contains(text, "out of range"):
		return iqkvs.ErrOverflow
	default:
		return nil
	}
}

// isMiss reports whether an error is the nil reply Redis uses for a key that is
// not there.
//
// It is the single most consequential line in this file. A miss is an ordinary
// outcome reported through a boolean, and a driver that let it through as an
// error would have callers retrying, alerting on and logging the normal case.
func isMiss(err error) bool { return rueidis.IsRedisNil(err) }

// The refusals this driver makes by name.
//
// Each is a capability the descriptor does not claim, refused where a caller
// asks for it anyway. Refusing rather than ignoring is the explicit-capability rule from the
// other end: a store that quietly enumerated forwards when asked for a reverse
// enumeration would answer a question nobody asked, and the answer would look
// right.
var (
	errNoOrderedScan = fmt.Errorf(
		"%w: redis: SCAN has no key order, so a reverse enumeration would be a different set rather than the same one backwards",
		iqkvs.ErrUnsupported)
	errNoRangeScan = fmt.Errorf(
		"%w: redis: SCAN has no key order, so there is nothing for a range bound to be a bound on; MATCH on a prefix is what this backend has",
		iqkvs.ErrUnsupported)
	errNoConsistentScan = fmt.Errorf(
		"%w: redis: SCAN has no snapshot, so an enumeration observes whatever the keyspace was as the cursor passed each part of it",
		iqkvs.ErrUnsupported)
	errNoResumableScan = fmt.Errorf(
		"%w: redis: a SCAN cursor belongs to the node that issued it, so there is no single token an enumeration of a cluster can resume from",
		iqkvs.ErrUnsupported)
	errFlushNotAllowed = fmt.Errorf(
		"%w: redis: FLUSHDB empties the whole database, including keys this store did not write, so Config.AllowFlush has to say so",
		iqkvs.ErrInvalidArgument)
	errUnscopedDelete = fmt.Errorf(
		"%w: redis: the empty prefix matches every key in the database, including keys this store did not write, so it is not a scope within it; Store.FlushDB empties the database and Config.AllowFlush has to permit it",
		iqkvs.ErrInvalidArgument)
	errTransactionPartlyApplied = fmt.Errorf(
		"%w: redis: a command inside the transaction failed when it ran, so the batch that stores every item or none stored some of them; Redis has no rollback and what was applied is applied",
		iqkvs.ErrCorrupt)
	errTransactionDiscarded = fmt.Errorf(
		"%w: redis: the server discarded the transaction, so none of the batch was stored",
		iqkvs.ErrConflict)
	errMisalignedReply = fmt.Errorf(
		"%w: redis: a batch reply had a different number of items from the request, so a value could be attributed to the wrong key",
		iqkvs.ErrCorrupt)
)

// unsupportedScan builds the refusal of an enumeration this backend cannot
// perform, with the kind that says so rather than the one for a caller mistake.
//
// The distinction is what a caller acts on: an invalid argument is a mistake in
// the call, and an unsupported operation is a backend that cannot do it however
// the call is written.
func unsupportedScan(err error) error {
	return driverutil.Wrap(iqkvs.OpScan, driverName, err,
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// redactedText is what replaces a credential in text that is about to be
// logged. It is the same marker the configuration renderer uses, so an operator
// reading either sees the same thing where a secret was.
const redactedText = "***"

// shortestCredentialRun is the shortest run of a credential this driver will
// look for in an error.
//
// A server that quotes the arguments of a command it did not understand
// truncates each of them, so the text can carry a prefix of the password rather
// than the whole of it, and a scrub that looked only for the whole would leave
// that prefix behind. Looking for shorter and shorter prefixes is how that is
// covered, and the floor is here because below it the search stops protecting
// anything: a run of a few characters occurs in text that is nobody's
// credential, and replacing it would destroy the message without hiding a
// secret that was never recoverable from that much of it.
const shortestCredentialRun = 8

// secrets returns the values in this configuration that must never appear in an
// error, a log, a trace or a metric.
//
// The password is the whole of the list because it is the whole of what leaves
// this process as an argument. The transport security material is bytes this
// driver hands to the transport and never writes into a command, so no server
// can quote it back, and the renderer already prints a byte slice's length
// rather than its contents.
func (c Config) secrets() []string {
	if c.Password == "" {
		return nil
	}
	return []string{c.Password}
}

// scrub removes this configuration's credentials from an error.
//
// It exists because of the one exchange where the password is an argument. The
// client library authenticates with HELLO and falls back to AUTH, and a server
// that does not have the command it was sent answers by quoting the arguments
// it did not understand, so the password comes back in the server's own error
// text. Several servers and protocol proxies answer exactly that, and this
// driver already has a branch for the shape, so the credential reached every
// caller that logged the failure.
//
// An error whose text carried a credential is replaced rather than wrapped. A
// wrapped error is still reachable with errors.Unwrap and still prints the
// credential when somebody reaches it, and the guarantee this repository makes
// is about the error and not only about its outermost message. The cost is that
// errors.As no longer reaches the client library's type for that one error,
// which is the error that was about to put a password in a log; every other
// error keeps its chain, because the text is compared before anything is
// replaced and an error that carried no credential is returned unchanged.
func (c Config) scrub(err error) error {
	if err == nil {
		return nil
	}
	secrets := c.secrets()
	if len(secrets) == 0 {
		return err
	}
	text, found := scrubText(err.Error(), secrets)
	if !found {
		return err
	}
	return &scrubbedError{text: text}
}

// scrubText replaces every run of every secret it finds, and reports whether it
// replaced anything.
//
// It works from the longest run down so that a text carrying the whole of a
// credential loses the whole of it rather than a prefix, and it keeps going
// afterwards so that a text carrying two differently truncated copies loses
// both. Removing a run that was never a credential is the right way round for
// text about to be logged.
func scrubText(text string, secrets []string) (string, bool) {
	found := false
	for _, secret := range secrets {
		for length := len(secret); length >= 1; length-- {
			if length < shortestCredentialRun && length != len(secret) {
				break
			}
			run := secret[:length]
			if !strings.Contains(text, run) {
				continue
			}
			text = strings.ReplaceAll(text, run, redactedText)
			found = true
		}
	}
	return text, found
}

// scrubbedError is an error's text with the credentials taken out of it.
//
// It deliberately does not unwrap to the error it was made from: an error that
// can be unwrapped is an error somebody prints, and the whole point of this
// type is that the text it replaced is not printable anywhere. What the failure
// was is preserved in the classification the driver attaches beside it, which
// is what a caller branches on.
type scrubbedError struct{ text string }

// Error returns the text with every credential replaced.
func (e *scrubbedError) Error() string { return e.text }

// connections is the set of connections this store's client holds open.
//
// It exists for two reasons and each of them would have been enough. Section
// 10 requires a remote driver to report its connection count and no Store
// surface does, and the driver report's third item asks a leak check to count
// connections, which nothing portable can see because a client library's pool
// is its own business. Supplying the dial function is the one place a driver
// can see the seam from.
//
// The second reason is [connections.closeRemaining]. The client library's own
// Close waits for the calls in flight and then closes what it is holding, and
// it can return while a connection it was using is still open and the
// goroutines parked on it are still parked. A store whose Close returns has
// released its resources, so what is left is closed here rather than left to
// come apart in its own time.
type connections struct {
	mu   sync.Mutex
	open map[net.Conn]struct{}
}

// newConnections returns an empty set.
func newConnections() *connections { return &connections{open: map[net.Conn]struct{}{}} }

// dial wraps a dial function so that what it returns is counted.
//
// It is a wrapper rather than a dialler of its own because the client library
// decides how to dial: the address, the timeouts, the keep-alive and the
// transport security are all its own, and a driver that dialled for itself
// would be reimplementing them slightly differently.
func (c *connections) dial(
	inner func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error),
) func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
	return func(ctx context.Context, address string, dialer *net.Dialer, config *tls.Config) (net.Conn, error) {
		conn, err := inner(ctx, address, dialer, config)
		if err != nil {
			return nil, err
		}
		return c.track(conn), nil
	}
}

// track records a connection and returns it wrapped so that closing it is
// noticed.
func (c *connections) track(conn net.Conn) net.Conn {
	wrapped := &countedConn{Conn: conn, set: c}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open[wrapped] = struct{}{}
	return wrapped
}

// forget removes a connection that has been closed.
func (c *connections) forget(conn net.Conn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.open, conn)
}

// count returns how many connections are open.
func (c *connections) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.open)
}

// closeRemaining closes whatever the client library left open.
//
// It runs after that library's own Close has returned, so anything still here
// is a connection nothing is going to use again, and the background loops
// parked on it end when it does.
func (c *connections) closeRemaining() {
	c.mu.Lock()
	remaining := make([]net.Conn, 0, len(c.open))
	for conn := range c.open {
		remaining = append(remaining, conn)
	}
	c.mu.Unlock()

	for _, conn := range remaining {
		// The error is the one a connection that is already going away
		// reports, and there is nothing left to do about it.
		_ = conn.Close()
	}
}

// countedConn is one connection, removed from the set when it is closed.
type countedConn struct {
	net.Conn
	set  *connections
	once sync.Once
}

// Close releases the connection and stops counting it. Closing twice is
// ordinary here, because the store closes whatever the client library left.
func (c *countedConn) Close() error {
	c.once.Do(func() { c.set.forget(c) })
	return c.Conn.Close()
}
