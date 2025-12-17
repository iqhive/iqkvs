package redis

import (
	"errors"
	"fmt"
	"net"
	"strings"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
// requestReachedTheSocket reports whether a failure happened after the request
// was written.
//
// A caller cannot tell, so every write site passes true, which is the safe
// answer: a write that may have been applied must not be retried automatically.
// The one signal a client library's errors carry that settles it the other way
// is the operation the network error names. A failure whose operation is the
// dial happened before there was a connection to write to, so the request
// certainly did not leave this process, and calling such a write ambiguous
// tells a caller to reconcile a write that never happened. The fault injection
// in dev/integration found exactly that: a connection refused before the
// request was sent, classified as ambiguous and not retryable.
//
// A failure the store's own dial function returned settles it the same way.
// The client library dials through it (conns.go), and rueidisDial completes a
// TLS handshake before it hands a connection back, so a handshake the server
// refused is a failure of the dial too, which the network error does not name
// as one. Its shape alone cannot say so: an alert after a request was written
// takes the same shape, and a reply the client could not decrypt is one, after
// the server applied the write. Over a borrowed client the dial function is
// the caller's, and such a failure keeps the assumption.
//
// It is deliberately narrow. Anything the library does not describe as a dial
// keeps the assumption the caller passed in, because the cost of being wrong in
// the other direction is a retried write.
func requestReachedTheSocket(err error, assumed bool) bool {
	if errors.As(err, new(*dialError)) {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return false
	}
	return assumed
}

// dialError is a failure of the store's own dial function: whatever it is, it
// happened before there was a connection to write a request to.
type dialError struct{ err error }

// Error is the dial's own error's text.
func (e *dialError) Error() string { return e.err.Error() }

// Unwrap returns the dial's own error, so that the classifier, and the client
// library, read what failed.
func (e *dialError) Unwrap() error { return e.err }

func classify(err error, isWrite, sent bool) driverutil.Classification {
	sent = requestReachedTheSocket(err, sent)

	switch {
	case err == nil:
		return driverutil.Classification{}
	case errors.Is(err, rueidis.ErrClosing):
		// The client is shutting down or could not reach the server at all.
		// Nothing was applied, because nothing was accepted.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	}

	var redisErr *rueidis.RedisError
	ok := errors.As(err, &redisErr)
	if !ok {
		return driverutil.Classify(err, isWrite, sent)
	}

	// Everything below here is a reply the server sent, which means the server
	// received the command and decided. There is no ambiguity in any of them:
	// a refusal is a refusal, and the write either happened or was refused.
	if redisErr.IsNil() {
		// A nil reply is a miss, and a miss is not a failure. Reaching this
		// means a call read one without checking, so it is reported as an
		// internal defect rather than passed off as a backend problem.
		return driverutil.Classification{Kind: iqkvs.KindInternal, Retry: iqkvs.RetryNever}
	}
	if _, moved := redisErr.IsMoved(); moved {
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryImmediate}
	}
	if _, ask := redisErr.IsAsk(); ask {
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryImmediate}
	}

	text := redisErr.Error()
	if refusedUntilItClears(text) {
		// The server refused the command before running it, for a condition
		// of its own that ends; refusedUntilItClears names each. Nothing was
		// applied, so a write is not ambiguous, and the same command succeeds
		// once the condition has passed.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	}
	switch {
	case strings.HasPrefix(text, "OOM"):
		// The server is at its memory limit with a policy that refuses writes
		// rather than evicting. The command did not take effect.
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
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

// refusedUntilItClears reports a server reply that refuses a command before
// running it, for a condition of the server that ends by itself or at an
// operator's hand.
//
// The server checks each of these before it executes the command, and a
// command it refuses changes nothing, so a write refused this way certainly did
// not happen and the same write succeeds once the condition has passed. Inside
// a script the server makes the same checks only until the script's first
// write, and the refusal ends the script, so a script refused this way wrote
// nothing either. An EXEC the server refused for one of them names it after
// "because of:", and ran none of the transaction's commands.
//
// A code is the reply's first word rather than a prefix of it, because BUSYKEY
// and BUSYGROUP begin with BUSY and are neither transient nor about the server.
//
// The other Redis driver has the same list, because the judgement is about what
// the server said rather than which library carried it, and a test in the
// development module drives each of these replies through both drivers.
func refusedUntilItClears(text string) bool {
	if reason, ok := strings.CutPrefix(text, execAbortedBecauseOf); ok {
		text = reason
	}
	if strings.TrimPrefix(text, "ERR ") == maxClientsReached {
		// The server refused the connection as it was opened, because it holds
		// as many clients as it is configured for, and closed it without
		// reading anything sent on it.
		return true
	}
	code, _, _ := strings.Cut(text, " ")
	switch code {
	case "LOADING":
		// The server is reading its dataset from disk and will answer shortly.
		return true
	case "BUSY":
		// A script, a function or a module command has run past the busy
		// threshold, and the server refuses nearly everything else until it
		// ends or is killed.
		return true
	case "MISCONF":
		// The server could not persist to disk and is configured to refuse
		// writes until it can, which a successful save or an operator ends.
		return true
	case "NOREPLICAS":
		// Fewer replicas are connected and current than min-replicas-to-write
		// asks for, and the server refuses writes until they are back.
		return true
	case "READONLY", "MASTERDOWN":
		// A replica: a primary demoted underneath this connection, or a
		// replica that has lost its primary and is configured not to serve
		// stale data. The write did not happen here and may happen after a
		// failover.
		return true
	case "CLUSTERDOWN", "TRYAGAIN":
		// A cluster that cannot serve the slot, or a slot being migrated under
		// a command that names several keys.
		return true
	default:
		return false
	}
}

// execAbortedBecauseOf begins the server's reply to an EXEC it refused, ahead
// of the refusal it would have given a command on its own.
const execAbortedBecauseOf = "EXECABORT Transaction discarded because of: "

// maxClientsReached is the whole of the reply a server at its connection limit
// writes to a connection it then closes, after the ERR that begins it. It is
// matched exactly because ERR is also how a malformed command is answered, and
// without the ERR because rueidis removes it from every reply and go-redis
// keeps it.
const maxClientsReached = "max number of clients reached"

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
	var redisErr *rueidis.RedisError
	ok := errors.As(err, &redisErr)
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
