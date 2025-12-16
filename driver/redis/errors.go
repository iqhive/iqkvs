package redis

import (
	"errors"
	"fmt"
	"strings"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/errutil"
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
