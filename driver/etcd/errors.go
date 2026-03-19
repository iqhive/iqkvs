package etcd

import (
	"errors"
	"fmt"
	"strings"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// ErrCompacted reports that the revision an operation named is no longer held
// by the cluster.
//
// It is the failure that has no portable sentinel and that a caller of this
// backend has to handle: an enumeration pinned to a revision and a subscription
// resumed from one both name a point in history, and a cluster that has
// compacted past it cannot answer. The remedy is always the same, which is to
// start again from the present, so the error carries [iqkvs.KindConflict] and a
// retry class that says an immediate retry of the whole operation will work.
//
// A watch reports the same fact as an event rather than as an error, because a
// subscription that ended would lose the events after the compaction as well;
// see [Store.Watch].
var ErrCompacted = errors.New("iqkvs/etcd: the revision has been compacted")

// ErrNoLease reports a write that asked to keep an expiry the key does not
// have, or that named a lease the cluster has already let go.
var ErrNoLease = errors.New("iqkvs/etcd: the lease does not exist")

// ErrExpiryNotKept reports a write the cluster applied whose expiry this
// driver could not then make whole.
//
// A write whose lease no longer covers its expiry by the time the cluster has
// accepted it is followed by a renewal of that lease, which restores the
// expiry, as the package documentation describes under expiries and leases.
// This is the renewal failing: the lease had ended, by running out or by being
// revoked, so the key may already be gone, or the renewal itself was refused
// or lost on its way. The write was applied all the same, so the error is
// ambiguous and its retry class forbids retrying it automatically. Its kind is
// a conflict when the lease had ended, as wherever this driver meets a lease
// that has gone, and the renewal's own failure otherwise. The renewal runs
// under the caller's context, so a late write that has used up its deadline
// gets this error, with a timeout's kind, even when its lease still covers
// most of the expiry. As with every error
// this driver returns, no result of the operation comes with it, so a Swap's
// previous value, an Increment's new value and a CompareAndSwap's version are
// not reported even though the write that produced them was made. A caller
// for whom the key matters reads it back.
var ErrExpiryNotKept = errors.New("iqkvs/etcd: the write was applied and its expiry could not be kept")

// classify turns a client library error into the judgement every driver has to
// make: what kind of failure it was, whether a retry could help, and whether a
// write may have been applied anyway.
//
// The cluster's own errors are the part that is specific to this backend. Every
// transport failure goes to [driverutil.Classify], where the ambiguity rule is
// written once for every driver in the repository.
//
// The distinction that matters most here is between a request the cluster
// refused and one it may have applied. etcd answers a write during a leader
// change with a timeout or with the leader having changed, and in both cases
// the write may already be in the raft log: nothing in this driver retries such
// a write, and the classification is how a caller is told not to either.
//
// sent says whether the request had reached the connection. A caller that
// cannot tell must pass true, because a write that may have been applied must
// not be retried automatically.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	if err == nil {
		return driverutil.Classification{}
	}
	err = asEtcdError(err)

	switch {
	case errors.Is(err, ErrCompacted), errors.Is(err, rpctypes.ErrCompacted):
		// The revision is gone. Nothing was written and nothing is wrong with
		// the cluster: the caller named a point in history that has been
		// discarded, and starting again from the present succeeds.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate}
	case errors.Is(err, rpctypes.ErrFutureRev):
		// A revision the cluster has not reached. On a member that is behind
		// this is temporary; on a caller's own arithmetic it is a mistake. The
		// weaker reading is the safe one, because retrying a read costs a round
		// trip and changes nothing.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff}
	case errors.Is(err, rpctypes.ErrLeaseNotFound), errors.Is(err, ErrNoLease):
		// The lease expired between being chosen and being used. The write did
		// not happen, and granting another lease and writing again succeeds.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate}
	case errors.Is(err, rpctypes.ErrNoSpace):
		// The cluster's backend quota is full: every write that stores data,
		// and every lease grant, is refused until somebody compacts and
		// defragments or raises the quota and disarms the alarm.
		//
		// It is not a refusal that shows the write did not happen. The server
		// refuses a write for its quota before proposing it, and again while
		// applying it once the alarm is raised, but it applies the write that
		// crossed the quota and then gives it this same error (quotaApplierV3
		// in server/etcdserver/apply/apply.go at v3.6.14), and the client
		// cannot tell the three apart. So a write that was sent may have been
		// applied, and is reported the way the error model reports every such
		// write: ambiguous, and unsafe to retry.
		//
		// A write that never left is not in doubt: it was not applied, and the
		// same write succeeds once somebody has freed space, so it may be
		// retried after a pause. That is the write whose lease the cluster
		// refused to grant, which is asked for before the write is sent; see
		// wrapLeaseError. A read never meets the refusal.
		switch {
		case isWrite && sent:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryUnsafe, Ambiguous: true}
		case isWrite:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
		default:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryNever}
		}
	case errors.Is(err, rpctypes.ErrTooManyRequests):
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case errors.Is(err, rpctypes.ErrTooManyOps), errors.Is(err, rpctypes.ErrRequestTooLarge),
		errors.Is(err, rpctypes.ErrEmptyKey), errors.Is(err, rpctypes.ErrDuplicateKey),
		errors.Is(err, rpctypes.ErrInvalidSortOption), errors.Is(err, rpctypes.ErrLeaseTTLTooLarge):
		// The cluster read the request and said the request was wrong. None of
		// these becomes right by being sent again.
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case errors.Is(err, rpctypes.ErrCorrupt):
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case errors.Is(err, clientv3.ErrNoAvailableEndpoints):
		// No connection was made, so nothing was sent and nothing was applied.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	}

	if permissionDenied(err) {
		// A credential that may not do this. It is a fact about the deployment
		// rather than about the cluster's health, and nothing is retried.
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	}

	if code, ok := grpcCode(err); ok {
		return classifyCode(code, isWrite, sent)
	}
	return driverutil.Classify(err, isWrite, sent)
}

// asEtcdError turns a transport status the cluster produced into the client
// library's own error type, and leaves everything else alone.
//
// The client library does this for the calls it makes, but not for every path a
// response reaches a caller by: a watch's cancellation reason and an error read
// out of a transaction's own reply arrive as a plain status. Normalising before
// the comparisons below means one list of causes rather than one list and a
// second list of the same causes spelled as text.
func asEtcdError(err error) error {
	if errors.As(err, new(rpctypes.EtcdError)) {
		return err
	}
	if converted := rpctypes.Error(err); converted != nil {
		if _, ok := converted.(rpctypes.EtcdError); ok { //nolint:errorlint // the conversion returns the concrete type or the input unchanged
			return converted
		}
	}
	return err
}

// classifyCode maps what the transport said about a request whose own error the
// driver does not recognise.
//
// It is deliberately coarse. The named errors above are the ones a caller
// branches on; this is the net that keeps an unrecognised failure from being
// reported as unknown when the code already says whether it is an outage, a
// deadline or a refusal.
func classifyCode(code codes.Code, isWrite, sent bool) driverutil.Classification {
	switch code {
	case codes.Unavailable:
		// A leader change, a stopped member or a request that timed out inside
		// the cluster all arrive here. A write may already be in the log.
		return driverutil.Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     retryClass(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	case codes.DeadlineExceeded:
		return driverutil.Classification{
			Kind:      iqkvs.KindTimeout,
			Retry:     retryClass(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	case codes.Canceled:
		return driverutil.Classification{
			Kind:      iqkvs.KindTimeout,
			Retry:     iqkvs.RetryNever,
			Ambiguous: isWrite && sent,
		}
	case codes.ResourceExhausted:
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case codes.InvalidArgument, codes.OutOfRange, codes.PermissionDenied,
		codes.Unauthenticated, codes.FailedPrecondition, codes.NotFound:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case codes.DataLoss:
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case codes.Unimplemented:
		return driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}
	default:
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever}
	}
}

// retryClass says whether a failure of this shape may be retried automatically.
//
// A write that may have been applied never may, because retrying it applies it
// twice; a read always may, because reading twice costs a round trip and
// changes nothing. It is the same rule [driverutil.Classify] applies to a
// transport error, applied here to a cluster's own.
func retryClass(isWrite, sent bool) iqkvs.RetryClass {
	if isWrite && sent {
		return iqkvs.RetryUnsafe
	}
	return iqkvs.RetryBackoff
}

// grpcCode returns the transport's own code for an error, when it has one.
//
// status.FromError reports a code for every error, including a plain one, which
// it calls unknown. Telling the two apart matters: an error that is not a
// transport status is one [driverutil.Classify] can say something useful about,
// and reporting it as unknown here would throw that away.
func grpcCode(err error) (codes.Code, bool) {
	var etcdErr rpctypes.EtcdError
	if errors.As(err, &etcdErr) {
		return etcdErr.Code(), true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	return codes.Unknown, false
}

// permissionDenied reports a credential the cluster would not let do this.
func permissionDenied(err error) bool {
	return errors.Is(err, rpctypes.ErrPermissionDenied) ||
		errors.Is(err, rpctypes.ErrAuthFailed) ||
		errors.Is(err, rpctypes.ErrInvalidAuthToken) ||
		errors.Is(err, rpctypes.ErrUserEmpty) ||
		errors.Is(err, rpctypes.ErrAuthNotEnabled)
}

// wrap turns a client library error into the portable one, classifying it.
//
// isWrite and sent are what decide whether a failure is ambiguous: a write that
// reached the cluster and then lost its leader may have been applied, and
// nothing in this repository retries such an operation on the caller's behalf.
//
// The scrub happens between the classification and the wrapping, so that both
// judgements are made on the error the client library returned and whatever is
// added to the chain afterwards survives it.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite, sent bool) error {
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	compacted := errors.Is(err, rpctypes.ErrCompacted)
	err = s.cfg.scrub(err)
	if compacted {
		err = fmt.Errorf("%w: %w", ErrCompacted, err)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// conflict reports a conditional operation that did not hold, or a bounded
// retry loop that ran out of attempts.
//
// It carries [iqkvs.ErrConflict] rather than a backend error because there is
// no backend error: the cluster answered, the comparison was false, and the
// caller's expectation about the key was wrong.
func conflict(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: %s", iqkvs.ErrConflict, reason),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
}

// invalid reports a caller's mistake this driver detected before sending
// anything.
func invalid(op iqkvs.Operation, sentinel error, reason string) error {
	return driverutil.Invalid(op, driverName, fmt.Errorf("%w: %s", sentinel, reason))
}

// unsupported reports an operation this store's configuration does not offer.
//
// It carries [iqkvs.KindUnsupported] rather than the invalid kind, because a
// caller distinguishing an operation this store cannot perform from an argument
// it did not like reads the kind and not the text.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// secrets returns the values in this configuration that must never appear in an
// error, a log, a trace or a metric.
//
// The password is the whole of the list because it is the whole of what leaves
// this process as an argument. The transport security material is bytes handed
// to the transport and never written into a request, and the renderer already
// prints a byte slice's length rather than its contents.
//
// An endpoint is on the list when it carries credentials in its own text, which
// the client library accepts and which a caller copying a URL out of a
// deployment tool writes. The cluster quotes the endpoint back in a dial
// failure, so that text is the second place a credential travels.
func (c Config) secrets() []string {
	var out []string
	if c.Password != "" {
		out = append(out, c.Password)
	}
	for _, endpoint := range c.Endpoints {
		if credential, ok := endpointCredential(endpoint); ok {
			out = append(out, credential)
		}
	}
	return out
}

// endpointCredential returns the credential embedded in an endpoint's userinfo,
// when there is one.
//
// It is parsed by hand rather than with net/url because the endpoints this
// driver is given are mostly not URLs, and a parser that failed on host:port
// would leave the case this exists for unhandled.
func endpointCredential(endpoint string) (string, bool) {
	_, rest, ok := strings.Cut(endpoint, "://")
	if !ok {
		rest = endpoint
	}
	userinfo, _, ok := strings.Cut(rest, "@")
	if !ok {
		return "", false
	}
	_, password, ok := strings.Cut(userinfo, ":")
	if !ok || password == "" {
		return "", false
	}
	return password, true
}

// redactedText is what replaces a credential in text that is about to be
// logged. It is the same marker the configuration renderer uses, so an operator
// reading either sees the same thing where a secret was.
const redactedText = "***"

// shortestCredentialRun is the shortest run of a credential this driver will
// look for in an error.
//
// A backend that quotes back the input it did not understand may truncate it,
// so the text can carry a prefix of the password rather than the whole of it,
// and a scrub that looked only for the whole would leave that prefix behind.
// The floor is here because below it the search stops protecting anything: a
// run of a few characters occurs in text that is nobody's credential, and
// replacing it would destroy the message without hiding a secret that was never
// recoverable from that much of it.
const shortestCredentialRun = 8

// scrub removes this configuration's credentials from an error.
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
// can be unwrapped is an error somebody prints, and the whole point of this type
// is that the text it replaced is not printable anywhere. What the failure was
// is preserved in the classification the driver attaches beside it, which is
// what a caller branches on.
type scrubbedError struct{ text string }

// Error returns the text with every credential replaced.
func (e *scrubbedError) Error() string { return e.text }
