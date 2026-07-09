package nats

import (
	"errors"
	"fmt"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// classify turns what the client library returned into a portable
// classification.
//
// A publish that timed out waiting for its acknowledgement, or whose
// connection went while it waited, may have been stored: the server can
// persist a message and lose the reply. It is ambiguous, and nothing here
// retries it. A publish no stream answered is not: the client library
// reports ErrNoStreamResponse only when every attempt it made found no
// stream listening, so nothing stored it.
//
// A JetStream API refusal comes as the jetstream package's APIError or, from
// the parts of that package built on the older API, such as a key listing
// and a watch, as the nats package's; both are read the same way.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	ambiguous := isWrite && sent
	retry := iqkvs.RetryBackoff
	if ambiguous {
		retry = iqkvs.RetryUnsafe
	}
	var api *jetstream.APIError
	var legacy *natsgo.APIError
	switch {
	case errors.Is(err, natsgo.ErrTimeout):
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retry, Ambiguous: ambiguous}
	case errors.Is(err, natsgo.ErrNoServers), errors.Is(err, natsgo.ErrNoResponders), errors.Is(err, jetstream.ErrNoStreamResponse):
		// Nothing received the request, so nothing was applied.
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}
	case errors.Is(err, natsgo.ErrConnectionClosed), errors.Is(err, natsgo.ErrConnectionDraining),
		errors.Is(err, natsgo.ErrDisconnected), errors.Is(err, natsgo.ErrConnectionReconnecting):
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retry, Ambiguous: ambiguous}
	case errors.Is(err, natsgo.ErrAuthorization), errors.Is(err, natsgo.ErrAuthExpired),
		errors.Is(err, natsgo.ErrPermissionViolation):
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case errors.Is(err, natsgo.ErrMaxPayload), errors.Is(err, jetstream.ErrInvalidKey):
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case errors.As(err, &api):
		return classifyStatus(api.Code, retry, ambiguous)
	case errors.As(err, &legacy):
		return classifyStatus(legacy.Code, retry, ambiguous)
	}
	return driverutil.Classify(err, isWrite, sent)
}

// classifyStatus reads a JetStream API refusal's status code.
func classifyStatus(code int, retry iqkvs.RetryClass, ambiguous bool) driverutil.Classification {
	switch {
	case code == 503:
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retry, Ambiguous: ambiguous}
	case code == 408:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retry, Ambiguous: ambiguous}
	case code == 429:
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case code >= 400 && code < 500:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	default:
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: ambiguous}
	}
}

// wrap turns a client library error into the portable one.
//
// JetStream's API errors can quote the subject they refused, and a subject
// carries the key, so an API error is reduced to its code before it is
// wrapped. the telemetry contract says keys never appear in error text.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite, sent bool) error {
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	var api *jetstream.APIError
	switch {
	case errors.As(err, &api):
		err = fmt.Errorf("nats: the server answered %d, error code %d", api.Code, api.ErrorCode)
	default:
		var api *natsgo.APIError
		if errors.As(err, &api) {
			err = fmt.Errorf("nats: the server answered %d, error code %d", api.Code, api.ErrorCode)
		}
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// unsupported reports an operation this store's bucket does not offer.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: nats: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}
