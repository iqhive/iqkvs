package bigtable

import (
	"context"
	"errors"
	"io"
	"sync/atomic"

	"cloud.google.com/go/bigtable/apiv2/bigtablepb"
	"google.golang.org/grpc"
)

// sendOnceKey marks a context whose bulk write must reach the server at most
// once. ApplyBulk takes no option that turns its retries off, and passes the
// caller's context through to the connection, so the context is the one thing
// that can carry the request there. Marking the call rather than the connection
// leaves a caller using [Store.Client] the library's own behaviour.
type sendOnceKey struct{}

// sendOnce is what a marked context holds. reached is set when the interceptor
// saw the call.
type sendOnce struct{ reached atomic.Bool }

// sentOnceError is the failure of a bulk request, with its status out of the
// client library's reach. The library sends the whole request again when it
// recognises the status, whatever the rows carry, and the first request may have
// been applied. It has no Unwrap for that reason; wrap takes the status back
// out.
type sentOnceError struct{ err error }

func (e *sentOnceError) Error() string { return "bigtable: the bulk write failed" }

// interceptSendOnce hides a marked bulk request's failure from the client
// library's retries.
func interceptSendOnce(ctx context.Context, desc *grpc.StreamDesc, conn *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	stream, err := streamer(ctx, desc, conn, method, opts...)
	once, marked := ctx.Value(sendOnceKey{}).(*sendOnce)
	if !marked {
		return stream, err
	}
	once.reached.Store(true)
	if method != bigtablepb.Bigtable_MutateRows_FullMethodName {
		return stream, err
	}
	if err != nil {
		return nil, &sentOnceError{err: err}
	}
	return sendOnceStream{stream}, nil
}

type sendOnceStream struct{ grpc.ClientStream }

// SendMsg sends the request, hiding the status of a failure.
func (s sendOnceStream) SendMsg(m any) error { return hideStatus(s.ClientStream.SendMsg(m)) }

// RecvMsg reads a reply, hiding the status of a failure.
func (s sendOnceStream) RecvMsg(m any) error { return hideStatus(s.ClientStream.RecvMsg(m)) }

// hideStatus leaves io.EOF alone, because it is how a stream says it finished.
func hideStatus(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	return &sentOnceError{err: err}
}
