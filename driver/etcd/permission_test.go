package etcd

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestPermissionDeniedRecognisesTheServersRefusals holds the one link between
// a server's refusal and a denied diagnostic that no running server here can
// provoke any longer.
//
// probeStatus hands a refusal to driverutil.Denied only when permissionDenied
// says it is one, and driverutil's own tests hold what a denied diagnostic
// does to the descriptor. Until etcd 3.6.14 the access-control integration
// test provoked a refused Status for real; that server admits any
// authenticated user to Status, so the refusal now arrives only from an older
// server, and this is what says it would still be read as one.
//
// Each refusal is built the way the client builds what arrives on the wire,
// through rpctypes.Error over the gRPC status the server sends, because a
// test over the sentinel value alone would pass for a classifier that never
// saw the form a real call returns.
func TestPermissionDeniedRecognisesTheServersRefusals(t *testing.T) {
	fromWire := func(c codes.Code, msg string) error { return rpctypes.Error(status.Error(c, msg)) }

	refusals := map[string]error{
		"permission denied, which is what a maintenance call returns to a user it will not admit": fromWire(
			codes.PermissionDenied, "etcdserver: permission denied"),
		"an empty user, which is what a server with authentication returns to a request without one": fromWire(
			codes.InvalidArgument, "etcdserver: user name is empty"),
		"a failed authentication": fromWire(
			codes.InvalidArgument, "etcdserver: authentication failed, invalid user ID or password"),
		"an invalid token": fromWire(
			codes.Unauthenticated, "etcdserver: invalid auth token"),
	}
	for name, err := range refusals {
		if !permissionDenied(err) {
			t.Errorf("%s is not recognised as a refusal: %v", name, err)
		}
		if wrapped := fmt.Errorf("status on 127.0.0.1:2379: %w", err); !permissionDenied(wrapped) {
			t.Errorf("%s is not recognised once wrapped, which is how a call site passes it on", name)
		}
	}

	// A failure that is not a refusal must not become one, or a store that
	// could not reach its cluster would publish the capability as refused
	// rather than report that the probe failed.
	others := map[string]error{
		"an unavailable member": fromWire(codes.Unavailable, "etcdserver: leader changed"),
		"a deadline":            context.DeadlineExceeded,
		"an error of no kind":   errors.New("connection reset by peer"),
		"no error":              nil,
	}
	for name, err := range others {
		if permissionDenied(err) {
			t.Errorf("%s is read as a refusal: %v", name, err)
		}
	}
}
