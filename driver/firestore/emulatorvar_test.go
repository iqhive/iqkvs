package firestore

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	vkit "cloud.google.com/go/firestore/apiv1"
	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"

	"github.com/iqhive/iqkvs"
)

// serveTCP starts the stub on a loopback TCP port, which is what an Emulator
// address names, and returns the address.
func (s *stub) serveTCP(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	srv := grpc.NewServer()
	pb.RegisterFirestoreServer(srv, s)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().String()
}

// FIRESTORE_EMULATOR_HOST is read only to refuse. With it set and no Emulator,
// Open and New refuse before any request, whatever else the configuration
// lends, with a configuration error that names the variable and not its value.
// Unset, or set to nothing, it changes nothing. With Emulator set, the store
// reaches the address Emulator names and never the one the variable holds.
func TestStubTheEmulatorVariableIsReadOnlyToRefuse(t *testing.T) {
	// decoy is where the variable points: a server that counts what reaches
	// it, which must be nothing in every case below.
	decoy := &stub{}
	decoyAddr := decoy.serveTCP(t)
	refusedBefore := func(t *testing.T, s *stub, err error) {
		t.Helper()
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("Open with the variable set and no Emulator returned %v, want ErrInvalidArgument", err)
		}
		var op *iqkvs.OpError
		if !errors.As(err, &op) || op.Operation != iqkvs.OpOpen || op.Kind != iqkvs.KindInvalid || op.Retry != iqkvs.RetryNever {
			t.Errorf("the refusal is %#v, want an Open configuration error that is never retried", op)
		}
		if msg := err.Error(); !strings.Contains(msg, emulatorHostVariable) || strings.Contains(msg, decoyAddr) {
			t.Errorf("the refusal does not name the variable, or quotes what it holds: %q", msg)
		}
		if n := s.total(); n != 0 {
			t.Errorf("the refused Open sent %d requests", n)
		}
	}

	// A lent client or connection goes where its lender dialled it, and
	// Emulator cannot be set beside it, so its refusal says to unset the
	// variable, and neither claims production nor offers Emulator.
	lentRefusal := func(t *testing.T, err error) {
		t.Helper()
		msg := err.Error()
		if !strings.Contains(msg, "unset the variable") || strings.Contains(msg, "reach Firestore itself") || strings.Contains(msg, "set Emulator") {
			t.Errorf("the refusal of a lent client or connection does not say to unset the variable, or claims production: %q", msg)
		}
	}

	t.Run("SetWithALentConnection", func(t *testing.T) {
		t.Setenv(emulatorHostVariable, decoyAddr)
		s := &stub{}
		st, err := openStub(t, s)
		if st != nil {
			t.Fatal("Open returned a store beside its refusal")
		}
		refusedBefore(t, s, err)
		lentRefusal(t, err)
	})

	t.Run("SetWithoutEmulator", func(t *testing.T) {
		// A store the driver would dial itself, to Firestore's endpoint:
		// the refusal comes before the dial, so nothing is reached.
		t.Setenv(emulatorHostVariable, decoyAddr)
		s := &stub{}
		st, err := Open(t.Context(), Config{ProjectID: "p", Collection: "kv"})
		if st != nil {
			t.Fatal("Open returned a store beside its refusal")
		}
		refusedBefore(t, s, err)
		if msg := err.Error(); !strings.Contains(msg, "set Emulator") || strings.Contains(msg, "lent") {
			t.Errorf("the refusal of a store the driver dials does not say to set Emulator: %q", msg)
		}
	})

	t.Run("SetWithALentClient", func(t *testing.T) {
		t.Setenv(emulatorHostVariable, decoyAddr)
		s := &stub{}
		conn := s.serve(t)
		client, err := vkit.NewClient(context.Background(), option.WithGRPCConn(conn), option.WithoutAuthentication())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		_, err = Open(t.Context(), Config{ProjectID: "p", Collection: "kv", Client: client})
		refusedBefore(t, s, err)
		lentRefusal(t, err)
		// Emulator cannot be set beside a lent client, so unsetting the
		// variable is the only way out, which is what the refusal says.
		if _, err := Open(t.Context(), Config{ProjectID: "p", Collection: "kv", Client: client, Emulator: "127.0.0.1:1"}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("Emulator beside a lent client returned %v, want a refusal", err)
		}
	})

	t.Run("SetThroughNew", func(t *testing.T) {
		t.Setenv(emulatorHostVariable, decoyAddr)
		s := &stub{}
		conn := s.serve(t)
		ms, err := New(t.Context(), Config{
			ProjectID: "p", Collection: "kv",
			ClientOptions: []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
		})
		if ms != nil {
			t.Fatal("New returned a store beside its refusal")
		}
		refusedBefore(t, s, err)
		lentRefusal(t, err)
	})

	t.Run("SetBesideAContextAlreadyEnded", func(t *testing.T) {
		// The refusal is decided from the configuration and the environment,
		// before the context is looked at, so it is the same answer however
		// the call was going to end.
		t.Setenv(emulatorHostVariable, decoyAddr)
		s := &stub{}
		conn := s.serve(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := Open(ctx, Config{
			ProjectID: "p", Collection: "kv",
			ClientOptions: []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
		})
		refusedBefore(t, s, err)
	})

	t.Run("Unset", func(t *testing.T) {
		t.Setenv(emulatorHostVariable, "")
		mustOpenStub(t, &stub{})
	})

	t.Run("SetWithEmulator", func(t *testing.T) {
		t.Setenv(emulatorHostVariable, decoyAddr)
		s := &stub{}
		addr := s.serveTCP(t)
		st, err := Open(t.Context(), Config{ProjectID: "p", Collection: "kv", Emulator: addr})
		if err != nil {
			t.Fatalf("Open with Emulator set beside the variable returned %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if err := st.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if s.count("Commit") != 1 {
			t.Errorf("the emulator Emulator names received %d commits, want 1", s.count("Commit"))
		}
	})

	if n := decoy.total(); n != 0 {
		t.Errorf("the address the variable holds received %d requests", n)
	}
}
