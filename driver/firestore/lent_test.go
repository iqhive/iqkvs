package firestore

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A connection lent in ClientOptions is the caller's, as a lent client is:
// section 7 says Close closes only owned clients, and closing the client the
// store built over the connection would close the connection. A failed Open
// leaves it open too. This also pins the detection of option.WithGRPCConn,
// whose type is unexported: a library release that changed it fails here.
func TestStubALentConnectionSurvivesClose(t *testing.T) {
	s := &stub{}
	conn := s.serve(t)
	lend := func(adjust ...func(*Config)) Config {
		cfg := Config{
			ProjectID: "p", Collection: "kv",
			ClientOptions: []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
		}
		for _, fn := range adjust {
			fn(&cfg)
		}
		return cfg
	}
	st, err := Open(t.Context(), lend())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(st.String(), "client: borrowed") {
		t.Errorf("a store over a lent connection describes itself as %q; want the client borrowed", st.String())
	}
	if !hasNote(st, "the gRPC connection is lent") {
		t.Error("the descriptor of a store over a lent connection does not say the connection is lent")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if conn.GetState() == connectivity.Shutdown {
		t.Fatal("Close shut down a connection the caller lent through ClientOptions")
	}

	s.runQuery = func(int, *pb.RunQueryRequest, pb.Firestore_RunQueryServer) error {
		return status.Error(codes.PermissionDenied, "refused")
	}
	if st, err := Open(t.Context(), lend()); st != nil || err == nil {
		t.Fatalf("Open over a refused probe returned a store %v and %v", st != nil, err)
	}
	if conn.GetState() == connectivity.Shutdown {
		t.Fatal("a failed Open shut down a connection the caller lent through ClientOptions")
	}

	if _, err := Open(t.Context(), lend(func(c *Config) { c.Emulator = "127.0.0.1:1" })); err == nil ||
		!strings.Contains(err.Error(), "lend a gRPC connection and Emulator dials one") {
		t.Errorf("a lent connection beside Emulator opened with %v; want it refused", err)
	}
}

// hasNote reports whether the store's descriptor carries a note containing
// text.
func hasNote(st *Store, text string) bool {
	for _, n := range st.Descriptor().Notes {
		if strings.Contains(n, text) {
			return true
		}
	}
	return false
}

// spanCounter is a tracer provider that counts the spans started through it.
type spanCounter struct {
	noop.TracerProvider
	spans atomic.Int64
}

func (p *spanCounter) Tracer(string, ...trace.TracerOption) trace.Tracer { return countingTracer{p: p} }

type countingTracer struct {
	noop.Tracer
	p *spanCounter
}

func (t countingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.p.spans.Add(1)
	return t.Tracer.Start(ctx, name, opts...)
}

// A client the store builds records no span. The library puts an
// OpenTelemetry handler on every connection it dials unless told not to, and
// that handler gives each call a span on the global tracer provider whose
// status is the server's message, which names the document and so the key.
// the telemetry contract says a driver emits no spans, and rule 5 that keys never appear
// in traces. The store is opened on the path production takes, with the
// library dialling, pointed at a stub on loopback without TLS only so that it
// can be reached.
func TestStubAnOwnedClientRecordsNoSpans(t *testing.T) {
	counter := &spanCounter{}
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(counter)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &stub{}
	srv := grpc.NewServer()
	pb.RegisterFirestoreServer(srv, s)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)

	st, err := Open(t.Context(), Config{ProjectID: "p", Collection: "kv", ClientOptions: []option.ClientOption{
		option.WithEndpoint(l.Addr().String()),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	s.commit = func(int, *pb.CommitRequest) (*pb.CommitResponse, error) {
		return nil, status.Error(codes.AlreadyExists, "entity already exists: "+st.collection+"/"+st.keys.encode("user:alice"))
	}
	_ = st.Set(t.Context(), "user:alice", []byte("v"))
	_, _, _ = st.Get(t.Context(), "user:alice")
	if s.total() == 0 {
		t.Fatal("the store reached the stub with no call, so the test proves nothing")
	}
	if n := counter.spans.Load(); n != 0 {
		t.Errorf("a client the store built recorded %d spans on the global tracer provider", n)
	}
}
