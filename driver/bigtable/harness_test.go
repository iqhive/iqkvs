package bigtable_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	bt "cloud.google.com/go/bigtable"
	"cloud.google.com/go/bigtable/bttest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs/driver/bigtable"
)

// The project and instance every test's tables are in. bttest serves any
// names it is asked for.
const (
	project  = "iqkvs-test"
	instance = "conformance"
)

// emulator is one in-process Bigtable server for the package, with a switch
// that makes it refuse requests, which is how the fault tests reach the
// driver's classification of Unavailable and DeadlineExceeded without a real
// outage.
type emulator struct {
	srv   *bttest.Server
	conn  *grpc.ClientConn
	admin *bt.AdminClient
	fault atomic.Pointer[injected]
	table atomic.Int64
}

// injected is a fault the server returns, for the next count requests of
// the named method, or for every method when method is empty.
type injected struct {
	code   codes.Code
	method string
	count  atomic.Int64
}

var (
	shared     *emulator
	sharedOnce sync.Once
	sharedErr  error
)

// TestMain closes the shared server, so a run leaves no goroutine behind.
func TestMain(m *testing.M) {
	code := m.Run()
	if shared != nil {
		_ = shared.admin.Close()
		_ = shared.conn.Close()
		shared.srv.Close()
	}
	os.Exit(code)
}

// server returns the package's emulator, starting it on first use.
func server(t testing.TB) *emulator {
	t.Helper()
	sharedOnce.Do(func() { shared, sharedErr = startEmulator() })
	if sharedErr != nil {
		t.Fatalf("starting bttest: %v", sharedErr)
	}
	return shared
}

func startEmulator() (*emulator, error) {
	e := &emulator{}
	intercept := func(ctx context.Context, method string) error {
		f := e.fault.Load()
		if f == nil || (f.method != "" && f.method != method) {
			return nil
		}
		if f.count.Add(-1) < 0 {
			return nil
		}
		return status.Error(f.code, "injected by the test harness")
	}
	srv, err := bttest.NewServer("localhost:0",
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			if err := intercept(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return h(ctx, req)
		}),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if err := intercept(ss.Context(), info.FullMethod); err != nil {
				return err
			}
			return h(srv, ss)
		}),
	)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("passthrough:///"+srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srv.Close()
		return nil, err
	}
	admin, err := bt.NewAdminClient(context.Background(), project, instance, option.WithGRPCConn(conn))
	if err != nil {
		_ = conn.Close()
		srv.Close()
		return nil, err
	}
	e.srv, e.conn, e.admin = srv, conn, admin
	return e, nil
}

// inject makes the server refuse the next count requests of method, or of
// every method when method is empty, until the test ends.
func (e *emulator) inject(t testing.TB, code codes.Code, method string, count int64) {
	t.Helper()
	f := &injected{code: code, method: method}
	f.count.Store(count)
	e.fault.Store(f)
	t.Cleanup(func() { e.fault.Store(nil) })
}

// newTable creates a table with the families given, cfn when none are, and
// returns its name. Every store in the tests gets a table of its own.
func (e *emulator) newTable(t testing.TB, families ...string) string {
	t.Helper()
	if len(families) == 0 {
		families = []string{bigtable.DefaultFamily}
	}
	name := fmt.Sprintf("t%d", e.table.Add(1))
	ctx := context.Background()
	if err := e.admin.CreateTable(ctx, name); err != nil {
		t.Fatalf("creating table: %v", err)
	}
	for _, f := range families {
		if err := e.admin.CreateColumnFamily(ctx, name, f); err != nil {
			t.Fatalf("creating family: %v", err)
		}
	}
	t.Cleanup(func() { _ = e.admin.DeleteTable(context.Background(), name) })
	return name
}

// config returns a configuration for a table on the emulator.
func (e *emulator) config(table string) bigtable.Config {
	return bigtable.Config{Project: project, Instance: instance, Table: table, Emulator: e.srv.Addr}
}

// open returns a store over a fresh table, closed when the test ends.
func open(t testing.TB, adjust ...func(*bigtable.Config)) *bigtable.Store {
	t.Helper()
	e := server(t)
	cfg := e.config(e.newTable(t))
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := bigtable.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// rawClient is a client of the library itself, for writing rows as the
// incumbent did and reading them as they are stored.
func (e *emulator) rawClient(t testing.TB) *bt.Client {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+e.srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	c, err := bt.NewClientWithConfig(context.Background(), project, instance,
		bt.ClientConfig{MetricsProvider: bt.NoopMetricsProvider{}}, option.WithGRPCConn(conn))
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = c.Close()
		_ = conn.Close()
	})
	return c
}
