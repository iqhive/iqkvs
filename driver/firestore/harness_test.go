package firestore_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	vkit "cloud.google.com/go/firestore/apiv1"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs/driver/firestore"
)

// addrVar names the Firestore emulator's host:port, which make integration
// exports from the compose file's published port.
const addrVar = "IQKVS_FIRESTORE_ADDR"

// project is this test process's own project on the emulator, and every
// test's collection is in it, so that two processes running against one
// emulator never see each other's documents and TestMain can wipe exactly what
// this one wrote.
var project = "iqkvs-it-" + strconv.Itoa(os.Getpid()) + "-" + randomHex(4)

var (
	collections   atomic.Int64
	reachableOnce sync.Once
	reachableErr  error
)

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// TestMain wipes this process's project from the emulator when the tests ran
// against one.
//
// It also clears FIRESTORE_EMULATOR_HOST first. Open refuses when that variable
// is set and Emulator is empty, and most tests here reach a server through a
// lent connection with no Emulator, so a developer's shell that exports it
// would fail them for a reason that has nothing to do with what they test. The
// tests of the refusal set it themselves.
func TestMain(m *testing.M) {
	_ = os.Unsetenv("FIRESTORE_EMULATOR_HOST")
	code := m.Run()
	if liveTarget != nil {
		_ = liveTarget.client.Close()
	}
	if addr := os.Getenv(addrVar); os.Getenv("IQKVS_IT") != "" && addr != "" {
		wipe(addr)
	}
	os.Exit(code)
}

// wipe deletes every document of this process's project, through the
// emulator's own endpoint for it.
func wipe(addr string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete,
		"http://"+addr+"/emulator/v1/projects/"+project+"/databases/(default)/documents", nil)
	if err != nil {
		return
	}
	if resp, err := http.DefaultClient.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}

// emulator returns the emulator's address, or skips when the integration run
// is not asked for. Asked for and unreachable is a failure, not a skip: a run
// that meant to test against the emulator and tested nothing must not pass.
func emulator(t testing.TB) string {
	t.Helper()
	addr := os.Getenv(addrVar)
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		t.Skipf("set IQKVS_IT=1 and %s to the Firestore emulator's address to run against it", addrVar)
	}
	reachableOnce.Do(func() {
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			reachableErr = err
			return
		}
		_ = conn.Close()
	})
	if reachableErr != nil {
		t.Fatalf("IQKVS_IT is set and the Firestore emulator at %s is unreachable: %v", addr, reachableErr)
	}
	return addr
}

// newCollection names a collection no other test uses.
func newCollection() string {
	return fmt.Sprintf("t%d-%s", collections.Add(1), randomHex(3))
}

// config is a configuration for a fresh collection on the emulator.
func config(t testing.TB) firestore.Config {
	t.Helper()
	return firestore.Config{ProjectID: project, Collection: newCollection(), Emulator: emulator(t)}
}

// open returns a store over a fresh collection, closed when the test ends.
func open(t testing.TB, adjust ...func(*firestore.Config)) *firestore.Store {
	t.Helper()
	cfg := config(t)
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := firestore.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// ownerCreds is the emulator's owner credential, for the tests' own
// connections.
type ownerCreds struct{}

func (ownerCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer owner"}, nil
}

func (ownerCreds) RequireTransportSecurity() bool { return false }

// rawClient is a generated client of the emulator of the tests' own, for
// writing and reading documents as they are stored.
func rawClient(t testing.TB) *vkit.Client {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+emulator(t),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(ownerCreds{}))
	if err != nil {
		t.Fatal(err)
	}
	c, err := vkit.NewClient(context.Background(), option.WithGRPCConn(conn), option.WithoutAuthentication())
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

// faults is a connection to the emulator whose client-side interceptors can
// refuse calls of a named method and count every call by method. The
// emulator is a separate process, so this is where a fault is injected.
type faults struct {
	conn   *grpc.ClientConn
	plan   atomic.Pointer[injected]
	mu     sync.Mutex
	counts map[string]int
}

// injected refuses the next count calls of method, or of every method when
// method is empty.
type injected struct {
	code   codes.Code
	method string
	count  atomic.Int64
}

func newFaults(t testing.TB) *faults {
	t.Helper()
	f := &faults{counts: map[string]int{}}
	intercept := func(method string) error {
		f.mu.Lock()
		f.counts[method]++
		f.mu.Unlock()
		p := f.plan.Load()
		if p == nil || (p.method != "" && p.method != method) {
			return nil
		}
		if p.count.Add(-1) < 0 {
			return nil
		}
		return status.Error(p.code, "injected by the test harness for key k01")
	}
	conn, err := grpc.NewClient("passthrough:///"+emulator(t),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithPerRPCCredentials(ownerCreds{}),
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if err := intercept(method); err != nil {
				return err
			}
			return invoker(ctx, method, req, reply, cc, opts...)
		}),
		grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if err := intercept(method); err != nil {
				return nil, err
			}
			return streamer(ctx, desc, cc, method, opts...)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	f.conn = conn
	t.Cleanup(func() { _ = conn.Close() })
	return f
}

// inject makes the connection refuse the next count calls of method until the
// test ends.
func (f *faults) inject(t testing.TB, code codes.Code, method string, count int64) {
	t.Helper()
	p := &injected{code: code, method: method}
	p.count.Store(count)
	f.plan.Store(p)
	t.Cleanup(func() { f.plan.Store(nil) })
}

// calls is how many calls of method the connection has seen, refused or not.
func (f *faults) calls(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.counts[method]
}

// total is how many calls of any method the connection has seen.
func (f *faults) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.counts {
		n += c
	}
	return n
}

// openOver opens a store over the fault connection, as a caller lending a
// connection does.
func (f *faults) openOver(t testing.TB, adjust ...func(*firestore.Config)) *firestore.Store {
	t.Helper()
	cfg := firestore.Config{
		ProjectID: project, Collection: newCollection(),
		ClientOptions: []option.ClientOption{option.WithGRPCConn(f.conn), option.WithoutAuthentication()},
	}
	for _, fn := range adjust {
		fn(&cfg)
	}
	s, err := firestore.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// The methods a fault names.
const (
	methodCommit      = "/google.firestore.v1.Firestore/Commit"
	methodBatchGet    = "/google.firestore.v1.Firestore/BatchGetDocuments"
	methodRunQuery    = "/google.firestore.v1.Firestore/RunQuery"
	methodAggregation = "/google.firestore.v1.Firestore/RunAggregationQuery"
	methodBatchWrite  = "/google.firestore.v1.Firestore/BatchWrite"
	methodBegin       = "/google.firestore.v1.Firestore/BeginTransaction"
	methodRollback    = "/google.firestore.v1.Firestore/Rollback"
)
