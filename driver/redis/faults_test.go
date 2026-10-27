package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// connectionsThisClientMayHold bounds how many calls it takes to be sure the
// client is holding no connection to an address that has gone away.
//
// A client library decides for itself when to discard a connection, so a call
// made just after a server disappears may still be written into a socket whose
// other end has gone, which is a different fault from the one the dial row is
// about. Draining is therefore part of producing the shape rather than a way of
// choosing a convenient error, and this is more connections than this driver
// opens to one address.
const connectionsThisClientMayHold = 8

// theReplyHoldOff is how long the caller of the deadline row waits.
//
// It is short because what must pass is the caller's own deadline rather than
// the store's bound on a reply, and the two are ordered by this being the
// smaller.
const theReplyHoldOff = 150 * time.Millisecond

// TestTheDriverDecidesWhetherTheRequestWasSent holds this driver to the fault
// classification table over failures it causes rather than over failures it
// describes.
//
// The distinction is the whole of the driver report's eighth item. A connection
// refused before the request left means the write certainly did not happen and
// a caller may retry it freely; a connection lost after the request went out
// means nobody knows, and a retry then applies the write a second time.
//
// Every write site in this driver passes the safe assumption, that the request
// was sent, so the only thing that can ever report a failed write as certain is
// [requestReachedTheSocket] reading the failure. A table that stated whether
// the request had been sent, and asked only what the classifier did with the
// answer, could not see that function: it passed with the function present and
// with it absent, and what went unnoticed underneath it was a write that never
// left this process reported to the caller as one that might have been applied.
//
// So each row here causes a real failure through the store's own surface and
// hands back the error the driver produced, with nothing about the transport
// supplied. What may be concluded from each is [kvtest.FaultShapes]'s to say
// rather than this file's, because a driver held to a fault in process and the
// same driver held to one on a wire have to be held to one rule.
//
// That the rows can see it is checkable rather than asserted. Build a copy of
// errors.go whose requestReachedTheSocket hands its argument straight back and
// run this package with go test -overlay mapping errors.go onto that copy: the
// dial row fails, printing the licence it broke. A copy that always answers
// false fails the other two instead, which is what holds the signal to the dial
// rather than letting it widen.
//
// Four of the eight shapes can be caused without a proxy and those are the
// four here. The rest are caused through the stack's toxiproxy by
// TestWireFaultsAgainstTheRedisDriver in dev/integration, and MAPPING.md
// records what each of them classified as. The transport security row is
// caused here by a server that refuses the handshake with an alert, and
// there by a listener that does not speak TLS at all.
func TestTheDriverDecidesWhetherTheRequestWasSent(t *testing.T) {
	for _, row := range []struct {
		shape   string
		produce func(*testing.T) error
	}{
		{shape: "reset-before-request", produce: aWriteWhoseDialIsRefused},
		{shape: "reset-after-request", produce: aWriteTheServerTookAndNeverAnswered},
		{shape: "delay-past-deadline", produce: aWriteWhoseAnswerIsHeldPastTheDeadline},
		{shape: "transport-security", produce: aWriteWhoseHandshakeIsRefused},
	} {
		t.Run(row.shape, func(t *testing.T) {
			shape := theShapeNamed(t, row.shape)
			err := row.produce(t)
			reportTheClassification(t, shape, err)
			kvtest.AssertFaultClassification(t, shape, err)
		})
	}
}

// TestTheSameFaultOnAReadIsNeverAmbiguous is the other half of the judgement,
// which no fault shape states because every shape is written about a write.
//
// A read that lost its connection changed nothing whatever the server did with
// it, so it is never ambiguous and is always safe to issue again. A driver that
// read the transport correctly and then ignored which operation it was carrying
// would stop a caller retrying a read that cost them nothing, so the same
// failure is caused again here under a read.
func TestTheSameFaultOnAReadIsNeverAmbiguous(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)

	closeTheConnectionInsteadOfAnswering(t, h, "GET")

	_, _, err := store.Get(t.Context(), "k")
	if err == nil {
		t.Fatal("a read whose connection was closed before it was answered succeeded")
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the failure is %T rather than an *iqkvs.OpError", err)
	}
	if opErr.Ambiguous {
		t.Errorf("a read that lost its connection is reported as ambiguous: %v", err)
	}
	if !iqkvs.IsRetryable(err) {
		t.Errorf("a read that changed nothing is reported as unsafe to issue again: %v", err)
	}
}

// theShapeNamed returns the row [kvtest.FaultShapes] gives one fault shape.
//
// The licence lives there rather than here so that this driver's answer to a
// fault is compared with one rule wherever the fault was caused. A name that
// table does not carry is a test naming a shape the error model does not have,
// which is worth failing on rather than skipping.
func theShapeNamed(tb testing.TB, name string) kvtest.FaultShape {
	tb.Helper()

	for _, shape := range kvtest.FaultShapes() {
		if shape.Name == name {
			return shape
		}
	}
	tb.Fatalf("kvtest's classification table has no %q shape", name)
	return kvtest.FaultShape{}
}

// reportTheClassification prints what the driver said about a failure.
//
// It is printed on a passing row as well as on a failing one. The question a
// reader of either has is the same, which is what the client library actually
// handed the driver, and answering it by reproducing the run by hand is how a
// disagreement between a harness and a driver goes unexamined. No subject in
// this file is given a credential, so the error's own text is printed.
func reportTheClassification(tb testing.TB, shape kvtest.FaultShape, err error) {
	tb.Helper()

	if err == nil {
		tb.Logf("%s: the call reported success", shape.Name)
		return
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		tb.Logf("%s: the call returned something that is not an *iqkvs.OpError: %v", shape.Name, err)
		return
	}
	tb.Logf("%s: operation=%v driver=%s kind=%v retry=%v ambiguous=%v retryable=%v: %v",
		shape.Name, opErr.Operation, opErr.Driver, opErr.Kind, opErr.Retry,
		iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err), err)
}

// aWriteWhoseDialIsRefused takes the server away under a store that is open and
// returns what a write says once the client holds no connection to it.
//
// The server's own Close waits for every connection it accepted to be closed
// before it returns, so the address is refusing rather than merely unresponsive
// by the time anything is asked of it. That is what makes the failure a dial,
// which is the one signal this client library's errors carry that settles
// whether the request was written.
func aWriteWhoseDialIsRefused(t *testing.T) error {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "warm", []byte("v")); err != nil {
		t.Fatalf("a write to a server that is running failed, so nothing below would be about a fault: %v", err)
	}
	h.server.Close()

	// The calls the dead connections take. A client still holding one writes
	// its request into a socket whose other end has gone, and that failure is
	// genuinely ambiguous: the bytes left this process and nobody can say what
	// became of them. The row is about the call after those, which has no
	// connection to use and whose dial the kernel refuses.
	//
	// Which call that is cannot be settled by counting. This client discards a
	// dead connection from its own background reader rather than on the call
	// that failed, so under load the graded call was sometimes still a write
	// into a socket, and the row failed for a fault it was not about. Waiting
	// for the refused connect grades the same fact every time, and the bound is
	// what still catches a client that never notices.
	attempts := connectionsThisClientMayHold + 1
	var err error
	for range attempts {
		err = store.Set(ctx, "k", []byte("v"))
		switch {
		case err == nil:
			t.Fatalf("a write to a server that has gone succeeded, so this client is holding a "+
				"connection nothing here can take away, after %d calls", attempts)
		case refusedConnect(err):
			return err
		}
	}
	t.Fatalf("this client never reached a connect the kernel refuses in %d calls, so it has not "+
		"noticed the server is gone; the last failure was: %v", attempts, err)
	return nil
}

// aWriteWhoseHandshakeIsRefused opens a store with transport security on
// against a server that takes it, then has the server refuse every handshake
// over the protocol version, and returns what a write says once the client
// has to dial again.
//
// The client library dials when it is built, so the refusal comes after Open,
// as a server restarted with other TLS settings refuses one. The handshake is
// completed inside the dial function this driver wraps, so the request was
// never written, and the network error names no dial: it is the alert the
// server sent.
func aWriteWhoseHandshakeIsRefused(t *testing.T) error {
	mr, rootPEM := secureServer(t)
	front := newTLSFront(t, mr.Addr())
	store, err := Open(t.Context(), Config{
		Addrs:              []string{front.addr()},
		TLS:                driverutil.TLS{Enabled: true, ServerName: serverName, RootCAPEM: rootPEM, MinVersion: tls.VersionTLS13},
		DialTimeout:        time.Second,
		HealthTimeout:      time.Second,
		DisableHealthCheck: true,
		ProbeServer:        new(false),
	})
	if err != nil {
		t.Fatalf("opening a store over transport security: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ctx := t.Context()
	if err := store.Set(ctx, "warm", []byte("v")); err != nil {
		t.Fatalf("a write over transport security failed, so nothing below would be about a fault: %v", err)
	}
	front.refuse()

	// The calls the connections the refusal closed take, as the dial row
	// waits out the ones the server's going took, until a call has to dial.
	attempts := connectionsThisClientMayHold + 1
	for range attempts {
		err = store.Set(ctx, "k", []byte("v"))
		switch {
		case err == nil:
			t.Fatalf("a write succeeded through a server that refuses every handshake, after %d calls", attempts)
		case driverutil.HandshakeFailed(err):
			return err
		}
	}
	t.Fatalf("this client never dialled the server that refuses its handshake in %d calls; the last "+
		"failure was: %v", attempts, err)
	return nil
}

// tlsFront is a listener in front of a server that forwards each connection to
// it until refuse is called, and from then on closes the connections it
// forwarded and answers each new one with a TLS server that supports nothing
// newer than 1.2, which refuses a client that asks for 1.3 with a protocol
// version alert.
type tlsFront struct {
	listener net.Listener
	backend  string

	mu       sync.Mutex
	refusing bool
	open     []net.Conn
	wg       sync.WaitGroup
}

// newTLSFront starts a front for backend that lasts until the test ends.
func newTLSFront(tb testing.TB, backend string) *tlsFront {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening: %v", err)
	}
	f := &tlsFront{listener: listener, backend: backend}
	tb.Cleanup(func() {
		_ = listener.Close()
		f.refuse()
		f.wg.Wait()
	})
	f.wg.Go(f.accept)
	return f
}

// addr is the front's address.
func (f *tlsFront) addr() string { return f.listener.Addr().String() }

// refuse closes every forwarded connection and refuses every handshake after.
func (f *tlsFront) refuse() {
	f.mu.Lock()
	f.refusing = true
	open := f.open
	f.open = nil
	f.mu.Unlock()
	for _, conn := range open {
		_ = conn.Close()
	}
}

// accept serves each connection until the listener closes.
func (f *tlsFront) accept() {
	for {
		conn, err := f.listener.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		refusing := f.refusing
		f.mu.Unlock()
		if refusing {
			f.wg.Go(func() {
				defer func() { _ = conn.Close() }()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				_ = tls.Server(conn, &tls.Config{MaxVersion: tls.VersionTLS12}).Handshake()
			})
			continue
		}
		backend, err := net.Dial("tcp", f.backend)
		if err != nil {
			_ = conn.Close()
			continue
		}
		f.mu.Lock()
		f.open = append(f.open, conn, backend)
		f.mu.Unlock()
		f.wg.Go(func() { _, _ = io.Copy(backend, conn); _ = backend.Close() })
		f.wg.Go(func() { _, _ = io.Copy(conn, backend); _ = conn.Close() })
	}
}

// refusedConnect reports whether err is this platform's report of a connect
// that nothing was listening for.
func refusedConnect(err error) bool { return refusedOn(runtime.GOOS, err) }

// refusedOn is [refusedConnect] for a named platform, so that what Windows
// reports can be read on a machine that is not running it.
//
// Windows reports Winsock's WSAECONNREFUSED, 10061, which package syscall does
// not name. Its syscall.ECONNREFUSED is a number of Go's own that no socket
// call returns, and syscall.Errno.Is does not equate the two, so
// errors.Is(err, syscall.ECONNREFUSED) is false for every connect Windows
// refuses, and the dial row would wait for a refusal it can never see.
// Elsewhere this is exactly that check.
func refusedOn(goos string, err error) bool {
	if goos == "windows" {
		return errors.Is(err, syscall.Errno(10061))
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

// The refusal the dial row waits for is read in each platform's own number.
//
// A real refused connect is read as one wherever this runs, which on Windows
// holds the number above to the system's rather than to this file. The refusal
// Windows reports, built the way Go hands it up there, is read as one on
// Windows and nowhere else, and the platform-blind check missed it.
func TestARefusedConnectIsReadInThePlatformsOwnNumber(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("binding a port to release it: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("releasing the port again: %v", err)
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err == nil {
		_ = conn.Close()
		t.Fatal("a port whose listener was closed accepted a connection")
	}
	if !refusedConnect(err) {
		t.Errorf("a refused connect failed with %v, which is not read as a refusal on %s", err, runtime.GOOS)
	}

	windows := &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connectex", Err: syscall.Errno(10061)}}
	if !refusedOn("windows", windows) {
		t.Error("the refusal Windows reports is not read as one on Windows")
	}
	if refusedOn("linux", windows) || refusedOn("darwin", windows) {
		t.Error("Winsock's number is read as a refusal where no socket call returns it")
	}
}

// aWriteTheServerTookAndNeverAnswered has the server read the command and close
// the connection without replying.
//
// The command reached the server, which is what the shape is defined by: the
// server could have applied it, and this process cannot tell whether it did.
// Nothing about the transport is asserted by arranging it, because the store is
// told nothing; the driver reads the failure its client library reports.
func aWriteTheServerTookAndNeverAnswered(t *testing.T) error {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)

	closeTheConnectionInsteadOfAnswering(t, h, "SET")

	err := store.Set(t.Context(), "k", []byte("v"))
	if err == nil {
		t.Fatal("a write whose connection closed before it was answered succeeded")
	}
	return err
}

// aWriteWhoseAnswerIsHeldPastTheDeadline has the server hold the reply until
// the caller has given up.
//
// A backend that is merely slow applies the write after the caller stops
// waiting, so the caller is left where a lost connection leaves them, and the
// reply is released at the end of the test rather than never so that the server
// this test started can be shut down.
func aWriteWhoseAnswerIsHeldPastTheDeadline(t *testing.T) error {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		if cmd != "SET" {
			return false
		}
		<-release
		peer.WriteOK()
		return true
	})

	ctx, cancel := context.WithTimeout(t.Context(), theReplyHoldOff)
	defer cancel()

	err := store.Set(ctx, "k", []byte("v"))
	if err == nil {
		t.Fatal("a write whose answer never arrived succeeded")
	}
	return err
}

// closeTheConnectionInsteadOfAnswering makes the server take one command and
// hang up.
//
// miniredis closes the connection once a command has been dispatched and the
// peer has been marked closed, so the request is certainly read and certainly
// unanswered, which is the order the ambiguous shapes are defined by.
func closeTheConnectionInsteadOfAnswering(tb testing.TB, h *harness, command string) {
	tb.Helper()

	h.recordAnswering(tb, func(peer *server.Peer, cmd string, _ []string) bool {
		if cmd != command {
			return false
		}
		peer.Close()
		return true
	})
}
