package integration

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// The wire rows and the classification table are one table with two halves, so
// a shape that gained a licence and no producer, or a producer with no licence,
// is a defect in whichever half was edited alone.
func TestWireFaultsBindAProducerToEveryShape(t *testing.T) {
	shapes := kvtest.FaultShapes()
	faults := WireFaults()

	if len(faults) != len(shapes) {
		t.Fatalf("%d shapes are licensed and %d have a producer", len(shapes), len(faults))
	}
	for i, fault := range faults {
		if fault.Shape.Name != shapes[i].Name {
			t.Errorf("row %d is %q here and %q in the classification table", i, fault.Shape.Name, shapes[i].Name)
		}
		if fault.Recipe == "" {
			t.Errorf("%s: no recipe, so a failure against this row cannot be read", fault.Shape.Name)
		}
		// Not that the name is non-empty, which it is for every value of the
		// type: that it is one of the four the type names. A producer added to
		// the enumeration and not to String falls through to the numeric form,
		// and a skip that says "producer(4)" tells its reader nothing about
		// what is missing.
		if name := fault.Producer.String(); strings.HasPrefix(name, "producer(") {
			t.Errorf("%s: the producer renders as %s, so it has no name of its own", fault.Shape.Name, name)
		}
	}
}

// What this checkpoint can and cannot cause, written down as a test so that the
// accounting cannot quietly change. The design's list reads as though
// one proxy produced all eight; it does not, and five of them need something
// other than the proxy.
//
// The third row that a dial produces on its own is the one that used to be the
// proxy's. A connection refused before anything is written cannot be caused by
// a proxy reached through a published port, because the runtime's forwarder
// accepts before it knows there is nothing behind it, and the row was moved to
// where it can be caused exactly. [TestAPublishedPortAcceptsWhileTheProxyIsDisabled]
// is the measurement that decided it.
func TestTheProducerAccountingIsWhatTheReportSays(t *testing.T) {
	counts := map[Producer]int{}
	for _, fault := range WireFaults() {
		counts[fault.Producer]++
	}

	if counts[ProducerProxy] != 3 {
		t.Errorf("%d shapes are produced by the proxy and the report says three", counts[ProducerProxy])
	}
	if counts[ProducerDialer] != 3 {
		t.Errorf("%d shapes are produced by a dial alone and the report says three", counts[ProducerDialer])
	}
	if counts[ProducerBackend] != 1 || counts[ProducerClient] != 1 {
		t.Errorf("the shapes this package cannot cause with a proxy or a dial are %d from a backend and %d from a client pool",
			counts[ProducerBackend], counts[ProducerClient])
	}
}

// The recipe for the ambiguous reset depends on an order of events, and the
// order depends on these numbers. Getting them wrong would produce the other
// reset and the suite would report that the ambiguity model was wrong.
func TestTheTimingsOrderTheEventsTheRecipesDependOn(t *testing.T) {
	if cutAfter >= holdBack {
		t.Error("the connection is cut after the response would have arrived, so the write is not ambiguous")
	}
	if defaultCallDeadline >= holdBack {
		t.Error("the caller waits longer than the response is held, so the deadline row would not time out")
	}
	if patience <= cutAfter || patience <= defaultCallDeadline {
		t.Error("a call ends before the fault arrives, so the deadline is the fault in every row")
	}
	if controlTimeout <= 0 || cleanupTimeout <= 0 || dialTimeout <= 0 {
		t.Error("a timeout of zero waits forever, which is how a suite hangs an afternoon")
	}
}

// Two of the eight need no container at all, so the producers can be proved now
// even though the classification cannot: what turns a resolution failure into a
// classified error is a driver, and this phase has none.
func TestUnresolvableAddressCannotResolve(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), dialTimeout)
	defer cancel()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", UnresolvableAddress())
	if err == nil {
		_ = conn.Close()
		t.Fatalf("%q resolved, so this machine answers for the reserved invalid domain", UnresolvableAddress())
	}

	if !errors.As(err, new(*net.DNSError)) {
		t.Errorf("the failure is %v, which is not a resolution failure", err)
	}
}

func TestTLSHostileListenerFailsTheHandshakeAndNotTheDial(t *testing.T) {
	addr := TLSHostileListener(t)

	// The connection itself must succeed, or the row would be producing an
	// unavailable backend under the name of a handshake failure.
	plain, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		t.Fatalf("the listener refused an ordinary connection: %v", err)
	}
	_ = plain.Close()

	ctx, cancel := context.WithTimeout(t.Context(), dialTimeout)
	defer cancel()

	dialer := tls.Dialer{Config: &tls.Config{ServerName: "iqkvs-integration-test", MinVersion: tls.VersionTLS12}}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err == nil {
		_ = conn.Close()
		t.Fatal("a handshake succeeded against a listener that speaks no TLS")
	}

	// The row is about a handshake and not about a peer that went away, so what
	// the listener produced has to be a handshake failure and not merely some
	// error that happened during one.
	if !handshakeFailure(err) {
		t.Errorf("the handshake failed with %v (%T), which is not one of the failures crypto/tls reports", err, err)
	}
}

// The shapes a TLS client produces, held to the row that licenses them, by the
// stand-in and by the shared classifier every driver hands its transport
// errors to.
//
// The bare one is what this package's own listener causes. The wrapped one is
// what a client returns when the failure surfaces through the connection. The
// alert is what a TLS server that will not talk to this client sends, here
// over the protocol version, and crypto/tls hands it up inside a net.Error of
// its own on every platform. The last two reach the shared classifier's
// network case, which licensed them a backoff retry until it learned to read
// a failed handshake, and a driver that hands them to it is held to the row
// here rather than only on a wire.
func TestAHandshakeFailureIsClassifiedAsTheRowLicenses(t *testing.T) {
	shape := byName(WireFaults())["transport-security"].Shape

	ctx, cancel := context.WithTimeout(t.Context(), dialTimeout)
	defer cancel()

	dialer := tls.Dialer{Config: &tls.Config{ServerName: "iqkvs-integration-test", MinVersion: tls.VersionTLS12}}
	conn, bare := dialer.DialContext(ctx, "tcp", TLSHostileListener(t))
	if bare == nil {
		_ = conn.Close()
		t.Fatal("a handshake succeeded against a listener that speaks no TLS")
	}

	shapes := map[string]error{
		"as the listener produced it": bare,
		"wrapped in a *net.OpError":   &net.OpError{Op: "remote error", Net: "tcp", Err: bare},
		"refused by the peer's alert": aHandshakeThePeerRefuses(t),
	}
	for name, err := range shapes {
		t.Run(name, func(t *testing.T) {
			if !handshakeFailure(err) {
				t.Errorf("%T is not read as a failed handshake", err)
			}
			kvtest.AssertFaultClassification(t, shape, classifyDialFailure(err, false))
			kvtest.AssertFaultClassification(t, shape,
				driverutil.Wrap(iqkvs.OpSet, "generic", err, driverutil.Classify(err, true, false)))
		})
	}
}

// aHandshakeThePeerRefuses returns what a client is handed by a TLS server
// that refuses its handshake with an alert: one that supports nothing newer
// than 1.2, asked by a client that supports nothing older than 1.3.
//
// The two ends meet over an in-memory connection, because the alert is
// crypto/tls's and owes nothing to how a platform's sockets close.
func aHandshakeThePeerRefuses(tb testing.TB) error {
	tb.Helper()

	client, server := net.Pipe()
	deadline := time.Now().Add(dialTimeout)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)

	refused := make(chan struct{})
	go func() {
		defer close(refused)
		defer func() { _ = server.Close() }()
		_ = tls.Server(server, &tls.Config{MaxVersion: tls.VersionTLS12}).Handshake()
	}()

	err := tls.Client(client, &tls.Config{
		ServerName: "iqkvs-integration-test",
		MinVersion: tls.VersionTLS13,
	}).Handshake()
	_ = client.Close()
	<-refused
	if err == nil {
		tb.Fatal("a handshake succeeded between versions the two ends do not share")
	}
	return err
}

// The listener answers and then hangs up the way a server that does not speak
// TLS does, with an orderly end of stream after its answer, and never with a
// reset.
//
// A socket closed with bytes it has not read is reset rather than closed, and a
// client's ClientHello is such bytes. On Linux that is invisible to a
// handshake: the client is handed what arrived before the reset and is told of
// the reset only after it, so it reads the answer and fails on it. Windows
// discards what it has received and not yet delivered when a reset arrives, so
// a client there never reads the answer: its read reports the connection
// aborted, which is an ordinary lost connection, and the handshake rows failed
// on windows-latest grading a fault they are not about.
//
// The client's bytes are made to arrive before the listener answers, which is
// the order that turns a close into a reset. Reading cannot see every such
// reset on Linux: once an end of stream has arrived, Linux reports the end of
// stream and nothing that follows it, so a listener that half-closes and then
// closes with the client's bytes unread passes every read here. Writing sees
// it, which is why [theListenerIsStillReading] follows the answer.
func TestTheHandshakeListenerHangsUpAfterTheClient(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	defer func() { _ = listener.Close() }()

	client, err := net.DialTimeout("tcp", listener.Addr().String(), dialTimeout)
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	defer func() { _ = client.Close() }()
	server, err := listener.Accept()
	if err != nil {
		t.Fatalf("accepting: %v", err)
	}
	defer func() { _ = server.Close() }()

	hello := []byte("bytes standing for a ClientHello\r\n")
	if _, err := client.Write(hello); err != nil {
		t.Fatalf("sending the hello: %v", err)
	}
	waitUntilUnread(t, server, len(hello))

	refused := make(chan struct{})
	go func() {
		defer close(refused)
		refuseTheHandshake(server)
	}()

	if err := client.SetReadDeadline(time.Now().Add(dialTimeout)); err != nil {
		t.Fatalf("%v", err)
	}
	answer, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("the listener's answer ended in %v rather than an end of stream, so it closed with the "+
			"client's bytes unread, and on Windows the client would not have read the answer at all", err)
	}
	if string(answer) != notAHandshake {
		t.Fatalf("the client read %d bytes and the listener's answer is %d", len(answer), len(notAHandshake))
	}
	theListenerIsStillReading(t, client)

	// And the listener lets go once the client has, rather than holding the
	// connection until its deadline.
	_ = client.Close()
	select {
	case <-refused:
	case <-time.After(dialTimeout):
		t.Fatal("the listener was still holding the connection after the client hung up")
	}
}

// What the handshake rows dial is held to the same order: TLSHostileListener
// answers every connection the way refuseTheHandshake does, and a listener
// that wrote its answer and closed, as this one once did, fails here on Linux.
//
// The order of the client's bytes and the answer is not arranged, because the
// listener answers as soon as it accepts. It need not be. A listener that
// closed with the bytes unread resets the connection, which a read reports
// after the answer; one that closed before they arrived is reset by them; and
// either way the write after the end of stream fails.
func TestTheHostileListenerHangsUpAfterTheClient(t *testing.T) {
	client, err := net.DialTimeout("tcp", TLSHostileListener(t), dialTimeout)
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, err := client.Write([]byte("bytes standing for a ClientHello\r\n")); err != nil {
		t.Fatalf("sending the hello: %v", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(dialTimeout)); err != nil {
		t.Fatalf("%v", err)
	}
	answer, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("the listener's answer ended in %v rather than an end of stream", err)
	}
	if string(answer) != notAHandshake {
		t.Fatalf("the client read %d bytes and the listener's answer is %d", len(answer), len(notAHandshake))
	}
	theListenerIsStillReading(t, client)
}

// moreThanASocketHolds is how much [theListenerIsStillReading] writes: more
// than a connection's own send buffer takes while its peer reads nothing,
// which on Linux is at most four mebibytes unless the host has raised
// net.ipv4.tcp_wmem. A peer that has closed takes none of it.
const moreThanASocketHolds = 16 << 20

// theListenerIsStillReading fails unless the far end of client is still
// reading, after its answer and its end of stream, what client sends.
//
// It writes more than the client's own buffer takes. A far end that is reading
// takes all of it. One that has closed is reset by the first of it, if it has
// not reset the connection already, and the write fails; one that is open and
// not reading leaves the write to its deadline. Nothing here waits for a close
// that may or may not have happened yet, so the answer does not depend on how
// the far end's goroutine was scheduled.
func theListenerIsStillReading(tb testing.TB, client net.Conn) {
	tb.Helper()

	if err := client.SetWriteDeadline(time.Now().Add(dialTimeout)); err != nil {
		tb.Fatalf("%v", err)
	}
	chunk := make([]byte, 64<<10)
	for written := 0; written < moreThanASocketHolds; written += len(chunk) {
		if _, err := client.Write(chunk); err != nil {
			tb.Fatalf("the listener let go before the client hung up: writing after its answer failed "+
				"%d bytes in, with %v", written, err)
		}
	}
}

// A connection lost during a handshake is not a handshake failure, and nothing
// here or in the shared classifier makes it one.
//
// This is what the windows-latest runs handed the subject: the abort Windows
// reported for the old listener's reset, as Go wraps it. Nothing in it says
// that the peer refused to speak TLS, and the peer that resets a handshake is
// as often a server restarting or a balancer with nothing behind it as one
// that never will. Calling it a handshake failure would forbid the retry that
// ends the first two, which is why the transport-security row needs a listener
// whose answer arrives rather than a classifier that guesses.
func TestAConnectionLostDuringAHandshakeIsNotAHandshakeFailure(t *testing.T) {
	aborted := &net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "wsarecv", Err: wsaECONNABORTED}}

	if handshakeFailure(aborted) {
		t.Error("a lost connection was taken for a handshake failure")
	}
	got := driverutil.Classify(aborted, true, false)
	if got.Kind != iqkvs.KindNotAvailable || got.Retry != iqkvs.RetryBackoff || got.Ambiguous {
		t.Errorf("a connection lost before the request was sent classifies as kind=%v retry=%v ambiguous=%v, "+
			"and it is an unavailable backend that may be retried", got.Kind, got.Retry, got.Ambiguous)
	}
}

// A run that names no deadline gets one, because the row whose fault is the
// deadline needs the caller to give up before the held response arrives.
func TestWireConfigDeadlineHasADefault(t *testing.T) {
	if (WireConfig{}).deadline() != defaultCallDeadline {
		t.Error("a configuration that names no deadline gets none")
	}
	if got := (WireConfig{CallDeadline: 2 * time.Second}).deadline(); got != 2*time.Second {
		t.Errorf("the deadline the caller asked for came back as %v", got)
	}
}

// dialingSubject is the thinnest driver that can exist: it dials, and it
// classifies what came back.
//
// It exists because two of the eight shapes need no container and no backend,
// so with something that issues an operation they can be proved now rather than
// asserted in a comment. It is not a driver and makes no claim to be one: there
// is no protocol in it, and the shapes it cannot reach are the ones that need a
// request to have been sent.
func dialingSubject(secure bool) Subject {
	return func(ctx context.Context, addr string) error {
		var (
			conn net.Conn
			err  error
		)
		switch {
		case secure:
			dialer := tls.Dialer{Config: &tls.Config{
				ServerName: "iqkvs-integration-test",
				MinVersion: tls.VersionTLS12,
			}}
			conn, err = dialer.DialContext(ctx, "tcp", addr)
		default:
			var dialer net.Dialer
			conn, err = dialer.DialContext(ctx, "tcp", addr)
		}
		if err == nil {
			_ = conn.Close()
			return nil
		}
		// A dial that failed is a write that was never written to a connection,
		// which is what the two rows this subject serves are about.
		return classifyDialFailure(err, false)
	}
}

// classifyDialFailure is the whole of the stand-in driver's error model, taken
// out of the dial so that a test can hand it an error rather than having to
// arrange a peer that produces one.
//
// sent says whether the request had been written when the failure happened. It
// is false for every dial, and it is a parameter rather than a constant because
// it is the axis the ambiguity model turns on: a subject that lied about it
// would pass rows it should fail.
func classifyDialFailure(err error, sent bool) error {
	const driver = "integration/dialing-subject"

	if handshakeFailure(err) {
		// An unreachable backend that is not retried, however crypto/tls
		// handed the failure up. Retrying with the same certificates and the
		// same configuration fails identically, which is the retry loop that
		// cannot end that the transport-security row exists to forbid.
		// [driverutil.Classify] forbids the retry too, and calls a failure
		// that is not inside a net.Error unknown, which the row also
		// licenses; the stand-in names the backend either way, as a driver
		// that recognises the handshake does.
		return driverutil.Wrap(iqkvs.OpSet, driver, err, driverutil.Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     iqkvs.RetryNever,
			Ambiguous: sent,
		})
	}
	return driverutil.Wrap(iqkvs.OpSet, driver, err, driverutil.Classify(err, true, sent))
}

// handshakeFailure reports whether err is a transport security failure.
//
// It is the shared classifier's own reading, [driverutil.HandshakeFailed], so
// that the stand-in and the drivers cannot disagree about what a failed
// handshake is. An alert is the case a list of exported types misses:
// tls.AlertError is what a QUIC transport returns, and over TCP crypto/tls
// hands up a type it does not export.
func handshakeFailure(err error) bool { return driverutil.HandshakeFailed(err) }

// byName indexes the wire rows, because a test that wants one row should not
// depend on its position in the table.
func byName(faults []WireFault) map[string]WireFault {
	out := make(map[string]WireFault, len(faults))
	for _, fault := range faults {
		out[fault.Shape.Name] = fault
	}
	return out
}

// The two rows that need nothing, driven end to end: a real resolution failure
// and a real handshake failure, classified by the classifier a driver uses, held
// to the licence the classification table gives the shape.
func TestTheRowsThatNeedNoContainerHoldASubjectToItsLicence(t *testing.T) {
	faults := byName(WireFaults())

	t.Run("name resolution", func(t *testing.T) {
		rec := &recorderTB{TB: t}
		rec.run(func() { wireNameResolution(rec, WireConfig{Subject: dialingSubject(false)}, faults["name-resolution"]) })
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Errorf("a classified resolution failure was rejected: %v", failures)
		}
	})

	t.Run("transport security", func(t *testing.T) {
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireTransportSecurity(rec, WireConfig{Secure: dialingSubject(true)}, faults["transport-security"])
		})
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Errorf("a classified handshake failure was rejected: %v", failures)
		}
	})

	// The handshake row rejects a subject that reports success, and rejects the
	// classification the shared classifier would give the wrapped shape. Without
	// these two the row would pass for any error at all, because the kinds it
	// licenses include unknown.
	t.Run("a handshake a subject reported as success", func(t *testing.T) {
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireTransportSecurity(rec, WireConfig{
				Secure: func(context.Context, string) error { return nil },
			}, faults["transport-security"])
		})
		rec.runCleanups()
		if len(rec.reported()) == 0 {
			t.Error("a subject that reported success passed the handshake row")
		}
	})

	t.Run("a handshake licensed for a retry", func(t *testing.T) {
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireTransportSecurity(rec, WireConfig{
				Secure: func(context.Context, string) error {
					return &iqkvs.OpError{
						Operation: iqkvs.OpSet, Driver: "test", Kind: iqkvs.KindNotAvailable,
						Retry: iqkvs.RetryBackoff, Err: errors.New("handshake failed"),
					}
				},
			}, faults["transport-security"])
		})
		rec.runCleanups()
		if !rec.saw("retry class is") {
			t.Errorf("a handshake failure licensed for a retry passed the row: %v", rec.reported())
		}
	})

	// A subject that reports success where the shape says it cannot have it,
	// which is how the row fails when a driver swallows a fault.
	t.Run("a subject that reports success", func(t *testing.T) {
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireNameResolution(rec, WireConfig{
				Subject: func(context.Context, string) error { return nil },
			}, faults["name-resolution"])
		})
		rec.runCleanups()
		if len(rec.reported()) == 0 {
			t.Error("a subject that reported success passed a fault row")
		}
	})

	// A subject that fails without classifying, which is the defect this whole
	// table exists to catch: the caller cannot tell whether to retry.
	t.Run("a subject that does not classify", func(t *testing.T) {
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireNameResolution(rec, WireConfig{
				Subject: func(context.Context, string) error { return errors.New("dial failed") },
			}, faults["name-resolution"])
		})
		rec.runCleanups()
		if !rec.saw("did not arrive as an *iqkvs.OpError") {
			t.Errorf("an unclassified failure passed a fault row: %v", rec.reported())
		}
	})
}

// The rows nobody here can produce skip by name and say what is missing, rather
// than passing quietly and leaving a report to claim eight.
func TestTheRowsThisPackageCannotProduceSkipWithTheirReason(t *testing.T) {
	faults := byName(WireFaults())

	authentication := &recorderTB{TB: t}
	authentication.run(func() { wireAuthentication(authentication, WireConfig{}, faults["authentication"]) })
	if !authentication.skipped() {
		t.Error("the authentication row ran without a backend that refuses credentials")
	}
	if len(authentication.reported()) != 0 {
		t.Errorf("a skipped row reported failures: %v", authentication.reported())
	}

	handshake := &recorderTB{TB: t}
	handshake.run(func() { wireTransportSecurity(handshake, WireConfig{}, faults["transport-security"]) })
	if !handshake.skipped() {
		t.Error("the handshake row ran without a subject that attempts one")
	}

	pool := &recorderTB{TB: t}
	pool.run(func() { wirePoolExhaustion(pool, WireConfig{}, nil, "", faults["pool-exhaustion"]) })
	if !pool.skipped() {
		t.Error("the pool row ran without a pool")
	}

	// And the skip a subject that has thought about it produces, which is the
	// one the reader of a report needs: a client with no bounded pool is a
	// different outcome from a run that said nothing, and the two are not
	// allowed to print the same sentence.
	const because = "this client dials per call and holds nothing"
	declared := &recorderTB{TB: t}
	declared.run(func() {
		wirePoolExhaustion(declared, WireConfig{NoPool: because}, nil, "", faults["pool-exhaustion"])
	})
	if !declared.skipped() {
		t.Error("the pool row ran against a subject that says it has no pool")
	}
	if !declared.skipSaid(because) {
		t.Error("the skip did not carry the subject's own reason for having no pool")
	}
}

// The suite refuses to run against nothing rather than reporting eight skips
// that look like a pass.
//
// The three refusals are reached through [RunWireFaults] only with a container
// up, which is the run this checkpoint cannot execute, so they are exercised
// here through the function that holds them.
func TestARunAgainstNothingIsRefusedRatherThanSkipped(t *testing.T) {
	complete := WireConfig{
		ProxyName: "iqkvs-wire-faults-test",
		Port:      ProxyPorts()[0],
		Subject:   func(context.Context, string) error { return nil },
		NoPool:    "this configuration exists to be refused for other reasons",
	}

	cases := []struct {
		name    string
		cfg     WireConfig
		missing string
	}{
		{"no subject", func() WireConfig { c := complete; c.Subject = nil; return c }(), "needs a subject"},
		{"no proxy name", func() WireConfig { c := complete; c.ProxyName = ""; return c }(), "needs a name for its proxy"},
		{"no listener", func() WireConfig { c := complete; c.Port = ProxyPort{}; return c }(), "published proxy listeners"},
		{
			"half a listener",
			func() WireConfig { c := complete; c.Port = ProxyPort{Host: 18666}; return c }(),
			"published proxy listeners",
		},
		// The pool row is the one that skipped on every subject there has ever
		// been, so saying nothing about it is refused rather than skipped. A
		// size with no subject over that pool is the same silence: the row
		// would hold connections of whichever client Subject happens to carry.
		{
			"nothing said about the pool",
			func() WireConfig { c := complete; c.NoPool = ""; return c }(),
			"exhaust its subject's connection pool",
		},
		{
			"a pool size with no subject over that pool",
			func() WireConfig { c := complete; c.NoPool, c.PoolSize = "", 2; return c }(),
			"exhaust its subject's connection pool",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := &recorderTB{TB: t}
			rec.run(func() { checkWireConfig(rec, c.cfg) })
			if !rec.saw(c.missing) {
				t.Errorf("the refusal was %v", rec.reported())
			}
		})
	}

	// And a configuration with all three runs on, or the guard would refuse
	// every run there is.
	rec := &recorderTB{TB: t}
	rec.run(func() { checkWireConfig(rec, complete) })
	if failures := rec.reported(); len(failures) != 0 {
		t.Errorf("a complete configuration was refused: %v", failures)
	}
}

// guardChildVar asks this package's test binary to run one test as the child of
// another, which is how the entry point's own refusals are reached.
const guardChildVar = "IQKVS_IT_WIRE_GUARD_CHILD"

// The entry point's guards, reached through the entry point.
//
// The test above holds the guard function to its four branches, and that is not
// the same thing as the entry point calling it: with the call taken out of
// [RunWireFaults] every test in this package still passes, because the only
// path through it needs a control API to be there. So the binary is run again
// for one test, with the environment each case needs, and what that run printed
// says which guard stopped it. Without the two cases below, the extraction that
// made the guard checkable would have moved the unchecked thing up a level
// rather than removed it.
func TestRunWireFaultsRefusesBeforeItTouchesAContainer(t *testing.T) {
	t.Run("with no stack it skips, so an ordinary verify run waits on nothing", func(t *testing.T) {
		out, passed := runGuardChild(t, false)
		if !passed {
			t.Errorf("a run with no container stack failed rather than skipping:\n%s", out)
		}
		if !strings.Contains(out, "--- SKIP") {
			t.Errorf("a run with no container stack did not skip:\n%s", out)
		}
	})

	t.Run("with the stack meant to be up an empty configuration is refused", func(t *testing.T) {
		out, passed := runGuardChild(t, true)
		if passed {
			t.Errorf("a run with no subject was accepted:\n%s", out)
		}
		// The message matters and not merely the failure: without the guard
		// this run reaches the control API and fails there instead, which is a
		// refusal from the container's absence rather than from the
		// configuration, and it happens after a proxy may have been created.
		if !strings.Contains(out, "needs a subject") {
			t.Errorf("the run stopped for some reason other than its empty configuration:\n%s", out)
		}
	})
}

// runGuardChild runs this test binary again for [TestWireGuardChild] alone, and
// returns what it printed and whether it passed.
//
// enabled says whether the child is told the stack is meant to be up, which is
// the only difference between the two cases. The variable is set either way, so
// that an operator who is running the suite with a stack up gets the same two
// answers as one who is not.
func runGuardChild(t *testing.T, enabled bool) (string, bool) {
	t.Helper()

	binary := os.Args[0]
	if _, err := os.Stat(binary); err != nil {
		t.Skipf("this check runs the test binary again and it is not there: %v", err)
	}

	setting := EnabledVar + "="
	if enabled {
		setting = EnabledVar + "=1"
	}
	cmd := exec.Command(binary,
		"-test.run=^TestWireGuardChild$", "-test.count=1", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), guardChildVar+"=1", setting)

	out, err := cmd.CombinedOutput()
	// A child that ran and failed is the answer this check is after; a child
	// that could not be started at all is not an answer either way, and an
	// environment that refuses to run a process should say so rather than be
	// reported as a defect in the guard.
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Skipf("this check runs the test binary again and it would not start: %v", err)
	}
	return string(out), err == nil
}

// TestWireGuardChild is what [TestRunWireFaultsRefusesBeforeItTouchesAContainer]
// runs as a child process, and does nothing in an ordinary run.
//
// The configuration is empty on purpose: it is the one a driver writes before
// it has written anything, and what it must produce is a refusal that names
// what is missing rather than a run of eight skips or a proxy left on a
// container.
func TestWireGuardChild(t *testing.T) {
	if os.Getenv(guardChildVar) == "" {
		t.Skip("this test is the child of TestRunWireFaultsRefusesBeforeItTouchesAContainer")
	}
	RunWireFaults(t, WireConfig{})
}

// toxicsSent decodes the toxics a recipe put on a proxy, in the order it sent
// them.
func toxicsSent(tb testing.TB, calls []controlCall, proxy string) []Toxic {
	tb.Helper()

	var out []Toxic
	for _, call := range calls {
		if call.method != http.MethodPost || call.path != "/proxies/"+proxy+"/toxics" {
			continue
		}
		var toxic Toxic
		if err := json.Unmarshal([]byte(call.body), &toxic); err != nil {
			tb.Fatalf("a toxic was sent as %s, which does not decode: %v", call.body, err)
		}
		out = append(out, toxic)
	}
	return out
}

// enablements returns the sequence of enabled and disabled a recipe asked for.
func enablements(calls []controlCall, proxy string) []bool {
	var out []bool
	for _, call := range calls {
		if call.method != http.MethodPost || call.path != "/proxies/"+proxy {
			continue
		}
		switch call.body {
		case `{"enabled":true}`:
			out = append(out, true)
		case `{"enabled":false}`:
			out = append(out, false)
		}
	}
	return out
}

// removals returns the toxics a recipe took off again.
func removals(calls []controlCall, proxy string) []string {
	var out []string
	prefix := "/proxies/" + proxy + "/toxics/"
	for _, call := range calls {
		if call.method == http.MethodDelete && strings.HasPrefix(call.path, prefix) {
			out = append(out, strings.TrimPrefix(call.path, prefix))
		}
	}
	return out
}

// The recipes, pinned against the control API rather than left to the first
// container run to discover.
//
// This is the part of the wire layer most likely to be silently wrong and least
// likely to be noticed: a toxic on the wrong stream, in the wrong order or with
// the wrong attribute produces a fault of a different shape, and every test
// still passes because the subject is the thing being held to the row. The
// stand-in control API records what was actually sent, which is the whole of
// what this package decides about a fault; what toxiproxy then does with it is
// the container's half.
func TestTheRecipesSendWhatTheirShapesDependOn(t *testing.T) {
	faults := byName(WireFaults())
	const proxy = "iqkvs-recipe-pin"

	// The same subject, recording the deadline the call was given. Two rows
	// set one, and a recipe that set the wrong one would produce a fault of
	// another shape entirely while every assertion about the toxics still
	// held, because a toxic says nothing about how long the caller waits.
	timed := func(shape kvtest.FaultShape, budget *atomic.Int64) Subject {
		return func(ctx context.Context, _ string) error {
			if deadline, ok := ctx.Deadline(); ok {
				budget.Store(int64(time.Until(deadline)))
			}
			return shape.Classify(iqkvs.OpSet, "integration/recipe-pin", shape.Sentinel())
		}
	}

	// The write each recipe makes to prove the hold is in force, behaving as it
	// would against a real proxy: it succeeds, and it takes as long as the
	// hold. Everything after it is the row, so the subject under test sees only
	// the calls the row makes.
	// warming absorbs the calls a recipe makes before the row it is pinning,
	// and takes how many because the recipes differ: the one that holds an
	// answer and cuts opens every connection the subject might choose first,
	// and the others make a single proof call. A helper that assumed one left
	// the first recipe's pins measuring a warm-up, and a helper that assumed
	// many left the others' subjects never reaching the row at all.
	warming := func(before int64, inner Subject) Subject {
		var calls atomic.Int64
		return func(ctx context.Context, addr string) error {
			if calls.Add(1) <= before {
				select {
				case <-time.After(holdBack):
				case <-ctx.Done():
				}
				return nil
			}
			return inner(ctx, addr)
		}
	}

	// warmingEachAttempt is the same for the one recipe that may attempt its
	// row more than once.
	//
	// A client that chose a connection it had still to open cannot produce the
	// row that cuts after a request, so that attempt is abandoned and the whole
	// preamble happens again. A running total would let the second attempt's
	// warm-up fall through to the subject the pin is about, and the pin would
	// then be measuring a warm-up. Every recipe but that one makes its preamble
	// once, and one of them issues many calls in the row itself, which a count
	// that reset would absorb half of.
	warmingEachAttempt := func(before int64, inner Subject) Subject {
		var calls atomic.Int64
		return func(ctx context.Context, addr string) error {
			if calls.Add(1)%(before+1) != 0 {
				select {
				case <-time.After(holdBack):
				case <-ctx.Done():
				}
				return nil
			}
			return inner(ctx, addr)
		}
	}
	// The two counts, named so that a reader of a pin sees which recipe it is
	// for rather than an unexplained number.
	const (
		warmTheProofAlone   = 1
		warmEveryConnection = connectionsAClientMayHold + 1
	)

	// A subject that really opens a connection, because two of the recipes take
	// one away and a stand-in that never had one cannot tell that they did.
	dialling := func(shape kvtest.FaultShape, read bool, waited *atomic.Int64) Subject {
		return func(ctx context.Context, addr string) error {
			start := time.Now()
			fail := func() error {
				waited.Store(int64(time.Since(start)))
				return shape.Classify(iqkvs.OpSet, "integration/recipe-pin", shape.Sentinel())
			}

			var dialer net.Dialer
			conn, err := dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				return fail()
			}
			defer func() { _ = conn.Close() }()
			if deadline, ok := ctx.Deadline(); ok {
				_ = conn.SetDeadline(deadline)
			}
			if _, err := conn.Write([]byte("request\r\n")); err != nil {
				return fail()
			}
			if !read {
				waited.Store(int64(time.Since(start)))
				return nil
			}
			if _, err := conn.Read(make([]byte, 1)); err != nil {
				return fail()
			}
			waited.Store(int64(time.Since(start)))
			return nil
		}
	}

	t.Run("the ambiguous reset holds the answer and cuts before the hold ends", func(t *testing.T) {
		api := newControlAPI()
		control := serve(t, api)
		fault := faults["reset-after-request"]

		// A backend that accepts and never answers, so that the subject is
		// certainly still waiting for its reply when the cut arrives. Against a
		// real server the proxy's hold does this; here the silence does.
		backend := silentBackend(t)

		var waited atomic.Int64
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireResetAfterRequest(rec, WireConfig{
				ProxyName: proxy,
				Subject:   warmingEachAttempt(warmEveryConnection, dialling(fault.Shape, true, &waited)),
			}, control, backend.Address(), fault)
		})
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Fatalf("the recipe reported %v", failures)
		}

		toxics := toxicsSent(t, api.recorded(), proxy)
		if len(toxics) != 1 {
			t.Fatalf("the ambiguous reset sent %d toxics: %+v", len(toxics), toxics)
		}
		hold := toxics[0]

		// The hold is on the way back, so the request reaches the backend
		// untouched and the answer is what is delayed. A hold on the other
		// stream would delay the request itself, and the backend would then
		// never have seen it when the connection died, which is the other reset.
		if hold.Type != "latency" || hold.Stream != "downstream" {
			t.Errorf("the answer is held by a %q toxic on the %q stream", hold.Type, hold.Stream)
		}
		if hold.Toxicity != 1 {
			t.Errorf("the hold applies to %v of the connections, and a fault table wants all of them", hold.Toxicity)
		}
		if hold.Attributes["latency"] <= 0 {
			t.Errorf("a hold of zero is no fault at all: %v", hold.Attributes)
		}

		// The cut is not a toxic any more, and that is the substance of this
		// row rather than a detail of it: the proxy rebuilds its chain of
		// faults when they change, which either lets the held answer through or
		// takes the connection with it, and both of those turn this row into a
		// different one. So the connection is reset by this package, at a
		// moment it chooses. What has to be true of that moment is the whole
		// shape: after the request went out, and while the answer is still
		// being held.
		if len(enablements(api.recorded(), proxy)) != 0 {
			t.Errorf("the row switched the proxy %v, and this row takes nothing away", enablements(api.recorded(), proxy))
		}
		switch outstanding := time.Duration(waited.Load()); {
		case outstanding <= 0:
			t.Error("the subject never had a connection, so there is nothing for the cut to have interrupted")
		case outstanding < cutAfter:
			t.Errorf("the call ended after %v and the cut is made at %v, so it ended before the cut rather than because of it",
				outstanding, cutAfter)
		case outstanding >= holdBack:
			t.Errorf("the call ended after %v and the answer is held for %v, so the answer had already been released",
				outstanding, holdBack)
		}

		// The proxy is left as it was found, or the next row runs against a
		// connection this one is still holding.
		if got := removals(api.recorded(), proxy); len(got) != 1 {
			t.Errorf("the recipe removed %v of the one toxic it applied", got)
		}
	})

	t.Run("the deadline row holds the answer for longer than the caller waits", func(t *testing.T) {
		api := newControlAPI()
		control := serve(t, api)
		fault := faults["delay-past-deadline"]
		var budget atomic.Int64
		cfg := WireConfig{ProxyName: proxy, Subject: warming(warmTheProofAlone, timed(fault.Shape, &budget))}

		rec := &recorderTB{TB: t}
		rec.run(func() { wireDelayPastDeadline(rec, cfg, control, "127.0.0.1:1", fault) })
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Fatalf("the recipe reported %v", failures)
		}

		toxics := toxicsSent(t, api.recorded(), proxy)
		if len(toxics) != 1 {
			t.Fatalf("the deadline row sent %d toxics: %+v", len(toxics), toxics)
		}
		if toxics[0].Type != "latency" || toxics[0].Stream != "downstream" {
			t.Errorf("the answer is held by a %q toxic on the %q stream", toxics[0].Type, toxics[0].Stream)
		}
		// The deadline the call was given, rather than the one in the
		// configuration it was passed: a recipe that gave the call the wait
		// meant for the rows whose fault is not the deadline would let the held
		// answer arrive, and the row would report a success against a real
		// proxy while everything here still passed.
		given := time.Duration(budget.Load())
		if given <= 0 {
			t.Error("the call was given no deadline, and the deadline is this row's whole fault")
		}
		if given > cfg.deadline() {
			t.Errorf("the call was given %v to wait in and the configuration says %v", given, cfg.deadline())
		}

		// A hold no longer than the deadline would let the answer arrive, and
		// the row would then be a success rather than a timeout.
		if held := time.Duration(toxics[0].Attributes["latency"]) * time.Millisecond; held <= given {
			t.Errorf("the answer is held for %v and the caller waits %v", held, given)
		}
	})

	t.Run("the unambiguous reset never reaches the proxy at all", func(t *testing.T) {
		api := newControlAPI()
		// The stand-in control API is served so that a control call this row
		// made anyway would be recorded rather than refused, which is what the
		// assertion below reads.
		serve(t, api)
		fault := faults["reset-before-request"]
		backend := silentBackend(t)

		var waited atomic.Int64
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireResetBeforeRequestVia(rec, WireConfig{
				ProxyName: proxy,
				Subject:   dialling(fault.Shape, false, &waited),
			}, fault, backend.Address())
		})
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Fatalf("the recipe reported %v", failures)
		}

		// Nothing at all was asked of the proxy. A toxic here would mean a
		// connection that was accepted and then spoiled, and the request might
		// have gone up it; disabling the proxy would mean the same, because a
		// published port is accepted by the runtime's own forwarder before it
		// knows there is nothing behind it. What this row needs is a connection
		// that is refused, and neither of those is one.
		if toxics := toxicsSent(t, api.recorded(), proxy); len(toxics) != 0 {
			t.Errorf("the row that must send nothing applied %+v", toxics)
		}
		if got := enablements(api.recorded(), proxy); len(got) != 0 {
			t.Errorf("the row switched the proxy %v, and it does not use the proxy", got)
		}
		if calls := api.recorded(); len(calls) != 0 {
			t.Errorf("the row made %d control calls and it uses no control API", len(calls))
		}
	})

	t.Run("the restart takes the backend away under a call in flight", func(t *testing.T) {
		api := newControlAPI()
		control := serve(t, api)
		fault := faults["backend-restart"]

		// The subject waits for the backend to go away, which is what this row
		// means by in flight: the call was outstanding when the proxy was
		// disabled. A subject that returned at once would pass the row without
		// the ordering ever having happened.
		var waited atomic.Int64
		inFlight := func(ctx context.Context, _ string) error {
			started := time.Now()
			if slices.Contains(enablements(api.recorded(), proxy), false) {
				return errors.New("the backend had already gone away when the call started, " +
					"so nothing was in flight when it did")
			}
			for ctx.Err() == nil {
				if slices.Contains(enablements(api.recorded(), proxy), false) {
					waited.Store(int64(time.Since(started)))
					return fault.Shape.Classify(iqkvs.OpSet, "integration/recipe-pin", fault.Shape.Sentinel())
				}
				time.Sleep(5 * time.Millisecond)
			}
			return errors.New("the backend never went away while the call was outstanding")
		}

		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireBackendRestart(rec, WireConfig{ProxyName: proxy, Subject: warming(warmTheProofAlone, inFlight)},
				control, "127.0.0.1:1", fault)
		})
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Fatalf("the recipe reported %v", failures)
		}

		toxics := toxicsSent(t, api.recorded(), proxy)
		if len(toxics) != 1 || toxics[0].Type != "latency" || toxics[0].Stream != "downstream" {
			t.Errorf("the restart row held the answer with %+v", toxics)
		}
		if got := enablements(api.recorded(), proxy); !slices.Equal(got, []bool{false, true}) {
			t.Errorf("the backend was switched %v, and it has to go away and come back", got)
		}

		// Inside the hold, which is the half of the ordering the loop above
		// cannot see: a subject that waits until the backend goes away passes
		// however late that happens, and a recipe that took it away after the
		// answer had been released would be producing an ordinary failure with
		// a restart's name on it. Only the ordering is asserted and not the
		// wait itself, because this is a sleep on a machine that may be busy
		// and the timings leave a wide margin between the two events for that
		// reason.
		switch held := time.Duration(waited.Load()); {
		case held <= 0:
			t.Error("the call never saw the backend go away, so there is no ordering to hold it to")
		case held >= holdBack:
			t.Errorf("the backend went away %v into a call whose answer is held for %v, so the answer "+
				"had already been released and the call was no longer in flight", held, holdBack)
		}
	})

	t.Run("the pool row fills the pool, holds every connection and asks for one more", func(t *testing.T) {
		api := newControlAPI()
		control := serve(t, api)
		fault := faults["pool-exhaustion"]

		var calls, budget atomic.Int64
		const size = 3
		answer := timed(fault.Shape, &budget)

		// The pool this subject stands in for, in three states. The first calls
		// find it empty and fill it, which is what the row does before any
		// fault is in force. The next take every connection and do not give one
		// back, which is what a call whose answer is being held does. The one
		// after that is the row: no connection, and the client says so.
		//
		// The holders block on the context rather than on a timer, because the
		// row is what decides when they are released and a holder that let go
		// on a clock of its own would leave a connection free for the call this
		// pins.
		pooled := func(ctx context.Context, addr string) error {
			switch n := calls.Add(1); {
			case n <= size:
				return nil
			case n <= 2*size:
				<-ctx.Done()
				return ctx.Err()
			default:
				return answer(ctx, addr)
			}
		}

		cfg := WireConfig{
			ProxyName: proxy,
			PoolSize:  size,
			Pooled:    pooled,
			// The proof write the hold is put in force by, which belongs to the
			// ordinary subject and not to the bounded one: it is the write that
			// shows the toxic is on, and a call through the pool would be one
			// of the connections the row is about to hold.
			Subject: warming(warmTheProofAlone, func(context.Context, string) error { return nil }),
		}

		rec := &recorderTB{TB: t}
		rec.run(func() { wirePoolExhaustion(rec, cfg, control, "127.0.0.1:1", fault) })
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Fatalf("the recipe reported %v", failures)
		}

		// Every connection filled, every connection held, and one more call
		// than the pool can serve. A recipe that skipped the filling would hold
		// connections that were still being opened, and one that held exactly
		// as many as it filled would leave the last call a free connection and
		// produce no exhaustion at all.
		if got := calls.Load(); got != 2*size+1 {
			t.Errorf("%d calls went through the bounded subject against a pool of %d, and the row fills it, holds it and asks once more", got, size)
		}

		// The call that is graded waits far longer than the connections are
		// held, which is what leaves the client's own bound as the only thing
		// that can end it. A budget shorter than the hold would end that call
		// on the caller's deadline, and a deadline is a different row.
		given := time.Duration(budget.Load())
		if given <= holdBack {
			t.Errorf("the call with nowhere to go was given %v and the connections are held for %v, so its own deadline would end it rather than the pool", given, holdBack)
		}
		if toxics := toxicsSent(t, api.recorded(), proxy); len(toxics) != 1 || toxics[0].Type != "latency" {
			t.Errorf("the pool row held the connections with %+v", toxics)
		}
	})

	t.Run("the name resolution row dials a name no resolver may answer", func(t *testing.T) {
		fault := faults["name-resolution"]

		var dialled string
		rec := &recorderTB{TB: t}
		rec.run(func() {
			wireNameResolution(rec, WireConfig{Subject: func(_ context.Context, addr string) error {
				dialled = addr
				return fault.Shape.Classify(iqkvs.OpSet, "integration/recipe-pin", fault.Shape.Sentinel())
			}}, fault)
		})
		rec.runCleanups()
		if failures := rec.reported(); len(failures) != 0 {
			t.Fatalf("the recipe reported %v", failures)
		}

		// The address is the whole of this recipe, and the classification
		// cannot stand in for it: a refused port fails with the same kind, the
		// same retry class and the same certainty about nothing having been
		// sent, so a row pointed at one would pass here while being a second
		// copy of the reset before the request. That this particular address
		// fails to resolve, rather than failing some other way, is pinned by
		// TestUnresolvableAddressCannotResolve.
		if dialled != UnresolvableAddress() {
			t.Errorf("the row dialled %q and a resolution failure needs %q", dialled, UnresolvableAddress())
		}
	})
}

// The evidence for the claim that moved the reset-before-request row off the
// proxy.
//
// The recipe used to say that disabling a proxy refuses the connection before
// anything is written to it, and the first subject ever held to it disagreed:
// it reported an ambiguous failure, which is what a client reports when its
// request left and no answer came back. This is the measurement that settles
// which of the two was wrong. A proxy is created, disabled, and then deleted
// outright, and the published port is dialled after each: if the connection is
// accepted with nothing whatever behind it, then the refusal the recipe claimed
// never happens and the subject was right.
//
// It is a property of the container runtime rather than of toxiproxy, and it is
// the default arrangement: the runtime's forwarder binds the port on this
// machine and accepts a connection before it tries to reach the container. A
// machine that publishes ports by packet rewriting instead would refuse here,
// and this test says so rather than failing, because the row it explains is
// produced by [RefusedAddress] either way.
func TestAPublishedPortAcceptsWhileTheProxyIsDisabled(t *testing.T) {
	Require(t)

	const name = "iqkvs-published-port-evidence"
	port := ProxyPorts()[2]
	control, addr := Front(t, name, Redis7, port)

	dial := func(stage string) bool {
		dialer := net.Dialer{Timeout: dialTimeout}
		conn, err := dialer.Dial("tcp", addr)
		if err != nil {
			t.Logf("%s: the connection was refused, so this machine publishes ports without a forwarder that accepts first: %v", stage, err)
			return false
		}
		defer func() { _ = conn.Close() }()
		return true
	}

	if !dial("with the proxy up") {
		t.Fatal("the published port refused a connection while the proxy was up and forwarding")
	}

	ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()
	if err := control.SetEnabled(ctx, name, false); err != nil {
		t.Fatalf("%v", err)
	}
	acceptedDisabled := dial("with the proxy disabled")

	if err := control.DeleteProxy(ctx, name); err != nil {
		t.Fatalf("%v", err)
	}
	acceptedDeleted := dial("with the proxy deleted")

	if acceptedDisabled != acceptedDeleted {
		t.Errorf("the published port accepted a connection in one of the two states and not the other, disabled=%v deleted=%v; the two states leave nothing listening inside the container either way",
			acceptedDisabled, acceptedDeleted)
	}
	if acceptedDisabled {
		t.Logf("the published port accepts a connection with nothing listening behind it, so disabling the proxy cannot produce a refused connect and the reset-before-request row is produced by an address that really refuses")
	}

	// The address that does produce the row, held to the property the row needs.
	refused := RefusedAddress(t)
	dialer := net.Dialer{Timeout: dialTimeout}
	if conn, err := dialer.Dial("tcp", refused); err == nil {
		_ = conn.Close()
		t.Errorf("%s accepted a connection, so it cannot stand for one that is refused", refused)
	}
}

// The forwarder is what produces the other half of the same row, and a
// forwarder that did not really forward would make the half it produces prove
// nothing.
func TestTheForwarderCarriesBytesUntilItIsStopped(t *testing.T) {
	Require(t)

	forward := NewForwarder(t, Address(t, Redis7))

	ping := func() error {
		dialer := net.Dialer{Timeout: dialTimeout}
		conn, err := dialer.Dial("tcp", forward.Address())
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
			return err
		}
		if _, err := conn.Write([]byte("PING\r\n")); err != nil {
			return err
		}
		reply, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			return err
		}
		if !strings.HasPrefix(reply, "+PONG") {
			return fmt.Errorf("the server answered %q through the forwarder", reply)
		}
		return nil
	}

	if err := ping(); err != nil {
		t.Fatalf("the forwarder did not carry a command to the backend: %v", err)
	}

	forward.Stop()
	if err := ping(); err == nil {
		t.Error("a stopped forwarder still carried a command, so the address it hands out does not stop meaning what it says")
	}

	// Stop is a test's own step and the cleanup registered for it, so it has to
	// survive being called twice.
	forward.Stop()
}

// silentListener is a backend that accepts a connection and never answers on
// it.
//
// It stands in for a backend whose answers the proxy is holding, which is what
// two of the recipes are built on: the subject must still be waiting for its
// reply when the connection is taken away, and a backend that replied would
// have the subject finished before the fault arrived. The connections are held
// rather than closed, because a closed one is itself a fault and would be the
// one measured.
type silentListener struct {
	listener net.Listener
	// arrived says that conns has grown, and carries nothing else.
	arrived chan struct{}

	mu     sync.Mutex
	conns  []net.Conn
	closed bool
}

// silentHolds is how many connections a silent backend holds; more than the
// recipes stand for are closed as they arrive.
const silentHolds = 16

// silentBackend starts one and closes it when the test ends.
func silentBackend(tb testing.TB) *silentListener {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("integration: listening for a silent backend: %v", err)
	}
	s := &silentListener{listener: listener, arrived: make(chan struct{}, 1)}

	tb.Cleanup(func() {
		_ = listener.Close()
		s.mu.Lock()
		conns := s.conns
		s.conns, s.closed = nil, true
		s.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			s.mu.Lock()
			held := !s.closed && len(s.conns) < silentHolds
			if held {
				s.conns = append(s.conns, conn)
			}
			s.mu.Unlock()
			if !held {
				// More connections than this stands in for, or one that
				// arrived as the test ended. Letting it go out of scope would
				// have the runtime close it, which is itself a fault and would
				// be the one measured, so it is closed here where a reader can
				// see it happen.
				_ = conn.Close()
				continue
			}
			select {
			case s.arrived <- struct{}{}:
			default:
			}
		}
	}()

	return s
}

// Address returns where to reach it.
func (s *silentListener) Address() string { return s.listener.Addr().String() }

// WaitForRequest blocks until a request has arrived through the forwarder in
// front of this backend.
//
// The request rather than the connection, and the difference is the whole
// reason this exists. A forwarder carries bytes only once it has taken charge
// of both halves of the pair, so a request that has arrived proves that it has,
// whereas a connection that has arrived proves only that it was in the middle
// of doing so. A test that took the connection away in between would find
// nothing to take away, and would report a fault that did not arrive.
func (s *silentListener) WaitForRequest(tb testing.TB) {
	tb.Helper()

	deadline := time.After(dialTimeout)
	for {
		conn := s.first()
		if conn == nil {
			select {
			case <-s.arrived:
				continue
			case <-deadline:
				tb.Fatal("nothing connected to the silent backend, so there is no connection for a fault to interrupt")
			}
		}
		// The connection stays in conns, because the cleanup closes what is
		// there and a connection taken out here would be left open.
		if err := conn.SetReadDeadline(time.Now().Add(dialTimeout)); err != nil {
			tb.Fatalf("%v", err)
		}
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			tb.Fatalf("no request reached the silent backend: %v", err)
		}
		if err := conn.SetReadDeadline(time.Time{}); err != nil {
			tb.Fatalf("%v", err)
		}
		return
	}
}

// first returns the first connection held, or nil if none has arrived.
func (s *silentListener) first() net.Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.conns) == 0 {
		return nil
	}
	return s.conns[0]
}

// The forwarder's reset is what produces a reset rather than a close, and the
// difference is the row it stands for.
//
// A close arrives at the client as an orderly end of stream and a reset arrives
// as the peer having gone. A client library may classify the two differently,
// and a forwarder that closed politely while this package called the method
// Reset would be producing the wrong fault under the right name.
func TestTheForwarderResetsRatherThanClosing(t *testing.T) {
	backend := silentBackend(t)
	forward := NewForwarder(t, backend.Address())

	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.Dial("tcp", forward.Address())
	if err != nil {
		t.Fatalf("dialling the forwarder: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		t.Fatalf("%v", err)
	}
	if _, err := conn.Write([]byte("request\r\n")); err != nil {
		t.Fatalf("writing through the forwarder: %v", err)
	}
	backend.WaitForRequest(t)

	forward.Reset()

	_, err = conn.Read(make([]byte, 1))
	switch {
	case err == nil:
		t.Fatal("the connection answered after it had been reset")
	case errors.Is(err, io.EOF):
		t.Error("the connection ended politely, and a reset is what the row it produces is about")
	case connectionReset(err):
		// What the row needs, in whichever number this platform gives it.
	default:
		t.Errorf("the connection failed with %v, and the row it produces needs a reset", err)
	}
}

// The forwarder's count is what the ambiguous reset's premise now rests on, so
// a count that did not move with the bytes, or that moved with the wrong ones,
// would put the premise back where it was found.
//
// The reply is longer than the request on purpose: a counter that had been put
// on the other half of the pair would give a number, and only a number that is
// the request's own says which half it was put on.
func TestTheForwarderCountsWhatItCarriesUpstream(t *testing.T) {
	const (
		request = "request\r\n"
		reply   = "a reply longer than the request it answers\r\n"
	)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening for a backend: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		if _, readErr := io.ReadFull(conn, make([]byte, len(request))); readErr != nil {
			return
		}
		_, _ = conn.Write([]byte(reply))
	}()

	forward := NewForwarder(t, listener.Addr().String())
	if carried := forward.sentUpstream(); carried != 0 {
		t.Errorf("a forwarder nobody has used has carried %d bytes", carried)
	}

	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.Dial("tcp", forward.Address())
	if err != nil {
		t.Fatalf("dialling the forwarder: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		t.Fatalf("%v", err)
	}
	if _, err := conn.Write([]byte(request)); err != nil {
		t.Fatalf("writing through the forwarder: %v", err)
	}

	// Reading the reply orders the write and the read: the backend cannot
	// have answered before it read, and it cannot have read before the
	// forwarder wrote. It does not order the count, which the forwarder adds
	// after its write returns, so on a loaded machine the reply can arrive
	// before the count does; the count is waited for, and then required to be
	// exactly the request's.
	if _, err := io.ReadFull(conn, make([]byte, len(reply))); err != nil {
		t.Fatalf("reading the answer through the forwarder: %v", err)
	}
	deadline := time.Now().Add(dialTimeout)
	carried := forward.sentUpstream()
	for carried < int64(len(request)) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		carried = forward.sentUpstream()
	}
	if carried != int64(len(request)) {
		t.Errorf("the forwarder carried a request of %d bytes and counted %d", len(request), carried)
	}
}

// The row the whole ambiguity model exists for has to establish that a request
// was sent, and this is what establishes it.
//
// A subject that connects and then holds its request is indistinguishable from
// one that wrote, to anything that only waits. The licence the row grades
// against is owed to a request that really left, and a driver that buffered its
// write and never sent it knows perfectly well that nothing was applied, so
// grading it as ambiguous would excuse it for something it could have said.
func TestTheAmbiguousResetRefusesASubjectThatSentNothing(t *testing.T) {
	control := serve(t, newControlAPI())
	fault := byName(WireFaults())["reset-after-request"]
	backend := silentBackend(t)

	// The row warms every connection the subject might choose and then proves
	// the hold is in force, and both of those call the subject. A subject that
	// wrote nothing at all would be refused by the warming, which is a
	// different refusal from the one this test is about, so it behaves as it
	// would against a real proxy for exactly as many calls as those two steps
	// make and writes nothing only for the graded call that follows them. The
	// count is taken from the recipe rather than written down here, so that a
	// recipe which warms differently does not leave this test passing for the
	// wrong reason.
	const callsBeforeTheRow = connectionsAClientMayHold + 1
	var calls atomic.Int64
	subject := func(ctx context.Context, addr string) error {
		// Counted within an attempt, for the reason the recipe pins count that
		// way: this row is attempted several times and each attempt warms and
		// proves the hold again before it reaches the call that is graded.
		if calls.Add(1)%(callsBeforeTheRow+1) != 0 {
			select {
			case <-time.After(holdBack):
			case <-ctx.Done():
			}
			return nil
		}
		var dialer net.Dialer
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		<-ctx.Done()
		return fault.Shape.Classify(iqkvs.OpSet, "integration/sent-nothing", fault.Shape.Sentinel())
	}

	rec := &recorderTB{TB: t}
	rec.run(func() {
		wireResetAfterRequest(rec, WireConfig{ProxyName: "iqkvs-sent-nothing", Subject: subject}, control, backend.Address(), fault)
	})
	rec.runCleanups()

	if !rec.saw("in flight for the cut to interrupt") {
		t.Errorf("the recipe graded a subject that wrote nothing, and reported %v", rec.reported())
	}
}

// The proof that the hold is in force can itself fail, which is the point of
// having it: the three rows built on a held answer were each measuring a race
// with the control API before it existed.
func TestTheHoldIsProvedBeforeARowDependsOnIt(t *testing.T) {
	control := serve(t, newControlAPI())

	t.Run("a backend that answers at once is not being held", func(t *testing.T) {
		recorder := &recorderTB{TB: t}
		recorder.run(func() {
			holdTheAnswer(recorder, WireConfig{
				ProxyName: "iqkvs-hold-pin",
				Subject:   func(context.Context, string) error { return nil },
			}, control, "127.0.0.1:1")
		})
		recorder.runCleanups()
		if !recorder.saw("the toxic was not in force") {
			t.Errorf("an answer that came back at once was accepted as held: %v", recorder.reported())
		}
	})

	t.Run("a subject that cannot reach the backend is not a fault to classify", func(t *testing.T) {
		recorder := &recorderTB{TB: t}
		recorder.run(func() {
			holdTheAnswer(recorder, WireConfig{
				ProxyName: "iqkvs-hold-pin",
				Subject:   func(context.Context, string) error { return errors.New("no backend here") },
			}, control, "127.0.0.1:1")
		})
		recorder.runCleanups()
		if !recorder.saw("could not write through the proxy") {
			t.Errorf("a subject that could not write at all was accepted: %v", recorder.reported())
		}
	})

	t.Run("an answer held for as long as the hold is what the rows need", func(t *testing.T) {
		recorder := &recorderTB{TB: t}
		recorder.run(func() {
			holdTheAnswer(recorder, WireConfig{
				ProxyName: "iqkvs-hold-pin",
				Subject: func(ctx context.Context, _ string) error {
					select {
					case <-time.After(holdBack):
					case <-ctx.Done():
					}
					return nil
				},
			}, control, "127.0.0.1:1")
		})
		recorder.runCleanups()
		if failures := recorder.reported(); len(failures) != 0 {
			t.Errorf("a held answer was rejected: %v", failures)
		}
	})
}
