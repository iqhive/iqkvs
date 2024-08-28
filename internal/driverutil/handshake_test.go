package driverutil_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// A TLS exchange that one end refused is never licensed a backoff retry, on
// any platform, and a connection lost under a handshake keeps the backoff it
// always had.
//
// Each failure is produced by crypto/tls itself, over an in-memory connection,
// so what is classified is what a driver is handed rather than a shape written
// out by hand. The alerts are the cases that were wrong: crypto/tls hands one
// up inside a net.Error, so the classifier reached its network case and gave a
// write that never left a backoff retry, which retries a refusal that the same
// configuration meets every time.
func TestAFailedTLSExchangeIsNeverLicensedABackoffRetry(t *testing.T) {
	notTLS := handshakeAgainst(t, &tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS12}, answerWithoutTLS)

	cases := []struct {
		name string
		err  error
		// kind is what a write that never left is classified as. A failure
		// that is not a net.Error stays unknown, which forbids the retry too.
		kind iqkvs.ErrorKind
	}{
		{
			name: "a peer that refuses the protocol version",
			err:  handshakeAgainst(t, &tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS13}, refuseTheVersion),
			kind: iqkvs.KindNotAvailable,
		},
		{
			name: "a peer whose handshake message does not parse",
			err:  handshakeAgainst(t, &tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS12}, answerWithABrokenHello),
			kind: iqkvs.KindNotAvailable,
		},
		{
			name: "a peer that does not speak TLS",
			err:  notTLS,
			kind: iqkvs.KindUnknown,
		},
		{
			name: "a peer that does not speak TLS, inside a *net.OpError",
			err:  &net.OpError{Op: "read", Net: "tcp", Err: notTLS},
			kind: iqkvs.KindNotAvailable,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Logf("crypto/tls returned %T: %v", c.err, c.err)

			if !driverutil.HandshakeFailed(c.err) {
				t.Error("a failed TLS exchange was not recognised as one")
			}

			unsent := driverutil.Classify(c.err, true, false)
			if unsent.Kind != c.kind || unsent.Retry != iqkvs.RetryNever || unsent.Ambiguous {
				t.Errorf("a write that never left classifies as kind=%v retry=%v ambiguous=%v, and it is "+
					"kind=%v retry=never, not ambiguous: the same configuration is refused the same way",
					unsent.Kind, unsent.Retry, unsent.Ambiguous, c.kind)
			}
			if read := driverutil.Classify(c.err, false, true); read.Retry != iqkvs.RetryNever {
				t.Errorf("a read classifies as retry=%v, and a refused exchange is refused again", read.Retry)
			}

			// A write that may have been applied is what it always was.
			if c.kind == iqkvs.KindNotAvailable {
				sent := driverutil.Classify(c.err, true, true)
				if sent.Retry != iqkvs.RetryUnsafe || !sent.Ambiguous {
					t.Errorf("a write that may have been applied classifies as retry=%v ambiguous=%v, "+
						"and it is unsafe and ambiguous", sent.Retry, sent.Ambiguous)
				}
			}
		})
	}

	// And a connection lost under a handshake is not a refusal: it says
	// nothing about TLS, and a server restarting loses one as readily as a
	// server that never speaks TLS, so it keeps the backoff that ends the
	// first.
	lost := map[string]error{
		"an end of stream before the answer": handshakeAgainst(t,
			&tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS12}, hangUpUnanswered),
		"a reset": &net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}},
	}
	for name, err := range lost {
		t.Run(name, func(t *testing.T) {
			if driverutil.HandshakeFailed(err) {
				t.Errorf("a lost connection (%T) was taken for a failed TLS exchange", err)
			}
			got := driverutil.Classify(err, true, false)
			if got.Kind != iqkvs.KindNotAvailable || got.Retry != iqkvs.RetryBackoff || got.Ambiguous {
				t.Errorf("a lost connection classifies as kind=%v retry=%v ambiguous=%v, and it is an "+
					"unavailable backend that may be retried", got.Kind, got.Retry, got.Ambiguous)
			}
		})
	}
}

// handshakeAgainst runs a client handshake against peer over an in-memory
// connection and returns the error it fails with.
//
// The connection is in memory so that nothing here depends on how a platform
// closes a socket, and peer runs to completion before this returns.
func handshakeAgainst(tb testing.TB, cfg *tls.Config, peer func(net.Conn)) error {
	tb.Helper()

	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = server.Close() }()
		peer(server)
	}()

	err := tls.Client(client, cfg).Handshake()
	_ = client.Close()
	<-done
	if err == nil {
		tb.Fatal("a handshake succeeded against a peer that refuses it")
	}
	return err
}

// refuseTheVersion is a TLS server that supports nothing newer than 1.2, which
// answers a client that asks for 1.3 with a protocol version alert.
func refuseTheVersion(conn net.Conn) {
	_ = tls.Server(conn, &tls.Config{MaxVersion: tls.VersionTLS12}).Handshake()
}

// answerWithABrokenHello answers the client's hello with a handshake record
// whose server hello is one byte long, which the client refuses with an alert
// of its own, and reads what the client sends until it hangs up.
func answerWithABrokenHello(conn net.Conn) {
	if readRecord(conn) != nil {
		return
	}
	brokenHello := []byte{
		0x16, 0x03, 0x03, 0x00, 0x05, // a handshake record of five bytes
		0x02, 0x00, 0x00, 0x01, 0x00, // a server hello of one byte
	}
	if _, err := conn.Write(brokenHello); err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, conn)
}

// answerWithoutTLS answers the client's hello with bytes that are not a TLS
// record.
func answerWithoutTLS(conn net.Conn) {
	if readRecord(conn) != nil {
		return
	}
	_, _ = conn.Write([]byte("this is not a handshake\r\n"))
}

// hangUpUnanswered reads the client's hello and hangs up without a word.
func hangUpUnanswered(conn net.Conn) { _ = readRecord(conn) }

// readRecord reads one TLS record, which is what the client's hello arrives
// as.
func readRecord(conn net.Conn) error {
	header := make([]byte, 5)
	if _, err := io.ReadFull(conn, header); err != nil {
		return err
	}
	_, err := io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint16(header[3:])))
	return err
}

// A TLS failure after a handshake that succeeded is classified as one during
// it, which is the cost of [driverutil.HandshakeFailed] reading crypto/tls's
// errors: an alert is built the same way in either phase and says nothing of
// which it came from. A record damaged in transit makes this end send a bad
// record MAC alert, or the peer send one, and a fresh connection with the
// same configuration exchanges the same bytes without it, so a read that
// fails so could have been retried. It is not licensed the retry.
//
// This records that trade-off rather than endorsing it. The drivers pass
// sent=true for a read whichever phase failed, so sent cannot tell the phases
// apart, and a rule that guessed by which alert it was could put a refused
// handshake back on an endless backoff. Should the phase become readable,
// this is the expectation to change.
func TestATLSFailureAfterTheHandshakeIsClassifiedAsOneDuringIt(t *testing.T) {
	cert := peerCertificate(t)
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		if err := exchange(t, cert, version, nil); err != nil {
			t.Fatalf("TLS %#x: an exchange with nothing damaged failed: %v", version, err)
		}
		for name, damage := range map[string]func(*damaging){
			"a record this end cannot authenticate": func(d *damaging) { d.reads.Store(true) },
			"a record the peer cannot authenticate": func(d *damaging) { d.writes.Store(true) },
		} {
			t.Run(fmt.Sprintf("%s, TLS %#x", name, version), func(t *testing.T) {
				err := exchange(t, cert, version, damage)
				if err == nil {
					t.Fatal("an exchange with a damaged record succeeded")
				}
				t.Logf("crypto/tls returned %T: %v", err, err)
				if !driverutil.HandshakeFailed(err) {
					t.Errorf("an alert after the handshake is no longer taken for a failed TLS exchange; " +
						"if that is deliberate, HandshakeFailed's comment and this expectation are out of date")
				}
				if read := driverutil.Classify(err, false, true); read.Kind != iqkvs.KindNotAvailable || read.Retry != iqkvs.RetryNever {
					t.Errorf("a read classifies as kind=%v retry=%v, and the recorded trade-off is unavailable and never", read.Kind, read.Retry)
				}
				if write := driverutil.Classify(err, true, true); write.Retry != iqkvs.RetryUnsafe || !write.Ambiguous {
					t.Errorf("a write that may have been applied classifies as retry=%v ambiguous=%v, and it is unsafe and ambiguous", write.Retry, write.Ambiguous)
				}
			})
		}
	}
}

// exchange runs a handshake at version over an in-memory connection, arms
// damage on the client's side of it once the handshake is done, and has the
// server send the client a message and the client send one back. It returns
// the client's first failure.
func exchange(tb testing.TB, cert tls.Certificate, version uint16, damage func(*damaging)) error {
	tb.Helper()
	raw, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = raw.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)

	done := make(chan struct{})
	go func() {
		defer close(done)
		peer := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: version, MaxVersion: version})
		if peer.Handshake() != nil {
			return
		}
		buf := make([]byte, 16)
		if _, err := peer.Write([]byte("hello")); err != nil {
			return
		}
		// The client's answer, or the alert it sends instead.
		_, _ = peer.Read(buf)
	}()

	d := &damaging{Conn: raw}
	client := tls.Client(d, &tls.Config{ServerName: "peer.test", RootCAs: pool(tb, cert), MinVersion: version, MaxVersion: version})
	err := client.Handshake()
	if err == nil {
		if damage != nil {
			damage(d)
		}
		err = roundTrip(client)
	}
	// The server's end is closed before the client's, so that the client's
	// closing alert finds no reader at once rather than waiting out
	// crypto/tls's own deadline for it.
	<-done
	_ = server.Close()
	_ = client.Close()
	return err
}

// roundTrip reads the server's message and answers it.
func roundTrip(client *tls.Conn) error {
	buf := make([]byte, 16)
	if _, err := client.Read(buf); err != nil {
		return err
	}
	if _, err := client.Write([]byte("hello")); err != nil {
		return err
	}
	// A peer that could not authenticate the answer says so with an alert,
	// which is what the next read meets.
	_ = client.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, err := client.Read(buf)
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return nil
	}
	return err
}

// damaging flips the last byte of the next read, or of the next write, once
// armed: the end of the authentication tag of the TLS record it carries.
type damaging struct {
	net.Conn
	reads, writes atomic.Bool
}

func (d *damaging) Read(p []byte) (int, error) {
	n, err := d.Conn.Read(p)
	if n > 0 && d.reads.CompareAndSwap(true, false) {
		p[n-1] ^= 0x01
	}
	return n, err
}

func (d *damaging) Write(p []byte) (int, error) {
	if len(p) > 0 && d.writes.CompareAndSwap(true, false) {
		p = append([]byte(nil), p...)
		p[len(p)-1] ^= 0x01
	}
	return d.Conn.Write(p)
}

// peerCertificate makes a certificate for peer.test that signs itself, with
// its key.
func peerCertificate(tb testing.TB) tls.Certificate {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "peer.test"}, DNSNames: []string{"peer.test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		tb.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// pool is the roots that trust cert alone.
func pool(tb testing.TB, cert tls.Certificate) *x509.CertPool {
	tb.Helper()
	parsed, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		tb.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	return roots
}
