package postgres

import (
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// TestTheLadderRecognisesARecordThatIsNotTLSByItsType: a dial whose handshake
// met a record that is not TLS is a failed handshake, which Open refuses
// rather than steps down from, whether or not the error around it repeats
// crypto/tls's text. crypto/tls returns the RecordHeaderError by value, and a
// check for a pointer to one never matched, so only the text did.
func TestTheLadderRecognisesARecordThatIsNotTLSByItsType(t *testing.T) {
	notTLS := handshakeWithAPeerThatIsNotTLS(t)
	if !errors.As(notTLS, new(tls.RecordHeaderError)) {
		t.Fatalf("a peer that does not speak TLS failed the handshake with %T, not a RecordHeaderError: %v", notTLS, notTLS)
	}
	quiet := quietError{err: notTLS}
	if strings.Contains(quiet.Error(), "tls:") {
		t.Fatalf("the wrapper repeats crypto/tls's text, so this would test the text: %q", quiet.Error())
	}
	if !isTLSFailure(quiet) {
		t.Error("a record that is not TLS, inside an error that does not repeat it, is not a failed handshake")
	}
	if isTLSFailure(quietError{err: io.ErrUnexpectedEOF}) {
		t.Error("a connection lost under the handshake is taken for a failed one")
	}
}

// quietError is a client library's error that names neither its cause nor
// TLS, as the core's own EngineError never prints the engine's message.
type quietError struct{ err error }

func (e quietError) Error() string { return "the connection failed" }
func (e quietError) Unwrap() error { return e.err }

// handshakeWithAPeerThatIsNotTLS runs a client handshake against a peer that
// reads the client's hello and answers with bytes that are not a TLS record,
// over an in-memory connection, and returns crypto/tls's error.
func handshakeWithAPeerThatIsNotTLS(t *testing.T) error {
	t.Helper()
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = server.Close() }()
		header := make([]byte, 5)
		if _, err := io.ReadFull(server, header); err != nil {
			return
		}
		if _, err := io.CopyN(io.Discard, server, int64(binary.BigEndian.Uint16(header[3:]))); err != nil {
			return
		}
		_, _ = server.Write([]byte("this is not a handshake\r\n"))
	}()
	err := tls.Client(client, &tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS12}).Handshake()
	_ = client.Close()
	<-done
	if err == nil {
		t.Fatal("a handshake succeeded against a peer that does not speak TLS")
	}
	return err
}
