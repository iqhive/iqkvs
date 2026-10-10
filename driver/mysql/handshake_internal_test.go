package mysql

import (
	"context"
	"crypto/tls"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// TestARefusedHandshakeIsNeverRetried: a TLS handshake the server refuses on
// a connection the pool dials after Open is a refusal the same configuration
// meets every time, as Open's ladder says of one at Open, and is never
// licensed a backoff retry.
//
// go-sql-driver dials a server over an in-memory connection that greets it
// offering TLS, takes its SSLRequest and then refuses the handshake by its
// protocol version, so what the store's core is handed is the error the
// library hands the driver. This driver's classifier takes it for an
// unavailable server; the core recognises the refusal first. A server that
// hangs up under the handshake instead says nothing about TLS, and keeps
// whatever it had.
func TestARefusedHandshakeIsNeverRetried(t *testing.T) {
	sp := spec(Config{}.normalise(), flavourMySQL)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	refused := connectWithGoSQLDriver(ctx, refuseTheVersion)
	t.Logf("go-sql-driver returned %T: %v", refused, refused)
	class, oe := classOf(ctx, &sp, refused)
	switch {
	case oe == nil:
		t.Fatal("the core did not make an *iqkvs.OpError with an engine error of it")
	case class != sqlkv.ClassHandshake:
		t.Errorf("a refused handshake classes as %v, and it is %v", class, sqlkv.ClassHandshake)
	case oe.Kind != iqkvs.KindInvalid || oe.Retry != iqkvs.RetryNever || oe.Ambiguous:
		t.Errorf("a refused handshake is kind=%v retry=%v ambiguous=%v, and it is kind=invalid "+
			"retry=never, not ambiguous, as Open reports one", oe.Kind, oe.Retry, oe.Ambiguous)
	case !errors.Is(oe, iqkvs.ErrInvalidArgument):
		t.Errorf("a refused handshake does not wrap ErrInvalidArgument: %v", oe)
	}

	lost := connectWithGoSQLDriver(ctx, hangUpUnderTheHandshake)
	t.Logf("go-sql-driver returned %T: %v", lost, lost)
	if class, _ := classOf(ctx, &sp, lost); class == sqlkv.ClassHandshake {
		t.Errorf("a connection lost under the handshake classes as a refusal, %v", class)
	}
}

// TestAServerThatOffersNoTLSIsRefusedAtTheFloor: a connection the pool dials
// after Open at a TLS floor, to a server whose greeting no longer offers TLS,
// fails with go-sql-driver's ErrNoTLS rather than step down to plaintext.
// the SQL driver design makes a connection that cannot reach the floor an authentication
// failure: the same configuration meets the same refusal however long a
// caller waits, so it is kind invalid and never retried. go-sql-driver
// returns it while it reads the greeting, before anything is sent, so it is
// never ambiguous either.
//
// go-sql-driver dials a server over an in-memory connection that greets it
// without CLIENT_SSL, so what the store's core is handed is the error the
// library hands the driver.
func TestAServerThatOffersNoTLSIsRefusedAtTheFloor(t *testing.T) {
	sp := spec(Config{}.normalise(), flavourMySQL)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err := connectOver(ctx, greetWithoutTLS)
	t.Logf("go-sql-driver returned %T: %v", err, err)
	if !errors.Is(err, gomysql.ErrNoTLS) {
		t.Fatalf("go-sql-driver refused a server that offers no TLS with %v, not ErrNoTLS", err)
	}
	refusedForGood := func(what string, err error) {
		t.Helper()
		class, oe := classOf(ctx, &sp, err)
		switch {
		case oe == nil:
			t.Errorf("%s: the core did not make an *iqkvs.OpError with an engine error of it", what)
		case class != sqlkv.ClassAuth:
			t.Errorf("%s: a server that offers no TLS below the floor classes as %v, and it is %v", what, class, sqlkv.ClassAuth)
		case oe.Kind != iqkvs.KindInvalid || oe.Retry != iqkvs.RetryNever || oe.Ambiguous:
			t.Errorf("%s: a server that offers no TLS below the floor is kind=%v retry=%v ambiguous=%v, and it is "+
				"kind=invalid retry=never, not ambiguous", what, oe.Kind, oe.Retry, oe.Ambiguous)
		case !errors.Is(oe, iqkvs.ErrInvalidArgument) || !errors.Is(oe, gomysql.ErrNoTLS) || iqkvs.IsRetryable(oe):
			t.Errorf("%s: a server that offers no TLS below the floor is not ErrInvalidArgument wrapping "+
				"ErrNoTLS, or is retryable: %v", what, oe)
		}
	}
	// A borrowed pool's connection meets the library's error itself.
	refusedForGood("go-sql-driver's error", err)

	// Open's pool reports it as the floor's refusal, which names the floor
	// and why.
	connector, err := connectorOver(greetWithoutTLS)
	if err != nil {
		t.Fatal(err)
	}
	floor := sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLPrefer}
	err = refusal(ctx, floorConnector{Connector: connector, floor: floor})
	t.Logf("the pool's connector returned %T: %v", err, err)
	var te *sqlkv.TransportError
	if !errors.As(err, &te) || te.Floor != floor.Mode || te.SSLMode != floor.SSLMode {
		t.Errorf("the pool's connector did not report the %v floor's refusal: %v", floor.Mode, err)
	}
	refusedForGood("the pool's connector", err)
	if werr := sqlkv.OpenError(ctx, &sp, err); !strings.Contains(werr.Error(), "offers no TLS") {
		t.Errorf("the caller's error does not say the server offers no TLS: %v", werr)
	}
}

// greetWithoutTLS returns the client's end of an in-memory connection whose
// other end greets the client as a MySQL server that offers no TLS, and then
// reads whatever comes until the client hangs up.
func greetWithoutTLS() net.Conn {
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)
	go func() {
		defer func() { _ = server.Close() }()
		if _, err := server.Write(greeting(false)); err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, server)
	}()
	return client
}

// classOf is what the store's core makes of a failure to connect at Open: the
// class its engine error carries, and the error.
func classOf(ctx context.Context, sp *sqlkv.Spec, err error) (sqlkv.Class, *iqkvs.OpError) {
	werr := sqlkv.OpenError(ctx, sp, err)
	var oe *iqkvs.OpError
	ok := errors.As(werr, &oe)
	var ee *sqlkv.EngineError
	eok := errors.As(werr, &ee)
	if !ok || !eok {
		return sqlkv.ClassUnknown, nil
	}
	return ee.Class, oe
}

// connectWithGoSQLDriver dials a server that offers TLS and then runs peer,
// and returns the error.
func connectWithGoSQLDriver(ctx context.Context, peer func(net.Conn)) error {
	return connectOver(ctx, func() net.Conn { return serve(peer) })
}

// connectOver dials the server dial returns through connectorOver's
// connector and returns the error.
func connectOver(ctx context.Context, dial func() net.Conn) error {
	connector, err := connectorOver(dial)
	if err != nil {
		return err
	}
	return refusal(ctx, connector)
}

// connectorOver is go-sql-driver's connector to the server dial returns,
// with TLS 1.3 at least and no fallback to plaintext, as the pool's
// connector is at a TLS floor.
func connectorOver(dial func() net.Conn) (driver.Connector, error) {
	mc := gomysql.NewConfig()
	mc.User, mc.Net, mc.Addr, mc.DBName = "u", "tcp", "peer.test:3306", "d"
	mc.TLS = &tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS13}
	mc.AllowFallbackToPlaintext = false
	mc.DialFunc = func(context.Context, string, string) (net.Conn, error) { return dial(), nil }
	return gomysql.NewConnector(mc)
}

// refusal connects through connector and returns the error.
func refusal(ctx context.Context, connector driver.Connector) error {
	conn, err := connector.Connect(ctx)
	if err == nil {
		_ = conn.Close()
		return errors.New("go-sql-driver connected to a server it should have refused")
	}
	return err
}

// serve returns the client's end of an in-memory connection whose other end
// greets the client as a MySQL server that offers TLS, reads its SSLRequest
// and then runs peer.
func serve(peer func(net.Conn)) net.Conn {
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)
	go func() {
		defer func() { _ = server.Close() }()
		if _, err := server.Write(greeting(true)); err != nil {
			return
		}
		header := make([]byte, 4)
		if _, err := io.ReadFull(server, header); err != nil {
			return
		}
		size := int64(header[0]) | int64(header[1])<<8 | int64(header[2])<<16
		if _, err := io.CopyN(io.Discard, server, size); err != nil {
			return
		}
		peer(server)
	}()
	return client
}

// greeting is a protocol 10 handshake packet from a MySQL server that offers
// the native password plugin, and TLS when offerTLS is set, with the 20 bytes
// of scramble a client needs to answer it.
func greeting(offerTLS bool) []byte {
	// The first is CLIENT_LONG_PASSWORD, which go-sql-driver reads as a MySQL
	// server rather than a MariaDB one.
	const longPassword, protocol41, ssl, secureConnection, pluginAuth = 0x1, 0x0200, 0x0800, 0x8000, 0x80000
	const plain = longPassword | protocol41 | secureConnection | pluginAuth
	const withTLS = plain | ssl
	low, high := uint16(plain&0xffff), uint16(plain>>16)
	if offerTLS {
		low, high = withTLS&0xffff, withTLS>>16
	}
	payload := []byte{10}
	payload = append(payload, "8.4.0-greeting\x00"...)
	payload = append(payload, 1, 0, 0, 0) // the connection's id
	payload = append(payload, "abcdefgh\x00"...)
	payload = binary.LittleEndian.AppendUint16(payload, low)
	payload = append(payload, 0xff, 2, 0) // utf8mb4, and autocommit
	payload = binary.LittleEndian.AppendUint16(payload, high)
	payload = append(payload, 21) // the scramble's length
	payload = append(payload, make([]byte, 10)...)
	payload = append(payload, "ijklmnopqrst\x00"...)
	payload = append(payload, "mysql_native_password\x00"...)
	packet := make([]byte, 4, 4+len(payload))
	packet[0], packet[1], packet[2] = byte(len(payload)), byte(len(payload)>>8), byte(len(payload)>>16)
	return append(packet, payload...)
}

// refuseTheVersion is a TLS server that supports nothing newer than 1.2, which
// answers a client that asks for 1.3 with a protocol version alert.
func refuseTheVersion(conn net.Conn) {
	_ = tls.Server(conn, &tls.Config{MaxVersion: tls.VersionTLS12}).Handshake()
}

// hangUpUnderTheHandshake reads the client's hello and hangs up without a
// word.
func hangUpUnderTheHandshake(conn net.Conn) {
	header := make([]byte, 5)
	if _, err := io.ReadFull(conn, header); err != nil {
		return
	}
	_, _ = io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint16(header[3:])))
}
