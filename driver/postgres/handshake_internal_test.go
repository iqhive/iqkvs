package postgres

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lib/pq"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestARefusedHandshakeIsNeverRetried: a TLS handshake the server refuses on
// a connection the pool dials after Open is a refusal the same configuration
// meets every time, as Open's ladder says of one at Open, and is never
// licensed a backoff retry.
//
// Each client library dials a server over an in-memory connection that
// answers PostgreSQL's SSLRequest and then refuses the handshake by its
// protocol version, so what the store's core is handed is the error the
// library hands the driver, wrapped as it wraps it: pgx's connect error
// around the write of its startup message, and lib/pq's own. This driver's
// classifier takes either for an unavailable server; the core recognises the
// refusal first. A server that hangs up under the handshake instead says
// nothing about TLS, and keeps whatever it had.
func TestARefusedHandshakeIsNeverRetried(t *testing.T) {
	sp := spec(Config{}.normalise(), 150000)
	for _, client := range []struct {
		name    string
		connect func(context.Context, func(net.Conn)) error
	}{
		{"pgx", connectWithPgx},
		{"lib/pq", connectWithLibpq},
	} {
		t.Run(client.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 10*time.Second)
			defer cancel()

			refused := client.connect(ctx, refuseTheVersion)
			t.Logf("%s returned %T: %v", client.name, refused, refused)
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

			lost := client.connect(ctx, hangUpUnderTheHandshake)
			t.Logf("%s returned %T: %v", client.name, lost, lost)
			if class, _ := classOf(ctx, &sp, lost); class == sqlkv.ClassHandshake {
				t.Errorf("a connection lost under the handshake classes as a refusal, %v", class)
			}
		})
	}
}

// TestAServerThatOffersNoTLSIsRefusedAtTheFloor: a connection the pool dials
// after Open at a TLS floor, to a server that answers SSLRequest that it
// offers no TLS, fails rather than step down to plaintext. the SQL driver design makes a
// connection that cannot reach the floor an authentication failure: the same
// configuration meets the same refusal however long a caller waits, so it is
// kind invalid and never retried. pgx meets it before it sends its startup
// message, so it is never ambiguous either.
//
// pgx dials a server over an in-memory connection that answers its
// SSLRequest with N, alone and through the pool Open builds, so what the
// store's core is handed is what pgx and the executor hand it.
func TestAServerThatOffersNoTLSIsRefusedAtTheFloor(t *testing.T) {
	sp := spec(Config{}.normalise(), 150000)
	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 10*time.Second)
	defer cancel()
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
		case !errors.Is(oe, iqkvs.ErrInvalidArgument) || iqkvs.IsRetryable(oe):
			t.Errorf("%s: a server that offers no TLS below the floor is not ErrInvalidArgument, or is retryable: %v", what, oe)
		}
	}

	// A borrowed pgx pool's connection meets pgx's error itself.
	err := connectWithPgxOver(ctx, answerNoTLS)
	t.Logf("pgx returned %T: %v", err, err)
	refusedForGood("pgx's error", err)

	// Open's pool reports it as the floor's refusal, which names the floor
	// and why.
	floor := sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLPrefer}
	pc, err := poolConfig(Config{Host: "127.0.0.1", User: "u", Database: "d"}.normalise(),
		&tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS13})
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) { return answerNoTLS(), nil }
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	_, err = (&pgxExec{pool: pool, floor: floor}).Acquire(ctx, sqlkv.RoleRead)
	t.Logf("the pool's executor returned %T: %v", err, err)
	var te *sqlkv.TransportError
	if !errors.As(err, &te) || te.Floor != floor.Mode || te.SSLMode != floor.SSLMode {
		t.Errorf("the pool's executor did not report the %v floor's refusal: %v", floor.Mode, err)
	}
	refusedForGood("the pool's executor", err)
	if werr := sqlkv.OpenError(ctx, &sp, err); !strings.Contains(werr.Error(), "offers no TLS") {
		t.Errorf("the caller's error does not say the server offers no TLS: %v", werr)
	}
}

// answerNoTLS returns the client's end of an in-memory connection whose other
// end answers PostgreSQL's SSLRequest with N, that it offers no TLS, and then
// reads whatever comes until the client hangs up.
func answerNoTLS() net.Conn {
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)
	go func() {
		defer func() { _ = server.Close() }()
		request := make([]byte, 8)
		if _, err := io.ReadFull(server, request); err != nil || binary.BigEndian.Uint32(request[4:]) != 80877103 {
			return
		}
		if _, err := server.Write([]byte{'N'}); err != nil {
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

// connectWithPgx dials a server that takes TLS and then runs peer, and
// returns the error.
func connectWithPgx(ctx context.Context, peer func(net.Conn)) error {
	return connectWithPgxOver(ctx, func() net.Conn { return serve(peer) })
}

// connectWithPgxOver dials the server dial returns as pgx's own pool would,
// with the driver's TLS asking for TLS 1.3 and pgx's fallbacks off, and
// returns the error.
func connectWithPgxOver(ctx context.Context, dial func() net.Conn) error {
	cfg, err := pgconn.ParseConfig("host=127.0.0.1 port=5432 user=u dbname=d sslmode=disable")
	if err != nil {
		return err
	}
	cfg.TLSConfig = &tls.Config{ServerName: "peer.test", MinVersion: tls.VersionTLS13}
	cfg.Fallbacks = nil
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) { return dial(), nil }
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err == nil {
		_ = conn.Close(ctx)
		return errors.New("pgx connected to a server it should have refused")
	}
	return err
}

// connectWithLibpq dials the same server through lib/pq with sslmode=require
// and TLS 1.3 at least, and returns the error.
func connectWithLibpq(ctx context.Context, peer func(net.Conn)) error {
	c, err := pq.NewConnector("host=127.0.0.1 port=5432 user=u dbname=d sslmode=require ssl_min_protocol_version=TLSv1.3")
	if err != nil {
		return err
	}
	c.Dialer(pipeDialer{peer: peer})
	conn, err := c.Connect(ctx)
	if err == nil {
		_ = conn.Close()
		return errors.New("lib/pq connected to a server that refuses the handshake")
	}
	return err
}

// pipeDialer is lib/pq's Dialer over an in-memory connection to peer.
type pipeDialer struct{ peer func(net.Conn) }

func (d pipeDialer) Dial(string, string) (net.Conn, error) { return serve(d.peer), nil }

func (d pipeDialer) DialTimeout(string, string, time.Duration) (net.Conn, error) {
	return serve(d.peer), nil
}

// serve returns the client's end of an in-memory connection whose other end
// answers PostgreSQL's SSLRequest with S and then runs peer.
func serve(peer func(net.Conn)) net.Conn {
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	_ = client.SetDeadline(deadline)
	_ = server.SetDeadline(deadline)
	go func() {
		defer func() { _ = server.Close() }()
		request := make([]byte, 8)
		if _, err := io.ReadFull(server, request); err != nil || binary.BigEndian.Uint32(request[4:]) != 80877103 {
			return
		}
		if _, err := server.Write([]byte{'S'}); err != nil {
			return
		}
		peer(server)
	}()
	return client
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
