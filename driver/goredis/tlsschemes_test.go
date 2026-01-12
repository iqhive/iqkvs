package goredis

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// TestEveryShapeHasATLSScheme reads the six schemes and holds each to the
// deployment shape and the transport security it names.
//
// rediss was the only connection string that secured the transport, so a
// sentinel set or a cluster that needed TLS had to be configured in Go. The
// sentinel and cluster shapes now have a scheme with rediss in place of redis,
// as rediss is to redis, and the plaintext schemes are what they were. The
// grammar is the other Redis driver's, so the table is that driver's too.
func TestEveryShapeHasATLSScheme(t *testing.T) {
	for _, row := range []struct {
		raw      string
		tls      bool
		cluster  bool
		sentinel string
	}{
		{raw: "redis://h:6379/0"},
		{raw: "rediss://h:6379/0", tls: true},
		{raw: "redis-cluster://a:6379,b:6379", cluster: true},
		{raw: "rediss-cluster://a:6379,b:6379", tls: true, cluster: true},
		{raw: "redis-sentinel://s1:26379,s2:26379/mymaster", sentinel: "mymaster"},
		{raw: "rediss-sentinel://s1:26379,s2:26379/mymaster", tls: true, sentinel: "mymaster"},
	} {
		scheme, _, _ := strings.Cut(row.raw, ":")
		t.Run(scheme, func(t *testing.T) {
			u, err := dsn.Parse(row.raw)
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				t.Fatalf("reading the configuration: %v", err)
			}
			if cfg.TLS.Enabled != row.tls {
				t.Errorf("transport security is %v, want %v", cfg.TLS.Enabled, row.tls)
			}
			if cfg.Cluster != row.cluster {
				t.Errorf("cluster is %v, want %v", cfg.Cluster, row.cluster)
			}
			if cfg.SentinelMaster != row.sentinel {
				t.Errorf("the master set is %q, want %q", cfg.SentinelMaster, row.sentinel)
			}
			if cfg.DB != 0 {
				t.Errorf("the database is %d, want 0", cfg.DB)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("the configuration the scheme produced is refused: %v", err)
			}
		})
	}

	u, err := dsn.Parse("rediss-sentinel://s1:26379")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ConfigFromDSN(u); err == nil || !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "master set") {
		t.Errorf("a TLS sentinel string naming no master set was not refused for it: %v", err)
	}
}

// TestEachSchemeDialsAsItSays holds each sentinel and cluster scheme to what
// reaches the first address it dials.
//
// A listener that records the first byte of every connection is the one place
// the difference is certain: a TLS client opens with a handshake record, and a
// plaintext Redis client opens with a command, which is an array. Neither form
// needs the listener to answer, so the store fails to open and the bytes are
// the evidence. Under a sentinel scheme the address dialled is a sentinel's.
func TestEachSchemeDialsAsItSays(t *testing.T) {
	for _, row := range []struct {
		scheme string
		path   string
		tls    bool
	}{
		{SchemeSentinel, "/mymaster", false},
		{SchemeSentinelTLS, "/mymaster", true},
		{SchemeCluster, "", false},
		{SchemeClusterTLS, "", true},
	} {
		t.Run(row.scheme, func(t *testing.T) {
			listener := recordFirstBytes(t)
			u, err := dsn.Parse(row.scheme + "://" + listener.addr() + row.path + "?dialtimeout=1s&healthtimeout=1s")
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				t.Fatalf("reading the configuration: %v", err)
			}
			store, err := Open(t.Context(), cfg)
			if err == nil {
				_ = store.Close()
				t.Fatal("a store opened against a listener that answers nothing")
			}

			first := listener.first()
			if len(first) == 0 {
				t.Fatal("nothing was dialled, so this test decides nothing")
			}
			for _, b := range first {
				switch {
				case row.tls && b != tlsHandshakeRecord:
					t.Errorf("a connection opened with %q rather than a TLS handshake", b)
				case !row.tls && b != '*':
					t.Errorf("a connection opened with %q rather than a plaintext command", b)
				}
			}
		})
	}
}

// TestTheTLSSchemesOpenAStoreOverTLS opens a store from each TLS scheme
// against servers that speak nothing else, and reads and writes through it.
//
// Under rediss-sentinel that is two handshakes rather than one: the sentinel
// that names the master, and the master. The certificate authority and the
// server name are set in Go, because nothing in a connection string can reach
// them.
func TestTheTLSSchemesOpenAStoreOverTLS(t *testing.T) {
	pair, rootPEM := selfSigned(t)
	serverTLS := &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	startTLS := func(tb testing.TB) *miniredis.Miniredis {
		tb.Helper()
		mr, err := miniredis.RunTLS(serverTLS)
		if err != nil {
			tb.Fatalf("starting a server with transport security: %v", err)
		}
		tb.Cleanup(mr.Close)
		return mr
	}

	for _, row := range []struct {
		name string
		// target returns the connection string's authority and path.
		target func(testing.TB) string
	}{
		{
			name:   SchemeClusterTLS,
			target: func(tb testing.TB) string { return startTLS(tb).Addr() },
		},
		{
			name: SchemeSentinelTLS,
			target: func(tb testing.TB) string {
				master := startTLS(tb)
				sentinel := startTLS(tb)
				registerSentinel(tb, sentinel, "mymaster", master.Addr())
				return sentinel.Addr() + "/mymaster"
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			u, err := dsn.Parse(row.name + "://" + row.target(t) + "?dialtimeout=5s&healthtimeout=5s&probe=false")
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				t.Fatalf("reading the configuration: %v", err)
			}
			cfg.TLS.ServerName = tlsServerName
			cfg.TLS.RootCAPEM = rootPEM

			store, err := Open(t.Context(), cfg)
			if err != nil {
				t.Fatalf("opening a store over transport security: %v", err)
			}
			defer func() {
				if err := store.Close(); err != nil {
					t.Errorf("closing the store: %v", err)
				}
			}()
			if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
				t.Fatalf("writing over transport security: %v", err)
			}
			value, found, err := store.Get(t.Context(), "k")
			if err != nil || !found || string(value) != "v" {
				t.Fatalf("reading over transport security: %q, %v, %v", value, found, err)
			}
		})
	}
}

// tlsHandshakeRecord is the content type of the record a TLS client opens a
// connection with.
const tlsHandshakeRecord = 0x16

// tlsServerName is the name the test certificate is issued for, which is not
// the loopback address the client dials: a certificate is verified against the
// name the caller asked for.
const tlsServerName = "miniredis.test"

// selfSigned issues a certificate authority that signs itself and a server
// certificate in one, which is what a private authority looks like from the
// client's side.
func selfSigned(tb testing.TB) (tls.Certificate, []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("generating a key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: tlsServerName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{tlsServerName},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		tb.Fatalf("issuing a certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		tb.Fatalf("encoding the key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		tb.Fatalf("assembling the server's certificate: %v", err)
	}
	return pair, certPEM
}

// registerSentinel makes a server answer the sentinel commands the client
// library asks, as a sentinel set of one watching one master.
func registerSentinel(tb testing.TB, mr *miniredis.Miniredis, set, master string) {
	tb.Helper()
	host, port, err := net.SplitHostPort(master)
	if err != nil {
		tb.Fatalf("splitting the master's address: %v", err)
	}
	err = mr.Server().Register("SENTINEL", func(c *server.Peer, _ string, args []string) {
		if len(args) < 2 || !strings.EqualFold(args[1], set) {
			c.WriteError("ERR No such master with that name")
			return
		}
		switch strings.ToUpper(args[0]) {
		case "GET-MASTER-ADDR-BY-NAME":
			c.WriteLen(2)
			c.WriteBulk(host)
			c.WriteBulk(port)
		case "SENTINELS", "REPLICAS", "SLAVES":
			c.WriteLen(0)
		default:
			c.WriteError("ERR unknown sentinel subcommand")
		}
	})
	if err != nil {
		tb.Fatalf("registering SENTINEL: %v", err)
	}
}

// firstBytes is a listener that reads one byte from every connection made to
// it and closes it.
type firstBytes struct {
	listener net.Listener

	mu   sync.Mutex
	seen []byte
}

// recordFirstBytes starts a firstBytes on a loopback port and stops it when the
// test ends.
func recordFirstBytes(tb testing.TB) *firstBytes {
	tb.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listening: %v", err)
	}
	f := &firstBytes{listener: listener}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				var b [1]byte
				if _, err := io.ReadFull(conn, b[:]); err != nil {
					return
				}
				f.mu.Lock()
				f.seen = append(f.seen, b[0])
				f.mu.Unlock()
			})
		}
	})
	tb.Cleanup(func() {
		_ = listener.Close()
		wg.Wait()
	})
	return f
}

// addr is the address to dial.
func (f *firstBytes) addr() string { return f.listener.Addr().String() }

// first returns the first byte of every connection so far.
func (f *firstBytes) first() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.seen...)
}
