package redis

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strconv"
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
// as rediss is to redis, and the plaintext schemes are what they were.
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

			// What the client library is handed, which is what decides the
			// connections: the master's configuration and the sentinels' are
			// the same one, and there is one only where the scheme said so.
			option, err := cfg.normalise().clientOption()
			if err != nil {
				t.Fatalf("building the client option: %v", err)
			}
			if (option.TLSConfig != nil) != row.tls {
				t.Errorf("the servers are dialled with a TLS configuration: %v, want %v", option.TLSConfig != nil, row.tls)
			}
			if row.sentinel != "" && option.Sentinel.TLSConfig != option.TLSConfig {
				t.Error("the sentinels are not dialled with the TLS configuration the servers are")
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
// the evidence.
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

// tlsHandshakeRecord is the content type of the record a TLS client opens a
// connection with.
const tlsHandshakeRecord = 0x16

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

// TestTheTLSSchemesOpenAStoreOverTLS opens a store from each TLS scheme
// against servers that speak nothing else, and reads and writes through it.
//
// Under rediss-sentinel that is two handshakes rather than one: the sentinel
// is dialled with the master's configuration, which is what decides that the
// password the sentinels are asked with does not cross the network in the
// clear, and the master it names is dialled with the same. The certificate
// authority and the server name are set in Go, because nothing in a connection
// string can reach them.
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
				// The client library asks a server a sentinel named for its
				// role before it trusts it.
				registerRole(tb, master, "master")
				sentinel := startTLS(tb)
				registerSentinel(tb, sentinel, "mymaster", master.Addr())
				return sentinel.Addr() + "/mymaster"
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			u, err := dsn.Parse(row.name + "://" + row.target(t) + "?dialtimeout=5s&healthtimeout=5s")
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				t.Fatalf("reading the configuration: %v", err)
			}
			cfg.TLS.ServerName = serverName
			cfg.TLS.RootCAPEM = rootPEM
			cfg.PipelineConnections = 1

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
			if impl := store.Descriptor().Implementation; !strings.Contains(impl, "transport security on") {
				t.Errorf("the descriptor says %q, which does not say the transport is secured", impl)
			}
		})
	}
}

// registerSentinel makes a server answer the sentinel commands the client
// library asks, as a sentinel set of one watching one master.
func registerSentinel(tb testing.TB, mr *miniredis.Miniredis, set, master string) {
	tb.Helper()
	host, port, err := net.SplitHostPort(master)
	if err != nil {
		tb.Fatalf("splitting the master's address: %v", err)
	}
	if _, err := strconv.Atoi(port); err != nil {
		tb.Fatalf("the master's port is not a number: %v", err)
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
