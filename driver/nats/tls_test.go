package nats_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/dsn"
)

// TestTransportSecurity decides that this driver can secure its connection,
// that a secured connection is verified unless the one field named for what it
// costs says otherwise, and that a store which did not ask for transport
// security does not quietly get an unverified one.
//
// It needs a server speaking TLS rather than a container, and one in this
// process takes one: the certificate below is generated here and handed to it,
// so the stores opened against it differ only in what they are told to trust.
func TestTransportSecurity(t *testing.T) {
	srv, authority, bucket := startTLSServer(t)
	base := func() nats.Config {
		return nats.Config{
			Servers:        []string{srv.Addr().String()},
			Bucket:         bucket,
			ConnectTimeout: 3 * time.Second,
			KeyEncoding:    nats.KeyEncodingBase64URL,
		}
	}

	t.Run("VerificationOnRefusesAnUntrustedCertificate", func(t *testing.T) {
		cfg := base()
		cfg.TLS = nats.TLS{Enabled: true}
		store, err := nats.Open(t.Context(), cfg)
		if err == nil {
			_ = store.Close()
			t.Fatal("a store with verification on opened against a certificate no authority on this machine signed")
		}
		t.Logf("the refusal an operator sees: %v", err)
	})

	t.Run("TheNamedAuthorityIsTrusted", func(t *testing.T) {
		cfg := base()
		cfg.TLS = nats.TLS{Enabled: true, RootCAPEM: authority}
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store told which authority signed the certificate did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if !store.Conn().TLSRequired() {
			t.Error("the server this test started requires TLS and the connection does not report it")
		}
		if _, err := store.Conn().TLSConnectionState(); err != nil {
			t.Errorf("the connection is not a TLS connection: %v", err)
		}
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the verified connection: %v", err)
		}
	})

	t.Run("TheInsecureModeIsTheOnlyOptOut", func(t *testing.T) {
		cfg := base()
		cfg.TLS = nats.TLS{Enabled: true, InsecureSkipVerify: true}
		var logged bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store that skips verification did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the unverified connection: %v", err)
		}
		// The startup record is where an operator finds out, so it says so.
		for _, want := range []string{"tls=true", "insecure_skip_verify=true"} {
			if !strings.Contains(logged.String(), want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
		if !strings.Contains(store.String(), "InsecureSkipVerify: true") {
			t.Error("the store's rendering does not say verification is off")
		}
	})

	t.Run("NoTLSConfigurationDoesNotMeanAnUnverifiedOne", func(t *testing.T) {
		// The server requires TLS, and the client library switches a
		// connection that did not ask for it to TLS rather than failing. What
		// matters is what it switches to, which is a verified connection, so a
		// store that said nothing about transport security is refused by a
		// certificate nobody vouches for rather than accepting it.
		store, err := nats.Open(t.Context(), base())
		if err == nil {
			_ = store.Close()
			t.Fatal("a store that asked for no transport security opened over an unverified connection")
		}
	})

	t.Run("ATLSServerAddressTurnsTransportSecurityOn", func(t *testing.T) {
		// A server written as tls://host:port is how the client library is
		// told to secure the whole pool, and it did so before this driver had
		// a TLS configuration. It still does, and Config.TLS now configures
		// what it secures it with.
		cfg := base()
		cfg.Servers = []string{"tls://" + srv.Addr().String()}
		cfg.TLS = nats.TLS{RootCAPEM: authority}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("a tls:// server with an authority to trust was refused: %v", err)
		}
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a tls:// server with the authority that signed it did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if rendered := store.String(); !strings.Contains(rendered, "Enabled: true") {
			t.Error("a store secured by a tls:// address does not say transport security is on")
		}
	})

	t.Run("TheSecureSchemeTurnsItOn", func(t *testing.T) {
		u, err := dsn.Parse(nats.SchemeTLS + "://" + srv.Addr().String() + "/" + bucket + "?keys=base64url")
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err != nil {
			t.Fatal(err)
		}
		if !cfg.TLS.Enabled {
			t.Fatalf("the %s scheme did not turn transport security on", nats.SchemeTLS)
		}
		cfg.TLS.RootCAPEM = authority
		store, err := nats.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store from the secure scheme did not open: %v", err)
		}
		_ = store.Close()
	})
}

// TestTransportSecurityRefusals holds Validate to the configurations that
// cannot mean what they say, before anything is dialled.
func TestTransportSecurityRefusals(t *testing.T) {
	base := nats.Config{Servers: []string{"nats.example:4222"}, Bucket: "b"}
	for name, adjust := range map[string]func(*nats.Config){
		"MaterialWithoutTransportSecurity": func(c *nats.Config) { c.TLS = nats.TLS{ServerName: "nats.example"} },
		"VerificationOffWithoutTransportSecurity": func(c *nats.Config) {
			c.TLS = nats.TLS{InsecureSkipVerify: true}
		},
		"AProtocolVersionNoConfigurationMakesSafe": func(c *nats.Config) {
			c.TLS = nats.TLS{Enabled: true, MinVersion: tls.VersionTLS10}
		},
		"TransportSecurityBesideALentConnection": func(c *nats.Config) {
			c.Conn = &natsgo.Conn{}
			c.TLS = nats.TLS{Enabled: true}
		},
	} {
		cfg := base
		adjust(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: Validate returned %v", name, err)
		}
	}

	cfg := base
	cfg.TLS = nats.TLS{Enabled: true, RootCAFile: "testdata/there-is-no-such-file.pem"}
	if _, err := nats.Open(t.Context(), cfg); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an authority file that cannot be read returned %v", err)
	}

	for scheme, want := range map[string]bool{nats.Scheme: false, nats.SchemeTLS: true} {
		u, err := dsn.Parse(scheme + "://nats.example:4222/b")
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := nats.ConfigFromDSN(u)
		if err != nil {
			t.Fatalf("%s: %v", scheme, err)
		}
		if cfg.TLS.Enabled != want {
			t.Errorf("the %s scheme set TLS.Enabled to %v", scheme, cfg.TLS.Enabled)
		}
	}
	u, err := dsn.Parse("tls://nats.example:4222/b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nats.ConfigFromDSN(u); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a scheme this driver does not answer to returned %v", err)
	}
}

// startTLSServer starts a JetStream server that requires TLS, with a bucket on
// it, and returns the server and the authority that signed its certificate.
//
// The certificate is its own authority, which is what a self-signed certificate
// is, so a store told to trust it verifies and one told nothing does not.
func startTLSServer(tb testing.TB) (*server.Server, []byte, string) {
	tb.Helper()
	certPEM, keyPEM := selfSignedCertificate(tb)
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		tb.Fatalf("loading the certificate: %v", err)
	}
	dir := tb.TempDir()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: dir, NoLog: true, NoSigs: true,
		TLS: true, TLSTimeout: 2,
		TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12},
	})
	if err != nil {
		tb.Fatalf("configuring a server that requires TLS: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		tb.Fatal("the server that requires TLS did not become ready")
	}
	tb.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	conn, err := natsgo.Connect("tls://"+srv.Addr().String(),
		natsgo.Secure(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}))
	if err != nil {
		tb.Fatalf("connecting to create a bucket: %v", err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const bucket = "secured"
	if _, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket, Storage: jetstream.MemoryStorage}); err != nil {
		tb.Fatalf("creating the bucket: %v", err)
	}
	return srv, certPEM, bucket
}

// selfSignedCertificate builds a certificate for the loopback address, valid
// for an hour, which is longer than any test run and short enough that a copy
// left behind is worth nothing.
func selfSignedCertificate(tb testing.TB) (certPEM, keyPEM []byte) {
	tb.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("generating a key: %v", err)
	}
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "iqkvs nats test"},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		tb.Fatalf("signing the certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		tb.Fatalf("encoding the key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}
