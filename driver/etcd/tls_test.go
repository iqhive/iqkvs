package etcd

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/embed"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestTransportSecurityRefusesAnUntrustedCertificate decides the clause that a
// store opened without InsecureSkipVerify refuses a certificate it cannot
// verify.
//
// It needs a server speaking TLS rather than a container, and an embedded
// member takes one: the certificate below is generated in this process, written
// to the member's own directory and handed to it, so the three stores opened
// against it differ only in what they are told to trust. That is the whole of
// the clause, and it was reported as owed to a backend this run does not have.
//
// The refusal is what an operator sees rather than what the handshake says. The
// client library does not surface a handshake failure: it retries the
// connection until the bounded check Open is allowed runs out, so a bad trust
// chain arrives as a deadline rather than as a certificate error. The
// assertions below are that the store does not open and that nothing about the
// certificate reaches the caller as a working connection, and the text is
// logged rather than asserted on, because it is the client library's and would
// pin this test to a version of it.
func TestTransportSecurityRefusesAnUntrustedCertificate(t *testing.T) {
	member, authority := startTLSMember(t)

	base := func() Config {
		return Config{
			Endpoints:     []string{member},
			Prefix:        uniquePrefix(),
			DialTimeout:   3 * time.Second,
			HealthTimeout: 3 * time.Second,
		}
	}

	t.Run("VerificationOnRefusesIt", func(t *testing.T) {
		cfg := base()
		cfg.TLS = driverutil.TLS{Enabled: true}
		store, err := Open(t.Context(), cfg)
		if err == nil {
			_ = store.Close()
			t.Fatal("a store with verification on opened against a certificate no authority on this machine signed")
		}
		t.Logf("the refusal an operator sees: %v", err)
	})

	t.Run("TheNamedAuthorityIsTrusted", func(t *testing.T) {
		cfg := base()
		cfg.TLS = driverutil.TLS{Enabled: true, RootCAPEM: authority}
		store, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store told which authority signed the certificate did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the verified connection: %v", err)
		}
	})

	t.Run("TheInsecureModeIsTheOnlyOptOut", func(t *testing.T) {
		cfg := base()
		cfg.TLS = driverutil.TLS{Enabled: true, InsecureSkipVerify: true}
		store, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("a store that skips verification did not open: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Set(t.Context(), "k", []byte("v")); err != nil {
			t.Errorf("writing over the unverified connection: %v", err)
		}
	})

	t.Run("PlaintextAgainstATLSMemberFails", func(t *testing.T) {
		// The other half of the same fact: the scheme decides whether the
		// connection is secured at all, and a store that did not ask for
		// transport security does not silently get it.
		store, err := Open(t.Context(), base())
		if err == nil {
			_ = store.Close()
			t.Fatal("a plaintext store opened against a member that speaks only TLS")
		}
		t.Logf("the refusal a plaintext store sees: %v", err)
	})
}

// startTLSMember starts an embedded member serving its client port over TLS and
// returns its address and the authority that signed its certificate.
//
// The certificate is its own authority, which is what a self-signed certificate
// is, so a store told to trust it verifies and one told nothing does not. That
// is the pair the clause is about.
func startTLSMember(tb testing.TB) (endpoint string, authority []byte) {
	tb.Helper()

	dir := tb.TempDir()
	certPEM, keyPEM := selfSignedCertificate(tb)
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		tb.Fatalf("writing the certificate: %v", err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		tb.Fatalf("writing the key: %v", err)
	}

	ports := freePorts(2)
	client := fmt.Sprintf("https://127.0.0.1:%d", ports[0])
	peer := fmt.Sprintf("http://127.0.0.1:%d", ports[1])

	cfg := embed.NewConfig()
	cfg.Name = fmt.Sprintf("tls-%d", prefixCounter.Add(1))
	cfg.Dir = filepath.Join(dir, "data")
	cfg.ListenClientUrls = mustURLs(client)
	cfg.AdvertiseClientUrls = mustURLs(client)
	cfg.ListenPeerUrls = mustURLs(peer)
	cfg.AdvertisePeerUrls = mustURLs(peer)
	cfg.InitialCluster = cfg.Name + "=" + peer
	cfg.InitialClusterToken = "iqkvs-test-tls"
	cfg.LogLevel = "error"
	cfg.LogOutputs = []string{os.DevNull}
	// Without syncing to disk, for the reason startMemberWith gives.
	cfg.UnsafeNoFsync = true
	cfg.ClientTLSInfo.CertFile = certFile
	cfg.ClientTLSInfo.KeyFile = keyFile

	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		tb.Skipf("an embedded member serving TLS would not start: %v", err)
	}
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(readyWait):
		etcd.Close()
		tb.Skip("the member serving TLS did not become ready")
	}
	tb.Cleanup(etcd.Close)

	return client, certPEM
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
		Subject:               pkix.Name{CommonName: "iqkvs etcd test"},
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

// TestStoreOverTLSDescribesItself decides that a store which secured its
// connection says so where a person reads it, which is the descriptor's
// implementation string rather than a note.
func TestStoreOverTLSDescribesItself(t *testing.T) {
	member, authority := startTLSMember(t)

	store, err := Open(t.Context(), Config{
		Endpoints:     []string{member},
		Prefix:        uniquePrefix(),
		DialTimeout:   3 * time.Second,
		HealthTimeout: 3 * time.Second,
		TLS:           driverutil.TLS{Enabled: true, RootCAPEM: authority},
	})
	if err != nil {
		t.Fatalf("opening over TLS: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	if got := iqkvs.Inspect(store).Implementation; !strings.Contains(got, "transport security on") {
		t.Errorf("a store over TLS describes itself as %q", got)
	}
}
