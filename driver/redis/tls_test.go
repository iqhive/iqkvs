package redis

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// serverName is the name the test certificate is issued for.
//
// It is not the address the client dials, which is a loopback port: a
// certificate is verified against the name the caller asked for rather than the
// address it resolved to, and separating the two is what makes this a
// verification rather than a formality.
const serverName = "miniredis.test"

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
		Subject:               pkix.Name{CommonName: serverName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{serverName},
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

// secureServer starts an in-process Redis that speaks only TLS.
func secureServer(tb testing.TB) (*miniredis.Miniredis, []byte) {
	tb.Helper()
	pair, rootPEM := selfSigned(tb)
	mr, err := miniredis.RunTLS(&tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12})
	if err != nil {
		tb.Fatalf("starting a server with transport security: %v", err)
	}
	tb.Cleanup(mr.Close)
	return mr, rootPEM
}

// TestTheSentinelsAreDialledAsTheMasterIs: the client library dials the
// sentinels with the sentinel option's own TLS configuration and dialer, not
// the client's, so a store whose configuration said TLS reached its sentinels
// in plaintext, with the password, until the driver copied both across.
func TestTheSentinelsAreDialledAsTheMasterIs(t *testing.T) {
	_, rootPEM := selfSigned(t)
	cfg := Config{
		Addrs:          []string{"s1:26379", "s2:26379"},
		SentinelMaster: "mymaster",
		DialTimeout:    3 * time.Second,
		KeepAlive:      7 * time.Second,
		TLS:            driverutil.TLS{Enabled: true, ServerName: serverName, RootCAPEM: rootPEM},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("a sentinel configuration with TLS was refused: %v", err)
	}
	option, err := cfg.normalise().clientOption()
	if err != nil {
		t.Fatalf("building the client option: %v", err)
	}
	if option.TLSConfig == nil {
		t.Fatal("the master connection has no TLS configuration")
	}
	if option.Sentinel.TLSConfig != option.TLSConfig {
		t.Error("the sentinels are not dialled with the TLS configuration the master is")
	}
	if option.Sentinel.Dialer.Timeout != option.Dialer.Timeout || option.Sentinel.Dialer.KeepAlive != option.Dialer.KeepAlive {
		t.Errorf("the sentinels are dialled with a timeout of %v and a keep-alive of %v, the master with %v and %v",
			option.Sentinel.Dialer.Timeout, option.Sentinel.Dialer.KeepAlive, option.Dialer.Timeout, option.Dialer.KeepAlive)
	}

	// Without TLS neither is secured, which is what the configuration says.
	cfg.TLS = driverutil.TLS{}
	option, err = cfg.normalise().clientOption()
	if err != nil {
		t.Fatalf("building the client option: %v", err)
	}
	if option.TLSConfig != nil || option.Sentinel.TLSConfig != nil {
		t.Error("a configuration without TLS produced a TLS configuration")
	}
}

// TestTransportSecurityEndToEnd runs this driver's transport configuration
// through a real handshake.
//
// The rest of the transport tests in this repository decide what the
// configuration builds, which is a *tls.Config and not a connection. This one
// decides the other half: a store opened against a server presenting a
// certificate from a private authority connects, reads and writes, and the same
// store opened without that authority is refused before it can do either. It
// costs an in-process server and no container, so what it leaves for a real
// backend is a certificate chain somebody else issued rather than the handshake
// itself.
func TestTransportSecurityEndToEnd(t *testing.T) {
	mr, rootPEM := secureServer(t)
	ctx := t.Context()

	secure := Config{
		Addrs:         []string{mr.Addr()},
		Name:          "secured",
		HealthTimeout: 5 * time.Second,
		DialTimeout:   5 * time.Second,
		TLS: driverutil.TLS{
			Enabled:    true,
			ServerName: serverName,
			RootCAPEM:  rootPEM,
		},
		PipelineConnections: 1,
		KeepAlive:           time.Minute,
	}

	store, err := Open(ctx, secure)
	if err != nil {
		t.Fatalf("opening a store over transport security: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing the store: %v", err)
		}
	}()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("writing over transport security: %v", err)
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(value) != "v" {
		t.Fatalf("reading over transport security: %q, %v, %v", value, found, err)
	}

	// The descriptor says so, because an operator reading one wants to know
	// whether this store's traffic is on the wire in the clear.
	if impl := store.Descriptor().Implementation; !strings.Contains(impl, "transport security on") {
		t.Errorf("the descriptor says %q, which does not say the transport is secured", impl)
	}

	// The other direction, which is the one that matters: the same server,
	// without the authority that signed it, is refused rather than trusted.
	unverifiable := secure
	unverifiable.TLS.RootCAPEM = nil
	unverifiable.Name = "unverifiable"
	refused, err := Open(ctx, unverifiable)
	if err == nil {
		refused.Close()
		t.Fatal("a server whose certificate cannot be verified was accepted")
	}
	if !strings.Contains(err.Error(), "certificate") {
		t.Errorf("the refusal does not say the certificate could not be verified: %v", err)
	}
}
