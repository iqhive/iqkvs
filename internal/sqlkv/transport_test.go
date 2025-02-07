package sqlkv_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// pki is a test certificate authority and the server certificates the
// ladder meets: one for the host, one for another name, a self-signed one,
// an expired one, and a second authority that signed none of them.
type pki struct {
	ca, other                            *x509.CertPool
	good, wrongHost, selfSigned, expired tls.Certificate
}

func newPKI(t *testing.T) pki {
	t.Helper()
	caKey, caCert := makeCert(t, "test CA", nil, nil, true, time.Now().Add(time.Hour))
	_, otherCert := makeCert(t, "other CA", nil, nil, true, time.Now().Add(time.Hour))
	p := pki{ca: x509.NewCertPool(), other: x509.NewCertPool()}
	p.ca.AddCert(caCert)
	p.other.AddCert(otherCert)
	leaf := func(host string, signer *ecdsa.PrivateKey, parent *x509.Certificate, notAfter time.Time) tls.Certificate {
		key, cert := makeCertFor(t, host, signer, parent, notAfter)
		return tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key, Leaf: cert}
	}
	p.good = leaf("localhost", caKey, caCert, time.Now().Add(time.Hour))
	p.wrongHost = leaf("db.invalid", caKey, caCert, time.Now().Add(time.Hour))
	p.selfSigned = leaf("localhost", nil, nil, time.Now().Add(time.Hour))
	p.expired = leaf("localhost", caKey, caCert, time.Now().Add(-time.Hour))
	return p
}

// makeCert makes a CA certificate.
func makeCert(t *testing.T, cn string, signer *ecdsa.PrivateKey, parent *x509.Certificate, isCA bool, notAfter time.Time) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter,
		IsCA: isCA, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	if parent == nil {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

// makeCertFor makes a server certificate for a host, signed by the signer,
// or by itself when there is none.
func makeCertFor(t *testing.T, host string, signer *ecdsa.PrivateKey, parent *x509.Certificate, notAfter time.Time) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: host},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter,
		DNSNames:    []string{host},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if host == "localhost" {
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	if parent == nil {
		parent, signer = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

// testHost is the host every handshake here dials, as a driver names it.
const testHost = "localhost:5432"

// dialTLS runs one TLS handshake over loopback, the client with cfg and the
// server presenting cert, and returns the client's error.
func dialTLS(t *testing.T, cfg *tls.Config, server tls.Certificate) error {
	t.Helper()
	// A loopback socket rather than net.Pipe: a client that fails the
	// handshake writes an alert while the server is still writing its
	// flight, which an unbuffered pipe deadlocks on.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		srv, err := ln.Accept()
		if err != nil {
			return
		}
		defer srv.Close()
		s := tls.Server(srv, &tls.Config{Certificates: []tls.Certificate{server}, MinVersion: tls.VersionTLS12})
		_ = s.Handshake()
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(testutil.CleanupContext(t), 5*time.Second)
	defer cancel()
	return tls.Client(client, cfg).HandshakeContext(ctx)
}

// baseTLS is the configuration a driver starts from: the roots of
// Config.TLS.
func baseTLS(roots *x509.CertPool) *tls.Config {
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
}

// handshake runs one TLS handshake, the client as both drivers dial at
// Open: the library's verification off, the Verifier's on the handshake's
// state, recording under prefer and require and failing under the verify
// modes. It returns the outcome and the recorded verification.
func handshake(t *testing.T, mode sqlkv.SSLMode, roots *x509.CertPool, server tls.Certificate) (sqlkv.Outcome, bool, string) {
	t.Helper()
	base := baseTLS(roots)
	v := sqlkv.NewVerifier(base, testHost, mode)
	var (
		verified bool
		reason   string
	)
	cfg := base.Clone()
	cfg.ServerName = "localhost"
	cfg.InsecureSkipVerify = true
	cfg.VerifyConnection = v.VerifyConnection(func(ok bool, why string) { verified, reason = ok, why })
	if err := dialTLS(t, cfg, server); err != nil {
		return sqlkv.OutcomeFailed, false, reason
	}
	return sqlkv.OutcomeTLS, verified, reason
}

// TestTheLadder covers every sslmode and every way a
// dial can end, with real handshakes against certificates made here. The
// only plaintext outcomes are prefer against a server that offers no TLS,
// and disable.
func TestTheLadder(t *testing.T) {
	p := newPKI(t)
	type cell struct {
		mode     sqlkv.TransportMode // 0: refused
		reason   string
		retry    bool
		verified bool
	}
	type scenario struct {
		name string
		run  func(mode sqlkv.SSLMode) (sqlkv.Outcome, bool, string)
		// pool dials the same server again as a pool's later connection
		// at the floor Open reached; nil where nothing answers TLS.
		pool func(floor sqlkv.Transport) error
	}
	tlsTo := func(name string, roots *x509.CertPool, cert tls.Certificate) scenario {
		return scenario{
			name: name,
			run:  func(m sqlkv.SSLMode) (sqlkv.Outcome, bool, string) { return handshake(t, m, roots, cert) },
			pool: func(floor sqlkv.Transport) error {
				return dialTLS(t, sqlkv.FloorTLS(baseTLS(roots), testHost, floor), cert)
			},
		}
	}
	failed := func(name, why string) scenario {
		return scenario{name: name, run: func(sqlkv.SSLMode) (sqlkv.Outcome, bool, string) { return sqlkv.OutcomeFailed, false, why }}
	}
	scenarios := []scenario{
		tlsTo("verifiable", p.ca, p.good),
		tlsTo("unknown authority", p.other, p.good),
		tlsTo("self-signed", p.ca, p.selfSigned),
		tlsTo("host mismatch", p.ca, p.wrongHost),
		tlsTo("expired", p.ca, p.expired),
		{name: "no TLS offered", run: func(sqlkv.SSLMode) (sqlkv.Outcome, bool, string) { return sqlkv.OutcomeNoTLSOffered, false, "" }},
		failed("handshake error", "the TLS handshake failed"),
		failed("network error", "connection refused"),
		failed("timeout", "i/o timeout"),
	}
	const (
		verified   = sqlkv.TransportTLSVerified
		unverified = sqlkv.TransportTLSUnverified
		plain      = sqlkv.TransportPlaintext
	)
	unknown := "certificate signed by an unknown authority"
	expired := "certificate expired or not yet valid"
	mismatch := "certificate not valid for host localhost"
	want := map[sqlkv.SSLMode]map[string]cell{
		sqlkv.SSLPrefer: {
			"verifiable": {mode: verified, verified: true}, "unknown authority": {mode: unverified, reason: unknown},
			"self-signed": {mode: unverified, reason: unknown}, "host mismatch": {mode: unverified, reason: mismatch},
			"expired": {mode: unverified, reason: expired}, "no TLS offered": {mode: plain, reason: "server offers no TLS", retry: true},
		},
		sqlkv.SSLRequire: {
			"verifiable": {mode: verified, verified: true}, "unknown authority": {mode: unverified, reason: unknown},
			"self-signed": {mode: unverified, reason: unknown}, "host mismatch": {mode: unverified, reason: mismatch},
			"expired": {mode: unverified, reason: expired},
		},
		sqlkv.SSLVerifyCA: {
			"verifiable":    {mode: verified, reason: "host name not checked (verify-ca)", verified: true},
			"host mismatch": {mode: verified, reason: "host name not checked (verify-ca)", verified: true},
		},
		sqlkv.SSLVerifyFull: {
			"verifiable": {mode: verified, verified: true},
		},
	}
	modes := []sqlkv.SSLMode{sqlkv.SSLPrefer, sqlkv.SSLRequire, sqlkv.SSLVerifyCA, sqlkv.SSLVerifyFull, sqlkv.SSLDisable}
	for _, mode := range modes {
		for _, sc := range scenarios {
			t.Run(mode.String()+"/"+sc.name, func(t *testing.T) {
				o, ok, why := sc.run(mode)
				tr, retry, err := sqlkv.Decide(mode, o, ok, why)
				w, listed := want[mode][sc.name]
				if mode == sqlkv.SSLDisable {
					w, listed = cell{mode: plain, reason: "sslmode=disable"}, true
				}
				if !listed {
					var te *sqlkv.TransportError
					if err == nil || !errors.As(err, &te) || tr.Mode != 0 || retry {
						t.Fatalf("not refused: %+v retry %v err %v", tr, retry, err)
					}
					if !strings.Contains(err.Error(), "sslmode="+mode.String()) {
						t.Errorf("the refusal does not name the sslmode: %v", err)
					}
					// Refused is an authentication failure: invalid, never
					// retried. The client library hands it over inside its
					// own connect error, which an engine's classifier may
					// class as unavailable; the refusal keeps its class.
					// The caller's error says which sslmode refused, why and
					// what would connect.
					spec := connectSpec()
					for _, refusal := range []error{err, &connectError{err}} {
						werr := sqlkv.OpenError(testutil.CleanupContext(t), &spec, refusal)
						var oe *iqkvs.OpError
						isOp := errors.As(werr, &oe)
						if !isOp || oe.Kind != iqkvs.KindInvalid || oe.Retry != iqkvs.RetryNever {
							t.Errorf("the refusal reaches the caller as %v", werr)
						}
						for _, want := range []string{"sslmode=" + mode.String(), te.Reason, te.Hint} {
							if !strings.Contains(werr.Error(), want) {
								t.Errorf("the caller's error does not say %q: %v", want, werr)
							}
						}
					}
					return
				}
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				if tr.Mode != w.mode || retry != w.retry || tr.SSLMode != mode {
					t.Errorf("reached %v (retry %v), want %v (retry %v)", tr.Mode, retry, w.mode, w.retry)
				}
				if w.reason != "" && tr.Reason != w.reason {
					t.Errorf("reason %q, want %q", tr.Reason, w.reason)
				}
				if mode != sqlkv.SSLDisable && o == sqlkv.OutcomeTLS && ok != w.verified {
					t.Errorf("the handshake recorded verified %v, want %v", ok, w.verified)
				}
				// The pool's later connections dial the same server at the
				// floor Open reached, and reach it: a store Open accepted
				// can open a second connection.
				if sc.pool != nil && (tr.Mode == verified || tr.Mode == unverified) {
					if err := sc.pool(tr); err != nil {
						t.Errorf("a later connection at the %v floor failed: %v", tr.Mode, err)
					}
				}
				if tr.Mode == plain && mode != sqlkv.SSLDisable && (mode != sqlkv.SSLPrefer || sc.name != "no TLS offered") {
					t.Errorf("plaintext reached under %v after %s", mode, sc.name)
				}
				if !strings.Contains(tr.Note(), tr.Mode.String()) {
					t.Errorf("the note does not name the mode: %s", tr.Note())
				}
				if tr.Mode != verified && tr.Mode != sqlkv.TransportBorrowed && mode != sqlkv.SSLDisable &&
					!strings.Contains(tr.Note(), "sslmode=verify-full") {
					t.Errorf("the note on a step down does not recommend verify-full: %s", tr.Note())
				}
			})
		}
	}
}

// TestCheckTellsVerifiedFromUnverified: with the authority that signed the
// certificate configured the handshake is verified, and with another it is
// not; under a verify mode the second fails the handshake.
func TestCheckTellsVerifiedFromUnverified(t *testing.T) {
	p := newPKI(t)
	if o, ok, why := handshake(t, sqlkv.SSLPrefer, p.ca, p.good); o != sqlkv.OutcomeTLS || !ok {
		t.Errorf("the right authority: %v verified %v (%s)", o, ok, why)
	}
	if o, ok, why := handshake(t, sqlkv.SSLPrefer, p.other, p.good); o != sqlkv.OutcomeTLS || ok || why != "certificate signed by an unknown authority" {
		t.Errorf("another authority: %v verified %v (%s)", o, ok, why)
	}
	if o, _, _ := handshake(t, sqlkv.SSLVerifyFull, p.other, p.good); o != sqlkv.OutcomeFailed {
		t.Errorf("another authority under verify-full: %v", o)
	}
	v := sqlkv.NewVerifier(nil, "localhost", sqlkv.SSLRequire)
	if ok, why, err := v.Check(tls.ConnectionState{}); ok || err != nil || why == "" {
		t.Errorf("no certificate under require: %v %q %v", ok, why, err)
	}
	if ok, _, err := sqlkv.NewVerifier(nil, "localhost", sqlkv.SSLVerifyCA).Check(tls.ConnectionState{}); ok || err == nil {
		t.Errorf("no certificate under verify-ca: %v %v", ok, err)
	}
}

func TestParseSSLMode(t *testing.T) {
	for s, want := range map[string]sqlkv.SSLMode{
		"": sqlkv.SSLPrefer, "prefer": sqlkv.SSLPrefer, "require": sqlkv.SSLRequire,
		"verify-ca": sqlkv.SSLVerifyCA, "verify-full": sqlkv.SSLVerifyFull, "disable": sqlkv.SSLDisable,
	} {
		got, err := sqlkv.ParseSSLMode(s)
		if err != nil || got != want {
			t.Errorf("%q: %v %v", s, got, err)
		}
		if s != "" && got.String() != s {
			t.Errorf("%v prints as %q", got, got.String())
		}
	}
	_, err := sqlkv.ParseSSLMode("allow")
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "sslmode=prefer") {
		t.Errorf("allow: %v", err)
	}
	for _, bad := range []string{"Prefer", "verify_full", "true", "on", " prefer"} {
		if _, err := sqlkv.ParseSSLMode(bad); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%q accepted: %v", bad, err)
		}
	}
}

func TestTheFloor(t *testing.T) {
	modes := []sqlkv.TransportMode{0, sqlkv.TransportTLSVerified, sqlkv.TransportTLSUnverified, sqlkv.TransportPlaintext, sqlkv.TransportBorrowed}
	allowed := map[[2]sqlkv.TransportMode]bool{
		{sqlkv.TransportTLSVerified, sqlkv.TransportTLSVerified}:     true,
		{sqlkv.TransportTLSUnverified, sqlkv.TransportTLSVerified}:   true,
		{sqlkv.TransportTLSUnverified, sqlkv.TransportTLSUnverified}: true,
		{sqlkv.TransportPlaintext, sqlkv.TransportTLSVerified}:       true,
		{sqlkv.TransportPlaintext, sqlkv.TransportTLSUnverified}:     true,
		{sqlkv.TransportPlaintext, sqlkv.TransportPlaintext}:         true,
	}
	for _, floor := range modes {
		for _, got := range modes {
			want := allowed[[2]sqlkv.TransportMode{floor, got}] || floor == sqlkv.TransportBorrowed
			if sqlkv.FloorAllows(floor, got) != want {
				t.Errorf("FloorAllows(%v, %v) = %v", floor, got, !want)
			}
		}
	}
}

func TestStepDownsAreTheTransportsBelowTheMode(t *testing.T) {
	for _, c := range []struct {
		t    sqlkv.Transport
		want bool
	}{
		{sqlkv.Transport{Mode: sqlkv.TransportTLSVerified}, false},
		{sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLRequire}, true},
		{sqlkv.Transport{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLPrefer}, true},
		{sqlkv.Transport{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLDisable}, false},
		{sqlkv.Transport{Mode: sqlkv.TransportBorrowed}, false},
		{sqlkv.SocketTransport(sqlkv.SSLPrefer), false},
		{sqlkv.SocketTransport(sqlkv.SSLDisable), false},
	} {
		if c.t.SteppedDown() != c.want {
			t.Errorf("%+v stepped down %v", c.t, !c.want)
		}
	}
	// A socket cannot take the advice a network transport's note gives:
	// both drivers refuse verify-full for a socket host.
	if note := sqlkv.SocketTransport(sqlkv.SSLPrefer).Note(); strings.Contains(note, "verify-full") ||
		!strings.Contains(note, "unix socket") {
		t.Errorf("the socket note: %s", note)
	}
	if note := (sqlkv.Transport{Mode: sqlkv.TransportBorrowed}).Note(); !strings.Contains(note, "borrowed") {
		t.Errorf("the borrowed note: %s", note)
	}
}

// TestAVerifyModeNeverAcceptsAnUnverifiedHandshake: a driver whose hook
// recorded a failed verification instead of failing the handshake still gets
// a refusal under the verify modes, never unverified TLS.
func TestAVerifyModeNeverAcceptsAnUnverifiedHandshake(t *testing.T) {
	for _, mode := range []sqlkv.SSLMode{sqlkv.SSLVerifyCA, sqlkv.SSLVerifyFull} {
		tr, retry, err := sqlkv.Decide(mode, sqlkv.OutcomeTLS, false, "certificate signed by an unknown authority")
		if err == nil || retry || tr.Mode != 0 {
			t.Errorf("%v accepted an unverified handshake: %+v retry %v", mode, tr, retry)
		}
	}
}

// TestThePoolNeverFallsBelowItsFloor: a later connection dials at the floor
// Open reached and verifies what Open's handshake verified, the chain, and
// the host name unless Open's sslmode was verify-ca, failing rather than
// reaching less; its refusal names the floor and the sslmode. A
// tls-unverified floor demands TLS and nothing more; a plaintext or a
// borrowed one dials no TLS.
func TestThePoolNeverFallsBelowItsFloor(t *testing.T) {
	p := newPKI(t)
	verifiedUnder := func(m sqlkv.SSLMode) sqlkv.Transport {
		return sqlkv.Transport{Mode: sqlkv.TransportTLSVerified, SSLMode: m}
	}
	cases := []struct {
		name   string
		floor  sqlkv.Transport
		roots  *x509.CertPool
		server tls.Certificate
		reason string // empty: the connection is made
	}{
		{"verified under prefer, the same server", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.good, ""},
		{"verified under prefer, now self-signed", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.selfSigned, "certificate signed by an unknown authority"},
		{"verified under prefer, now for another name", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.wrongHost, "certificate not valid for host localhost"},
		{"verified under prefer, now expired", verifiedUnder(sqlkv.SSLPrefer), p.ca, p.expired, "certificate expired or not yet valid"},
		{"verified under require, now another authority", verifiedUnder(sqlkv.SSLRequire), p.other, p.good, "certificate signed by an unknown authority"},
		{"verified under verify-full, now for another name", verifiedUnder(sqlkv.SSLVerifyFull), p.ca, p.wrongHost, "certificate not valid for host localhost"},
		{"verified under verify-ca, for another name", verifiedUnder(sqlkv.SSLVerifyCA), p.ca, p.wrongHost, ""},
		{"verified under verify-ca, now self-signed", verifiedUnder(sqlkv.SSLVerifyCA), p.ca, p.selfSigned, "certificate signed by an unknown authority"},
		{"unverified, self-signed", sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLPrefer}, p.ca, p.selfSigned, ""},
		{"unverified, expired", sqlkv.Transport{Mode: sqlkv.TransportTLSUnverified, SSLMode: sqlkv.SSLRequire}, p.other, p.expired, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			base := baseTLS(c.roots)
			cfg := sqlkv.FloorTLS(base, testHost, c.floor)
			if cfg == nil || cfg.ServerName != "localhost" || base.InsecureSkipVerify || base.VerifyConnection != nil {
				t.Fatalf("the floor's configuration: %+v, from a base it changed to %+v", cfg, base)
			}
			err := dialTLS(t, cfg, c.server)
			if c.reason == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			var te *sqlkv.TransportError
			ok := errors.As(err, &te)
			if !ok || te.Floor != c.floor.Mode || te.SSLMode != c.floor.SSLMode || te.Reason != c.reason {
				t.Fatalf("a connection below the floor: %v", err)
			}
			for _, want := range []string{"tls-verified floor", "sslmode=" + c.floor.SSLMode.String(), c.reason} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("the refusal does not say %q: %v", want, err)
				}
			}
			spec := connectSpec()
			for _, refusal := range []error{err, &connectError{err}} {
				werr := sqlkv.WrapErrorForTest(&spec, testutil.CleanupContext(t), iqkvs.OpSet, true, refusal)
				var oe *iqkvs.OpError
				ok := errors.As(werr, &oe)
				if !ok || oe.Kind != iqkvs.KindInvalid || oe.Retry != iqkvs.RetryNever || oe.Ambiguous {
					t.Errorf("a later connection below the floor reaches the caller as %v", oe)
				}
				if !strings.Contains(werr.Error(), "tls-verified floor") || !strings.Contains(werr.Error(), c.reason) {
					t.Errorf("the caller's error does not name the floor and why: %v", werr)
				}
			}
		})
	}
	for _, floor := range []sqlkv.Transport{
		{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLPrefer},
		{Mode: sqlkv.TransportPlaintext, SSLMode: sqlkv.SSLDisable},
		{Mode: sqlkv.TransportBorrowed},
		{},
	} {
		if cfg := sqlkv.FloorTLS(baseTLS(p.ca), testHost, floor); cfg != nil {
			t.Errorf("a %v floor dials TLS", floor.Mode)
		}
	}
}

// connectError stands for a client library's connect error, as
// pgconn.ConnectError wraps every failure to connect, a refused TLS
// verification included.
type connectError struct{ err error }

func (e *connectError) Error() string { return "failed to connect: " + e.err.Error() }
func (e *connectError) Unwrap() error { return e.err }

// connectSpec is the PostgreSQL fake spec with a classifier that classes a
// connect error as unavailable, as an engine may.
func connectSpec() sqlkv.Spec {
	spec := fakedb.FakeSpec(sqlkv.EnginePostgres)
	spec.Classify = func(err error) sqlkv.Class {
		if errors.As(err, new(*connectError)) {
			return sqlkv.ClassUnavailable
		}
		return sqlkv.ClassUnknown
	}
	return spec
}

// TestARefusalsTextHoldsNothingButTheCores: the caller's error carries the
// refusal's own text and never the error it wraps, which a client library
// may have written with the server's words in it.
func TestARefusalsTextHoldsNothingButTheCores(t *testing.T) {
	refusal := &sqlkv.TransportError{
		SSLMode: sqlkv.SSLRequire, Reason: "the server offers no TLS", Hint: "enable TLS on the server",
		Err: errors.New("server said: password=hunter2"),
	}
	spec := connectSpec()
	werr := sqlkv.OpenError(testutil.CleanupContext(t), &spec, &connectError{refusal})
	if strings.Contains(werr.Error(), "hunter2") || !strings.Contains(werr.Error(), refusal.Error()) {
		t.Errorf("the caller's error: %v", werr)
	}
	if !errors.Is(werr, refusal.Err) {
		t.Error("the wrapped error is no longer reachable through Unwrap")
	}
}
