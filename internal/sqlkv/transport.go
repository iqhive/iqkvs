package sqlkv

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
)

// TLS verification and fallback must agree across client libraries.
// The shared ladder gives each sslmode a verification policy and minimum
// acceptable transport, preventing a pool from silently falling below it.

// SSLMode is libpq's sslmode, which both drivers take, as Config.SSLMode and
// as the connection string's sslmode.
type SSLMode uint8

// The modes. The zero value is prefer, the default.
const (
	// SSLPrefer tries verified TLS, then unverified TLS when the server's
	// certificate cannot be verified, then plaintext when the server offers
	// no TLS. Each step down is reported.
	SSLPrefer SSLMode = iota
	// SSLRequire demands TLS. Verification is attempted and its result
	// reported; a certificate that cannot be verified still connects.
	SSLRequire
	// SSLVerifyCA demands TLS and a certificate chain to a trusted root.
	// The host name is not checked. Nothing steps down.
	SSLVerifyCA
	// SSLVerifyFull demands TLS, a chain to a trusted root and a
	// certificate for the host. Nothing steps down. It is the setting for
	// an untrusted network.
	SSLVerifyFull
	// SSLDisable connects in plaintext, to any host.
	SSLDisable
)

// String returns the mode as sslmode writes it.
func (m SSLMode) String() string {
	switch m {
	case SSLPrefer:
		return "prefer"
	case SSLRequire:
		return "require"
	case SSLVerifyCA:
		return "verify-ca"
	case SSLVerifyFull:
		return "verify-full"
	case SSLDisable:
		return "disable"
	default:
		return "sslmode(" + strconv.Itoa(int(m)) + ")"
	}
}

// Verifies reports whether the mode demands verification: verify-ca and
// verify-full.
func (m SSLMode) Verifies() bool { return m == SSLVerifyCA || m == SSLVerifyFull }

// TriesTLS reports whether the mode dials TLS first: every mode but disable.
func (m SSLMode) TriesTLS() bool { return m != SSLDisable }

// ParseSSLMode reads an sslmode value. The empty string is prefer. libpq's
// allow, which tries plaintext first, is refused with the value to use
// instead: prefer tries TLS first and plaintext only when the server offers
// no TLS.
func ParseSSLMode(s string) (SSLMode, error) {
	switch s {
	case "", "prefer":
		return SSLPrefer, nil
	case "require":
		return SSLRequire, nil
	case "verify-ca":
		return SSLVerifyCA, nil
	case "verify-full":
		return SSLVerifyFull, nil
	case "disable":
		return SSLDisable, nil
	case "allow":
		return 0, fmt.Errorf("%w: sslmode=allow is refused: it tries plaintext before TLS; "+
			"use sslmode=prefer, which tries TLS first and plaintext only when the server offers no TLS",
			iqkvs.ErrInvalidArgument)
	default:
		return 0, fmt.Errorf("%w: sslmode=%q is not one of prefer, require, verify-ca, verify-full or disable",
			iqkvs.ErrInvalidArgument, s)
	}
}

// TransportMode is the transport a store reached.
type TransportMode uint8

// The transport modes. The zero value is none: nothing was reached.
const (
	// TransportTLSVerified is TLS whose certificate chain verified, and
	// whose host name did unless the mode was verify-ca.
	TransportTLSVerified TransportMode = iota + 1
	// TransportTLSUnverified is TLS whose certificate could not be verified:
	// encrypted, not authenticated.
	TransportTLSUnverified
	// TransportPlaintext is no TLS.
	TransportPlaintext
	// TransportBorrowed is a pool the caller made: its transport is the
	// caller's, and the driver dialled nothing.
	TransportBorrowed
)

// String returns the mode's name, as the descriptor Note and the lifecycle
// log write it.
func (m TransportMode) String() string {
	switch m {
	case TransportTLSVerified:
		return "tls-verified"
	case TransportTLSUnverified:
		return "tls-unverified"
	case TransportPlaintext:
		return "plaintext"
	case TransportBorrowed:
		return "borrowed"
	default:
		return "none"
	}
}

// rank orders the modes a pool dials by what they protect.
func (m TransportMode) rank() int {
	switch m {
	case TransportTLSVerified:
		return 3
	case TransportTLSUnverified:
		return 2
	case TransportPlaintext:
		return 1
	default:
		return 0
	}
}

// Transport is what a store's connections reached at Open: the mode, the
// sslmode it was reached under and why it is not better.
type Transport struct {
	// Mode is the transport reached.
	Mode TransportMode
	// SSLMode is the sslmode it was reached under.
	SSLMode SSLMode
	// Reason says why: what verified, why verification failed, or why the
	// connection is plaintext. It holds no credential.
	Reason string
	// Socket is a connection over a unix socket: plaintext, because a socket
	// carries no TLS and crosses no network, so it is not a step down.
	Socket bool
}

// SocketTransport is the transport of a store whose host is a unix socket.
func SocketTransport(mode SSLMode) Transport {
	return Transport{Mode: TransportPlaintext, SSLMode: mode, Reason: "unix socket", Socket: true}
}

// SteppedDown reports whether the transport is below the best the mode
// asks for: unverified TLS, or plaintext under any mode but disable, except
// over a unix socket, which has nothing better. A driver logs each step down
// at Open.
func (t Transport) SteppedDown() bool {
	switch t.Mode {
	case TransportTLSUnverified:
		return true
	case TransportPlaintext:
		return t.SSLMode != SSLDisable && !t.Socket
	default:
		return false
	}
}

// Note is the descriptor's note on the transport: the mode, the reason and,
// for anything a network attacker can defeat, the setting that prevents it.
func (t Transport) Note() string {
	under := " under sslmode=" + t.SSLMode.String()
	reason := ""
	if t.Reason != "" {
		reason = " (" + t.Reason + ")"
	}
	switch t.Mode {
	case TransportTLSVerified:
		return "transport: tls-verified" + under + reason + ": every connection of the pool verifies the server's " +
			"certificate, and one that cannot fails rather than stepping down. sslmode=verify-full also refuses " +
			"to step down at Open, which an untrusted network calls for."
	case TransportTLSUnverified:
		return "transport: tls-unverified" + under + reason + ": the connection is encrypted but the server is " +
			"not authenticated, so an active attacker on the network can impersonate it. On an untrusted " +
			"network use sslmode=verify-full, with the root CA in Config.TLS for a private CA."
	case TransportPlaintext:
		if t.Socket {
			return "transport: plaintext" + under + reason + ": a unix socket on the server's own machine, which " +
				"crosses no network and carries no TLS; the socket's file permissions decide who reaches it."
		}
		return "transport: plaintext" + under + reason + ": nothing is encrypted or authenticated. On an " +
			"untrusted network use sslmode=verify-full."
	case TransportBorrowed:
		return "transport: borrowed: the pool is the caller's, and so is its TLS; the driver dialled nothing."
	default:
		return "transport: none"
	}
}

// FloorAllows reports whether a later connection that reached got may join
// a pool whose Open reached floor. A pool never falls below its floor: a
// connection that reaches less fails instead. Plaintext is a floor
// everything meets; a borrowed pool's transport is the caller's.
func FloorAllows(floor, got TransportMode) bool {
	switch floor {
	case TransportBorrowed:
		return true
	case TransportTLSVerified, TransportTLSUnverified, TransportPlaintext:
		return got.rank() >= floor.rank()
	default:
		return false
	}
}

// Outcome is how a dial that tried TLS ended.
type Outcome uint8

// The outcomes.
const (
	// OutcomeTLS is a completed handshake.
	OutcomeTLS Outcome = iota + 1
	// OutcomeNoTLSOffered is the server's own answer that it offers no TLS:
	// PostgreSQL's 'N' to SSLRequest, or a MySQL handshake without
	// CLIENT_SSL. It is the one outcome that can lead to plaintext.
	OutcomeNoTLSOffered
	// OutcomeFailed is anything else: a handshake that failed, a
	// verification that a verify mode enforced, a reset, a timeout, a
	// network error.
	OutcomeFailed
)

// TransportError is a transport the sslmode refuses, or a later connection
// that does not reach the floor Open reached: KindInvalid and never worth
// retrying, as an authentication failure is. It names the sslmode, what went
// wrong and what would connect, and never a credential.
type TransportError struct {
	// SSLMode is the mode that refused, or the one Open reached the floor
	// under.
	SSLMode SSLMode
	// Floor is the floor a later connection did not reach; zero for a
	// refusal at Open.
	Floor TransportMode
	// Reason is what went wrong.
	Reason string
	// Hint is what would connect.
	Hint string
	// Err is the verification or dial error, when there is one.
	Err error
}

// Error describes the refusal.
func (e *TransportError) Error() string {
	var s string
	switch {
	case e.Floor != 0:
		s = "sqlkv: a new connection fell below the " + e.Floor.String() + " floor this store reached at Open under sslmode=" +
			e.SSLMode.String() + ": " + e.Reason
	default:
		s = "sqlkv: sslmode=" + e.SSLMode.String() + " refused the connection: " + e.Reason
	}
	if e.Hint != "" {
		s += "; " + e.Hint
	}
	return s
}

// Unwrap returns the verification or dial error.
func (e *TransportError) Unwrap() error { return e.Err }

// Decide is the ladder: given the sslmode and how the TLS attempt ended,
// with the verification's result for a completed handshake, it returns the
// transport reached, whether the driver dials again in plaintext, or the
// refusal.
//
// The only plaintext outcomes are prefer with a server that offers no TLS,
// for which retryPlaintext is true, and disable, which dials nothing else.
// For a failed attempt, reason describes the failure. A refusal's reason
// reaches the caller's error text, so a driver passes a description it
// wrote, never a server's message or anything holding a credential.
func Decide(mode SSLMode, o Outcome, verified bool, reason string) (Transport, bool, error) {
	t := Transport{SSLMode: mode}
	if mode == SSLDisable {
		t.Mode, t.Reason = TransportPlaintext, "sslmode=disable"
		return t, false, nil
	}
	switch o {
	case OutcomeTLS:
		switch {
		case verified:
			t.Mode, t.Reason = TransportTLSVerified, reason
			if t.Reason == "" {
				t.Reason = "certificate chain and host name verified"
			}
			return t, false, nil
		case mode.Verifies():
			return t, false, &TransportError{
				SSLMode: mode, Reason: orUnverified(reason),
				Hint: "add the server's root CA to Config.TLS (RootCAFile or RootCAPEM), or use sslmode=require " +
					"to accept a server that is not authenticated",
			}
		default:
			t.Mode, t.Reason = TransportTLSUnverified, orUnverified(reason)
			return t, false, nil
		}
	case OutcomeNoTLSOffered:
		if mode == SSLPrefer {
			t.Mode, t.Reason = TransportPlaintext, "server offers no TLS"
			return t, true, nil
		}
		return t, false, &TransportError{
			SSLMode: mode, Reason: "the server offers no TLS",
			Hint: "enable TLS on the server; sslmode=prefer or disable would connect in plaintext",
		}
	case OutcomeFailed:
		if reason == "" {
			reason = "the connection failed"
		}
		return t, false, &TransportError{
			SSLMode: mode, Reason: reason,
			Hint: "no sslmode steps down to plaintext on a failure; only a server that offers no TLS is " +
				"reached in plaintext, under sslmode=prefer",
		}
	default:
		return t, false, &TransportError{SSLMode: mode, Reason: "no outcome to decide on"}
	}
}

// orUnverified is a verification failure's reason, or the general one.
func orUnverified(reason string) string {
	if reason == "" {
		return "certificate could not be verified"
	}
	return reason
}

// Verifier checks a server's certificate the way the sslmode asks: the
// chain against the configured roots, or the system's, and the host name
// unless the mode is verify-ca.
type Verifier struct {
	roots      *x509.CertPool
	serverName string
	mode       SSLMode
	now        func() time.Time
	// floor is the transport Open reached, for a verifier of the pool's
	// later connections (NewFloorVerifier); zero at Open.
	floor Transport
}

// NewVerifier returns the verifier for a connection. base supplies the
// roots (RootCAs; nil is the system's), the server name (ServerName; empty
// takes host, without a port) and the clock (Time). base itself is never
// changed.
func NewVerifier(base *tls.Config, host string, mode SSLMode) *Verifier {
	v := &Verifier{mode: mode, now: time.Now, serverName: ServerName(base, host)}
	if base != nil {
		v.roots = base.RootCAs
		if base.Time != nil {
			v.now = base.Time
		}
	}
	return v
}

// ServerName is the name a connection to host verifies and sends: base's
// ServerName when it has one, else host without its port.
func ServerName(base *tls.Config, host string) string {
	if base != nil && base.ServerName != "" {
		return base.ServerName
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return host
}

// NewFloorVerifier returns the verifier of a pool's later connections at a
// tls-verified floor: it checks what Open's handshake verified, the chain
// and, unless Open's sslmode was verify-ca, the host name, and fails the
// handshake when that does not hold, whatever the sslmode, because a pool
// never falls below its floor. Its refusal names the floor and the sslmode
// Open reached it under.
func NewFloorVerifier(base *tls.Config, host string, floor Transport) *Verifier {
	mode := SSLVerifyFull
	if floor.SSLMode == SSLVerifyCA {
		mode = SSLVerifyCA
	}
	v := NewVerifier(base, host, mode)
	v.floor = floor
	return v
}

// Check verifies a completed handshake's certificate. It reports whether
// the certificate verified and why or why not, and returns an error only
// when the mode demands verification and it failed: that error, returned
// from tls.Config.VerifyConnection, fails the handshake. Under prefer and
// require it records and never fails, so one handshake decides between
// verified and unverified TLS.
func (v *Verifier) Check(cs tls.ConnectionState) (verified bool, reason string, err error) {
	verified, reason, cause := v.check(cs)
	if verified || !v.mode.Verifies() {
		return verified, reason, nil
	}
	if v.floor.Mode != 0 {
		return false, reason, &TransportError{
			SSLMode: v.floor.SSLMode, Floor: v.floor.Mode, Reason: reason, Err: cause,
			Hint: "a pool never steps down after Open; restore the server's certificate, or reopen the store " +
				"to negotiate again",
		}
	}
	return false, reason, &TransportError{
		SSLMode: v.mode, Reason: reason, Err: cause,
		Hint: "add the server's root CA to Config.TLS (RootCAFile or RootCAPEM), or use sslmode=require " +
			"to accept a server that is not authenticated",
	}
}

// check is Check without the mode's verdict.
func (v *Verifier) check(cs tls.ConnectionState) (bool, string, error) {
	if len(cs.PeerCertificates) == 0 {
		return false, "the server presented no certificate", errors.New("no peer certificate")
	}
	leaf := cs.PeerCertificates[0]
	intermediates := x509.NewCertPool()
	for _, c := range cs.PeerCertificates[1:] {
		intermediates.AddCert(c)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         v.roots,
		Intermediates: intermediates,
		CurrentTime:   v.now(),
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return false, verifyReason(err), err
	}
	if v.mode == SSLVerifyCA {
		return true, "host name not checked (verify-ca)", nil
	}
	if err := leaf.VerifyHostname(v.serverName); err != nil {
		return false, "certificate not valid for host " + v.serverName, err
	}
	return true, "certificate chain and host name verified", nil
}

// verifyReason names a chain verification failure without its detail.
func verifyReason(err error) string {
	if errors.As(err, new(x509.UnknownAuthorityError)) {
		return "certificate signed by an unknown authority"
	}
	var invalid x509.CertificateInvalidError
	if errors.As(err, &invalid) && invalid.Reason == x509.Expired {
		return "certificate expired or not yet valid"
	}
	return "certificate could not be verified"
}

// VerifyConnection returns a tls.Config.VerifyConnection that runs Check and
// hands its result to record, for a dial with the client library's own
// verification turned off (InsecureSkipVerify). It fails the handshake
// exactly when Check does.
func (v *Verifier) VerifyConnection(record func(verified bool, reason string)) func(tls.ConnectionState) error {
	return func(cs tls.ConnectionState) error {
		verified, reason, err := v.Check(cs)
		if record != nil {
			record(verified, reason)
		}
		return err
	}
}

// FloorTLS returns the TLS configuration every later connection of a pool
// dials with, given the transport Open reached and base, the configuration
// Open's handshake started from (roots, client certificate, server name and
// minimum version, from Config.TLS). base itself is never changed.
//
//   - At tls-verified the handshake must verify as Open's did: the chain to
//     the configured or system roots and, unless Open's sslmode was
//     verify-ca, the host name. The client library's own verification is
//     off and a floor verifier (NewFloorVerifier) fails the handshake
//     instead, because Go's ordinary verification checks the host name
//     whatever the sslmode, and would refuse every later connection of a
//     store Open reached under verify-ca with a certificate for another
//     name.
//   - At tls-unverified it is TLS without verification. Whether a
//     connection reached TLS at all is the driver's to check, with
//     FloorAllows.
//   - At plaintext, and for a borrowed pool, it is nil: no TLS.
func FloorTLS(base *tls.Config, host string, floor Transport) *tls.Config {
	switch floor.Mode {
	case TransportTLSVerified, TransportTLSUnverified:
	default:
		return nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if base != nil {
		cfg = base.Clone()
	}
	cfg.ServerName = ServerName(base, host)
	// The library verifies nothing: at tls-verified the floor verifier
	// below verifies what Open verified, and at tls-unverified nothing is,
	// as at Open.
	cfg.InsecureSkipVerify = true
	cfg.VerifyConnection = nil
	if floor.Mode == TransportTLSVerified {
		cfg.VerifyConnection = NewFloorVerifier(base, host, floor).VerifyConnection(nil)
	}
	return cfg
}
