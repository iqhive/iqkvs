package postgres

import "github.com/iqhive/iqkvs/internal/sqlkv"

// TransportMode is the transport a store's connections reached.
type TransportMode string

// The transport modes.
const (
	// TransportTLSVerified is TLS whose certificate chain verified, and its
	// host name unless SSLMode is verify-ca.
	TransportTLSVerified TransportMode = "tls-verified"
	// TransportTLSUnverified is TLS whose certificate could not be
	// verified: encrypted, not authenticated, so an active attacker on the
	// network can impersonate the server.
	TransportTLSUnverified TransportMode = "tls-unverified"
	// TransportPlaintext is no TLS: under sslmode=prefer because the server
	// offers none, or under sslmode=disable.
	TransportPlaintext TransportMode = "plaintext"
	// TransportBorrowed is a pool the caller made and lent to New: its
	// transport is the caller's, and the driver dialled nothing.
	TransportBorrowed TransportMode = "borrowed"
)

// Transport is what a store's connections reached at Open, under which
// sslmode and why: the mode reached is the floor every later connection of
// the pool must reach too, or fail. The descriptor carries the same in a
// Note, and a Logger receives a warning for every step down.
type Transport struct {
	// Mode is the transport reached.
	Mode TransportMode
	// SSLMode is the sslmode it was reached under.
	SSLMode string
	// Reason says what verified, why verification failed, or why the
	// connection is plaintext. It holds no credential.
	Reason string
}

// transportOf is the core's transport as this driver exports it.
func transportOf(t sqlkv.Transport) Transport {
	out := Transport{SSLMode: t.SSLMode.String(), Reason: t.Reason}
	switch t.Mode {
	case sqlkv.TransportTLSVerified:
		out.Mode = TransportTLSVerified
	case sqlkv.TransportTLSUnverified:
		out.Mode = TransportTLSUnverified
	case sqlkv.TransportPlaintext:
		out.Mode = TransportPlaintext
	case sqlkv.TransportBorrowed:
		out.Mode = TransportBorrowed
	default:
		out.Mode = ""
	}
	return out
}
