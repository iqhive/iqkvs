package postgres

import (
	"fmt"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// The connection-string schemes this driver answers to. Both connect in the
// best mode the server allows unless sslmode says otherwise.
const (
	// Scheme is the scheme libpq and most providers print.
	Scheme = "postgres"
	// SchemeAlt is the other spelling libpq accepts.
	SchemeAlt = "postgresql"
)

// sslField names the Config.TLS field that does what a libpq ssl parameter
// does, or why there is none.
func sslField(name string) string {
	switch name {
	case "sslrootcert":
		return "set Config.TLS.RootCAFile or RootCAPEM in code"
	case "sslcert":
		return "set Config.TLS.ClientCertFile or ClientCertPEM in code"
	case "sslkey":
		return "set Config.TLS.ClientKeyFile or ClientKeyPEM in code"
	case "sslpassword":
		return "decrypt the key yourself and set Config.TLS.ClientKeyPEM in code"
	case "ssl_min_protocol_version":
		return "set Config.TLS.MinVersion in code"
	case "sslsni":
		return "the server name is always sent; set Config.TLS.ServerName in code to send another"
	case "sslnegotiation":
		return "the driver always asks with SSLRequest, whose answer is what lets sslmode=prefer tell a server with no TLS from a failure"
	default:
		return "this driver has no equivalent; the TLS material it takes is Config.TLS, set in code"
	}
}

// ConfigFromDSN builds a configuration from a connection string such as
// postgres://kv_app:secret@db.internal:5432/app?schema=app&table=kv&sslmode=verify-full.
//
// sslmode is read with libpq's vocabulary, prefer by default (Config.SSLMode),
// and libpq's allow is refused naming prefer. Every other libpq ssl
// parameter is refused with the Config.TLS field that does its work, because
// certificate material is set in code, and a string pasted from a provider's
// console fails with an answer rather than with an unknown-parameter error.
// Every other parameter maps to one Config field, an unknown one is refused
// by name, and nothing passes through to the client library. No refusal
// carries the string's password.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	switch u.Scheme {
	case Scheme, SchemeAlt:
	default:
		return Config{}, fmt.Errorf("%w: postgres: the scheme %q is not %s or %s",
			iqkvs.ErrInvalidArgument, u.Scheme, Scheme, SchemeAlt)
	}
	// Before anything has read the parameters, Unused is every one given.
	for _, name := range u.Query.Unused() {
		if strings.HasPrefix(name, "ssl") && name != "sslmode" {
			return Config{}, fmt.Errorf("%w: postgres: the connection string sets %s, which this driver does not read: %s",
				iqkvs.ErrInvalidArgument, name, sslField(name))
		}
	}
	if raw, ok := u.Query.String("sslmode"); ok && strings.EqualFold(raw, "allow") {
		return Config{}, fmt.Errorf("%w: postgres: sslmode=allow is refused: it tries plaintext before TLS; "+
			"use sslmode=prefer, which tries TLS first and plaintext only when the server offers no TLS",
			iqkvs.ErrInvalidArgument)
	}
	if len(u.Hosts) > 1 {
		return Config{}, fmt.Errorf("%w: postgres: the connection string names %d hosts; a store connects to one server",
			iqkvs.ErrInvalidArgument, len(u.Hosts))
	}
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	cfg.Database = strings.TrimPrefix(cfg.Database, "/")
	if strings.Contains(cfg.Database, "/") {
		return Config{}, fmt.Errorf("%w: postgres: the connection string's path names more than a database",
			iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}
