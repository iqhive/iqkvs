package nats

import (
	"context"
	"fmt"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The schemes this driver answers to.
//
// Two rather than one, because whether the connection is secured is the part
// of an address a reader already reads that way, and a query parameter that
// could turn transport security off is a query parameter somebody pastes into
// a deployment to make an error go away.
const (
	// Scheme is a plaintext connection.
	Scheme = "nats"
	// SchemeTLS is the same with transport security on, verified against the
	// host's own certificate authorities unless Config.TLS names another.
	SchemeTLS = "natss"
)

// OpenDSN creates a store from a connection string such as
// natss://user:pass@host1:4222,host2:4222/bucket.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	store, err := Open(ctx, cfg)
	if err != nil {
		// Open returns a *Store, and returning its nil one as it stands would
		// put a nil pointer inside an iqkvs.Store that is not itself nil,
		// which a caller's `if store != nil` on a failure path reads as a
		// store to close.
		return nil, err
	}
	return store, nil
}

// ConfigFromDSN builds a configuration from a connection string.
//
// The scheme carries whether the transport is secured: natss turns it on, and
// nothing in the query string can turn it off or turn verification off; that
// is a decision made in Go, where a reviewer sees it.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	// A userinfo with no password is a token, which is how the client library
	// reads nats://token@host, and not a user with an empty password.
	if u.User != "" && u.Password == "" {
		cfg.Token, cfg.Username = cfg.Username, ""
	}
	switch u.Scheme {
	case Scheme:
	case SchemeTLS:
		cfg.TLS.Enabled = true
	default:
		return Config{}, driverutil.InvalidConfig(driverName, "scheme",
			"is not one this driver answers to; the schemes are nats and natss")
	}
	cfg.Bucket = strings.TrimPrefix(cfg.Bucket, "/")
	if cfg.Bucket == "" {
		return Config{}, fmt.Errorf("%w: nats: the connection string names no bucket", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
