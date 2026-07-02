package dynamodb

import (
	"context"
	"fmt"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "dynamodb"

// OpenDSN creates a store from a connection string such as
// dynamodb://eu-west-1/sessions?consistent=true.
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

// ConfigFromDSN builds a configuration from a connection string. The host is
// the region and the path the table. Credentials are not read from it; the
// SDK configuration carries them.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	cfg.Table = strings.TrimPrefix(cfg.Table, "/")
	if cfg.Table == "" {
		return Config{}, fmt.Errorf("%w: dynamodb: the connection string names no table", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
