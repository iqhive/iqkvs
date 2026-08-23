package bigtable

import (
	"context"
	"fmt"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "bigtable"

// OpenDSN creates a store from a connection string such as
// bigtable://my-project/my-instance/my-table?family=cfn&qualifier=cn.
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
// The host is the project and the path is the instance and the table, which
// makes the string the incumbent's location with a scheme in front of it:
// bigtable://project/instance/table.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	if len(u.Hosts) != 1 {
		return Config{}, fmt.Errorf("%w: bigtable: the connection string names %d projects and needs one",
			iqkvs.ErrInvalidArgument, len(u.Hosts))
	}
	loc, err := ParseLocation(u.Hosts[0] + "/" + strings.TrimPrefix(u.Path, "/"))
	if err != nil {
		return Config{}, err
	}
	cfg.Project, cfg.Instance, cfg.Table = loc.Project, loc.Instance, loc.Table
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
