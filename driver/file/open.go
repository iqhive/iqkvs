package file

import (
	"context"
	"fmt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "file"

// OpenDSN creates a store from a connection string.
//
// The path is taken as written, so file:///var/lib/kv is absolute and
// file://./data is relative to the working directory.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	return Open(ctx, cfg)
}

// ConfigFromDSN builds a configuration from a connection string.
//
// It is exported so that a caller can read a string, adjust the result, and
// then open the store, without the parsing and the opening being one step they
// cannot get between.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	// A host in a file connection string is either a relative path's first
	// segment, as in file://./data, or a mistake. Joining it to the path is
	// what the caller meant in the first case and wrong in the second, so the
	// first is accepted by name and the rest is refused.
	if len(u.Hosts) > 0 {
		switch u.Hosts[0] {
		case ".", "..":
			cfg.Dir = u.Hosts[0] + cfg.Dir
		case "":
		default:
			return Config{}, fmt.Errorf(
				"%w: file: %q names a host; a file store is a local directory, so write file:///%s for an absolute path or file://./%s for a relative one",
				iqkvs.ErrInvalidArgument, u.Hosts[0], u.Hosts[0], u.Hosts[0])
		}
	}
	if cfg.Dir == "" {
		return Config{}, fmt.Errorf("%w: file: the connection string names no directory",
			iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry.
//
// Drivers do not register themselves at initialisation: a program that imports
// a driver has not thereby asked for it to be reachable by string, and a
// package whose import has an effect is a package that cannot be removed
// safely. The register subpackage exists for callers who do want that.
func Register(r *dsn.Registry) error { return r.Register(Scheme, OpenDSN) }
