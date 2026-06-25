package pebble

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "pebble"

// OpenDSN creates a store from a connection string such as
// pebble:///var/lib/app/data.
//
// On Windows an absolute path is written with its drive after the third
// slash, as in pebble:///C:/data; see [ConfigFromDSN].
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

// ConfigFromDSN builds a configuration from a connection string, so that a
// caller can read one, adjust the result and then open the store.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	// A host in a pebble connection string is either a relative path's first
	// segment, as in pebble://./data, or a mistake, for the reason
	// driver/file gives for the same shape.
	if len(u.Hosts) > 0 {
		switch u.Hosts[0] {
		case ".", "..":
			cfg.Dir = u.Hosts[0] + cfg.Dir
		case "":
		default:
			return Config{}, fmt.Errorf(
				"%w: pebble: the connection string names a host; a pebble store is a local directory, so write pebble:///path for an absolute path or pebble://./path for a relative one",
				iqkvs.ErrInvalidArgument)
		}
	}
	// A path that begins with a drive, which is what an absolute path is on
	// Windows, can only follow the slash that ends a URL's authority, so
	// pebble:///C:/data arrives as /C:/data. That slash is dropped where the
	// rest begins with a volume name, for the reason driver/file gives for the
	// same shape: kept, it names a directory called "C:" under the root of the
	// current drive, which Windows cannot create. Only Windows paths have a
	// volume name, so everywhere else /C:/data is still the directory it names.
	if len(cfg.Dir) > 1 && cfg.Dir[0] == '/' && filepath.VolumeName(cfg.Dir[1:]) != "" {
		cfg.Dir = cfg.Dir[1:]
	}
	if cfg.Dir == "" {
		return Config{}, fmt.Errorf("%w: pebble: the connection string names no directory", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
