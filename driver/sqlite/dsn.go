package sqlite

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// The connection-string schemes this driver answers to.
const (
	// Scheme opens a database file: sqlite:///var/lib/app/kv.db for an
	// absolute path, sqlite://./kv.db for a relative one.
	Scheme = "sqlite"
	// SchemeMemory opens an in-memory database private to the store:
	// sqlite+memory:// or sqlite+memory://label, where the label names the
	// store in its descriptor.
	SchemeMemory = "sqlite+memory"
)

// OpenDSN creates a store from a connection string such as
// sqlite:///var/lib/app/kv.db?table=cache&create=true.
//
// On Windows an absolute path is written with its drive after the third
// slash, as in sqlite:///C:/data/kv.db; see [ConfigFromDSN].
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
//
// The file is the path, as in bbolt's connection strings: a host is either a
// relative path's first segment, as in sqlite://./kv.db, or a mistake. Every
// parameter maps to one Config field and an unknown one is refused by name.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	switch u.Scheme {
	case Scheme:
	case SchemeMemory:
		cfg.Memory = true
	default:
		return Config{}, fmt.Errorf("%w: sqlite: the scheme %q is not %s or %s",
			iqkvs.ErrInvalidArgument, u.Scheme, Scheme, SchemeMemory)
	}
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}

	if cfg.Memory {
		if cfg.Path != "" || len(u.Hosts) > 1 {
			return Config{}, fmt.Errorf("%w: sqlite: an in-memory database has no path; write sqlite+memory:// or sqlite+memory://label",
				iqkvs.ErrInvalidArgument)
		}
		if len(u.Hosts) == 1 {
			label := u.Hosts[0]
			if cfg.Name != "" && cfg.Name != label {
				return Config{}, fmt.Errorf("%w: sqlite: the connection string names the store twice, by its label and by name=",
					iqkvs.ErrInvalidArgument)
			}
			cfg.Name = label
		}
		return cfg, nil
	}

	if len(u.Hosts) > 0 {
		switch u.Hosts[0] {
		case ".", "..":
			cfg.Path = u.Hosts[0] + cfg.Path
		case "":
		default:
			return Config{}, fmt.Errorf(
				"%w: sqlite: the connection string names a host; a SQLite database is a local file, so write sqlite:///path for an absolute path or sqlite://./path for a relative one",
				iqkvs.ErrInvalidArgument)
		}
	}
	// A path that begins with a drive, which is what an absolute path is on
	// Windows, can only follow the slash that ends a URL's authority, so
	// sqlite:///C:/data/kv.db arrives as /C:/data/kv.db. That slash is
	// dropped where the rest begins with a volume name, for the reason
	// driver/bbolt gives for the same shape. Only Windows paths have a
	// volume name, so everywhere else /C:/data/kv.db is still the file it
	// names.
	if len(cfg.Path) > 1 && cfg.Path[0] == '/' && filepath.VolumeName(cfg.Path[1:]) != "" {
		cfg.Path = cfg.Path[1:]
	}
	if cfg.Path == "" {
		return Config{}, fmt.Errorf("%w: sqlite: the connection string names no file", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
