package file

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "file"

// OpenDSN creates a store from a connection string.
//
// The path is taken as written, so file:///var/lib/kv is absolute and
// file://./data is relative to the working directory. On Windows an absolute
// path is written with its drive after the third slash, as in
// file:///C:/data; see [ConfigFromDSN].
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
	// A path that begins with a drive, which is what an absolute path is on
	// Windows, can only follow the slash that ends a URL's authority, so
	// file:///C:/data arrives as /C:/data. That slash is the URL's and not the
	// path's: kept, it names a directory called "C:" under the root of the
	// current drive, which Windows cannot create. It is dropped only where the
	// rest begins with a volume name, such as the drive C: or the share
	// //host/share, so that on Windows file://///host/share/data names the
	// data directory on that share. Only Windows paths have a volume name, so
	// everywhere else /C:/data is still the directory it names.
	if len(cfg.Dir) > 1 && cfg.Dir[0] == '/' && filepath.VolumeName(cfg.Dir[1:]) != "" {
		cfg.Dir = cfg.Dir[1:]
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
// safely. A program that does want that calls this.
func Register(r *dsn.Registry) error { return r.Register(Scheme, OpenDSN) }
