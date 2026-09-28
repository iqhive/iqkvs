package firestore

import (
	"context"
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "firestore"

// OpenDSN creates a store from a connection string such as
// firestore://my-project/(default)/sessions?keys=hex.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	store, err := Open(ctx, cfg)
	if err != nil {
		// Open returns a *Store, and returning its nil one as it stands would
		// put a nil pointer inside an iqkvs.Store that is not itself nil.
		return nil, err
	}
	return store, nil
}

// ConfigFromDSN builds a configuration from a connection string.
//
// The host is the project, the first path segment the database, written out
// as (default) for the default one, and the rest the collection path:
// firestore://project/database/collection[/document/collection...]. A user, a
// password or a port has no meaning here and is refused, and so is a
// credential of any kind: credentials reach this driver through the
// environment's default credentials or Config.ClientOptions.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	if u.User != "" || u.Password != "" {
		return Config{}, invalid("a connection string carries no credentials; use the default credentials or ClientOptions")
	}
	if len(u.Hosts) != 1 {
		return Config{}, invalid("the connection string names %d projects and needs one", len(u.Hosts))
	}
	if strings.Contains(u.Hosts[0], ":") {
		return Config{}, invalid("the host is the project, which has no port")
	}
	path := strings.TrimPrefix(u.Path, "/")
	database, collection, ok := strings.Cut(path, "/")
	if !ok || database == "" || collection == "" {
		return Config{}, invalid("the path is the database and the collection, as in /(default)/sessions")
	}
	cfg.ProjectID, cfg.DatabaseID, cfg.Collection = u.Hosts[0], database, collection
	return cfg, nil
}

// Register adds this driver to a registry. Nothing registers at
// initialisation: a program that wants the driver reachable by string calls this.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
