package sqlite

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// Store is a SQLite-backed key-value store over one table in one file.
//
// The semantics are internal/sqlkv's, shared with driver/postgres; this type
// owns the file, the connections and the description, and forwards each
// operation its descriptor advertises to the core.
type Store struct {
	core     *sqlkv.Store
	native   *nativeExec
	cfg      *Config
	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet
	path     string
	layout   layout
}

// Descriptor returns the store's description of itself. It performs no
// input or output and is the same for the store's lifetime.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers: its own
// method set, narrowed to what the descriptor advertises.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Path returns the database file this store owns, resolved to an absolute
// path with its symbolic links followed, or "" for an in-memory store.
//
// It is the only escape hatch this driver has. A connection to the database
// is not offered: every connection here runs its pragmas and its statement
// cache under the store's own rules, and a statement run on the writer
// outside them would hold the write lock, or a snapshot, across the store's
// next operation. A caller who needs SQL opens the file through
// github.com/ncruces/go-sqlite3 themselves, in a process that does not hold
// the store open.
func (s *Store) Path() string { return s.path }

// OpenConnections reports how many SQLite connections the store holds.
func (s *Store) OpenConnections() int { return s.core.OpenConnections() }

// Close closes the store. It is idempotent, safe to call concurrently and
// from inside an operation, and never waits for a running statement: it
// interrupts every statement in progress, closes idle connections at once
// and busy ones as their operations end, and releases the file's lock after
// the last of them.
func (s *Store) Close() error { return s.core.Close() }

// String describes the store for a log.
func (s *Store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), driverutil.Owned)
}

// GoString renders the same text for %#v.
func (s *Store) GoString() string { return s.String() }

// Format renders the same description under every verb.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// LogValue renders the same text for log/slog.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Ping runs SELECT 1 on a reader.
func (s *Store) Ping(ctx context.Context) error { return s.core.Ping(ctx) }
