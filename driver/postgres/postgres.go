package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// pgxVersion is the pgx release go.mod requires, for the descriptor.
const pgxVersion = "v5.11.0"

// Store is a PostgreSQL-backed key-value store over one table.
//
// The semantics are internal/sqlkv's, shared with driver/sqlite and
// driver/mysql; this type owns pgx's pool (Open) or borrows a database/sql
// pool (New) and forwards each operation its descriptor advertises to the
// core.
type Store struct {
	core       *sqlkv.Store
	pool       *pgxpool.Pool
	db         *sql.DB
	cfg        *Config
	desc       iqkvs.Descriptor
	features   iqkvs.FeatureSet
	transport  sqlkv.Transport
	version    string
	owned      bool
	durability iqkvs.Durability
	probed     bool
}

// Descriptor returns the store's description of itself. It performs no
// input or output and is the same for the store's lifetime.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Transport reports the transport Open reached: the floor every later
// connection of the pool must reach too. A store from New reports
// TransportBorrowed.
func (s *Store) Transport() Transport { return transportOf(s.transport) }

// Pool returns pgx's pool for a store from Open, and nil for one from New:
// the escape hatch. What is run on it is outside the store's semantics.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// DB returns the pool New borrowed, and nil for a store from Open.
func (s *Store) DB() *sql.DB { return s.db }

// OpenConnections reports how many connections the pool holds.
func (s *Store) OpenConnections() int { return s.core.OpenConnections() }

// Close closes the store, and the pool when Open made it. It is idempotent
// and never waits for a busy connection.
func (s *Store) Close() error { return s.core.Close() }

// Ping runs SELECT 1.
func (s *Store) Ping(ctx context.Context) error { return s.core.Ping(ctx) }

// Get returns the value stored under key, if it is present and has not
// lapsed. A found empty value is an empty slice, never nil.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.core.Get(ctx, key)
}

// Set stores value under key with no expiry. A key that had lapsed is
// written as a new key, with a fresh version.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.core.Set(ctx, key, value)
}

// Delete removes key. Deleting an absent key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error { return s.core.Delete(ctx, key) }

// String describes the store for a log.
func (s *Store) String() string {
	own := driverutil.Owned
	if !s.owned {
		own = driverutil.Borrowed
	}
	return driverutil.RenderStore(driverName, s.cfg.String(), own)
}

// GoString renders the same text for %#v.
func (s *Store) GoString() string { return s.String() }

// Format renders the same description under every verb.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// LogValue renders the same text for log/slog.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// descriptor is the store's description: the base, what the core offers
// over this engine's statements, and the transport.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapEmptyKey | iqkvs.CapBinaryKey | iqkvs.CapPersistent | iqkvs.CapDistributed
	client := "pgx " + pgxVersion + " native pool"
	if !s.owned {
		client = "a borrowed database/sql pool"
	}
	d := iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: "PostgreSQL " + s.version + " (" + client + ")",
		Profile:        iqkvs.ProfileDurableKV,
		Capabilities:   caps,
		Support:        map[iqkvs.Capability]iqkvs.SupportLevel{},
		Probed:         s.probed,
		Notes: []string{
			"every operation is one autocommit statement, but Swap before PostgreSQL 18, an UPDATE of the row a locking " +
				"CTE holds and, for a key with no row, an INSERT; Increment is one guarded upsert with RETURNING, and only a value " +
				"its guard refuses is read under SELECT ... FOR UPDATE to say why; GetMany and DeleteMany are one statement over an array of keys, and " +
				"SetMany is one pgx batch (Open) or one transaction (New)",
			"liveness and deadlines are judged by the server's clock: a read's at the statement's start, and a write's once " +
				"it holds the key's row lock, so a key that lapses while a write waits for another transaction's lock is lapsed " +
				"to it, and a deadline set on an existing row counts from after the wait",
			"insert deadline window: a write that inserts a key (SetTTL, Create, Increment, Swap, SetMany, AtomicSetMany, a " +
				"Txn's writes) counts its deadline from before it waited on another transaction's insert of the same key, or on " +
				"its delete of the key's row, which leaves the write inserting the key, so the deadline is early by as long as " +
				"the write waited",
			"Watch is not in v1",
			"Txn is SERIALIZABLE, reading its snapshot, with its writes locked (SELECT ... FOR UPDATE) and applied at the " +
				"end in key order; every other operation runs at READ COMMITTED, which PostgreSQL's serializability does " +
				"not cover, so the isolation published is snapshot-read; it runs again on 40001 or 40P01, up to " +
				"TxnAttempts; AtomicDeleteMany locks its rows and deletes them in one READ COMMITTED transaction; a " +
				"consistent scan holds one connection in a REPEATABLE READ READ ONLY snapshot for at most " +
				"ConsistentScanTimeout, holding back vacuum while it does",
			s.transport.Note(),
		},
		Retention:   iqkvs.NoEviction,
		Durability:  s.durability,
		Consistency: iqkvs.Linearizable,
		Atomicity:   iqkvs.SingleKey,
		Limits:      iqkvs.Limits{MaxKeyBytes: maxKeyBytes, MaxValueBytes: int(s.cfg.MaxValueBytes)},
	}
	if s.cfg.Name != "" {
		d.Implementation = s.cfg.Name + ": " + d.Implementation
	}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			d.Support[bit] = iqkvs.Native
		}
	}
	s.core.Describe(&d)
	return d
}
