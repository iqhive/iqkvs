package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// Store is a MySQL- or MariaDB-backed key-value store over one table in one
// database.
//
// The semantics are internal/sqlkv's, shared with driver/sqlite and
// driver/postgres; this type owns or borrows the pool and forwards each
// operation its descriptor advertises to the core.
type Store struct {
	core      *sqlkv.Store
	db        *sql.DB
	cfg       *Config
	desc      iqkvs.Descriptor
	features  iqkvs.FeatureSet
	transport sqlkv.Transport
	flavour   flavour
	version   string
	owned     bool
	// durability is what Open read of the server's settings, unknown when
	// it read nothing, as probed says.
	durability iqkvs.Durability
	probed     bool
	// hotSize is how many statements the hot set keeps prepared on each
	// connection, counting a row-group statement once per row bucket.
	hotSize int64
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

// DB returns the pool, the driver's escape hatch: what is run on it is
// outside the store's semantics.
func (s *Store) DB() *sql.DB { return s.db }

// OpenConnections reports how many connections the pool holds.
func (s *Store) OpenConnections() int { return s.core.OpenConnections() }

// Close closes the store, and the pool when Open made it. It is idempotent.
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
	d := iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: s.flavour.String() + " " + s.version + " (go-sql-driver/mysql " + clientVersion + ")",
		Profile:        iqkvs.ProfileDurableKV,
		Capabilities:   caps,
		Support:        map[iqkvs.Capability]iqkvs.SupportLevel{},
		Probed:         s.probed,
		Notes: []string{
			"every operation is one autocommit statement, but Swap, which locks the row with SELECT ... FOR UPDATE inside " +
				"a READ COMMITTED transaction, GetAndTouch, which updates and reads the row in one, and Create, which inserts " +
				"and reclaims a lapsed row by deleting it; Increment is one guarded INSERT ... ON DUPLICATE KEY UPDATE that " +
				"returns its value through LAST_INSERT_ID, and only a value its guard refuses is read under SELECT ... FOR UPDATE to say why",
			"liveness and deadlines are judged by the server's clock, read when a statement reaches the row and so after any " +
				"row lock it waited for",
			"deadline window: SetMany and AtomicSetMany, each one multi-row upsert, compute every row's deadline before any " +
				"row lock they wait for, so a key another transaction held is given a deadline early by as long as the batch " +
				"waited, which innodb_lock_wait_timeout bounds",
			"insert deadline window: a write that inserts a key (SetTTL, Create, Increment, SetMany, AtomicSetMany, a Txn's " +
				"writes) computes the new row's deadline before it waits on another transaction's insert of the same key, or on " +
				"its delete of the key's row, which leaves the write inserting the key, so the deadline is early by as long as " +
				"the write waited, which innodb_lock_wait_timeout bounds",
			"Watch is not in v1",
			"Txn is REPEATABLE READ with every read SELECT ... FOR UPDATE and its writes applied at the end in key order, " +
				"so every key it touches is locked to COMMIT; it runs again on a deadlock (1213) or MariaDB's 1020, up to " +
				"TxnAttempts; AtomicDeleteMany is one REPEATABLE READ transaction; a consistent scan holds one connection " +
				"in a READ ONLY snapshot for at most ConsistentScanTimeout",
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
