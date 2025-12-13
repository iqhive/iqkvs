package postgres

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// maxKeyBytes is the longest key: a btree entry must fit a third of an 8 KiB
// page, and the key is the whole of the primary key's entry.
const maxKeyBytes = 2048

// DDL returns the statements that provision a store's tables, in the order
// they run. Open and New never run them: an administrator does, once, with a
// role that may create tables, and the store's own role needs only SELECT,
// INSERT, UPDATE and DELETE on the data table and SELECT on the meta table.
// Every statement is idempotent.
//
// The primary btree supports ON CONFLICT and ordered scans. A separate hash
// index supports point lookups without changing the stored key representation.
// Existing tables remain readable through the btree; the hash index can be
// added with CREATE INDEX CONCURRENTLY IF NOT EXISTS "<table>_k" ON <table>
// USING hash (k), without changing schema_version. The partial expiry index
// lets the sweep visit expiring rows in deadline order.
//
// It is pure: it reads only Config.Schema and Config.Table.
func DDL(cfg Config) ([]string, error) {
	table := cfg.tableOrDefault()
	if err := (sqlkv.Names{Schema: cfg.Schema, Table: table}).Validate(); err != nil {
		return nil, invalidConfig("Schema or Table", "must match ^[A-Za-z_][A-Za-z0-9_]{0,46}$")
	}
	q := func(s string) string {
		if cfg.Schema == "" {
			return `"` + s + `"`
		}
		return `"` + cfg.Schema + `"."` + s + `"`
	}
	return []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (k bytea NOT NULL PRIMARY KEY, v bytea NOT NULL, `+
			`life bigint NOT NULL, ver bigint NOT NULL, exp bigint) WITH (fillfactor = 90)`, q(table)),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS "%s_exp" ON %s (exp) WHERE exp IS NOT NULL`, table, q(table)),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS "%s_k" ON %s USING hash (k)`, table, q(table)),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id smallint NOT NULL PRIMARY KEY CHECK (id = 1), `+
			`schema_version integer NOT NULL, store_id bytea NOT NULL CHECK (octet_length(store_id) = 16), `+
			`layout text NOT NULL)`, q(table+"_meta")),
		fmt.Sprintf(`INSERT INTO %s (id, schema_version, store_id, layout) `+
			`VALUES (1, 1, uuid_send(gen_random_uuid()), 'row-per-key') ON CONFLICT (id) DO NOTHING`, q(table+"_meta")),
	}, nil
}

// Open connects to the server Config names through pgx's own pool, in the
// best transport its sslmode allows, and returns a store over Config.Table,
// which DDL provisioned. It owns the pool and Close closes it.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if ctx == nil {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, errors.New("postgres: the context is nil"))
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	c := cfg.normalise()
	mode, err := parseSSLMode(c.SSLMode)
	if err != nil {
		return nil, err
	}
	base, err := c.TLS.ClientConfig(driverName)
	if err != nil {
		return nil, err
	}
	t, err := negotiate(ctx, c, mode, base)
	if err != nil {
		return nil, err
	}
	pc, err := poolConfig(c, sqlkv.FloorTLS(base, address(c.Host), t))
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, openError(ctx, err)
	}
	x := &pgxExec{pool: pool, lends: c.ExecMode != ExecModeExec, floor: t}
	s, err := build(ctx, x, c, t, true, c.MaxConns, func(ctx context.Context, sql string, dst ...any) error {
		return pool.QueryRow(ctx, sql).Scan(dst...)
	})
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	s.pool = pool
	return s, nil
}

// New returns a store over a database/sql pool the caller made, which it
// borrows: Close closes nothing of the pool. Any PostgreSQL driver for
// database/sql serves; pgx's own (github.com/jackc/pgx/v5/stdlib) and
// github.com/lib/pq are the ones tested. The pool's transport is the caller's.
func New(ctx context.Context, db *sql.DB, cfg Config) (*Store, error) {
	if ctx == nil {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, errors.New("postgres: the context is nil"))
	}
	if db == nil {
		return nil, invalidConfig("DB", "is nil")
	}
	if cfg.Host == "" {
		cfg.Host = "borrowed"
	}
	if cfg.User == "" {
		cfg.User = "borrowed"
	}
	if cfg.Database == "" {
		cfg.Database = "borrowed"
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	pgxStdlib := false
	if rt := reflect.TypeOf(db.Driver()); rt != nil && rt.Kind() == reflect.Pointer {
		pgxStdlib = rt.Elem().PkgPath() == "github.com/jackc/pgx/v5/stdlib"
	}
	arrays := sqlkv.ArrayTextLiteral
	if pgxStdlib {
		arrays = sqlkv.ArrayNative
	}
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{DB: db, Owned: false, ReplaySafe: pgxStdlib, Arrays: arrays})
	if err != nil {
		return nil, err
	}
	s, err := build(ctx, x, cfg.normalise(), sqlkv.Transport{Mode: sqlkv.TransportBorrowed}, false, db.Stats().MaxOpenConnections,
		func(ctx context.Context, q string, dst ...any) error { return db.QueryRowContext(ctx, q).Scan(dst...) })
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	s.db = db
	return s, nil
}

// address is host with PostgreSQL's port when it names none.
func address(host string) string {
	if strings.HasPrefix(host, "/") {
		return host
	}
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), strconv.Itoa(DefaultPort))
}

// connString is a keyword/value string with every setting the driver reads
// named, so that nothing comes from the PG* environment, and sslmode=disable,
// because the driver sets TLS itself.
func connString(c Config) string {
	quote := func(v string) string {
		return "'" + strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), `'`, `\'`) + "'"
	}
	host, port := c.Host, strconv.Itoa(DefaultPort)
	if !strings.HasPrefix(host, "/") {
		if h, p, err := net.SplitHostPort(address(host)); err == nil {
			host, port = h, p
		}
	}
	parts := []string{
		"host=" + quote(host), "port=" + port, "user=" + quote(c.User), "password=" + quote(c.Password),
		"dbname=" + quote(c.Database), "sslmode=disable",
	}
	if c.ApplicationName != "" {
		parts = append(parts, "application_name="+quote(c.ApplicationName))
	}
	return strings.Join(parts, " ")
}

// poolConfig is pgxpool's configuration, dialling with tlsCfg (nil for
// plaintext) and never falling back to anything else.
func poolConfig(c Config, tlsCfg *tls.Config) (*pgxpool.Config, error) {
	pc, err := pgxpool.ParseConfig(connString(c))
	if err != nil {
		return nil, invalidConfig("Host", "does not make a connection string pgx parses")
	}
	pc.ConnConfig.TLSConfig = tlsCfg
	pc.ConnConfig.Fallbacks = nil
	pc.MaxConns = int32(min(c.MaxConns, 1<<20)) //nolint:gosec // G115: bounded above
	pc.MaxConnLifetime = c.ConnMaxLifetime
	pc.MaxConnIdleTime = c.ConnMaxIdleTime
	// This client pings connections idle longer than one second.
	// Config.Validate refuses a threshold the native pool cannot honor.
	switch c.ExecMode {
	case ExecModeExec:
		pc.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	default:
		pc.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	}
	return pc, nil
}

// negotiate runs the transport ladder with one dial: TLS with pgx's own
// verification off and the core's verifier recording what verified, or,
// when the server answers that it offers no TLS and the sslmode allows it,
// plaintext. pgx's own sslmode=prefer would skip verification altogether,
// which is why the driver makes this attempt itself.
func negotiate(ctx context.Context, c Config, mode sqlkv.SSLMode, base *tls.Config) (sqlkv.Transport, error) {
	if strings.HasPrefix(c.Host, "/") {
		return sqlkv.SocketTransport(mode), nil
	}
	if mode == sqlkv.SSLDisable {
		t, _, err := sqlkv.Decide(mode, 0, false, "")
		return t, err
	}
	addr := address(c.Host)
	var (
		mu                 sync.Mutex
		recorded, verified bool
		reason             string
	)
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if base != nil {
		cfg = base.Clone()
	}
	cfg.ServerName = sqlkv.ServerName(base, addr)
	cfg.InsecureSkipVerify = true // the core's verifier below decides, by the sslmode
	cfg.VerifyConnection = sqlkv.NewVerifier(base, addr, mode).VerifyConnection(func(ok bool, why string) {
		mu.Lock()
		recorded, verified, reason = true, ok, why
		mu.Unlock()
	})
	err := dialOnce(ctx, c, cfg)
	mu.Lock()
	defer mu.Unlock()
	switch {
	case err == nil:
		t, _, derr := sqlkv.Decide(mode, sqlkv.OutcomeTLS, verified, reason)
		return t, derr
	case recorded && !verified && mode.Verifies():
		_, _, derr := sqlkv.Decide(mode, sqlkv.OutcomeTLS, false, reason)
		return sqlkv.Transport{}, openError(ctx, derr)
	case noTLSOffered(err):
		t, retry, derr := sqlkv.Decide(mode, sqlkv.OutcomeNoTLSOffered, false, "")
		if derr != nil {
			return sqlkv.Transport{}, openError(ctx, derr)
		}
		if retry {
			if err := dialOnce(ctx, c, nil); err != nil {
				return sqlkv.Transport{}, openError(ctx, err)
			}
		}
		return t, nil
	case !recorded && isTLSFailure(err):
		_, _, derr := sqlkv.Decide(mode, sqlkv.OutcomeFailed, false, "the TLS handshake failed")
		return sqlkv.Transport{}, openError(ctx, errors.Join(derr, err))
	default:
		return sqlkv.Transport{}, openError(ctx, err)
	}
}

// noTLSOffered recognises pgx's error for a server that answered SSLRequest
// with 'N', that it offers no TLS, which pgx returns as text alone.
func noTLSOffered(err error) bool {
	return strings.Contains(err.Error(), "server refused TLS connection")
}

// isTLSFailure reports a dial that failed in the TLS handshake itself.
//
// crypto/tls returns a RecordHeaderError by value, so it is read by value: a
// client library may wrap it in an error whose text leaves out the "tls:" the
// last check reads. That check is for the refusals crypto/tls makes of a
// server's handshake with an error of no type of its own, such as a protocol
// version the client does not support.
func isTLSFailure(err error) bool {
	if errors.As(err, new(tls.AlertError)) {
		return true
	}
	if errors.As(err, new(tls.RecordHeaderError)) {
		return true
	}
	return strings.Contains(err.Error(), "tls:")
}

// dialOnce opens and closes one connection with tlsCfg.
func dialOnce(ctx context.Context, c Config, tlsCfg *tls.Config) error {
	cc, err := pgconn.ParseConfig(connString(c))
	if err != nil {
		return invalidConfig("Host", "does not make a connection string pgx parses")
	}
	cc.TLSConfig, cc.Fallbacks = tlsCfg, nil
	conn, err := pgconn.ConnectConfig(ctx, cc)
	if err != nil {
		return err
	}
	return conn.Close(ctx)
}

// build is Open and New after the executor exists: it identifies the
// server, reads the meta row, and makes the store. conns is the pool's bound
// on connections, zero for none. one runs a query of the driver's own that
// returns one row, outside the core.
func build(ctx context.Context, x sqlkv.Executor, c Config, t sqlkv.Transport, owned bool, conns int,
	one func(ctx context.Context, sql string, dst ...any) error,
) (*Store, error) {
	var num string
	if err := one(ctx, "SHOW server_version_num", &num); err != nil {
		return nil, openError(ctx, err)
	}
	version, _ := strconv.Atoi(num)
	if version < 150000 {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: postgres: the server reports version %s; this driver runs on PostgreSQL 15 and later",
			iqkvs.ErrInvalidArgument, num))
	}
	// The durability settings are read unless the configuration turns
	// probing off, for a borrowed pool too: reading two settings needs no
	// privilege. Unprobed, the descriptor states PostgreSQL's default.
	dur, probed := iqkvs.Fsynced, driverutil.ProbeServerMode(c.ProbeServer) != driverutil.ProbeOff
	if probed {
		var fsync, syncCommit string
		if err := one(ctx, "SELECT current_setting('fsync'), current_setting('synchronous_commit')", &fsync, &syncCommit); err != nil {
			return nil, openError(ctx, err)
		}
		if fsync != "on" || syncCommit == "off" {
			dur = iqkvs.OSBuffered
		}
	}
	sp := spec(c, version)
	meta, err := sqlkv.ReadMeta(ctx, sp, x)
	if err != nil {
		return nil, err
	}
	tag, err := checkMeta(meta, c.Table)
	if err != nil {
		return nil, err
	}
	core, err := sqlkv.New(sqlkv.Options{
		Spec: sp, Exec: x, StoreTag: tag, Clock: c.Clock, Logger: c.Logger, Name: c.Name,
		Tuning: sqlkv.Tuning{
			ScanPage: c.ScanPage, ScanPageBytes: c.ScanPageBytes,
			MaxBatchOps: c.MaxBatchOps, MaxBatchBytes: c.MaxBatchBytes,
			TxnAttempts: c.TxnAttempts, RMWAttempts: c.RMWAttempts,
			SweepBatch: c.SweepBatch, SweepGrace: c.SweepGrace, SweepInterval: c.SweepInterval,
			// A consistent scan holds one connection for its whole walk, so
			// it needs another for the caller's own operations.
			ConsistentScan:        conns == 0 || conns >= 2,
			ConsistentScanTimeout: c.ConsistentScanTimeout,
		},
	})
	if err != nil {
		return nil, err
	}
	s := &Store{
		core: core, cfg: driverutil.KeepConfig(c), transport: t, version: num, owned: owned,
		durability: dur, probed: probed,
	}
	s.desc = s.descriptor()
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
	if c.Logger != nil {
		args := []any{"driver", driverName, "transport", t.Mode.String(), "sslmode", t.SSLMode.String(), "reason", t.Reason}
		switch {
		case t.SteppedDown():
			c.Logger.Warn("opened a store below verified TLS", args...)
		default:
			c.Logger.Info("opened a store", args...)
		}
	}
	if err := driverutil.HealthCheck(ctx, driverName, driverutil.HealthConfig{Timeout: c.HealthCheckTimeout}, core.Ping); err != nil {
		_ = core.Close()
		return nil, err
	}
	return s, nil
}

// checkMeta holds the meta row to the layout this driver reads.
func checkMeta(m sqlkv.Meta, table string) (sqlkv.StoreTag, error) {
	switch {
	case m.SchemaVersion != 1:
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: postgres: %s_meta says schema_version %d, and this driver reads 1", iqkvs.ErrInvalidArgument, table, m.SchemaVersion))
	case m.Layout != "row-per-key":
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: postgres: %s_meta names a layout other than row-per-key", iqkvs.ErrInvalidArgument, table))
	}
	tag, err := sqlkv.TagOf(m.StoreID)
	if err != nil {
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, err)
	}
	return tag, nil
}

// spec is this engine's description for the core, for a server of the given
// server_version_num.
func spec(c Config, version int) sqlkv.Spec {
	swap := sqlkv.SwapLockedUpdateThenInsert
	if version >= returningOld {
		swap = sqlkv.SwapReturningOld
	}
	return sqlkv.Spec{
		Engine:     sqlkv.EnginePostgres,
		Driver:     driverName,
		BindStyle:  sqlkv.BindDollar,
		Quote:      sqlkv.QuoteDouble,
		Names:      sqlkv.Names{Schema: c.Schema, Table: c.Table},
		Write:      sqlkv.WriteAutocommit,
		Clock:      sqlkv.ClockServerOffset,
		Arrays:     sqlkv.ArrayNative,
		Versions:   sqlkv.VersionSpec{Counter: sqlkv.CounterGuarded, Swap: swap},
		TTL:        sqlkv.TTLSpec{Sweep: sqlkv.SweepSkipLocked},
		Txn:        txnSpec(),
		Classify:   classify,
		Code:       code,
		Constraint: constraint,
		SQL:        statements(version),
		Limits:     iqkvs.Limits{MaxKeyBytes: maxKeyBytes, MaxValueBytes: int(c.MaxValueBytes)},
	}
}

// openError is an engine failure while opening, classified as every
// operation's is.
func openError(ctx context.Context, err error) error {
	sp := sqlkv.Spec{Engine: sqlkv.EnginePostgres, Driver: driverName, Write: sqlkv.WriteAutocommit, Classify: classify, Code: code}
	return sqlkv.OpenError(ctx, &sp, err)
}
