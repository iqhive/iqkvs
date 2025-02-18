package postgres

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"log/slog"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
)

// driverName is the descriptor's Driver, Version.Driver and the name in
// every error.
const driverName = "postgres"

// The defaults, chosen so that the zero Config plus a host and a user
// connects in the best mode the server allows and says which.
const (
	// DefaultTable is the table a store keeps its keys in when Config.Table
	// is empty. Its meta table is DefaultTable + "_meta".
	DefaultTable = "iqkvs"
	// DefaultPort is PostgreSQL's port, used when Host names none.
	DefaultPort = 5432
	// DefaultMaxConns bounds an owned pool.
	DefaultMaxConns = 16
	// DefaultConnMaxLifetime retires a pooled connection after this long.
	DefaultConnMaxLifetime = 30 * time.Minute
	// DefaultConnMaxIdleTime closes a connection idle this long.
	DefaultConnMaxIdleTime = 5 * time.Minute
	// DefaultIdlePingAfter is how long a connection may sit idle before it is
	// pinged on reuse; a ping costs a round trip, so a connection used again
	// soon skips it.
	DefaultIdlePingAfter = time.Second
	// DefaultHealthCheckTimeout bounds Open's one check.
	DefaultHealthCheckTimeout = 5 * time.Second
	// DefaultMaxValueBytes is the largest value accepted.
	DefaultMaxValueBytes int64 = 64 << 20
	// DefaultScanPage is the rows per scan page.
	DefaultScanPage = 256
	// DefaultScanPageBytes bounds a scan page's value bytes.
	DefaultScanPageBytes int64 = 16 << 20
	// DefaultMaxBatchOps bounds a batch's items.
	DefaultMaxBatchOps = 1000
	// DefaultMaxBatchBytes bounds a batch's bytes.
	DefaultMaxBatchBytes int64 = 64 << 20
	// DefaultTxnAttempts is Txn's attempt bound.
	DefaultTxnAttempts = 8
	// DefaultRMWAttempts bounds the emulated-strong loops.
	DefaultRMWAttempts = 8
	// DefaultSweepBatch is how many lapsed rows one sweep statement removes.
	DefaultSweepBatch = 1000
	// DefaultSweepGrace is how long past its deadline a row is kept before a
	// sweep may remove it, room for the clocks of several clients.
	DefaultSweepGrace = time.Minute
	// ExecModeCacheStatement prepares each statement once per connection and
	// keeps it: one round trip per statement.
	ExecModeCacheStatement = "cache_statement"
	// ExecModeExec sends each statement with its text and its parameter
	// types through the extended protocol's unnamed statement, preparing
	// nothing that outlives it, for a transaction-mode pooler that keeps no
	// prepared statements. With the types known it is still one round trip
	// per statement: Parse, Bind, Describe, Execute and Sync go together.
	ExecModeExec = "exec"
	// DefaultSSLMode is the transport ladder: verified TLS, then TLS the
	// server's certificate cannot verify, then plaintext only when the
	// server offers no TLS, each step down reported.
	DefaultSSLMode = "prefer"
)

// maxValueLimit is the most MaxValueBytes may be: PostgreSQL's limit on one
// field is a gigabyte.
const maxValueLimit int64 = 1 << 30

// Config describes a PostgreSQL store: where the server is, who connects,
// which table, and how the pool behaves.
//
// The connection string's scheme is postgres or postgresql. Either connects,
// with no configuration, in the best mode the server allows (SSLMode prefer,
// the maintainer's decision M1 of the SQL driver design): TLS with the certificate chain
// and the host name verified; TLS without verification when the server
// offers TLS whose certificate cannot be verified; plaintext only when the
// server answers that it offers no TLS. The mode reached is reported, and
// every later connection of the pool must reach it too. sslmode=verify-full
// is the setting for an untrusted network: it never steps down.
//
//dsn:generate scheme=postgres,postgresql
type Config struct {
	// Host is host, host:port or the absolute path of a directory holding
	// the server's unix socket. The port defaults to 5432.
	Host string `dsn:"@host"`

	// User is the role the store connects as. It is required: nothing is
	// read from the environment to supply it.
	User string `dsn:"@user"`

	// Password is the role's password.
	Password string `dsn:"@password,secret"`

	// Database is the database to connect to. Empty is the server's default,
	// the role's name.
	Database string `dsn:"@path"`

	// Schema qualifies every identifier. Empty is resolved at Open with
	// current_schema(), and the result used from then on, so that a
	// search_path changed later cannot point the store at another table.
	Schema string `dsn:"schema"`

	// Table names the table the store's keys live in. Empty selects
	// DefaultTable.
	Table string `dsn:"table"`

	// SSLMode is libpq's sslmode: prefer, the default, tries verified TLS,
	// then unverified TLS, then plaintext only when the server offers no
	// TLS; require demands TLS and reports whether it verified; verify-ca
	// demands a certificate chain to a trusted root; verify-full demands
	// that and the host name, and never steps down; disable connects in
	// plaintext. libpq's allow is refused: it tries plaintext first.
	SSLMode string `dsn:"sslmode,enum=prefer|require|verify-ca|verify-full|disable"`

	// TLS is the certificate material, set in code: the root CAs that let a
	// private authority's certificate verify (RootCAFile or RootCAPEM), a
	// client certificate, ServerName and MinVersion. SSLMode decides
	// whether TLS is used, so Enabled need not be set, and
	// InsecureSkipVerify is refused: sslmode=require is the way to accept a
	// server that cannot be verified, and it says so in the descriptor.
	TLS driverutil.TLS `dsn:"-"`

	// MaxConns bounds an owned pool. Zero selects DefaultMaxConns.
	MaxConns int `dsn:"pool"`

	// MaxIdle bounds the idle connections an owned pool keeps. Zero keeps up
	// to MaxConns.
	MaxIdle int `dsn:"maxidle"`

	// ConnMaxLifetime retires a pooled connection after this long. Zero
	// selects DefaultConnMaxLifetime.
	ConnMaxLifetime time.Duration `dsn:"maxlifetime"`

	// ConnMaxIdleTime closes a connection idle this long. Zero selects
	// DefaultConnMaxIdleTime.
	ConnMaxIdleTime time.Duration `dsn:"maxidletime"`

	// IdlePingAfter pings a connection idle longer than this before it is
	// reused. Zero selects DefaultIdlePingAfter.
	IdlePingAfter time.Duration `dsn:"idleping"`

	// ExecMode is how statements are sent: cache_statement, the default, or
	// exec for a transaction-mode pooler that keeps no prepared statements.
	ExecMode string `dsn:"execmode,enum=cache_statement|exec"`

	// ProbeServer reads the server's durability settings and limits at Open.
	// Nil probes for Open and does not for New over a borrowed pool.
	ProbeServer *bool `dsn:"probe"`

	// HealthCheckTimeout bounds Open's one check. Zero selects
	// DefaultHealthCheckTimeout.
	HealthCheckTimeout time.Duration `dsn:"healthtimeout"`

	// MaxValueBytes is the largest value accepted, enforced before any input
	// or output. Zero selects DefaultMaxValueBytes; it may be at most a
	// gigabyte, PostgreSQL's limit on one field.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// ScanPage is the rows per scan page when the caller sets no BatchSize.
	ScanPage int `dsn:"scanpage"`

	// ScanPageBytes bounds a scan page's value bytes.
	ScanPageBytes int64 `dsn:"scanpagebytes,size"`

	// MaxBatchOps bounds a batch's items.
	MaxBatchOps int `dsn:"maxbatchops"`

	// MaxBatchBytes bounds a batch's bytes. It may not be below
	// MaxValueBytes.
	MaxBatchBytes int64 `dsn:"maxbatchbytes,size"`

	// TxnAttempts bounds Txn's attempts when the caller gives none.
	TxnAttempts int `dsn:"txnattempts"`

	// ConsistentScanTimeout bounds how long a consistent scan (ScanOptions
	// Consistent) holds its snapshot transaction and its connection; a page
	// asked for after it fails with ErrTimeout. Zero selects 30 seconds.
	ConsistentScanTimeout time.Duration `dsn:"scantimeout"`

	// RMWAttempts bounds the emulated-strong loops.
	RMWAttempts int `dsn:"rmwattempts"`

	// SweepInterval starts a goroutine that removes lapsed rows at this
	// interval, until Close. Zero, the default, starts none: a lapsed row is
	// never served, but it stays in the table and its indexes until a write
	// reclaims its key or Store.Sweep removes it, so a store that writes
	// expiring keys and never sweeps grows without bound.
	SweepInterval time.Duration `dsn:"sweepinterval"`

	// SweepBatch is how many lapsed rows one sweep statement removes; a
	// sweep runs as many as it needs, each a short write of its own. Zero
	// selects DefaultSweepBatch.
	SweepBatch int `dsn:"sweepbatch"`

	// SweepGrace is how long past its deadline a row is kept before a sweep
	// may remove it. Zero selects DefaultSweepGrace.
	SweepGrace time.Duration `dsn:"sweepgrace"`

	// ApplicationName is reported to the server as application_name.
	ApplicationName string `dsn:"appname"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// Logger receives lifecycle events: opening, what the probe found, and
	// closing. It never receives a key, a value or a credential.
	Logger *slog.Logger `dsn:"-"`

	// Clock is a test hook that offsets the server's clock, in which
	// expiries are judged. It must run in real time, as
	// sqlkvtest.RunningClock does; nil in production.
	Clock clock.Clock `dsn:"-"`
}

// Validate reports a configuration that cannot be used, before any input or
// output. Every refusal is ErrInvalidArgument and names the field.
func (c Config) Validate() error {
	switch {
	case c.Host == "":
		return invalidConfig("Host", "is required")
	case c.User == "":
		return invalidConfig("User", "is required; nothing is read from the environment to supply it")
	}
	if err := validHost(c.Host); err != nil {
		return err
	}
	if err := (sqlkv.Names{Schema: c.Schema, Table: c.tableOrDefault()}).Validate(); err != nil {
		return invalidConfig("Schema or Table", "must match ^[A-Za-z_][A-Za-z0-9_]{0,46}$")
	}
	if err := c.validateTLS(); err != nil {
		return err
	}
	switch {
	case c.MaxConns < 0:
		return invalidConfig("MaxConns", "is negative")
	case c.MaxIdle < 0:
		return invalidConfig("MaxIdle", "is negative")
	case c.MaxConns > 0 && c.MaxIdle > c.MaxConns:
		return invalidConfig("MaxIdle", "is more than MaxConns")
	case c.ConnMaxLifetime < 0, c.ConnMaxIdleTime < 0, c.IdlePingAfter < 0:
		return invalidConfig("ConnMaxLifetime, ConnMaxIdleTime or IdlePingAfter", "is negative")
	case c.IdlePingAfter != 0 && c.IdlePingAfter != time.Second:
		return invalidConfig("IdlePingAfter", "this client revision supports only one second")
	case c.ExecMode != "" && c.ExecMode != ExecModeCacheStatement && c.ExecMode != ExecModeExec:
		return invalidConfig("ExecMode", "is neither cache_statement nor exec")
	case c.HealthCheckTimeout < 0:
		return invalidConfig("HealthCheckTimeout", "is negative")
	case c.MaxValueBytes < 0 || c.MaxValueBytes > maxValueLimit:
		return invalidConfig("MaxValueBytes", "is negative or more than PostgreSQL's gigabyte per field")
	case c.ScanPage < 0, c.ScanPageBytes < 0:
		return invalidConfig("ScanPage or ScanPageBytes", "is negative")
	case c.MaxBatchOps < 0, c.MaxBatchBytes < 0:
		return invalidConfig("MaxBatchOps or MaxBatchBytes", "is negative")
	case c.TxnAttempts < 0, c.RMWAttempts < 0:
		return invalidConfig("TxnAttempts or RMWAttempts", "is negative")
	case c.ConsistentScanTimeout < 0:
		return invalidConfig("ConsistentScanTimeout", "is negative")
	case c.SweepInterval < 0, c.SweepBatch < 0, c.SweepGrace < 0:
		return invalidConfig("SweepInterval, SweepBatch or SweepGrace", "is negative")
	}
	if n := c.normalise(); n.MaxBatchBytes < n.MaxValueBytes {
		return invalidConfig("MaxBatchBytes", "is below MaxValueBytes, so a batch could not carry one value")
	}
	return nil
}

// invalidConfig is a refusal of a field.
func invalidConfig(field, reason string) error {
	return driverutil.InvalidConfig(driverName, field, reason)
}

// validHost checks a host, host:port or socket directory.
func validHost(host string) error {
	if strings.HasPrefix(host, "/") {
		// A socket path is slash-separated on every system, so it is judged
		// as one: filepath.IsAbs said no to every "/..." path on Windows,
		// which made the same Config valid on Linux and invalid there, and
		// on Linux it said yes to every path this branch reaches.
		if strings.ContainsAny(host, "?#") {
			return invalidConfig("Host", "names a unix-socket directory that is not a clean absolute path")
		}
		return nil
	}
	h, port, err := net.SplitHostPort(host)
	if err != nil {
		switch {
		case strings.Contains(err.Error(), "missing port"):
			h, port = host, ""
		default:
			return invalidConfig("Host", "is not host or host:port")
		}
	}
	h = strings.TrimSuffix(strings.TrimPrefix(h, "["), "]")
	if h == "" || strings.ContainsAny(h, " /?#@,") {
		return invalidConfig("Host", "is not a host name or address")
	}
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return invalidConfig("Host", "names a port that is not between 1 and 65535")
		}
	}
	return nil
}

// validateTLS holds SSLMode and the TLS material to each other (M1b): the
// mode parses; InsecureSkipVerify is refused for sslmode=require; material
// or Enabled beside disable is a contradiction; a unix socket carries no TLS,
// so a mode that demands it cannot be met there; and the material itself is
// checked as every driver checks it.
func (c Config) validateTLS() error {
	mode, err := parseSSLMode(c.SSLMode)
	if err != nil {
		return err
	}
	t := c.TLS
	switch {
	case t.InsecureSkipVerify:
		return invalidConfig("TLS.InsecureSkipVerify",
			"is refused; sslmode=require connects to a server whose certificate cannot be verified, and reports it")
	case mode == sqlkv.SSLDisable && t.Enabled:
		return invalidConfig("TLS.Enabled", "is set while SSLMode is disable, which connects in plaintext")
	case mode == sqlkv.SSLDisable && hasMaterial(t):
		return invalidConfig("TLS", "carries certificate material while SSLMode is disable, which connects in plaintext")
	case strings.HasPrefix(c.Host, "/") && mode != sqlkv.SSLPrefer && mode != sqlkv.SSLDisable:
		return invalidConfig("SSLMode", "is "+mode.String()+" for a unix-socket host, which carries no TLS; use prefer or disable")
	}
	t.Enabled = mode.TriesTLS()
	return t.Validate(driverName)
}

// parseSSLMode reads SSLMode, refusing it as a field of this Config.
func parseSSLMode(s string) (sqlkv.SSLMode, error) {
	mode, err := sqlkv.ParseSSLMode(s)
	switch {
	case err == nil:
		return mode, nil
	case s == "allow":
		return 0, invalidConfig("SSLMode",
			"is allow, which tries plaintext before TLS; use prefer, which tries TLS first and plaintext only when the server offers no TLS")
	default:
		return 0, invalidConfig("SSLMode", "is not one of prefer, require, verify-ca, verify-full or disable")
	}
}

// hasMaterial reports TLS settings that only a TLS connection uses.
func hasMaterial(t driverutil.TLS) bool {
	return t.ServerName != "" || t.RootCAFile != "" || len(t.RootCAPEM) > 0 ||
		t.ClientCertFile != "" || t.ClientKeyFile != "" || len(t.ClientCertPEM) > 0 || len(t.ClientKeyPEM) > 0 ||
		t.MinVersion != 0
}

// tableOrDefault is the table in effect.
func (c Config) tableOrDefault() string {
	if c.Table == "" {
		return DefaultTable
	}
	return c.Table
}

// normalise fills in the defaults. It is applied to a copy, so a caller's
// Config is never modified.
func (c Config) normalise() Config {
	c.Table = c.tableOrDefault()
	if c.SSLMode == "" {
		c.SSLMode = DefaultSSLMode
	}
	if mode, err := sqlkv.ParseSSLMode(c.SSLMode); err == nil {
		c.TLS.Enabled = mode.TriesTLS()
	}
	if c.MaxConns == 0 {
		c.MaxConns = DefaultMaxConns
	}
	if c.MaxIdle == 0 {
		c.MaxIdle = c.MaxConns
	}
	if c.ConnMaxLifetime == 0 {
		c.ConnMaxLifetime = DefaultConnMaxLifetime
	}
	if c.ConnMaxIdleTime == 0 {
		c.ConnMaxIdleTime = DefaultConnMaxIdleTime
	}
	if c.IdlePingAfter == 0 {
		c.IdlePingAfter = DefaultIdlePingAfter
	}
	if c.ExecMode == "" {
		c.ExecMode = ExecModeCacheStatement
	}
	if c.HealthCheckTimeout == 0 {
		c.HealthCheckTimeout = DefaultHealthCheckTimeout
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = DefaultMaxValueBytes
	}
	if c.ScanPage == 0 {
		c.ScanPage = DefaultScanPage
	}
	if c.ScanPageBytes == 0 {
		c.ScanPageBytes = DefaultScanPageBytes
	}
	if c.MaxBatchOps == 0 {
		c.MaxBatchOps = DefaultMaxBatchOps
	}
	if c.MaxBatchBytes == 0 {
		c.MaxBatchBytes = max(DefaultMaxBatchBytes, c.MaxValueBytes)
	}
	if c.TxnAttempts == 0 {
		c.TxnAttempts = DefaultTxnAttempts
	}
	if c.RMWAttempts == 0 {
		c.RMWAttempts = DefaultRMWAttempts
	}
	if c.SweepBatch == 0 {
		c.SweepBatch = DefaultSweepBatch
	}
	if c.SweepGrace == 0 {
		c.SweepGrace = DefaultSweepGrace
	}
	return c
}

// String renders the effective configuration with its secrets redacted,
// which is what the driver contract requires of a remote driver and what a program
// logs at startup. What decides a secret is the struct tag the connection
// string's parser is generated from.
func (c Config) String() string { return driverutil.Render(c) }

// GoString renders the same text for %#v.
func (c Config) GoString() string { return driverutil.Render(c) }

// LogValue renders the same text for log/slog, so that a JSON handler does
// not marshal the struct and its password.
func (c Config) LogValue() slog.Value { return slog.StringValue(driverutil.Render(c)) }

func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json, which would otherwise
// write the password field.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }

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
	return sqlkv.Spec{
		Engine:     sqlkv.EnginePostgres,
		Driver:     driverName,
		BindStyle:  sqlkv.BindDollar,
		Quote:      sqlkv.QuoteDouble,
		Names:      sqlkv.Names{Schema: c.Schema, Table: c.Table},
		Write:      sqlkv.WriteAutocommit,
		Clock:      sqlkv.ClockServerOffset,
		Arrays:     sqlkv.ArrayNative,
		Versions:   sqlkv.VersionSpec{Counter: sqlkv.CounterGuarded, Swap: sqlkv.SwapLockedUpdateThenInsert},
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
