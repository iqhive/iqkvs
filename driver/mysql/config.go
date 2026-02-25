package mysql

import (
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// driverName is the descriptor's Driver, Version.Driver and the name in
// every error, for MySQL and MariaDB alike.
const driverName = "mysql"

// The flavours a connection string's scheme can name.
const (
	// FlavourMySQL is Oracle's MySQL, named by mysql://.
	FlavourMySQL = "mysql"
	// FlavourMariaDB is MariaDB, named by mariadb://.
	FlavourMariaDB = "mariadb"
)

// The defaults, chosen so that the zero Config plus a host, a user and a
// database connects in the best mode the server allows and says which.
const (
	// DefaultTable is the table a store keeps its keys in when Config.Table
	// is empty. Its meta table is DefaultTable + "_meta".
	DefaultTable = "iqkvs"
	// DefaultPort is MySQL's and MariaDB's port, used when Host names none.
	DefaultPort = 3306
	// DefaultSSLMode is the transport ladder: verified TLS, then TLS the
	// server's certificate cannot verify, then plaintext only when the
	// server offers no TLS, each step down reported.
	DefaultSSLMode = "prefer"
	// DefaultMaxConns bounds an owned pool.
	DefaultMaxConns = 16
	// DefaultConnMaxLifetime retires a pooled connection after this long.
	DefaultConnMaxLifetime = 30 * time.Minute
	// DefaultConnMaxIdleTime closes a connection idle this long.
	DefaultConnMaxIdleTime = 5 * time.Minute
	// DefaultPreparedStatements is the size of the prepared hot set: the
	// statements prepared once per connection and reused, every statement
	// the store runs in normal use, Increment and Sweep included. Left out
	// are the rare ones (the open-ended and reverse key scans, Clear,
	// DeletePrefix and the counter's composed fallback). A batch statement
	// counts once and is prepared at each of its eight row counts.
	DefaultPreparedStatements = 25
	// DefaultHealthCheckTimeout bounds Open's one check.
	DefaultHealthCheckTimeout = 5 * time.Second
	// DefaultMaxValueBytes is the largest value accepted, unless the
	// server's max_allowed_packet, read at Open by a store that probes the
	// server, is smaller.
	DefaultMaxValueBytes int64 = 16 << 20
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
)

// maxValueLimit is the most MaxValueBytes may be: max_allowed_packet's own
// ceiling is a gigabyte, and a value travels inside a packet with its
// statement.
const maxValueLimit int64 = 1 << 30

// Config describes a MySQL or MariaDB store: where the server is, who
// connects, which database and table, and how the pool behaves.
//
// The connection string's scheme is mysql or mariadb, naming the flavour
// Open expects. Either connects, with no configuration, in the best mode the
// server allows (SSLMode prefer, the maintainer's decision M1 of the SQL driver design):
// TLS with the certificate chain and the host name verified; TLS without
// verification when the server offers TLS whose certificate cannot be
// verified; plaintext only when the server's handshake offers no TLS. The
// mode reached is reported, and every later connection of the pool must
// reach it too. sslmode=verify-full is the setting for an untrusted network:
// it never steps down, and under the weaker modes an attacker who
// impersonates the server can read a password that caching_sha2_password or
// sha256_password sends during full authentication.
//
// The connection string is this driver's own: nothing in it reaches
// go-sql-driver/mysql, whose own DSN is never parsed from a caller's input.
//
//dsn:generate scheme=mysql,mariadb
type Config struct {
	// Host is host, host:port or the absolute path of the server's unix
	// socket. The port defaults to 3306.
	Host string `dsn:"@host"`

	// User is the account the store connects as. It is required: nothing
	// is read from the environment to supply it.
	User string `dsn:"@user"`

	// Password is the account's password.
	Password string `dsn:"@password,secret"`

	// Database is the database the table lives in, and qualifies every
	// statement. It is required, and follows MySQL's rule for a database
	// name, not the table's pattern: 1 to 64 characters, so a hyphen, a
	// leading digit or a non-ASCII letter is accepted; a backtick, a control
	// character and a trailing space are not.
	Database string `dsn:"@path"`

	// Table names the table the store's keys live in. Empty selects
	// DefaultTable.
	Table string `dsn:"table"`

	// Flavour is the server the connection string's scheme names, mysql or
	// mariadb; empty, as a Config written in code may leave it, accepts
	// either. Open refuses a server whose identification contradicts it.
	Flavour string `dsn:"-"`

	// SSLMode is libpq's sslmode, which this driver takes too: prefer, the
	// default, tries verified TLS, then unverified TLS, then plaintext only
	// when the server offers no TLS; require demands TLS and reports whether
	// it verified; verify-ca demands a certificate chain to a trusted root;
	// verify-full demands that and the host name, and never steps down;
	// disable connects in plaintext. libpq's allow is refused. The
	// connection string also takes go-sql-driver's tls=true, false,
	// skip-verify and preferred, read as verify-full, disable, require and
	// prefer.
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

	// PreparedStatements is the size of the prepared hot set, the
	// statements prepared once per connection and reused, the point
	// operations first; the rest are prepared for each use. A store that
	// probes the server (ProbeServer) sizes the set at Open to the server's
	// room then, max_prepared_stmt_count less Prepared_stmt_count, shared
	// among the pool's connections, each keeping room for the one statement
	// it prepares for a run outside the set, so that the store, with every
	// connection open and every statement prepared, fits the room it saw.
	// The room is read, not reserved, and a connection prepares a statement
	// when it first runs it: stores that open before the ones already open
	// have prepared what they will, replicas started together among them,
	// each see the same room, and together can keep more than the server
	// allows. A server out of room refuses a preparation, and the statement
	// fails that once, definitely, with ErrCapacity, and is prepared again
	// later. Zero selects DefaultPreparedStatements.
	PreparedStatements int `dsn:"prepared"`

	// ProbeServer reads the server's durability settings and limits at Open.
	// Nil probes for Open and does not for New over a borrowed pool.
	ProbeServer *bool `dsn:"probe"`

	// HealthCheckTimeout bounds Open's one check. Zero selects
	// DefaultHealthCheckTimeout.
	HealthCheckTimeout time.Duration `dsn:"healthtimeout"`

	// MaxValueBytes is the largest value accepted, enforced before any input
	// or output. Zero selects DefaultMaxValueBytes; it may be at most a
	// gigabyte. A store that probes the server (ProbeServer) lowers it, and
	// what the descriptor publishes, to the server's max_allowed_packet, the
	// most the server takes for one value: a larger one is refused before
	// anything is sent. One that does not probe keeps it as configured, and
	// the server refuses a value past its packet with an error that a write
	// outside a transaction reports as ambiguous.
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

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// Logger receives lifecycle events: opening, the transport reached and
	// every step down, what the probe found, and closing. It never receives
	// a key, a value or a credential.
	Logger *slog.Logger `dsn:"-"`

	// Clock is a test hook that offsets the server's clock, in which
	// expiries are judged. It must run in real time, as
	// sqlkvtest.RunningClock does; nil in production.
	Clock clock.Clock `dsn:"-"`
}

// Validate reports a configuration that cannot be used, before any input or
// output. Every refusal is ErrInvalidArgument and names the field, never its
// value.
func (c Config) Validate() error {
	switch {
	case c.Host == "":
		return invalidConfig("Host", "is required")
	case c.User == "":
		return invalidConfig("User", "is required; nothing is read from the environment to supply it")
	case c.Database == "":
		return invalidConfig("Database", "is required; it qualifies every statement")
	case c.Flavour != "" && c.Flavour != FlavourMySQL && c.Flavour != FlavourMariaDB:
		return invalidConfig("Flavour", "is neither mysql nor mariadb")
	}
	if err := validHost(c.Host); err != nil {
		return err
	}
	if err := (sqlkv.Names{Table: c.tableOrDefault()}).ValidateFor(sqlkv.QuoteBacktick); err != nil {
		return invalidConfig("Table", "must match ^[A-Za-z_][A-Za-z0-9_]{0,46}$")
	}
	if err := (sqlkv.Names{Schema: c.Database, Table: c.tableOrDefault()}).ValidateFor(sqlkv.QuoteBacktick); err != nil {
		return invalidConfig("Database", "must be a MySQL database name of 1 to 64 characters, "+
			"with no backtick, control character or trailing space")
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
	case c.ConnMaxLifetime < 0, c.ConnMaxIdleTime < 0:
		return invalidConfig("ConnMaxLifetime or ConnMaxIdleTime", "is negative")
	case c.PreparedStatements < 0:
		return invalidConfig("PreparedStatements", "is negative")
	case c.HealthCheckTimeout < 0:
		return invalidConfig("HealthCheckTimeout", "is negative")
	case c.MaxValueBytes < 0 || c.MaxValueBytes > maxValueLimit:
		return invalidConfig("MaxValueBytes", "is negative or more than a gigabyte, max_allowed_packet's ceiling")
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

// invalidConfig is a refusal of a field.
func invalidConfig(field, reason string) error {
	return driverutil.InvalidConfig(driverName, field, reason)
}

// validHost checks a host, host:port or socket path.
func validHost(host string) error {
	if strings.HasPrefix(host, "/") {
		// A socket path is slash-separated on every system, so it is judged
		// as one: filepath.IsAbs said no to every "/..." path on Windows,
		// which made the same Config valid on Linux and invalid there, and
		// on Linux it said yes to every path this branch reaches.
		if strings.ContainsAny(host, "?#") {
			return invalidConfig("Host", "names a unix socket that is not a clean absolute path")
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
	if h == "" || strings.ContainsAny(h, " /?#@,()") {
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
	if c.PreparedStatements == 0 {
		c.PreparedStatements = DefaultPreparedStatements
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
// which is what section 6 requires of a remote driver and what a program
// logs at startup. What decides a secret is the struct tag the connection
// string's parser is generated from.
func (c Config) String() string { return driverutil.Render(c) }

// GoString renders the same text for %#v.
func (c Config) GoString() string { return driverutil.Render(c) }

// LogValue renders the same text for log/slog, so that a JSON handler does
// not marshal the struct and its password.
func (c Config) LogValue() slog.Value { return slog.StringValue(driverutil.Render(c)) }

// Format renders the same text under every verb a printer has, for the
// reason driver/etcd's Config gives: every verb a Stringer does not answer
// would otherwise print the struct, password and all.
func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json, which would otherwise
// write the password field.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }
