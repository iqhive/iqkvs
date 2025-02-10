package mysql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"net"
	"strconv"
	"strings"
	"sync"
)

// maxKeyBytes is the longest key: the k column is VARBINARY(3072), InnoDB's
// longest index prefix under ROW_FORMAT=DYNAMIC.
const maxKeyBytes = 3072

// DDL returns the statements that provision a store's tables in
// Config.Database, in the order they run. Open never runs them: an
// administrator does, once, with a role that may create tables, and the
// store's own role needs only SELECT, INSERT, UPDATE and DELETE on the data
// table and SELECT on the meta table. Every statement is idempotent.
//
// It is pure: it reads only Config.Database and Config.Table.
func DDL(cfg Config) ([]string, error) {
	table := cfg.tableOrDefault()
	if err := (sqlkv.Names{Schema: cfg.Database, Table: table}).ValidateFor(sqlkv.QuoteBacktick); err != nil || cfg.Database == "" {
		return nil, invalidConfig("Database or Table", "is not a name this driver renders")
	}
	q := func(s string) string { return "`" + cfg.Database + "`.`" + s + "`" }
	return []string{
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (k VARBINARY(%d) NOT NULL, v LONGBLOB NOT NULL, "+
			"life BIGINT NOT NULL, ver BIGINT NOT NULL, exp BIGINT NULL, PRIMARY KEY (k), KEY `%s_exp` (exp)) "+
			"ENGINE=InnoDB ROW_FORMAT=DYNAMIC", q(table), maxKeyBytes, table),
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id TINYINT NOT NULL PRIMARY KEY, schema_version INT NOT NULL, "+
			"store_id BINARY(16) NOT NULL, layout VARCHAR(32) NOT NULL) ENGINE=InnoDB", q(table+"_meta")),
		fmt.Sprintf("INSERT IGNORE INTO %s (id, schema_version, store_id, layout) "+
			"VALUES (1, 1, RANDOM_BYTES(16), 'row-per-key')", q(table+"_meta")),
	}, nil
}

// Open connects to the server Config names, in the best transport its
// sslmode allows, and returns a store over Config.Table, which DDL
// provisioned. It owns the pool it opens and Close closes it.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if ctx == nil {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, errors.New("mysql: the context is nil"))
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
	conn, err := gomysql.NewConnector(clientConfig(c, sqlkv.FloorTLS(base, address(c.Host), t)))
	if err != nil {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, err)
	}
	db := sql.OpenDB(floorConnector{Connector: conn, floor: t})
	db.SetMaxOpenConns(c.MaxConns)
	db.SetMaxIdleConns(c.MaxIdle)
	db.SetConnMaxLifetime(c.ConnMaxLifetime)
	db.SetConnMaxIdleTime(c.ConnMaxIdleTime)
	s, err := build(ctx, db, c, t, true)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// New returns a store over a pool the caller made, which it borrows: Close
// closes what the store prepared on it and leaves the pool open. The pool's
// transport, its session settings and its clientFoundRows are the caller's;
// the store's semantics depend on none of them, but a pool whose session
// time zone is not UTC can serve a key for an hour past its deadline in the
// hour a daylight-saving change repeats, and a pool whose client is told a
// max_allowed_packet larger than the server's (go-sql-driver's default of
// 64 MiB against MariaDB's 16 MiB) sends a value near MaxValueBytes in one
// packet the server refuses: leave its maxAllowedPacket at 0, as Open does,
// so that go-sql-driver reads the server's and sends such a value in pieces,
// or set MaxValueBytes below the server's.
func New(ctx context.Context, db *sql.DB, cfg Config) (*Store, error) {
	if ctx == nil {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, errors.New("mysql: the context is nil"))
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
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return build(ctx, db, cfg.normalise(), sqlkv.Transport{Mode: sqlkv.TransportBorrowed}, false)
}

// floorConnector is the pool's connector at the transport Open reached. A
// connection whose server no longer offers TLS fails with go-sql-driver's
// ErrNoTLS rather than step down to plaintext, and floorConnector reports it
// as the floor's refusal, a TransportError naming the floor, as the floor
// verifier reports a certificate that no longer verifies: an authentication
// failure, never retried, whose text says why.
type floorConnector struct {
	driver.Connector
	floor sqlkv.Transport
}

// Connect dials a connection at the floor.
func (c floorConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil && errors.Is(err, gomysql.ErrNoTLS) {
		return nil, &sqlkv.TransportError{
			SSLMode: c.floor.SSLMode, Floor: c.floor.Mode, Reason: "the server offers no TLS", Err: err,
			Hint: "a pool never steps down after Open; turn TLS on at the server again, or reopen the store to " +
				"negotiate again",
		}
	}
	return conn, err
}

// address is host with MySQL's port when it names none.
func address(host string) string {
	if strings.HasPrefix(host, "/") {
		return host
	}
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"), strconv.Itoa(DefaultPort))
}

// clientConfig is go-sql-driver's configuration for one dial. tlsCfg nil is
// plaintext. clientFoundRows is left off and interpolateParams off, so that
// every statement with arguments is prepared; the session runs in UTC at
// READ COMMITTED with strict SQL mode, so a key or value too long is an
// error rather than truncated.
func clientConfig(c Config, tlsCfg *tls.Config) *gomysql.Config {
	mc := gomysql.NewConfig()
	mc.User, mc.Passwd, mc.DBName = c.User, c.Password, c.Database
	switch {
	case strings.HasPrefix(c.Host, "/"):
		mc.Net, mc.Addr = "unix", c.Host
	default:
		mc.Net, mc.Addr = "tcp", address(c.Host)
	}
	mc.TLS = tlsCfg
	mc.AllowFallbackToPlaintext = false
	// Over plaintext go-sql-driver fetches the server's RSA key for
	// caching_sha2_password's full authentication, unauthenticated; the
	// package documentation says what that exposes and that verify-full
	// prevents it.
	mc.InterpolateParams = false
	mc.ClientFoundRows = false
	mc.MaxAllowedPacket = 0
	mc.Params = map[string]string{
		"time_zone":             "'+00:00'",
		"transaction_isolation": "'READ-COMMITTED'",
		"sql_mode":              "'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION'",
	}
	return mc
}

// negotiate runs the transport ladder with one dial: TLS with the library's
// verification off and the core's verifier recording what verified, or, when
// the server offers no TLS and the sslmode allows it, plaintext.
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
	err := dialOnce(ctx, clientConfig(c, cfg))
	mu.Lock()
	defer mu.Unlock()
	switch {
	case err == nil:
		t, _, derr := sqlkv.Decide(mode, sqlkv.OutcomeTLS, verified, reason)
		return t, derr
	case recorded && !verified && mode.Verifies():
		_, _, derr := sqlkv.Decide(mode, sqlkv.OutcomeTLS, false, reason)
		return sqlkv.Transport{}, openError(ctx, derr)
	case errors.Is(err, gomysql.ErrNoTLS):
		t, retry, derr := sqlkv.Decide(mode, sqlkv.OutcomeNoTLSOffered, false, "")
		if derr != nil {
			return sqlkv.Transport{}, openError(ctx, derr)
		}
		if retry {
			if err := dialOnce(ctx, clientConfig(c, nil)); err != nil {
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

// dialOnce opens and closes one connection.
func dialOnce(ctx context.Context, mc *gomysql.Config) error {
	conn, err := gomysql.NewConnector(mc)
	if err != nil {
		return err
	}
	c, err := conn.Connect(ctx)
	if err != nil {
		return err
	}
	return c.Close()
}

// build is Open and New after the pool exists: it identifies the server,
// reads the meta row, and makes the store.
func build(ctx context.Context, db *sql.DB, c Config, t sqlkv.Transport, owned bool) (*Store, error) {
	fl, version, err := identify(ctx, db)
	if err != nil {
		return nil, err
	}
	if c.Flavour != "" && c.Flavour != fl.String() {
		return nil, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: mysql: the connection string names %s and the server is %s", iqkvs.ErrInvalidArgument, c.Flavour, fl))
	}
	dur, probed, err := probeDurability(ctx, db, c)
	if err != nil {
		return nil, err
	}
	_, ours := db.Driver().(*gomysql.MySQLDriver)
	if !ours {
		_, ours = db.Driver().(gomysql.MySQLDriver)
	}
	hot, hotSize, err := sizeHot(ctx, db, c, probed)
	if err != nil {
		return nil, err
	}
	if probed {
		if c.MaxValueBytes, err = valueLimit(ctx, db, c.MaxValueBytes); err != nil {
			return nil, err
		}
	}
	sp := spec(c, fl)
	if owned {
		// Open's sessions are READ COMMITTED already (the pool's
		// transaction_isolation), so a sweep runs as one autocommit
		// statement there; a borrowed session's isolation is the caller's,
		// and its sweep opens a READ COMMITTED transaction of its own.
		sp.TTL.Sweep = sqlkv.SweepOrderLimitSession
	}
	x, err := sqlkv.NewSQLDB(sqlkv.SQLDBOptions{
		DB: db, Owned: owned, ReplaySafe: ours, Arrays: sqlkv.ArrayNone, Lends: ours,
		Prepare:        func(r *sqlkv.Rendered) bool { return hot[r.ID] },
		PrepareRefused: prepareRefused,
		TextPrepares:   true,
	})
	if err != nil {
		return nil, err
	}
	meta, err := sqlkv.ReadMeta(ctx, sp, x)
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	tag, err := checkMeta(meta, c.Table)
	if err != nil {
		_ = x.Close()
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
			ConsistentScan:        db.Stats().MaxOpenConnections == 0 || db.Stats().MaxOpenConnections >= 2,
			ConsistentScanTimeout: c.ConsistentScanTimeout,
		},
	})
	if err != nil {
		_ = x.Close()
		return nil, err
	}
	s := &Store{
		core: core, db: db, cfg: driverutil.KeepConfig(c), transport: t, flavour: fl, version: version, owned: owned,
		durability: dur, probed: probed, hotSize: hotSize,
	}
	s.desc = s.descriptor()
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
	if c.Logger != nil {
		level := "info"
		if t.SteppedDown() {
			level = "warn"
		}
		args := []any{"driver", driverName, "transport", t.Mode.String(), "sslmode", t.SSLMode.String(), "reason", t.Reason}
		switch level {
		case "warn":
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

// probeDurability reads what the descriptor's durability rests on, unless
// the configuration turns probing off, for a borrowed pool too: Fsynced when
// the redo log is flushed at every commit and the binary log is off or
// synced at every commit, OSBuffered otherwise. Unprobed, the descriptor
// states the servers' default, Fsynced. A binary log in STATEMENT format is
// refused, because the deadline expressions are not safe to replay by
// statement.
func probeDurability(ctx context.Context, db *sql.DB, c Config) (iqkvs.Durability, bool, error) {
	if driverutil.ProbeServerMode(c.ProbeServer) == driverutil.ProbeOff {
		return iqkvs.Fsynced, false, nil
	}
	var (
		flush, logBin, syncBinlog int64
		format                    string
	)
	err := db.QueryRowContext(ctx, "SELECT @@innodb_flush_log_at_trx_commit, @@log_bin, @@sync_binlog, @@binlog_format").
		Scan(&flush, &logBin, &syncBinlog, &format)
	if err != nil {
		return 0, false, openError(ctx, err)
	}
	if logBin != 0 && strings.EqualFold(format, "STATEMENT") {
		return 0, false, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: mysql: the server logs by statement (binlog_format=STATEMENT); use ROW", iqkvs.ErrInvalidArgument))
	}
	if flush == 1 && (logBin == 0 || syncBinlog == 1) {
		return iqkvs.Fsynced, true, nil
	}
	return iqkvs.OSBuffered, true, nil
}

// valueLimit is the most a value may be on the server: the configured limit,
// or the server's max_allowed_packet where that is smaller. go-sql-driver
// sends a value larger than its packet as long data, in pieces, and the
// server refuses a parameter whose pieces come to more than
// max_allowed_packet (1105) only after the statement was sent, which a write
// outside a transaction would report as ambiguous; a value of the packet
// itself is taken.
func valueLimit(ctx context.Context, db *sql.DB, configured int64) (int64, error) {
	var packet int64
	if err := db.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&packet); err != nil {
		return 0, openError(ctx, err)
	}
	if packet > 0 && packet < configured {
		return packet, nil
	}
	return configured, nil
}

// sizeHot chooses the store's hot set. Probing, it sizes the set to the
// server's room for prepared statements, every session's together, as the
// server reports it now, shared among the pool's connections: each
// connection keeps at most room / pool prepared, the hot set and the one
// statement it prepares for a run outside the set, so that this store, with
// every connection open and every statement prepared, fits the room it saw.
// The room is not reserved. A connection prepares a statement when it first
// runs it, so a store opened before an earlier one has prepared what it will
// sees room that one will take, and stores opened together can keep more
// than max_prepared_stmt_count; the server's refusal (1461) is then a
// definite ErrCapacity. A pool with no bound, or a store that does not
// probe, keeps the configured set.
func sizeHot(ctx context.Context, db *sql.DB, c Config, probed bool) (map[sqlkv.StmtID]bool, int64, error) {
	pool := int64(db.Stats().MaxOpenConnections)
	if !probed || pool <= 0 {
		hot, size := chooseHot(c.PreparedStatements, -1)
		return hot, size, nil
	}
	room, err := preparedRoom(ctx, db)
	if err != nil {
		return nil, 0, err
	}
	hot, size := chooseHot(c.PreparedStatements, max(room, 0)/pool)
	if full, fullSize := chooseHot(c.PreparedStatements, -1); len(hot) < len(full) && c.Logger != nil {
		c.Logger.Warn("sized the prepared hot set to the server's room for prepared statements",
			"driver", driverName, "room", room, "connections", pool, "prepared", size, "configured", fullSize)
	}
	return hot, size, nil
}

// hotOrder is the order the hot set is filled in: the point operations
// first, then the batches, the conditional writes, the scans and the
// expiry's own.
func hotOrder() []sqlkv.StmtID {
	return []sqlkv.StmtID{
		sqlkv.StmtGet, sqlkv.StmtSet, sqlkv.StmtDelete, sqlkv.StmtSetTTL, sqlkv.StmtExists,
		sqlkv.StmtGetVersioned, sqlkv.StmtCompareAndSwap, sqlkv.StmtIncrementInsertID, sqlkv.StmtGetManyRows,
		sqlkv.StmtSetManyRows, sqlkv.StmtDeleteManyRows, sqlkv.StmtInsert, sqlkv.StmtReplace, sqlkv.StmtScanFwd,
		sqlkv.StmtKeysFwd, sqlkv.StmtCompareAndDelete, sqlkv.StmtTouch, sqlkv.StmtSweep, sqlkv.StmtExpiration,
		sqlkv.StmtPersist, sqlkv.StmtDeleteLapsed, sqlkv.StmtScanRev, sqlkv.StmtKeysRev, sqlkv.StmtScanFwdOpen,
		sqlkv.StmtLen, sqlkv.StmtRowForUpdate, sqlkv.StmtRowRewrite,
	}
}

// chooseHot returns the hot set, the statements prepared once on each
// connection and kept: the first n of hotOrder, less any that would take a
// connection past perConn prepared statements, counting a row-group
// statement once per row bucket and keeping room for the one statement each
// connection prepares for a run outside the set. A negative perConn is no
// bound. size is how many statements the set keeps prepared on one
// connection.
func chooseHot(n int, perConn int64) (hot map[sqlkv.StmtID]bool, size int64) {
	groups := map[sqlkv.StmtID]bool{}
	for _, e := range sqlkv.Catalog() {
		groups[e.ID] = e.RowGroup
	}
	hot = map[sqlkv.StmtID]bool{}
	order := hotOrder()
	for _, id := range order[:min(n, len(order))] {
		cost := int64(1)
		if groups[id] {
			cost = int64(len(rowBuckets()))
		}
		if perConn >= 0 && size+cost > perConn-1 {
			continue
		}
		hot[id] = true
		size += cost
	}
	return hot, size
}

// preparedRoomKey carries, from this package's tests, the room a store's
// hot set is sized against in place of the server's: a test on a shared
// server cannot take the server's room away from everyone else to see a
// store fit what is left.
type preparedRoomKey struct{}

// preparedRoom reads the server's room for prepared statements, every
// session's together: max_prepared_stmt_count less Prepared_stmt_count.
func preparedRoom(ctx context.Context, db *sql.DB) (int64, error) {
	if room, ok := ctx.Value(preparedRoomKey{}).(int64); ok {
		return room, nil
	}
	var limit int64
	if err := db.QueryRowContext(ctx, "SELECT @@global.max_prepared_stmt_count").Scan(&limit); err != nil {
		return 0, openError(ctx, err)
	}
	var (
		name string
		used int64
	)
	if err := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'").Scan(&name, &used); err != nil {
		return 0, openError(ctx, err)
	}
	return limit - used, nil
}

// identify reads the server's flavour and version, and refuses a server
// outside the window this driver is tested against.
func identify(ctx context.Context, db *sql.DB) (flavour, string, error) {
	var version string
	if err := db.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version); err != nil {
		return 0, "", openError(ctx, err)
	}
	fl := flavourMySQL
	if strings.Contains(strings.ToLower(version), "mariadb") {
		fl = flavourMariaDB
	}
	major, minor := versionOf(version)
	ok := false
	switch fl {
	case flavourMySQL:
		ok = (major == 8 && minor >= 4) || major == 9
	case flavourMariaDB:
		ok = (major == 11 && minor >= 8) || major == 12
	}
	if !ok {
		return 0, "", driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: mysql: the server reports version %q; this driver runs on MySQL 8.4 and 9 and MariaDB 11.4 and 11.6",
			iqkvs.ErrInvalidArgument, version))
	}
	return fl, version, nil
}

// versionOf reads the major and minor version from VERSION()'s text.
func versionOf(v string) (major, minor int) {
	parts := strings.SplitN(v, ".", 3)
	if len(parts) < 2 {
		return 0, 0
	}
	major, _ = strconv.Atoi(parts[0])
	minor, _ = strconv.Atoi(strings.TrimLeftFunc(parts[1], func(r rune) bool { return r < '0' || r > '9' }))
	return major, minor
}

// checkMeta holds the meta row to the layout this driver reads.
func checkMeta(m sqlkv.Meta, table string) (sqlkv.StoreTag, error) {
	switch {
	case m.SchemaVersion != 1:
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: mysql: %s_meta says schema_version %d, and this driver reads 1", iqkvs.ErrInvalidArgument, table, m.SchemaVersion))
	case m.Layout != "row-per-key":
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, fmt.Errorf(
			"%w: mysql: %s_meta names a layout other than row-per-key", iqkvs.ErrInvalidArgument, table))
	}
	tag, err := sqlkv.TagOf(m.StoreID)
	if err != nil {
		return sqlkv.StoreTag{}, driverutil.Invalid(iqkvs.OpOpen, driverName, err)
	}
	return tag, nil
}

// spec is this engine's description for the core.
func spec(c Config, fl flavour) sqlkv.Spec {
	sp := sqlkv.Spec{
		Engine:     sqlkv.EngineMySQL,
		Driver:     driverName,
		BindStyle:  sqlkv.BindQuestionPositional,
		Quote:      sqlkv.QuoteBacktick,
		RowBuckets: rowBuckets(),
		Names:      sqlkv.Names{Schema: c.Database, Table: c.Table},
		Write:      sqlkv.WriteAutocommit,
		Clock:      sqlkv.ClockServerOffset,
		Arrays:     sqlkv.ArrayNone,
		ReplaySafe: true,
		Classify:   classify,
		Code:       code,
		SQL:        statements(fl),
		Limits:     iqkvs.Limits{MaxKeyBytes: maxKeyBytes, MaxValueBytes: int(c.MaxValueBytes)},
	}
	strategies(&sp)
	return sp
}

// openError is an engine failure while opening, classified as every
// operation's is.
func openError(ctx context.Context, err error) error {
	sp := sqlkv.Spec{Engine: sqlkv.EngineMySQL, Driver: driverName, Write: sqlkv.WriteAutocommit, Classify: classify, Code: code}
	return sqlkv.OpenError(ctx, &sp, err)
}

// TransportMode is the transport a store's connections reached.
type TransportMode string

// The transport modes.
const (
	// TransportTLSVerified is TLS whose certificate chain verified, and its
	// host name unless SSLMode is verify-ca.
	TransportTLSVerified TransportMode = "tls-verified"
	// TransportTLSUnverified is TLS whose certificate could not be
	// verified: encrypted, not authenticated, so an active attacker on the
	// network can impersonate the server.
	TransportTLSUnverified TransportMode = "tls-unverified"
	// TransportPlaintext is no TLS: under sslmode=prefer because the server
	// offers none, or under sslmode=disable.
	TransportPlaintext TransportMode = "plaintext"
	// TransportBorrowed is a pool the caller made and lent to New: its
	// transport is the caller's, and the driver dialled nothing.
	TransportBorrowed TransportMode = "borrowed"
)

// Transport is what a store's connections reached at Open, under which
// sslmode and why: the mode reached is the floor every later connection of
// the pool must reach too, or fail. The descriptor carries the same in a
// Note, and a Logger receives a warning for every step down.
type Transport struct {
	// Mode is the transport reached.
	Mode TransportMode
	// SSLMode is the sslmode it was reached under.
	SSLMode string
	// Reason says what verified, why verification failed, or why the
	// connection is plaintext. It holds no credential.
	Reason string
}

// transportOf is the core's transport as this driver exports it.
func transportOf(t sqlkv.Transport) Transport {
	out := Transport{SSLMode: t.SSLMode.String(), Reason: t.Reason}
	switch t.Mode {
	case sqlkv.TransportTLSVerified:
		out.Mode = TransportTLSVerified
	case sqlkv.TransportTLSUnverified:
		out.Mode = TransportTLSUnverified
	case sqlkv.TransportPlaintext:
		out.Mode = TransportPlaintext
	case sqlkv.TransportBorrowed:
		out.Mode = TransportBorrowed
	default:
		out.Mode = ""
	}
	return out
}
