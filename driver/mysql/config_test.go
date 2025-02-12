package mysql_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// secret is a password distinctive enough to search for.
const secret = "s3cr3t-Hunter2-NotPrinted"

func parse(t *testing.T, raw string) (mysql.Config, error) {
	t.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		t.Fatalf("%s does not parse: %v", dsn.Redact(raw), err)
	}
	return mysql.ConfigFromDSN(u)
}

func TestConfigFromDSN(t *testing.T) {
	cfg, err := parse(t, "mysql://kv_app:"+secret+"@db.internal:3307/app?table=kv&pool=4&prepared=6&probe=false&maxvalue=1MiB")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "db.internal:3307" || cfg.User != "kv_app" || cfg.Password != secret || cfg.Database != "app" ||
		cfg.Table != "kv" || cfg.MaxConns != 4 || cfg.PreparedStatements != 6 || cfg.ProbeServer == nil ||
		*cfg.ProbeServer || cfg.MaxValueBytes != 1<<20 || cfg.Flavour != mysql.FlavourMySQL || cfg.SSLMode != "" {
		t.Errorf("read %v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Error(err)
	}
	maria, err := parse(t, "mariadb://u@db/app")
	if err != nil || maria.Flavour != mysql.FlavourMariaDB {
		t.Errorf("mariadb:// read flavour %q: %v", maria.Flavour, err)
	}
	for _, raw := range []string{
		"postgres://u@h/db", "mysql://u@h1,h2/db", "mysql://u@h/db/x", "mysql://u@h/db?unknown=1",
		"mysql://u@h/db?prepared=x", "mysql://u@h/db?interpolateParams=true", "mysql://u@h/db?clientFoundRows=true",
		"mysql://u@h/db?multiStatements=true", "mysql://u@h/db?allowAllFiles=true",
	} {
		if _, err := parse(t, raw); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s was not refused: %v", dsn.Redact(raw), err)
		}
	}
}

// TestTheSchemeConnectsInTheBestModeTheServerAllows is maintainer decision
// M1: with no sslmode a string is prefer, libpq's modes are read as they
// are, and go-sql-driver's tls values are read as the modes they mean.
func TestTheSchemeConnectsInTheBestModeTheServerAllows(t *testing.T) {
	for param, want := range map[string]string{
		"":                    "",
		"sslmode=prefer":      "prefer",
		"sslmode=require":     "require",
		"sslmode=verify-ca":   "verify-ca",
		"sslmode=verify-full": "verify-full",
		"sslmode=disable":     "disable",
		"tls=true":            "verify-full",
		"tls=TRUE":            "verify-full",
		"tls=false":           "disable",
		"tls=skip-verify":     "require",
		"tls=preferred":       "prefer",
	} {
		cfg, err := parse(t, "mysql://u@db.internal/app?"+param)
		if err != nil {
			t.Fatalf("%s: %v", param, err)
		}
		if cfg.SSLMode != want || cfg.TLS.Enabled || cfg.TLS.InsecureSkipVerify {
			t.Errorf("%s: sslmode %q, TLS %+v; want %q and no TLS set", param, cfg.SSLMode, cfg.TLS, want)
		}
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s: %v", param, err)
		}
	}
}

// TestTLSParametersAreRefusedWithWhatToSetInstead: libpq's allow is refused
// naming prefer; sslmode and tls together are ambiguous; a tls value naming
// a configuration registered with go-sql-driver, whose registry is
// process-wide, is refused; and other clients' ssl parameters name the
// Config.TLS field that does their work. No refusal carries the password.
func TestTLSParametersAreRefusedWithWhatToSetInstead(t *testing.T) {
	cases := map[string]string{
		"sslmode=allow":               "sslmode=prefer",
		"sslmode=ALLOW":               "sslmode=prefer",
		"sslmode=on":                  "sslmode",
		"sslmode=prefer&tls=true":     "both sslmode and tls",
		"tls=custom":                  "Config.TLS",
		"tls=":                        "Config.TLS",
		"tls=verify-full":             "registered",
		"sslrootcert=/x.pem":          "Config.TLS.RootCAFile",
		"ssl-ca=/x.pem":               "Config.TLS.RootCAFile",
		"ssl-cert=/c.pem":             "Config.TLS.ClientCertFile",
		"ssl-key=/k.pem":              "Config.TLS.ClientKeyFile",
		"ssl-mode=REQUIRED":           "sslmode",
		"sslnegotiation=direct":       "Config.TLS",
		"tls=true&sslrootcert=/x.pem": "Config.TLS.RootCAFile",
	}
	for param, want := range cases {
		_, err := parse(t, "mysql://u:"+secret+"@h/db?"+param)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want a refusal naming %q", param, err, want)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the refusal carries the password", param)
		}
	}
}

// TestValidateHoldsSSLModeAndTheMaterialToEachOther is M1b, as on
// PostgreSQL.
func TestValidateHoldsSSLModeAndTheMaterialToEachOther(t *testing.T) {
	pem := []byte("-----BEGIN CERTIFICATE-----")
	for _, host := range []string{"db.internal", "10.0.0.5:3306", "[2001:db8::1]:3306", "localhost"} {
		for _, mode := range []string{"", "prefer", "require", "verify-ca", "verify-full", "disable"} {
			if err := (mysql.Config{Host: host, User: "u", Database: "app", SSLMode: mode}).Validate(); err != nil {
				t.Errorf("%s under sslmode %q: %v", host, mode, err)
			}
		}
	}
	refused := map[string]mysql.Config{
		"InsecureSkipVerify":           {Host: "db", User: "u", Database: "app", TLS: driverutil.TLS{InsecureSkipVerify: true}},
		"a root CA beside disable":     {Host: "db", User: "u", Database: "app", SSLMode: "disable", TLS: driverutil.TLS{RootCAPEM: pem}},
		"a server name beside disable": {Host: "db", User: "u", Database: "app", SSLMode: "disable", TLS: driverutil.TLS{ServerName: "db"}},
		"Enabled beside disable":       {Host: "db", User: "u", Database: "app", SSLMode: "disable", TLS: driverutil.TLS{Enabled: true}},
		"require on a socket":          {Host: "/var/run/mysqld/mysqld.sock", User: "u", Database: "app", SSLMode: "require"},
		"verify-full on a socket":      {Host: "/var/run/mysqld/mysqld.sock", User: "u", Database: "app", SSLMode: "verify-full"},
		"allow":                        {Host: "db", User: "u", Database: "app", SSLMode: "allow"},
		"an unknown mode":              {Host: "db", User: "u", Database: "app", SSLMode: "REQUIRED"},
	}
	for name, cfg := range refused {
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := refused["InsecureSkipVerify"].Validate(); err == nil || !strings.Contains(err.Error(), "sslmode=require") {
		t.Errorf("InsecureSkipVerify is not refused naming sslmode=require: %v", err)
	}
	for _, name := range []string{"a root CA beside disable", "a server name beside disable", "Enabled beside disable"} {
		if err := refused[name].Validate(); err == nil || !strings.Contains(err.Error(), "SSLMode is disable") {
			t.Errorf("%s is not refused naming SSLMode disable: %v", name, err)
		}
	}
	if err := (mysql.Config{Host: "/var/run/mysqld/mysqld.sock", User: "u", Database: "app"}).Validate(); err != nil {
		t.Errorf("a socket under prefer: %v", err)
	}
}

func TestValidateRefusesWhatCannotBeUsed(t *testing.T) {
	ok := mysql.Config{Host: "db", User: "u", Database: "app"}
	cases := map[string]func(*mysql.Config){
		"no host":                    func(c *mysql.Config) { c.Host = "" },
		"no user":                    func(c *mysql.Config) { c.User = "" },
		"no database":                func(c *mysql.Config) { c.Database = "" },
		"a database with a backtick": func(c *mysql.Config) { c.Database = "my`app" },
		"a database ending in space": func(c *mysql.Config) { c.Database = "app " },
		"a database of 65 letters":   func(c *mysql.Config) { c.Database = strings.Repeat("d", 65) },
		"a table with a dash":        func(c *mysql.Config) { c.Table = "my-kv" },
		"an unknown flavour":         func(c *mysql.Config) { c.Flavour = "tidb" },
		"a bad port":                 func(c *mysql.Config) { c.Host = "db:0" },
		"a go-sql-driver address":    func(c *mysql.Config) { c.Host = "tcp(db:3306)" },
		"a relative socket":          func(c *mysql.Config) { c.Host = "./sock" },
		"a bad table":                func(c *mysql.Config) { c.Table = "kv;" },
		"negative pool":              func(c *mysql.Config) { c.MaxConns = -1 },
		"idle above the pool":        func(c *mysql.Config) { c.MaxConns, c.MaxIdle = 2, 3 },
		"a negative lifetime":        func(c *mysql.Config) { c.ConnMaxLifetime = -1 },
		"a negative hot set":         func(c *mysql.Config) { c.PreparedStatements = -1 },
		"a negative health bound":    func(c *mysql.Config) { c.HealthCheckTimeout = -1 },
		"a value past a gigabyte":    func(c *mysql.Config) { c.MaxValueBytes = 1<<30 + 1 },
		"a negative scan page":       func(c *mysql.Config) { c.ScanPage = -1 },
		"batch bytes below values":   func(c *mysql.Config) { c.MaxValueBytes, c.MaxBatchBytes = 8<<20, 1<<20 },
		"negative attempts":          func(c *mysql.Config) { c.TxnAttempts = -1 },
		"a negative sweep":           func(c *mysql.Config) { c.SweepBatch = -1 },
	}
	for name, mod := range cases {
		cfg := ok
		mod(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := ok.Validate(); err != nil {
		t.Errorf("a minimal configuration: %v", err)
	}
}

// TestNoRenderingPrintsThePassword feeds a password through the field and
// through a connection string, and holds every way a configuration is
// printed or logged, and every refusal of it, to leaving it out.
func TestNoRenderingPrintsThePassword(t *testing.T) {
	fromField := mysql.Config{Host: "db", User: "u", Database: "app", Password: secret}
	fromDSN, err := parse(t, "mysql://u:"+secret+"@db/app")
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]mysql.Config{"field": fromField, "connection string": fromDSN} {
		var logged strings.Builder
		slog.New(slog.NewJSONHandler(&logged, nil)).Info("config", "cfg", cfg)
		js, _ := json.Marshal(cfg)
		for how, text := range map[string]string{
			"String": cfg.String(), "GoString": cfg.GoString(), "%v": fmt.Sprintf("%v", cfg),
			"%+v": fmt.Sprintf("%+v", cfg), "%#v": fmt.Sprintf("%#v", cfg), "%s": fmt.Sprintf("%s", cfg),
			"%d": fmt.Sprintf("%d", cfg), "pointer %+v": fmt.Sprintf("%+v", &cfg), "slog": logged.String(), "json": string(js),
		} {
			if strings.Contains(text, secret) {
				t.Errorf("%s through %s: %d bytes carry the password", name, how, len(text))
			}
		}
		if !strings.Contains(cfg.String(), driverutil.RedactedText) {
			t.Errorf("%s: String does not show that a password is set", name)
		}
		bad := cfg
		bad.SSLMode, bad.TLS.InsecureSkipVerify, bad.Table = "allow", true, "a;b"
		switch err := bad.Validate(); {
		case err == nil:
			t.Errorf("%s: nothing was refused", name)
		case strings.Contains(err.Error(), secret):
			t.Errorf("%s: a refusal of %d bytes carries the password", name, len(err.Error()))
		}
	}
	for _, raw := range []string{
		"mysql://u:" + secret + "@h/db?unknown=1", "mysql://u:" + secret + "@h/db?sslmode=allow",
		"mysql://u:" + secret + "@h1,h2/db", "mysql://u:" + secret + "@h/db?tls=custom",
		"mariadb://u:" + secret + "@h/db?pool=x",
	} {
		switch _, err := parse(t, raw); {
		case err == nil:
			t.Error("a string that should be refused was accepted")
		case strings.Contains(err.Error(), secret):
			t.Errorf("a refusal of %d bytes carries the password", len(err.Error()))
		}
	}
}

// TestADatabaseIsNamedAsMySQLNamesOne: the database is MySQL's to name, and
// a hosted server may have named it for the caller, so the configuration
// takes what MySQL takes for one rather than the table's pattern, from the
// field and from a connection string's path.
func TestADatabaseIsNamedAsMySQLNamesOne(t *testing.T) {
	for _, db := range []string{"my-app", "1db", "app.v2", "dé_données", strings.Repeat("d", 64)} {
		if err := (mysql.Config{Host: "db", User: "u", Database: db}).Validate(); err != nil {
			t.Errorf("the database %q refused: %v", db, err)
		}
	}
	cfg, err := parse(t, "mysql://app:pw@db/my-app?table=kv")
	if err != nil || cfg.Database != "my-app" || cfg.Table != "kv" {
		t.Fatalf("mysql://app:pw@db/my-app?table=kv: %+v %v", cfg, err)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("mysql://app:pw@db/my-app?table=kv refused: %v", err)
	}
	err = (mysql.Config{Host: "db", User: "u", Database: "my`app"}).Validate()
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "Database") || strings.Contains(err.Error(), "my`app") {
		t.Errorf("a database with a backtick: %v", err)
	}
}

// suiteHooks are the shared suite's hooks for a tracked store: Sweep; Hold,
// a transaction of the test's own on the store's server that rewrites a row
// and holds its lock until it commits; Lock, one that locks, rewrites or
// inserts a row and rolls back; Kill, which kills the store's connections
// waiting for a row lock; Explain; and the counter's fallback count.
func suiteHooks() sqlkvtest.Hooks {
	return sqlkvtest.Hooks{
		CounterFallbacks: func(st iqkvs.Store) int64 { return mysql.CounterFallbacks(st.(*mysql.Store)) },
		Sweep: func(ctx context.Context, st iqkvs.Store, limit int) (int, error) {
			return st.(*mysql.Store).Sweep(ctx, limit)
		},
		Hold: func(tb testing.TB, st iqkvs.Store, key string, value []byte) func() error {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(testutil.CleanupContext(tb), nil)
			if err != nil {
				tb.Fatal(err)
			}
			if _, err := tx.ExecContext(testutil.CleanupContext(tb), "UPDATE `"+table+"` SET v = ?, ver = ver + 1, exp = NULL WHERE k = ?", value, []byte(key)); err != nil {
				_ = tx.Rollback()
				tb.Fatal(err)
			}
			return tx.Commit
		},
		Lock: func(tb testing.TB, st iqkvs.Store, key string, how sqlkvtest.Holder) func() {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(testutil.CleanupContext(tb), nil)
			if err != nil {
				tb.Fatal(err)
			}
			var n int64
			switch how {
			case sqlkvtest.HoldLock, sqlkvtest.HoldKeyShare:
				q := "SELECT k FROM `" + table + "` WHERE k = ? FOR UPDATE"
				if how == sqlkvtest.HoldKeyShare {
					q = "SELECT k FROM `" + table + "` WHERE k = ? LOCK IN SHARE MODE"
				}
				rows, err := tx.QueryContext(testutil.CleanupContext(tb), q, []byte(key))
				if err != nil {
					_ = tx.Rollback()
					tb.Fatal(err)
				}
				for rows.Next() {
					n++
				}
				_ = rows.Close()
			default:
				var q string
				var args []any
				switch how {
				case sqlkvtest.HoldInsert:
					q, args = "INSERT INTO `"+table+"` (k, v, life, ver) VALUES (?, ?, 1, 1)", []any{[]byte(key), []byte("held")}
				case sqlkvtest.HoldDelete:
					q, args = "DELETE FROM `"+table+"` WHERE k = ?", []any{[]byte(key)}
				default:
					q, args = "UPDATE `"+table+"` SET v = ?, ver = ver + 1, exp = NULL WHERE k = ?", []any{[]byte("held"), []byte(key)}
				}
				res, err := tx.ExecContext(testutil.CleanupContext(tb), q, args...)
				if err == nil {
					n, err = res.RowsAffected()
				}
				if err != nil {
					_ = tx.Rollback()
					tb.Fatal(err)
				}
			}
			if n != 1 {
				_ = tx.Rollback()
				tb.Fatalf("holding %q took %d rows", key, n)
			}
			if how == sqlkvtest.HoldDelete {
				return func() {
					if err := tx.Commit(); err != nil {
						tb.Errorf("committing the delete of %q: %v", key, err)
					}
				}
			}
			return func() { _ = tx.Rollback() }
		},
		Kill: func(tb testing.TB, st iqkvs.Store) int {
			tb.Helper()
			db, table := reachOf(tb, st)
			rows, err := db.QueryContext(testutil.CleanupContext(tb), "SELECT id FROM information_schema.processlist "+
				"WHERE id <> CONNECTION_ID() AND command <> 'Sleep' AND info LIKE ?", "%`"+table+"`%")
			if err != nil {
				tb.Fatal(err)
			}
			var ids []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					tb.Fatal(err)
				}
				ids = append(ids, id)
			}
			_ = rows.Close()
			for _, id := range ids {
				if _, err := db.ExecContext(testutil.CleanupContext(tb), "KILL CONNECTION "+strconv.FormatInt(id, 10)); err != nil {
					tb.Fatal(err)
				}
			}
			return len(ids)
		},
		Explain: explain,
	}
}

// explain is the shared suite's Explain hook: MySQL's tabular EXPLAIN of
// every statement the store renders, and of the largest row bucket of each
// row-group statement, planned with sample arguments on the store's own
// table, one line a row, select_type=… table=… type=… key=… extra=…, with
// the spaces inside a value written as underscores. Every server explains
// every statement, its INSERTs included, so a statement it cannot explain
// fails rather than be planned as nothing.
//
// The tabular form is asked for by name, FORMAT=TRADITIONAL, which all four
// servers accept: MySQL 9 explains in TREE form by default (explain_format),
// one column of text with none of the fields the check reads, and a plan
// read in that form would hold every statement to nothing. A result without
// the tabular columns fails rather than be read as an empty plan.
func explain(tb testing.TB, st iqkvs.Store) map[string]string {
	tb.Helper()
	db, _ := reachOf(tb, st)
	out := map[string]string{}
	one := func(name string, r *sqlkv.Rendered) {
		args := sqlkvtest.ExplainArgs(r, func(p sqlkv.Param) any { return sqlkvtest.ExplainSample(p, nil) })
		rows, err := db.QueryContext(testutil.CleanupContext(tb), "EXPLAIN FORMAT=TRADITIONAL "+r.Text, args...)
		if err != nil {
			tb.Fatalf("explaining %s: %v", name, err)
		}
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			tb.Fatal(err)
		}
		for _, need := range []string{"select_type", "table", "type", "key", "extra"} {
			if !slices.ContainsFunc(cols, func(c string) bool { return strings.EqualFold(c, need) }) {
				tb.Fatalf("explaining %s: the plan has no %s column (columns %v), so it is not EXPLAIN's tabular form", name, need, cols)
			}
		}
		var lines []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				tb.Fatal(err)
			}
			field := map[string]string{}
			for i, c := range cols {
				v := "NULL"
				if vals[i].Valid {
					v = strings.ReplaceAll(vals[i].String, " ", "_")
				}
				field[strings.ToLower(c)] = v
			}
			lines = append(lines, fmt.Sprintf("select_type=%s table=%s type=%s key=%s extra=%s",
				field["select_type"], field["table"], field["type"], field["key"], field["extra"]))
		}
		if err := rows.Err(); err != nil {
			tb.Fatal(err)
		}
		out[name] = strings.Join(lines, "\n")
	}
	table := mysql.Statements(st.(*mysql.Store))
	for _, r := range table.All() {
		one(r.Name, r)
		if b := table.Buckets(r.ID); len(b) > 1 {
			last := b[len(b)-1]
			one(r.Name+"@"+strconv.Itoa(last.GroupRows()), last)
		}
	}
	return out
}

// fuzzPassword is the credential the fuzz target writes into every string it
// accepts, so that a rendering that leaks it can be found.
const fuzzPassword = "Fuzz3dPassw0rdNeverPrinted"

// FuzzMySQLConfig holds the connection-string path of this driver to
// refusing what it cannot use with ErrInvalidArgument and never panicking;
// to accepting only an sslmode the ladder knows, reached from sslmode or
// from go-sql-driver's tls but never both, and no other ssl parameter; to
// leaving the TLS material to code and the flavour to the scheme; to
// Validate never panicking on what it produces; and to String, GoString,
// %v, %+v and %#v never printing the password.
func FuzzMySQLConfig(f *testing.F) {
	for _, seed := range []string{
		"mysql://kv_app:secret@db.internal:3306/app?table=kv",
		"mariadb://kv_app@localhost/app?pool=4&maxidle=2&maxlifetime=1h&maxidletime=1m&prepared=8",
		"mysql://u@127.0.0.1/db?probe=false&healthtimeout=2s&maxvalue=1MiB",
		"mysql://u@[::1]:3307/db?scanpage=10&scanpagebytes=1MiB&maxbatchops=5&maxbatchbytes=64MiB",
		"mysql://u@h/db?txnattempts=3&rmwattempts=2&sweepinterval=1m&sweepbatch=10&sweepgrace=1s&name=n",
		"mysql://u@h/db?sslmode=verify-full",
		"mysql://u@h/db?sslmode=allow",
		"mysql://u@h/db?tls=true",
		"mysql://u@h/db?tls=skip-verify",
		"mysql://u@h/db?tls=custom",
		"mysql://u@h/db?tls=true&sslmode=disable",
		"mysql://u@h/db?ssl-ca=/ca.pem",
		"mysql://u@%2Fvar%2Frun%2Fmysqld%2Fmysqld.sock/db?sslmode=require",
		"mysql://u@h1,h2/db",
		"mysql://u@h/db/extra",
		"mysql://u@h:99999/db",
		"mysql://u@h/db?table=a;b",
		"mysql://u@h/my-db",
		"mysql://",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := mysql.ConfigFromDSN(u)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
			}
			return
		}
		if cfg.TLS.InsecureSkipVerify || cfg.TLS.Enabled {
			t.Fatal("a connection string set TLS, which only code sets")
		}
		if cfg.Flavour != mysql.FlavourMySQL && cfg.Flavour != mysql.FlavourMariaDB {
			t.Fatalf("an accepted string's flavour is %q", cfg.Flavour)
		}
		if _, err := sqlkv.ParseSSLMode(cfg.SSLMode); err != nil {
			t.Fatalf("an accepted string's sslmode does not parse: %v", err)
		}
		if again, err := dsn.Parse(raw); err == nil {
			given := again.Query.Unused()
			sslmode, tls := false, false
			for _, name := range given {
				switch {
				case name == "sslmode":
					sslmode = true
				case name == "tls":
					tls = true
				case strings.HasPrefix(name, "ssl"):
					t.Fatalf("an accepted string sets %s", name)
				}
			}
			if sslmode && tls {
				t.Fatal("an accepted string sets both sslmode and tls")
			}
		}
		if err := cfg.Validate(); err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("Validate refused with something other than ErrInvalidArgument: %v", err)
		}
		cfg.Password = fuzzPassword
		for _, rendered := range []string{
			cfg.String(), cfg.GoString(), fmt.Sprintf("%v", cfg), fmt.Sprintf("%+v", cfg), fmt.Sprintf("%#v", cfg),
		} {
			if strings.Contains(rendered, fuzzPassword) {
				t.Fatalf("a rendering of %d bytes carries the password", len(rendered))
			}
		}
	})
}
