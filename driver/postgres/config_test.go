package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"
)

// secret is a password distinctive enough to search for.
const secret = "s3cr3t-Hunter2-NotPrinted"

func parse(t *testing.T, raw string) (postgres.Config, error) {
	t.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		t.Fatalf("%s does not parse: %v", dsn.Redact(raw), err)
	}
	return postgres.ConfigFromDSN(u)
}

// TestTheSchemeConnectsInTheBestModeTheServerAllows is maintainer decision
// M1: with no sslmode a string is prefer, the ladder, and TLS is used for
// every mode but disable.
func TestTheSchemeConnectsInTheBestModeTheServerAllows(t *testing.T) {
	for _, raw := range []string{"postgres://u@db.internal/app", "postgresql://u@db.internal/app"} {
		cfg, err := parse(t, raw)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.SSLMode != "" || cfg.TLS.InsecureSkipVerify {
			t.Errorf("%s: sslmode %q, TLS %+v", raw, cfg.SSLMode, cfg.TLS)
		}
		if err := cfg.Validate(); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}
	for _, mode := range []string{"prefer", "require", "verify-ca", "verify-full", "disable", "VERIFY-FULL"} {
		cfg, err := parse(t, "postgres://u@db.internal/app?sslmode="+mode)
		if err != nil {
			t.Fatalf("sslmode=%s: %v", mode, err)
		}
		if cfg.SSLMode != strings.ToLower(mode) {
			t.Errorf("sslmode=%s read as %q", mode, cfg.SSLMode)
		}
		if err := cfg.Validate(); err != nil {
			t.Errorf("sslmode=%s: %v", mode, err)
		}
	}
}

// TestSSLParametersAreRefusedWithWhatToSetInstead: libpq's allow tries
// plaintext first and is refused naming prefer, and every ssl parameter but
// sslmode names the Config.TLS field that does its work, so a string pasted
// from a provider's console fails with an answer. No refusal carries the
// password the string held.
func TestSSLParametersAreRefusedWithWhatToSetInstead(t *testing.T) {
	cases := map[string]string{
		"sslmode=allow":                    "sslmode=prefer",
		"sslmode=ALLOW":                    "sslmode=prefer",
		"sslmode=on":                       "sslmode",
		"sslrootcert=/x.pem":               "Config.TLS.RootCAFile",
		"sslcert=/c.pem":                   "Config.TLS.ClientCertFile",
		"sslkey=/k.pem":                    "Config.TLS.ClientKeyFile",
		"sslpassword=x":                    "Config.TLS.ClientKeyPEM",
		"ssl_min_protocol_version=TLSv1.2": "Config.TLS.MinVersion",
		"sslnegotiation=direct":            "SSLRequest",
		"sslsni=0":                         "Config.TLS.ServerName",
		"sslcrl=/crl.pem":                  "Config.TLS",
		"SSLRootCert=/x.pem":               "Config.TLS.RootCAFile",
	}
	for param, want := range cases {
		raw := "postgres://u:" + secret + "@h/db?" + param
		_, err := parse(t, raw)
		if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want a refusal naming %q", param, err, want)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the refusal carries the password", param)
		}
	}
}

func TestConfigFromDSN(t *testing.T) {
	cfg, err := parse(t, "postgres://kv_app:"+secret+"@db.internal:6432/app?schema=App&table=kv&pool=4&execmode=exec&probe=false&appname=svc")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "db.internal:6432" || cfg.User != "kv_app" || cfg.Password != secret || cfg.Database != "app" ||
		cfg.Schema != "App" || cfg.Table != "kv" || cfg.MaxConns != 4 || cfg.ExecMode != "exec" ||
		cfg.ProbeServer == nil || *cfg.ProbeServer || cfg.ApplicationName != "svc" {
		t.Errorf("read %v", cfg)
	}
	for _, raw := range []string{
		"redis://u@h/db", "postgres://u@h1,h2/db", "postgres://u@h/db/x", "postgres://u@h/db?unknown=1",
		"postgres://u@h/db?execmode=simple_protocol",
	} {
		if _, err := parse(t, raw); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s was not refused: %v", dsn.Redact(raw), err)
		}
	}
}

// TestValidateHoldsSSLModeAndTheMaterialToEachOther is M1b: the material is
// Config.TLS and the switch is SSLMode, so the opt-out of verification is
// refused in favour of sslmode=require, material beside disable is a
// contradiction, and a unix socket, which carries no TLS, cannot meet a mode
// that demands it. Every host may be reached in every mode the server
// allows: the loopback rule of the earlier draft is gone.
func TestValidateHoldsSSLModeAndTheMaterialToEachOther(t *testing.T) {
	pem := []byte("-----BEGIN CERTIFICATE-----")
	for _, host := range []string{"db.internal", "10.0.0.5:5432", "[2001:db8::1]:5432", "localhost"} {
		for _, mode := range []string{"", "prefer", "require", "verify-ca", "verify-full", "disable"} {
			if err := (postgres.Config{Host: host, User: "u", SSLMode: mode}).Validate(); err != nil {
				t.Errorf("%s under sslmode %q: %v", host, mode, err)
			}
		}
	}
	refused := map[string]postgres.Config{
		"InsecureSkipVerify":           {Host: "db", User: "u", TLS: driverutil.TLS{InsecureSkipVerify: true}},
		"InsecureSkipVerify, require":  {Host: "db", User: "u", SSLMode: "require", TLS: driverutil.TLS{Enabled: true, InsecureSkipVerify: true}},
		"a root CA beside disable":     {Host: "db", User: "u", SSLMode: "disable", TLS: driverutil.TLS{RootCAPEM: pem}},
		"a server name beside disable": {Host: "db", User: "u", SSLMode: "disable", TLS: driverutil.TLS{ServerName: "db"}},
		"Enabled beside disable":       {Host: "db", User: "u", SSLMode: "disable", TLS: driverutil.TLS{Enabled: true}},
		"require on a socket":          {Host: "/var/run/postgresql", User: "u", SSLMode: "require"},
		"verify-ca on a socket":        {Host: "/var/run/postgresql", User: "u", SSLMode: "verify-ca"},
		"verify-full on a socket":      {Host: "/var/run/postgresql", User: "u", SSLMode: "verify-full"},
		"allow":                        {Host: "db", User: "u", SSLMode: "allow"},
		"an unknown mode":              {Host: "db", User: "u", SSLMode: "verify_full"},
		"two root CAs":                 {Host: "db", User: "u", TLS: driverutil.TLS{RootCAFile: "/ca.pem", RootCAPEM: pem}},
		"a certificate with no key":    {Host: "db", User: "u", TLS: driverutil.TLS{ClientCertPEM: pem}},
	}
	for name, cfg := range refused {
		err := cfg.Validate()
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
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
	if err := refused["allow"].Validate(); err == nil || !strings.Contains(err.Error(), "prefer") {
		t.Errorf("allow is not refused naming prefer: %v", err)
	}
	for _, mode := range []string{"", "prefer", "disable"} {
		if err := (postgres.Config{Host: "/var/run/postgresql", User: "u", SSLMode: mode}).Validate(); err != nil {
			t.Errorf("a socket under sslmode %q: %v", mode, err)
		}
	}
	// Material makes a private authority verify; Enabled need not be set.
	if err := (postgres.Config{Host: "db", User: "u", SSLMode: "verify-full", TLS: driverutil.TLS{RootCAFile: "/ca.pem", ServerName: "db"}}).Validate(); err != nil {
		t.Errorf("verify-full with a root CA: %v", err)
	}
}

func TestValidateRefusesWhatCannotBeUsed(t *testing.T) {
	ok := postgres.Config{Host: "localhost", User: "u"}
	cases := map[string]func(*postgres.Config){
		"no host":                  func(c *postgres.Config) { c.Host = "" },
		"no user":                  func(c *postgres.Config) { c.User = "" },
		"a bad port":               func(c *postgres.Config) { c.Host = "localhost:0" },
		"a port past the range":    func(c *postgres.Config) { c.Host = "localhost:65536" },
		"a host with a path":       func(c *postgres.Config) { c.Host = "local/host" },
		"a relative socket":        func(c *postgres.Config) { c.Host = "./sock" },
		"a bad table":              func(c *postgres.Config) { c.Table = "kv;" },
		"a bad schema":             func(c *postgres.Config) { c.Schema = "a b" },
		"a long table":             func(c *postgres.Config) { c.Table = strings.Repeat("t", 48) },
		"negative pool":            func(c *postgres.Config) { c.MaxConns = -1 },
		"idle above the pool":      func(c *postgres.Config) { c.MaxConns, c.MaxIdle = 2, 3 },
		"a negative lifetime":      func(c *postgres.Config) { c.ConnMaxLifetime = -1 },
		"an unknown exec mode":     func(c *postgres.Config) { c.ExecMode = "simple_protocol" },
		"a negative health bound":  func(c *postgres.Config) { c.HealthCheckTimeout = -1 },
		"a value past a gigabyte":  func(c *postgres.Config) { c.MaxValueBytes = 1<<30 + 1 },
		"a negative scan page":     func(c *postgres.Config) { c.ScanPage = -1 },
		"batch bytes below values": func(c *postgres.Config) { c.MaxValueBytes, c.MaxBatchBytes = 8<<20, 1<<20 },
		"negative attempts":        func(c *postgres.Config) { c.RMWAttempts = -1 },
		"a negative sweep":         func(c *postgres.Config) { c.SweepGrace = -1 },
		"material under disable":   func(c *postgres.Config) { c.SSLMode, c.TLS.ServerName = "disable", "db" },
	}
	for name, mod := range cases {
		cfg := ok
		mod(&cfg)
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := ok.Validate(); err != nil {
		t.Errorf("a minimal local configuration: %v", err)
	}
}

// TestNoRenderingPrintsThePassword feeds a password through the field and
// through a connection string, and holds every way a configuration is
// printed or logged, and every refusal of it, to leaving it out.
func TestNoRenderingPrintsThePassword(t *testing.T) {
	fromField := postgres.Config{Host: "db", User: "u", Password: secret}
	fromDSN, err := parse(t, "postgres://u:"+secret+"@db/app")
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]postgres.Config{"field": fromField, "connection string": fromDSN} {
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
		// A refusal of the configuration names fields, never their values.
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
		"postgres://u:" + secret + "@h/db?unknown=1", "postgres://u:" + secret + "@h/db?sslmode=allow",
		"postgres://u:" + secret + "@h1,h2/db", "postgres://u:" + secret + "@h/db?pool=x",
	} {
		switch _, err := parse(t, raw); {
		case err == nil:
			t.Error("a string that should be refused was accepted")
		case strings.Contains(err.Error(), secret):
			t.Errorf("a refusal of %d bytes carries the password", len(err.Error()))
		}
	}
}

// suiteHooks are the shared suite's hooks for a tracked store: Sweep; Hold,
// a transaction of the test's own on the store's server, reached the way the
// store reaches it, that rewrites a row and holds its lock until it commits;
// Lock, one that locks, rewrites or inserts a row and rolls back; Kill, which terminates the
// store's backends waiting for a row lock; and the counter's fallback count.
func suiteHooks() sqlkvtest.Hooks {
	return sqlkvtest.Hooks{
		CounterFallbacks: func(st iqkvs.Store) int64 { return postgres.CounterFallbacks(st.(*postgres.Store)) },
		Sweep: func(ctx context.Context, st iqkvs.Store, limit int) (int, error) {
			return st.(*postgres.Store).Sweep(ctx, limit)
		},
		Hold: func(tb testing.TB, st iqkvs.Store, key string, value []byte) func() error {
			tb.Helper()
			db, table := reachOf(tb, st)
			tx, err := db.BeginTx(testutil.CleanupContext(tb), nil)
			if err != nil {
				tb.Fatal(err)
			}
			if _, err := tx.ExecContext(testutil.CleanupContext(tb), `UPDATE "`+table+`" SET v = $1, ver = ver + 1, exp = NULL WHERE k = $2`, value, []byte(key)); err != nil {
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
			q, args := `SELECT k FROM "`+table+`" WHERE k = $1 FOR UPDATE`, []any{[]byte(key)}
			switch how {
			case sqlkvtest.HoldLock:
			case sqlkvtest.HoldRewrite:
				q, args = `UPDATE "`+table+`" SET v = $2, ver = ver + 1, exp = NULL WHERE k = $1`, append(args, []byte("held"))
			case sqlkvtest.HoldInsert:
				q, args = `INSERT INTO "`+table+`" (k, v, life, ver) VALUES ($1, $2, 1, 1)`, append(args, []byte("held"))
			case sqlkvtest.HoldDelete:
				q = `DELETE FROM "` + table + `" WHERE k = $1`
			case sqlkvtest.HoldKeyShare:
				q = `SELECT k FROM "` + table + `" WHERE k = $1 FOR KEY SHARE`
			}
			res, err := tx.ExecContext(testutil.CleanupContext(tb), q, args...)
			var n int64
			if err == nil {
				n, err = res.RowsAffected()
			}
			if err != nil || n != 1 {
				_ = tx.Rollback()
				tb.Fatalf("holding %q took %d rows: %v", key, n, err)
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
			rows, err := db.QueryContext(testutil.CleanupContext(tb), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity `+
				`WHERE pid <> pg_backend_pid() AND wait_event_type = 'Lock' AND query LIKE $1`, `%"`+table+`"%`)
			if err != nil {
				tb.Fatal(err)
			}
			defer func() { _ = rows.Close() }()
			n := 0
			for rows.Next() {
				var ok bool
				if err := rows.Scan(&ok); err != nil {
					tb.Fatal(err)
				}
				if ok {
					n++
				}
			}
			if err := rows.Err(); err != nil {
				tb.Fatal(err)
			}
			return n
		},
	}
}

// withCommitFault adds the CommitFault hook over a constructor to hooks.
func withCommitFault(h sqlkvtest.Hooks, mk func(tb testing.TB) iqkvs.Store) sqlkvtest.Hooks {
	h.CommitFault = commitFaultFor(mk)
	return h
}

// commitFaultFor is the shared suite's CommitFault hook over a constructor:
// a store it opens, whose table carries a deferred constraint trigger that
// takes a transaction-scoped advisory lock, and a fail that holds that lock
// in a transaction of the test's own while the write runs. The write's
// COMMIT, or the commit that ends an autocommit statement, runs the
// trigger and waits for the lock; its backend is terminated while it
// waits, after the COMMIT reached the server, and the write's error is
// returned. The trigger and its function are dropped when the test ends.
func commitFaultFor(mk func(tb testing.TB) iqkvs.Store) func(tb testing.TB) (iqkvs.Store, func(write func() error) (bool, error)) {
	const class = 7311 // the advisory lock's first key, the item's own
	return func(tb testing.TB) (iqkvs.Store, func(write func() error) (bool, error)) {
		tb.Helper()
		st := mk(tb)
		db, table := reachOf(tb, st)
		ctx := testutil.CleanupContext(tb)
		key := strconv.Itoa(int(rand.Int32N(1<<30)) + 1)
		fn := table + "_commit_fault"
		for _, q := range []string{
			`CREATE FUNCTION "` + fn + `"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` +
				`PERFORM pg_advisory_xact_lock(` + strconv.Itoa(class) + `, ` + key + `); RETURN NULL; END $$`,
			`CREATE CONSTRAINT TRIGGER "` + fn + `" AFTER INSERT OR UPDATE OR DELETE ON "` + table + `" ` +
				`DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "` + fn + `"()`,
		} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				tb.Fatalf("installing the commit fault: %v", err)
			}
		}
		tb.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, _ = db.ExecContext(ctx, `DROP TRIGGER IF EXISTS "`+fn+`" ON "`+table+`"`)
			_, _ = db.ExecContext(ctx, `DROP FUNCTION IF EXISTS "`+fn+`"()`)
		})
		terminate := func() int {
			rows, err := db.QueryContext(ctx, `SELECT pg_terminate_backend(pid) FROM pg_locks `+
				`WHERE locktype = 'advisory' AND NOT granted AND classid = `+strconv.Itoa(class)+` AND objid::bigint = `+key+
				` AND objsubid = 2 AND pid <> pg_backend_pid()`)
			if err != nil {
				tb.Fatal(err)
			}
			defer func() { _ = rows.Close() }()
			n := 0
			for rows.Next() {
				var ok bool
				if err := rows.Scan(&ok); err != nil {
					tb.Fatal(err)
				}
				if ok {
					n++
				}
			}
			if err := rows.Err(); err != nil {
				tb.Fatal(err)
			}
			return n
		}
		return st, func(write func() error) (bool, error) {
			hold, err := db.BeginTx(ctx, nil)
			if err != nil {
				tb.Fatal(err)
			}
			defer func() { _ = hold.Rollback() }()
			if _, err := hold.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+strconv.Itoa(class)+`, `+key+`)`); err != nil {
				tb.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- write() }()
			deadline := time.Now().Add(10 * time.Second)
			for killed := 0; killed == 0; killed = terminate() {
				select {
				case err := <-done:
					return false, err
				case <-time.After(20 * time.Millisecond):
				}
				if time.Now().After(deadline) {
					tb.Fatal("no backend of the store waited at its COMMIT for 10 seconds")
				}
			}
			select {
			case err := <-done:
				return true, err
			case <-time.After(30 * time.Second):
				tb.Fatal("the write whose COMMIT was cut did not return")
				return true, nil
			}
		}
	}
}

// fuzzPassword is the credential the fuzz target writes into every string it
// accepts, so that a rendering that leaks it can be found.
const fuzzPassword = "Fuzz3dPassw0rdNeverPrinted"

// FuzzPostgresConfig holds the connection-string path of this driver to
// refusing what it cannot use with ErrInvalidArgument and never panicking,
// to accepting only an sslmode the ladder knows and no other ssl parameter,
// to leaving the TLS material to code, to Validate never panicking on what
// it produces, and to String, GoString, %v, %+v and %#v never printing the
// password.
func FuzzPostgresConfig(f *testing.F) {
	for _, seed := range []string{
		"postgres://kv_app:secret@db.internal:5432/app?schema=app&table=kv",
		"postgresql://kv_app@localhost/app?pool=4&maxidle=2&maxlifetime=1h&maxidletime=1m&idleping=10s",
		"postgres://u@127.0.0.1/db?execmode=exec&probe=false&healthtimeout=2s&maxvalue=1MiB",
		"postgres://u@[::1]:6432/db?scanpage=10&scanpagebytes=1MiB&maxbatchops=5&maxbatchbytes=64MiB",
		"postgres://u@h/db?txnattempts=3&rmwattempts=2&sweepinterval=1m&sweepbatch=10&sweepgrace=1s&appname=a&name=n",
		"postgres://u@h/db?sslmode=disable",
		"postgres://u@h/db?SSLMode=require",
		"postgres://u@h/db?sslmode=verify-full",
		"postgres://u@h/db?sslmode=verify-ca&schema=s",
		"postgres://u@h/db?sslmode=prefer",
		"postgres://u@h/db?sslmode=allow",
		"postgres://u@h/db?sslrootcert=/ca.pem",
		"postgres://u@h/db?sslnegotiation=direct",
		"postgres://u@%2Fvar%2Frun%2Fpostgresql/db?sslmode=require",
		"postgres://u@h1,h2/db",
		"postgres://u@h/db/extra",
		"postgres://u@h:99999/db",
		"postgres://u@h/db?execmode=simple",
		"postgres://u@h/db?table=a;b",
		"postgres://",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := postgres.ConfigFromDSN(u)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
			}
			return
		}
		if cfg.TLS.InsecureSkipVerify || cfg.TLS.Enabled {
			t.Fatal("a connection string set TLS, which only code sets")
		}
		mode, err := sqlkv.ParseSSLMode(cfg.SSLMode)
		if err != nil {
			t.Fatalf("an accepted string's sslmode does not parse: %v", err)
		}
		if mode.String() == "allow" {
			t.Fatal("sslmode=allow was accepted")
		}
		if again, err := dsn.Parse(raw); err == nil {
			for _, name := range again.Query.Unused() {
				if strings.HasPrefix(name, "ssl") && name != "sslmode" {
					t.Fatalf("an accepted string sets %s", name)
				}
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
