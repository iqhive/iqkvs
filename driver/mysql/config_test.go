package mysql_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
