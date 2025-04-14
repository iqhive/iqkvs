package postgres_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
