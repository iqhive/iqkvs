package postgres_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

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
