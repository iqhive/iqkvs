package mysql_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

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
