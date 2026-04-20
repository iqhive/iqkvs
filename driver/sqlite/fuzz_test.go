package sqlite_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzSQLiteConfig holds the connection-string path of this driver, the
// generated grammar and ConfigFromDSN's own handling of hosts, schemes and
// labels, to refusing what it cannot use with ErrInvalidArgument and never
// panicking; and Validate and String to never panicking on what it produces.
func FuzzSQLiteConfig(f *testing.F) {
	for _, seed := range []string{
		"sqlite:///var/lib/app/kv.db",
		"sqlite://./kv.db?table=cache&create=true",
		"sqlite:///x.db?locktimeout=2s&busytimeout=1s&readers=8&maxmemory=64MiB&maxvalue=8MiB&recycle=1MiB",
		"sqlite:///x.db?scanpage=10&scanpagebytes=1MiB&maxbatchops=5&maxbatchbytes=8MiB&txnattempts=3",
		"sqlite:///x.db?sweepinterval=1m&sweepbatch=10&sweepgrace=1s&name=n",
		"sqlite+memory://",
		"sqlite+memory://label",
		"sqlite+memory://label/x",
		"sqlite://host/x.db",
		"sqlite:///x.db?maxvalue=-1",
		"sqlite:///x.db?maxmemory=1GiB&maxvalue=256MiB",
		"sqlite:///x.db?table=a;b",
		"sqlite:///C:/data/kv.db",
		"sqlite://",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := sqlite.ConfigFromDSN(u)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
			}
			return
		}
		if err := cfg.Validate(); err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("Validate refused with something other than ErrInvalidArgument: %v", err)
		}
		if s := cfg.String(); !strings.HasPrefix(s, "sqlite.Config{") {
			t.Fatalf("String rendered %d bytes not beginning with the type", len(s))
		}
	})
}
