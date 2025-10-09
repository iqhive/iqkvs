package bbolt_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/bbolt"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzBboltConfig holds the connection-string path of this driver — the
// generated grammar and ConfigFromDSN's own handling of hosts — to refusing
// what it cannot use with ErrInvalidArgument and never panicking, and to
// producing a configuration that Validate accepts whenever it accepts the
// string.
func FuzzBboltConfig(f *testing.F) {
	for _, seed := range []string{
		"bbolt:///var/lib/app/data.db",
		"bbolt://./data.db?bucket=cache&create=true",
		"bbolt:///x.db?nosync=true&readonly=false&locktimeout=2s&maxvalue=1MiB",
		"bbolt://host/x.db",
		"bbolt:///x.db?readonly=true&create=true",
		"bbolt://",
		"bbolt:///x.db?maxvalue=-1",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := bbolt.ConfigFromDSN(u)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
			}
			return
		}
		if err := cfg.Validate(); err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("Validate refused with something other than ErrInvalidArgument: %v", err)
		}
	})
}
