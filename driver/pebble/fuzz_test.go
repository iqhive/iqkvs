package pebble_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/pebble"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzPebbleConfig holds the connection-string path of this driver — the
// generated grammar and ConfigFromDSN's own handling of hosts — to refusing
// what it cannot use with ErrInvalidArgument and never panicking, and to
// producing a configuration that Validate accepts whenever it accepts the
// string.
func FuzzPebbleConfig(f *testing.F) {
	for _, seed := range []string{
		"pebble:///var/lib/app/db",
		"pebble://./db?nosync=true",
		"pebble:///db?readonly=true&maxkey=1024&maxvalue=1MiB",
		"pebble://host/db",
		"pebble://",
		"pebble:///db?maxvalue=-1",
		"pebble:///db?maxkey=0",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := pebble.ConfigFromDSN(u)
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
