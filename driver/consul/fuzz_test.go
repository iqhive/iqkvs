package consul_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzConsulConfig holds the connection-string path to refusing what it
// cannot use with ErrInvalidArgument and never panicking.
func FuzzConsulConfig(f *testing.F) {
	for _, seed := range []string{
		"consul://127.0.0.1:8500/app",
		"consul://:tok@agent:8500/a/b?consistent=true&dc=x&watchwait=5s",
		"consul://agent:8500/a//b",
		"consul://agent/a",
		"consul:///",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		cfg, err := consul.ConfigFromDSN(u)
		if err == nil {
			err = cfg.Validate()
		}
		if err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
		}
	})
}
