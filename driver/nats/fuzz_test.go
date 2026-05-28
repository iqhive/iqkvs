package nats_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/nats"
	"github.com/iqhive/iqkvs/dsn"
)

// FuzzNATSConfig holds the connection-string path to refusing what it cannot
// use with ErrInvalidArgument and never panicking, and the key rule to
// agreeing with itself: a key ValidKey accepts has no empty token and no
// character outside the subject-token alphabet.
func FuzzNATSConfig(f *testing.F) {
	for _, seed := range []string{
		"nats://localhost:4222/config",
		"nats://user:pass@a:4222,b:4222/b_1?keys=base64url&casattempts=8",
		"nats://localhost/",
		"nats://localhost/bad.bucket",
		"nats://localhost/b?keys=hex",
		"nats:///b",
		"natss://localhost:4222/config",
		"natss://user:pass@a:4222,b:4222/b_1?name=billing",
		"tls://localhost:4222/config",
	} {
		f.Add(seed, "a.b-c/d_e=f")
	}
	f.Fuzz(func(t *testing.T, raw, key string) {
		if u, err := dsn.Parse(raw); err == nil {
			cfg, err := nats.ConfigFromDSN(u)
			if err != nil && !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("a refusal that is not ErrInvalidArgument: %v", err)
			}
			if err == nil {
				if verr := cfg.Validate(); verr != nil && !errors.Is(verr, iqkvs.ErrInvalidArgument) {
					t.Fatalf("Validate refused with something other than ErrInvalidArgument: %v", verr)
				}
			}
		}
		if nats.ValidKey(key) {
			for i := range len(key) {
				c := key[i]
				ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
					c == '-' || c == '/' || c == '_' || c == '=' || c == '.'
				if !ok {
					t.Fatalf("ValidKey accepted %q, which holds %q", key, c)
				}
			}
			if key[0] == '.' || key[len(key)-1] == '.' {
				t.Fatalf("ValidKey accepted %q, which has an empty token at an end", key)
			}
		}
	})
}
