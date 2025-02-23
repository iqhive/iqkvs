package postgres

import (
	"context"
	"errors"
	"github.com/iqhive/iqkvs"
	"testing"
	"time"
)

func TestPoolRejectsUnsupportedIdlePolicyBeforeDial(t *testing.T) {
	if DefaultIdlePingAfter != time.Second {
		t.Fatal("default must match this client's fixed native threshold")
	}
	cfg := Config{Host: "127.0.0.1:1", User: "test", IdlePingAfter: 2 * time.Second}
	store, err := Open(context.Background(), cfg)
	if store != nil {
		_ = store.Close()
		t.Fatal("unsupported policy returned a store")
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("unsupported policy must fail validation before dialing: %v", err)
	}
	for _, idle := range []time.Duration{0, time.Second} {
		cfg.IdlePingAfter = idle
		if err := cfg.Validate(); err != nil {
			t.Fatalf("native idle policy was refused: %v", err)
		}
	}
}
