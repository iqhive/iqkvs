package prometheus_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	kvprom "github.com/iqhive/iqkvs/middleware/prometheus"
)

// TestANilContextIsRefusedAndCountedAsRejected: a call made with a nil context
// is refused by the instrumented store as an invalid argument, without asking
// the store underneath, and counted as a rejected operation.
//
// The store is kvtest.Faulty adding a nanosecond of latency, which waits on the
// context before it calls the store underneath and so panicked when the
// wrapper handed it the nil one. internal/observe's own tests call every
// method of the wrapper that takes a context; this one holds the metrics to the
// refusal for four of them.
func TestANilContextIsRefusedAndCountedAsRejected(t *testing.T) {
	var nilCtx context.Context
	for name, call := range map[string]func(iqkvs.Store) error{
		"get":    func(s iqkvs.Store) error { _, _, err := s.Get(nilCtx, "k"); return err },
		"set":    func(s iqkvs.Store) error { return s.Set(nilCtx, "k", []byte("v")) },
		"delete": func(s iqkvs.Store) error { return s.Delete(nilCtx, "k") },
		"len": func(s iqkvs.Store) error {
			z, _ := iqkvs.FeaturesOf(s).Sizer()
			_, err := z.Len(nilCtx)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Latency: time.Nanosecond})
			reg := prometheus.NewRegistry()
			store, err := kvprom.Wrap(faulty, reg)
			if err != nil {
				t.Fatalf("wrapping: %v", err)
			}
			defer func() { _ = iqkvs.Close(store) }()

			var panicked any
			func() {
				defer func() { panicked = recover() }()
				err = call(store)
			}()
			if panicked != nil {
				t.Fatalf("%s with a nil context panicked: %v", name, panicked)
			}
			if !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("%s with a nil context returned %v, want an invalid argument", name, err)
			}
			calls, _ := faulty.Counts()
			for op, n := range calls {
				if n != 0 {
					t.Errorf("the store underneath was asked for %v %d times with a nil context", op, n)
				}
			}
			if got := valueOf(t, reg, "iqkvs_operations_total", "rejected"); got != 1 {
				t.Errorf("the refusal was counted as rejected %v times, want once", got)
			}
		})
	}
}
