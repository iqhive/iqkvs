package skeleton_test

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs/examples/driver-skeleton/skeleton"
)

// FuzzConfig drives Open with arbitrary configurations. the driver report's item 12
// asks for a fuzz target over a driver's configuration and connection-string
// parsing; a driver with a connection string fuzzes its parser as well.
func FuzzConfig(f *testing.F) {
	f.Add(0)
	f.Add(-1)
	f.Add(1 << 30)
	f.Fuzz(func(t *testing.T, maxValue int) {
		s, err := skeleton.Open(context.Background(), skeleton.Config{MaxValueBytes: maxValue})
		if (s == nil) == (err == nil) {
			t.Fatalf("Open returned store %v and error %v; exactly one of them must be set", s != nil, err)
		}
		if s != nil {
			_ = s.Close()
		}
	})
}
