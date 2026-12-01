package sharded_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/dsn"
)

// register adds open to the shared registry under a scheme no earlier run in
// this process has taken, and returns that scheme.
//
// The shared registry lives as long as the test binary and refuses a scheme it
// already holds, so a test that registered a fixed name panicked the second
// time it ran, which is every run after the first under go test -count=2 and
// under make race-long's -count=3. Each run takes the base name with the first
// number after it that is still free.
func register(t *testing.T, base string, open dsn.Opener) string {
	t.Helper()
	taken := dsn.Default().Schemes()
	for i := 0; ; i++ {
		scheme := base + "-" + strconv.Itoa(i)
		if slices.Contains(taken, scheme) {
			continue
		}
		if err := dsn.Default().Register(scheme, open); err != nil {
			t.Fatalf("registering a test scheme: %v", err)
		}
		return scheme
	}
}
