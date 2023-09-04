package driverutil_test

import (
	"context"
	"testing"
)

// testContext cancels test work during cleanup.
func testContext(t testing.TB) context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}
