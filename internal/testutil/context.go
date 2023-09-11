// Package testutil supplies cancellation for tests.
package testutil

import (
	"context"
	"testing"
)

func CleanupContext(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}
