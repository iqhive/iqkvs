package standard_test

import (
	"context"
	"time"
)

// contextWithTimeout is context.WithTimeout under a name this package's tests
// can call without importing context in every file.
func contextWithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d)
}
