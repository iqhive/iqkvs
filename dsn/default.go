package dsn

import (
	"context"
	"sync"

	"github.com/iqhive/iqkvs"
)

// The shared registry, created on first use.
//
// A package-level registry is exactly the global state the rest of this
// repository avoids, and it is here because the alternative is worse: without
// it, every program that wants blank-import convenience builds its own, and
// driver packages cannot offer a register subpackage at all. It is created
// lazily, so a program that never asks for it has none, and everything else
// takes a Registry as a value.
//
//nolint:gochecknoglobals // deliberate: the one shared registry, argued for above
var (
	defaultOnce     sync.Once
	defaultRegistry *Registry
)

// Default returns the shared registry, creating it on first use.
//
// Prefer your own [Registry]. Use this only for the blank-import convenience,
// where a driver's register subpackage adds its scheme here and a program opens
// stores by string without naming the driver in Go.
func Default() *Registry {
	defaultOnce.Do(func() { defaultRegistry = NewRegistry() })
	return defaultRegistry
}

// Open creates a store from a connection string, using the shared registry.
func Open(ctx context.Context, raw string) (iqkvs.Store, error) {
	return Default().Open(ctx, raw)
}
