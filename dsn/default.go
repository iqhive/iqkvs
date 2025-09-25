package dsn

import (
	"context"
	"sync"

	"github.com/iqhive/iqkvs"
)

// The shared registry, created on first use.
//
// A package-level registry is exactly the global state the rest of this
// repository avoids. It is here for a program that wants one registry shared
// across its packages without passing it around, and fills it itself, as in
// redis.Register(dsn.Default()); no package of this repository adds to it. It
// is created lazily, so a program that never asks for it has none, and
// everything else takes a Registry as a value.
//
//nolint:gochecknoglobals // deliberate: the one shared registry, argued for above
var (
	defaultOnce     sync.Once
	defaultRegistry *Registry
)

// Default returns the shared registry, creating it on first use.
//
// Prefer your own [Registry]. Use this only when one registry is to be shared
// across a program's packages; the program registers each driver's schemes
// here itself, with the driver's Register function or [Registry.RegisterGrammar].
func Default() *Registry {
	defaultOnce.Do(func() { defaultRegistry = NewRegistry() })
	return defaultRegistry
}

// Open creates a store from a connection string, using the shared registry.
func Open(ctx context.Context, raw string) (iqkvs.Store, error) {
	return Default().Open(ctx, raw)
}
