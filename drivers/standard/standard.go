package standard

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/etcd"
	"github.com/iqhive/iqkvs/driver/file"
	"github.com/iqhive/iqkvs/driver/memcached"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/null"
)

// Registry returns a registry with every shipped driver on it.
//
// A new one each call. A registry is a value, and handing out a shared one
// would give this package the package-level state it exists to avoid: two
// parts of a program that each wanted a scheme of their own would be editing
// one another's.
//
// Each driver is registered with its own generated grammar, so the schemes come
// from what dsngen emitted and [dsn.Registry.Grammar] can be asked what any of
// them accepts.
func Registry() *dsn.Registry {
	r := dsn.NewRegistry()
	// The three that are modules of their own, and the three that are in the
	// root module and therefore cost this graph nothing.
	r.MustRegisterGrammar(redis.OpenDSN, redis.DSNGrammar())
	r.MustRegisterGrammar(memcached.OpenDSN, memcached.DSNGrammar())
	r.MustRegisterGrammar(etcd.OpenDSN, etcd.DSNGrammar())
	r.MustRegisterGrammar(file.OpenDSN, file.DSNGrammar())
	r.MustRegisterGrammar(memory.OpenDSN, memory.DSNGrammar())
	r.MustRegisterGrammar(null.OpenDSN, null.DSNGrammar())
	return r
}

// Open creates a store from a connection string.
//
// It builds a registry, uses it once and lets it go, which is what a program
// opening one store wants. A program opening several holds a [Registry] of its
// own and calls [dsn.Registry.Open] on it, so that the registrations happen
// once rather than per store.
func Open(ctx context.Context, raw string) (iqkvs.Store, error) {
	return Registry().Open(ctx, raw)
}

// Schemes returns every scheme this bundle answers to, in order.
//
// It is what a tool prints in its help and what a test asserts against, so that
// the list a program advertises and the list it can open are one list.
func Schemes() []string { return Registry().Schemes() }
