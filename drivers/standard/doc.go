// Package standard opens a store from a connection string, with every shipped
// driver already registered.
//
// It is the fourth of the four construction mechanisms section 26 names, for
// the caller who wants one import and does not want to know which drivers
// exist:
//
//	store, err := standard.Open(ctx, os.Getenv("CACHE_URL"))
//
// The explicit constructors remain the primary mechanism. This one is a
// convenience, and what it costs is stated on its page rather than discovered
// when somebody looks at a binary: importing it links every client below.
//
// # It hands back a registry rather than filling the shared one
//
// [Registry] builds a new [dsn.Registry] and registers each driver's own
// OpenDSN on it. It touches [dsn.Default] not at all, so a program that imports
// this package and nothing else still finds the shared registry empty.
//
// That is not tidiness, it is the only shape available. driver/redis and
// driver/goredis claim the same six schemes; [dsn.Registry.Register] refuses a
// scheme already taken, because otherwise which one answered would depend on
// registration order. A bundle that filled the shared registry would have to
// pick one of them for every program in the process, including the ones that
// had chosen the other, and reaching this bundle's schemes through a
// package-level side effect is the thing the bundle exists to avoid.
//
// # Which Redis driver answers redis://
//
// driver/redis, on rueidis. the Redis client choice is the record and this one does not
// re-argue it: the reason that does not depend on a benchmark machine is
// feature completeness, since the compare-and-swap strategies, the watch and
// the client-side cache exist only there. That record is provisional and this
// choice inherits the word.
//
// driver/goredis is not deprecated and existing ownership of the go-redis
// client is a permanent reason to use it. A program that wants it builds a
// registry of its own:
//
//	registry := dsn.NewRegistry()
//	registry.MustRegisterGrammar(goredis.OpenDSN, goredis.DSNGrammar())
//
// or gives it schemes of its own choosing, which is what a program running both
// clients has to do anyway.
//
// # What is in it
//
// The three remote drivers that are modules — Redis on rueidis, memcached and
// etcd — and the three stores that are in the root module and therefore cost
// this graph nothing: the file driver, the two memory engines and the null
// store. The last three are what let a program built on this bundle be
// exercised with no container running.
package standard
