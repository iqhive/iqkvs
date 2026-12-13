# Connection strings

A store can be opened from a string, so that which backend a program uses is
configuration rather than code:

```go
store, err := dsn.Open(ctx, os.Getenv("CACHE_URL"))
```

`memory://readmostly` in a test, `rediss://cache:6379/0` in production, and
nothing in the program changes.

## The shape

```
scheme://[user[:password]@]host[,host...][/path][?param=value&...]
```

| Scheme | Example |
|---|---|
| `memory` | `memory://readmostly?entries=1000000` |
| `memory` | `memory://balanced?shards=64&maxentries=1000000&evict=s3fifo` |
| `null` | `null://` |
| `file` | `file:///var/lib/app/kv?sync=true&fanout=2` |
| `redis`, `rediss` | `rediss://user:pass@host:6379/0?poolsize=64` |
| `redis-sentinel`, `rediss-sentinel` | `rediss-sentinel://h1:26379,h2:26379/master` |
| `redis-cluster`, `rediss-cluster` | `rediss-cluster://h1,h2` |
| `memcached`, `memcacheds` | `memcached://h1:11211,h2:11211?protocol=meta` |
| `etcd`, `etcds` | `etcds://h1:2379,h2:2379/app/` |

A scheme that names its backend with a trailing `s`, `rediss`,
`rediss-sentinel`, `rediss-cluster`, `memcacheds` or `etcds`, dials TLS and
verifies the server's certificate, and nothing in the query string turns either
off. Under `rediss-sentinel` that is every connection the store makes, to the
sentinels as well as to the servers they name, and under `rediss-cluster` it is
every node of the cluster. A private certificate authority, a server name and a
client certificate are set in Go, through `Config.TLS`, and so is the one way to
turn verification off.

Two parameters mean the same thing for every backend and are handled before any
driver sees the string: `ns` wraps the store in a namespace, and `timeout`
bounds every operation. An empty `ns` is an error, and so is a `timeout` of zero
or less.

## A registry is a value

```go
registry := dsn.NewRegistry()
registry.MustRegisterGrammar(redis.OpenDSN, redis.DSNGrammar())

store, err := registry.Open(ctx, "redis://cache:6379/0")
```

Drivers never register themselves on import. A package whose import changes a
program is a package that cannot be removed safely, and a program whose set of
schemes depends on which packages happened to be linked in is one whose
behaviour an operator cannot predict from its version.

There is one shared registry, `dsn.Default()`, and it is the library's single
argued exception to the no-package-level-state rule. It is created on first use,
it starts empty, and nothing in the library adds to it: a program that wants it
fills it itself, with each driver's `Register` function:

```go
err := redis.Register(dsn.Default())
```

A program that wants explicit wiring uses `dsn.NewRegistry` instead, and a
program may have both, because they are different registries.

The two Redis drivers claim the same four schemes, so a registry cannot hold
both: `Register` refuses a scheme already taken, because otherwise which one
answered would depend on registration order. A program that wants both builds
its own registry and gives one of them schemes of its choosing.

## The grammar is generated, and you can ask for it

Every parameter maps one-to-one onto a documented configuration field, and the
parser, the machine-readable grammar and the grammar block in each driver's
package documentation are all generated from the struct tags. A parameter that
is added, renamed or removed changes all three at once, and a mismatch is a
failing build rather than a support question.

The registry keeps the grammar a driver registered, so a tool can print what a
scheme accepts without a table of its own:

```go
g, ok := standard.Registry().Grammar("redis")
if ok {
    fmt.Println(g)
}
```

which renders as the syntax line followed by one row per parameter, with its
type, its permitted values where it is an enumeration, and the first line of the
field's own documentation.

## An unknown parameter is an error

```
iqkvs/dsn: memory: unknown parameter "entires"; did you mean "entries"?
```

Not a warning and not silence. A parameter a driver did not read is either a
misspelling or a parameter meant for a different backend, and both are worth a
failed start rather than a store configured differently from what the string
says. A query that cannot be read fails the same way, so percent-encode any `;`
or `%` in a value, and so does one parameter given twice in different case.
Neither error quotes a value.

The suggestion is a Damerau–Levenshtein distance over the parameters the driver
actually has.

An unknown *scheme* is `ErrUnsupported` and names the ones that are registered.

## Credentials

`URL.String()` returns the string with credentials removed, and that is what
reaches a log line. An error from parsing quotes none of the string, because
where the credential ends in text that did not parse is a guess. A user name
with a password keeps the user name and loses the password,
`redis://user:***@host`. A userinfo with no password is removed whole,
`nats://***@host`, because some schemes read it as the credential itself: NATS takes `nats://token@host` as a token. Redaction sees
text rather than a driver, so it takes that reading for every scheme, and a
Redis user name written without a password is removed as well. Every other way a parsed `URL` leaves a
program says the same thing: each `fmt` verb, `%#v` and `%d` included,
`encoding/json` and both `log/slog` handlers print the redacted string rather
than the fields, so a `URL` kept inside a program's own configuration struct
does not carry its password into a dump of that struct.

A connection string on a command line is a different problem that redaction
cannot solve: it is in the shell history, and in the process table for every
user on the machine for as long as the process runs. Read it from the
environment or from a file.

A parameter a driver marks as secret is one the redaction removes, which is
checked across every shipped grammar rather than per driver. No shipped driver
has one today — every one of them binds its credential to the URL userinfo — and
the check exists so that the first driver to add a `?tlskey=` does not discover
the gap in production.

## The two stores with no backend

`memory://` needs a selector, because the two engines suit different workloads
and there is no sensible default:

```
memory://readmostly?entries=1000000
memory://balanced?shards=64&maxentries=1000000&evict=s3fifo
```

Whether the store is bounded follows from `evict` rather than from a selector of
its own. `maxentries` without `evict` is a bound that refuses writes rather than
discarding entries, which is the default a store should have.

`null://` takes nothing at all — no host, no path, no credential, no parameter —
and anything else in the string is refused. It is how caching is turned off by
configuration rather than by a branch at every call site.

Expiry is not a parameter. It is on by default, turning it off changes what the
store's descriptor advertises, and the field that does it is nested inside the
expiry configuration where the generator cannot reach it: a second top-level
field meaning the same thing would be the mapping written twice that the
generator exists to prevent.
