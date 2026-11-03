# Drivers

A driver is a store over one backend. Each lives in its own module except the
two in the root, so a program links the backends it uses and nothing else.

| Driver | Module | Tier | Notes |
|---|---|---|---|
| [Redis, on rueidis](redis.md) | `driver/redis` | 1 | the default Redis driver; auto-pipelining, cluster and sentinel |
| [Redis, on go-redis](goredis.md) | `driver/goredis` | 2 | for a program that already has a `*redis.Client` to lend |
| [memcached](memcached.md) | `driver/memcached` | 1 | four protocols; no enumeration, by the protocol's own design |
| [etcd](etcd.md) | `driver/etcd` | 1 | revisions, leases, watches and compaction |
| [Bigtable](bigtable.md) | `driver/bigtable` | 2 | one table, a key per row; reads what the incumbent wrote |
| [NATS JetStream KV](nats.md) | `driver/nats` | 2 | a bucket, with revisions and watches; keys are subject tokens |
| [DynamoDB](dynamodb.md) | `driver/dynamodb` | 2 | one table in a documented schema; expiry enforced on read |
| [Consul](consul.md) | `driver/consul` | 2 | an agent's key-value store under a prefix, with blocking-query watches |
| [Firestore](firestore.md) | `driver/firestore` | 2 | one collection, a document per key, or the key as the document ID with `keys=raw`; expiry enforced on read, transactions, no watch |
| [PostgreSQL](postgres.md) | `driver/postgres` | 2 | one table; pgx's pool, or a borrowed `*sql.DB`; TLS verified when the server allows |
| [MySQL and MariaDB](mysql.md) | `driver/mysql` | 2 | one InnoDB table over go-sql-driver; multi-row batches |
| [file](file.md) | root module | 1 | one file per value, one process, no dependencies |
| [bbolt](bbolt.md) | `driver/bbolt` | 2 | one file, in key order, with transactions; one writer |
| [Pebble](pebble.md) | `driver/pebble` | 2 | a log-structured merge tree, in key order, for write throughput; no transactions |
| [SQLite](sqlite.md) | `driver/sqlite` | 2 | one file, in process, no cgo; one writer |
| [null](null.md) | root module | — | keeps nothing, on purpose |

The two memory engines are not drivers and have their own page:
[choosing an engine](../choosing-an-engine.md).

Badger, the third embedded store section 33 lists, is not here on purpose.
the Badger deferral defers it until something asks for
it: what it would add over the embedded drivers above, what it would cost, and
what would reopen it.

## What every driver here promises

Each one is held to [the driver report](../writing-a-driver.md), which is the
definition of done this repository uses, and each publishes a **conformance
mapping**: a document saying what every portable operation becomes at the
backend, what support level it has, and what the driver refuses. The mapping is
not prose somebody keeps up to date; `kvtest.CheckMapping` opens a running store
and holds every row to it, so a capability the store advertises and the document
does not list is a failing test.

Each driver's page here is for somebody about to use it. The mapping, next to
the driver's source, is for somebody auditing it.

## What a tier means

the driver tier policy defines three, and they are about maintenance
rather than quality:

- **Tier 1** is maintained by the core team, runs in the integration matrix on
  every change, and blocks a release if it regresses.
- **Tier 2** is maintained here but its integration run is not release-blocking.
- **Tier 3** is community-maintained, listed with its maintainer, and delisted
  if it stops being maintained.

A tier is read from the driver's own conformance mapping and recorded in
`compatibility.json`, so the table above and the manifest cannot disagree.

Maturity — experimental, beta, stable — is deliberately absent. Nothing in the
design says what makes a remote driver stable, so a value in that field
would be an assertion no check could settle.

## Choosing one

[TTL, consistency and durability per driver](../guarantees.md) is the table to
read when the question is what a backend guarantees. [The capability
matrix](../capabilities.md) is the table to read when the question is whether a
backend can do a particular thing at all.
