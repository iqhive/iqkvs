# Integration environment

Container-backed tests for the drivers. They are opt-in: without `IQKVS_IT=1`
every test in this directory and in `driver/...` that needs a backend skips
itself, so `make verify` never depends on a container being up.

```
docker compose -f dev/integration/compose.yml up --wait
IQKVS_IT=1 make integration
docker compose -f dev/integration/compose.yml down -v
```

## In CI

The `integration` workflow runs `make integration` against this stack on every
push to main that changes code, on a pull request labelled `integration` or
`ci:full`, by hand, and in the release workflow at the commit it publishes; the
`integration-sql` workflow runs the SQL suites as described under the SQL
servers below. Both run on GitHub-hosted runners, which are thrown away after
the job. So that they are also right on a self-hosted runner, which keeps its
docker daemon from one job to the next, each job starts its stacks under a
compose project of its own run and job,
`iqkvs-<run id>-<attempt>-<job>` (and `-sqlci` for the TLS and socket servers),
and takes them down with their volumes whatever happened, unless the runner
itself dies. A self-hosted runner has to have a daemon of its own and run one
job at a time, so the fixed host ports below meet only the job that started
them, and a stack a dead runner left behind is removed by the next job there:
the setup-go action's `reclaim-runner.sh` removes every `iqkvs-<run id>-…`
project that is not the running job's, and frees disk when the runner is short
of it. A pull request
from a fork runs neither workflow; a maintainer who has read the change runs it
by hand on a branch holding it.

That command runs the work. It did not always: the target guaranteed `IQKVS_IT`
and nothing else, so the same two lines against the same stack gave the etcd
conformance run a failure for want of an endpoint, skipped every Redis table
that needs a cluster or a server refusing `CONFIG`, skipped the memcached
placement comparison, and exited zero. The addresses are now the makefile's,
for the reason the block there gives, and `make integration` prints the ones it
is using before it starts.

## Addresses

| Variable | What it names | Default |
|---|---|---|
| `IQKVS_REDIS_SERVERS` | the version matrix, as `name=host:port` so a failure says which server produced it | redis7, redis8, valkey8, valkey9 |
| `IQKVS_REDIS_CLUSTER` | the seeds of the three-node cluster | rediscluster1-3 |
| `IQKVS_REDIS_ACL_ADDR` | the server whose default user is denied `CONFIG` | redisacl |
| `IQKVS_MEMCACHED_ADDR` | the deployment the portable contract runs against | memcached |
| `IQKVS_MEMCACHED_ADDR_SECOND` | the other server of the pair the placement comparison needs | memcached2 |
| `IQKVS_ETCD_ENDPOINTS` | the deployment the conformance table runs against | etcd36 |
| `IQKVS_ETCD_ENDPOINTS_ALT` | the second version | etcd37 |
| `IQKVS_ETCD_CLUSTER` | the members of the three-member cluster | etcdc1-3 |
| `IQKVS_IT_TOXIPROXY_ADDR`, `IQKVS_IT_TOXIPROXY_PROXY_ADDR`, `IQKVS_IT_TOXIPROXY_PROXY_LISTEN`, `IQKVS_IT_MEMCACHED_UPSTREAM` | the fault injector and what it sits in front of | toxiproxy |

Every one of them is `?=` in the makefile, so an operator pointing a run at a
deployment of their own exports it and is left alone. A backend they do not
have they export empty, and the suites that need it skip while the rest of the
table runs; the exception is `IQKVS_REDIS_SERVERS`, `IQKVS_MEMCACHED_ADDR` and
`IQKVS_ETCD_ENDPOINTS`, which the drivers treat as required and fail on, because
a run with the flag set and no server would otherwise pass by doing nothing.

Three suites are gated on cost rather than on an address and stay off by
default: `IQKVS_REDIS_REAL_EXPIRIES`, `IQKVS_MEMCACHED_REAL_EXPIRIES` and
`IQKVS_ETCD_REAL_EXPIRIES` each wait out real expiries and run for minutes.

## Against a real service

The Firestore driver has a run against a real database as well as the emulator
one, because some of what it depends on only production shows (the
compatibility notes item 12). It is off unless all three of its
variables are set, it is not part of `make integration`, and nothing in the
code names a project or a database:

| Variable | What it names |
|---|---|
| `IQKVS_FIRESTORE_LIVE` | `1` to ask for the run; asked for with either of the others empty is a failure, not a skip |
| `IQKVS_FIRESTORE_LIVE_PROJECT` | the Google Cloud project, which is also the quota project the run's calls bill |
| `IQKVS_FIRESTORE_LIVE_DATABASE` | an existing Native-mode database in it, which the run never creates, deletes or reconfigures |

```
cd driver/firestore
IQKVS_FIRESTORE_LIVE=1 IQKVS_FIRESTORE_LIVE_PROJECT=<project> IQKVS_FIRESTORE_LIVE_DATABASE=<database> \
  go test -race -count=1 -run TestLiveConformance -timeout 120m -v .
```

Keep
the `-timeout`: a whole run has taken about a quarter of an hour, past `go
test`'s default of ten minutes, and a test binary that times out exits without
deleting what it wrote, so the run fails before writing anything when less than
an hour is left. The outputs of the production check behind the design's
the compatibility notes item 12, and of one such run, are in `firestore-production/`.

Credentials are the environment's application-default ones, which need
Firestore read and write access to the database and permission to bill the
project's quota. `TestLiveConformance` runs the conformance suite under the
sorted base64, hexadecimal and raw key encodings and holds `MAPPING.md` to a
store there. Every store it opens is a collection nested under one top-level
collection named `iqkvs-live-` and a random suffix, unique to the run; when the
test ends it deletes every document under that collection, at any depth, and
fails if the collection still lists anything. It runs for minutes, paced by
the round trip to the database's region.

## Rules

**Images are pinned by digest.** A tag is a mutable pointer; a conformance
result against "whatever the tag meant that day" is not reproducible. Refresh
the digests with `make integration-pin`, which resolves each tag and rewrites
the file, so the change is visible in a diff.

**Every test namespaces itself.** Tests use `kvtest.UniquePrefix(t)` and clean
up only their own prefix, so parallel runs do not collide and an aborted run
leaks nothing that the next one will trip over.

**No test targets shared infrastructure.** Addresses come from this compose
file or from an explicit environment variable. Nothing has a hard-coded
hostname pointing at anything that might be real.

## Ports

| Service | Host port | Notes |
|---|---|---|
| redis 7.4 | 16379 | keyspace notifications enabled, no persistence |
| redis 8.2 | 16380 | keyspace notifications enabled, append-only file on |
| redisacl (redis 8.2) | 16383 | the default user is denied CONFIG, so a probe meets a server that really refuses, and a user it has never heard of is refused a credential |
| valkey 8.1 | 16381 | keyspace notifications enabled |
| valkey 9.1 | 16382 | keyspace notifications enabled |
| rediscluster1 | 16384 | on this machine's own network namespace, so the port is in the command and nothing is published; the bus port is ten thousand above it |
| rediscluster2 | 16385 | the same arrangement |
| rediscluster3 | 16386 | the same arrangement |
| redisclusterinit | none | joins the three nodes into a cluster and exits, so it has no listener for anything to dial |
| memcached 1.6 | 21211 | 64 MiB, 2 MiB item limit, so limit probing is exercised |
| memcached2 1.6 | 21212 | the same settings, because a hashing difference moves a key only where there are two servers to move it between |
| etcd 3.6 | 22379 | |
| etcd 3.7 | 22380 | |
| etcdc1 | 22381 | a member of the three-member cluster |
| etcdc2 | 22382 | a member of the same cluster |
| etcdc3 | 22383 | a member of the same cluster |
| toxiproxy | 18474 (API), 18666-18668 (proxies) | fault injection |
| Bigtable emulator | 18086 | |
| DynamoDB Local | 28000 | in memory, one database for every access key |
| Consul | 28500 | a dev-mode agent: one server, its own leader |
| Firestore emulator | 28080 | in memory; a test gives itself a project of its own |

The SQL engines run only under the compose profile `sql`, started with
`docker compose -f dev/integration/compose.yml --profile sql up --wait`. Their
rows follow, a block for each group of the SQL build, each opened by two rows
of dashes, which the reconciliation passes over, so that branches built in
parallel add their rows without touching each other's: PostgreSQL 15 and 18
(postgres-base), then MySQL 8.4 and MariaDB 11.8 (mysql-base). The transport
tests also want a server with a CA-signed certificate and, for MySQL, one with
TLS off; they skip unless IQKVS_POSTGRES_TLS_CA_ADDR, IQKVS_POSTGRES_TLS_SELF_ADDR,
IQKVS_MYSQL_TLS_CA_ADDR and IQKVS_MYSQL_NOTLS_ADDR (with the CA's file in the
two _ROOT variables) name them.
`dev/integration/sqlci/up.sh DIR` starts those servers, and the sockets below:
it makes a throwaway CA and certificates under DIR, brings up the services of
`sqlci/compose.yml` (each extends one of the profile's, so the image digests
stay in this compose file) and prints the variables naming them, one
`NAME=value` a line. The `integration-sql` workflow runs it beside the sql
profile and then the race tests of `internal/sqlkv`, `driver/sqlite`,
`driver/postgres` and `driver/mysql`, on a push to main or a pull request that
changes the SQL code, `kvtest`, this directory or the workflow, and by hand;
the `integration` workflow starts the stack without the profile, so the SQL
suites skip there.

| Service | Host port | Notes |
|---|---|---|
| - | - | - |
| - | - | - |
| postgres 15 | 25415 | no TLS; password and database iqkvs |
| postgres 18 | 25418 | no TLS; password and database iqkvs |
| - | - | - |
| - | - | - |
| mysql 8.4 | 23384 | the self-signed certificate MySQL generates; root password and database iqkvs |
| mariadb 11.8 | 23318 | root password and database iqkvs |
| - | - | - |
| - | - | - |
| mysql 9 | 23397 | 9.7, the self-signed certificate MySQL generates; root password and database iqkvs |
| mariadb 12 | 23312 | 12.3; root password and database iqkvs |
| pgbouncer | 25440 | 1.25, transaction pooling, max_prepared_statements 0, in front of postgres 18 |

The SQL suites also read these, each test skipping until its variables are set:

- `IQKVS_MYSQL9_ADDR` and `IQKVS_MARIADB12_ADDR`: the newest MySQL 9 and
  MariaDB 12, run through every suite beside 8.4 and 11.8.
- `IQKVS_POSTGRES_PGBOUNCER_ADDR`: a PgBouncer in transaction pooling mode
  with `max_prepared_statements = 0`; the PostgreSQL suites run through it
  with `ExecMode` exec (Open) and with a pgx stdlib pool in exec mode (New).
- The PostgreSQL addresses also run New over a lib/pq pool
  (`TestNewOverLibPQ`).
- `IQKVS_POSTGRES_SOCKET_DIR` (the directory holding `.s.PGSQL.5432`),
  `IQKVS_MYSQL_SOCKET` and `IQKVS_MARIADB_SOCKET` (the socket files): Open over
  a unix socket. The test process must see the socket, so mount the server's
  socket directory (`/var/run/postgresql`, `/var/run/mysqld`, `/run/mysqld` in
  the official images) as a volume into both the server's container and the
  one the compiled test binary runs in, or bind-mount it to this machine when
  the docker daemon shares its filesystem.
- The TLS floor test (`TestTheTLSFloorHoldsUnderALivePool`) reuses the
  transport tests' servers: a proxy in the test replaces the server behind a
  store's address with each of the others and checks that new connections
  never fall below the transport Open reached.

The three Redis cluster nodes and the one-shot that joins them run with
`network_mode: host`, and the compose file says why: a cluster node gossips the
address it announces, so a node announcing loopback from inside its own
namespace sends its peers to themselves, and a node announcing its container
address gives a client on this machine an address it cannot reach. Sharing this
machine's namespace makes one address true for both, and it means those services
publish nothing: the port each binds is already a port of this machine. It also
means the fault injector cannot be put in front of them, because it dials its
upstream from the compose network and they are not on it.

## Wire faults

`RunWireFaults` does each of the eight fault shapes in `kvtest.FaultShapes` to a
driver and holds the error that comes back to the licence that shape gives. A
shape this package cannot produce skips by name with the reason, so a run says
what it proved rather than what it attempted.

Three of the eight are produced by the proxy, three by an address chosen so that
reaching it fails, one by a backend that refuses a credential and one by a
client's own pool. A connection refused before the request is written is in the
second group and not the first, which is not where it started: the proxy is
reached through a port the container runtime publishes, and the runtime's
forwarder accepts a connection before it discovers there is nothing behind it,
so a disabled proxy hands the client an established connection rather than
refusing one. `TestAPublishedPortAcceptsWhileTheProxyIsDisabled` is the
measurement, and the row is produced by an address that really refuses and by a
forwarder of this package's own that is taken away under a client that was using
it.

The row about a client's own pool is the one that has to be answered rather than
left alone. A run declares either a subject over a bounded pool and how many
calls at once exhaust it, or why its client has no pool a call can exhaust, and
`checkWireConfig` refuses a run that says neither: a row that skips for want of a
field nobody has thought about reads as seven of eight for ever. Of the four
subjects here, one has such a pool and three say why they have not. `rueidis`
multiplexes every command it can pipeline and takes no connection per call;
`driver/memcached` bounds how many idle connections it keeps rather than how many
calls may be in flight, so a call that finds the free list empty dials one; and
the stand-in dials per call and holds nothing.

The subject with the pool is `driver/goredis` over a client this package built,
and the reason it is not opened through the driver's own constructor is one
number. go-redis takes the bound on waiting for a free connection from the bound
on waiting for a reply, one second later, and the row needs them apart: the
connections are held by answers the proxy is delaying, so a client that waited a
reply's patience for a connection would be served rather than starved, and one
that shortened its reply patience to shorten its pool patience would have its
holders give up first and hold nothing. The store over that client is the driver
and the error graded is the driver's classification, which is what the shape is
about. The call that is graded is the one that could not have a connection: the
calls holding connections have written their requests and are waiting, so their
failure belongs to the deadline row, and grading one of those against this row
failed a driver for an ambiguity it had judged correctly.

Three rows are built on an answer being held. Registering a toxic and having it
take effect on a connection that is already open are two different events, so
each of those rows writes once through the proxy first and requires that write to
take as long as the hold. A row that skipped the proof measured a race with the
control API, and reported a backend answering normally as a fault the subject had
failed to classify.

The row the ambiguity model exists for requires the request as well. Its
forwarder counts the bytes it carries towards the backend, and the cut is made
only once that count has risen since the call began by as much as the subject's
request occupies: a subject that connected and buffered its request looks
exactly like one that wrote to anything that only waits, and grading it as
ambiguous would excuse a driver that knew perfectly well nothing had been
applied. The size matters as much as the movement, because a client library
shakes hands on a new connection before it writes a caller's request, and a
check that waited for any byte at all was satisfied by the handshake and cut
before the request was written. The subjects therefore write a value no
handshake is as large as and say how large.

The count separates a subject that wrote its request from one that wrote
nothing, and no more than that: a forwarder reads no protocol, and what became
of the bytes at the backend is the ambiguity itself. Every connection the
subject might choose is warmed before the hold goes on, and warmed
simultaneously, because one call at a time is served by one connection however
many times it is repeated.
