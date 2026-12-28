# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Each
module in this repository is versioned and tagged independently; entries name
the module when the change is not in the root.

## [Unreleased]

### Changed

- (dev) `iqkvs-bench run` leaves the hardware, the kernel and the names of other
  programs on the machine out of its artifacts, which the bench-release workflow
  publishes.

### Fixed

- `driver/redis`: `PipelineConnections: 1`, or `connections=1` in a connection
  string, opens one connection to a single server, or to the primary Sentinel
  names. It opened up to four, because the client library reads that setting as
  its default.

## [0.9.3] - 2026-12-26

### Changed

- **Breaking:** `WatchStreamOf` takes the function that starts the watch, not a
  sequence. Replace `WatchStreamOf(ctx, w.Watch(ctx, o), n)` with
  `WatchStreamOf(ctx, func(ctx context.Context) iter.Seq2[Event, error] { return w.Watch(ctx, o) }, n)`.
  `Close` ends an idle subscription, where it waited for the next event, and
  `Err` is set by the time `Events` closes.
- **Breaking:** `failover.Store.Close` leaves both stores open, because the
  caller opened them. Close them yourself.
- **Breaking:** `GetMany` appends to `dst` in every driver, as the interface
  says. The bbolt, bigtable, consul, dynamodb, etcd, file, firestore, pebble
  and SQL drivers overwrote it. Pass `dst[:0]` to reuse a buffer.
- `kvtest`: the conformance suite checks that `GetMany` keeps what `dst` held. It
  passed an empty slice, which a store that overwrites also satisfies.
- **Breaking:** `driver/nats` offers per-key expiry only on a bucket that keeps
  one message per key. On a bucket with history, an expired value uncovered the
  one before it. Create the bucket with `History: 1` to use expiry. The longest
  expiry is 36,500 days: the server wraps one that ends after 2262 into the
  past, which removed the value at once.
- `dsn` refuses a query it cannot read, one parameter given twice in different
  case, an empty `ns`, and a `timeout` of zero or less. It dropped the
  parameter or ignored it, so a malformed query could open the whole backend
  instead of one namespace. Percent-encode `;` and `%` in a value.
- `driver/nats` reads go to the stream's leader, also on a bucket that allows
  direct gets. Restricted users need `$JS.API.STREAM.MSG.GET.KV_<bucket>`.
- `driver/redis` versions start from the server's clock, or from a random
  number in transaction mode, and not from one. Function mode needs the new
  library, and refuses the old one at open: run `FUNCTION LOAD REPLACE` before
  you upgrade the stores, which can go on calling it. Restricted users need
  `TIME` for versioned scripts, `MULTI` and `EXEC` for `Increment` with an
  expiry, and `CLIENT INFO` for `NewWatching`.
- `driver/goredis`, `driver/dynamodb` and `driver/bigtable` return a write that
  failed instead of letting the client library send it again, so a throttled
  write, or one sent during a cluster failover, reaches the caller.
- `codec/cbor` writes `time.Time` as RFC 3339 text in UTC with nanoseconds. It
  dropped everything below a second. Values already stored still decode. The
  encoded bytes of a time differ from earlier versions, a time decodes in UTC,
  and a year outside 0 to 9999 is refused.
- `LoadImageFile` reads the file into memory on every platform instead of
  mapping it, so a load needs room for the image as well as the store.
  `ImageSourceMapped` remains and is no longer reported.
- A snapshot of a memory store holds off all writers while it collects the
  shards. Reads are unaffected.
- The mirror wrapper's `Ping` reports a failure of either member under both
  policies.
- `driver/bigtable` marks its bulk writes through the context, a third
  exception to the house rules: the client library gives a driver no other
  means to stop it sending a bulk request twice.

- `hash.IQHash` is now a port of `github.com/iqhive/iqhash` v1.0.2 (commit `5ccb2796`,
  Apache-2.0), and its digests changed. The port in 0.9.1 said it was of v1.0.0 and was of
  a pre-release commit, `04c3a78`, which computes a different function; v1.0.0, v1.0.1 and
  v1.0.2 compute the same one. The port is pinned to v1.0.2's own vectors, its
  verification digest and its reference implementation. No stored data is
  affected: `hash/maphash` is the default hasher, a memory image holds keys and values and
  no digest, nothing in the repository persists a digest, and `internal/hash` is internal,
  so no consumer of the module could build an `IQHash`. Benchmark results for the two ports are unavailable.
- (dev) `iqkvs-bench run` with a CPU allocation declared in
  `IQKVS_JOB_CPUS` is admitted, and its record
  marked contended, by whether those processors have the ones it uses free of other work,
  read from their own lines of `/proc/stat` with the runner's own time taken off. The rule
  counted the processors free in the runner's own set against work anywhere on the host,
  so a run of 16 in a job of 24 waited for the whole host to have no more than eight
  processors' worth of other work, and work starting anywhere during a run marked it
  contended. The record names the job (`runs[].load.before.job`, `.after.job` and
  `.during.job`: the processors, the job's token from `IQKVS_JOB_ID`, and the work on
  them) and keeps the machine-wide figures as context. A run is admitted beside other
  work on as many of the job's processors as it leaves spare, but its record is marked
  contended when other work on them over the run came to more than half a processor,
  wherever on them it ran: the job is both threads of whole cores, so work on the
  processors a run leaves spare runs on the second thread of a core the run uses.
  Outside such a job the rule and the record are as they were.
- (dev) `tagcheck`, which the release workflow runs on every tag, holds a tag
  to its own major and minor version: it must be newer than its module's
  newest tag on that line, so a patch to an older line, cut from a
  `release/vX.Y` branch, is accepted once a later line is tagged, and a tag
  that starts a line must be newer than the first release of every line the
  module already has. It refused any tag not newer than the module's newest,
  whatever its line.
- `driver/postgres`: Touch, Persist, GetAndTouch, Replace, the
  compare-and-swaps and CompareAndDelete judge a key after taking its row lock,
  which closed the lapse and deadline windows. It costs a lock step and a second
  fetch of the row that the write did not have as one plain UPDATE: the CTE
  finds the key in its index and locks the row, and the UPDATE or DELETE then
  joins that row by key.

- The code follows the maintainer's house rules for Go, as far as a library
  can. No `else` remains, and no `init` function: the benchmark suites register
  when first asked for, from one function that lists them in the order the init
  functions ran. Errors are matched with `errors.As` rather than the generic
  `errors.AsType`, and the linter's `errorsastype` analyzer, which asks for the
  opposite, is off. No channel has a buffer above one except `WatchChan`'s, which
  is the caller's to size: the semaphores in the etcd driver, the SQLite driver,
  `emulate`, the memory engines' managed writer and the loader are a mutex and a
  count, each package keeping its own copy, and the tests and test helpers that
  collected results or events in buffered channels collect them in slices and
  queues under a mutex. Every package has a file named after it: `store.go`
  became `iqkvs.go` at the root and the package's own name in each driver, in
  `memory`, `memory/generic` and `internal/sqlkv`; where a package's `doc.go`
  is read by no tool it now carries the package's name, while the drivers'
  `doc.go`, which `drivercheck` and `dsngen` read, stays; and
  `internal/driverutil` has a `driverutil.go` holding its package comment.
  The bigtable-admin example exits through `os.Exit` rather than `log.Fatal`.
  Two exceptions stand by the maintainer's decision, and the code names them:
  `WatchChan`'s buffer, and the marker the etcd, Firestore and SQL drivers put in
  a transaction's context to refuse a nested transaction, which no other means
  can see. One cost is visible in the escape gate: `errors.As` takes its target
  as `any`, so the target escapes, once on the memory engines' error path.

### Fixed

- `driver/goredis`: a store built by `Open` over a cluster no longer resends a
  write after a lost connection or a timeout, which could apply it twice.
  `RetryPolicy` reports the resends of a borrowed cluster client.
- `driver/redis`: a version is not issued again after its key is deleted or
  expires, so a stale `CompareAndSwap` no longer succeeds against a new value.
  Keys created by stores not yet upgraded still start at one, and a server whose
  clock moves in coarse steps, as the one on Windows does, can still repeat a
  version within a step.
- `driver/redis`: a transaction whose reply was lost is reported as ambiguous.
- `driver/redis`, `driver/goredis`: `Increment` with an expiry no longer leaves
  a counter that never expires.
- `driver/redis`: `NewWatching` subscribes on the borrowed client's own
  database, and refuses if the server does not say which that is.
- `driver/redis`: a sidecar `DeleteMany` error names positions in the caller's
  list.
- `driver/postgres`: Touch, Persist, GetAndTouch, Replace and
  CompareAndSwapValue no longer report a live key as absent or changed after
  waiting for another transaction that rewrote it.
- `driver/dynamodb`: the SDK no longer resends a write. A lost reply could
  apply `Increment` twice, or make a successful `Create` report that the key
  was taken.
- `driver/bigtable`: the client library no longer resends `Delete`,
  `DeleteMany` or `SetMany`, which could remove or overwrite another client's
  newer value.
- `driver/file`: a key with an expiry no longer expires up to a second early.
  With `Sync` on, a deletion is flushed to disk before it returns, and so are
  the parents of a directory the store creates.
- `driver/nats`: a watch that falls behind reports the number of messages it
  missed with `EventLagged`. A limited listing no longer leaks a goroutine, and
  a listing or watch cut short by a lost connection returns an error.
- `driver/nats`, `driver/etcd`: closing a store ends its watches with
  `ErrClosed`, over a borrowed client too.
- `driver/consul`: `CompareAndDelete` returns false for a key that is already
  gone, and a transaction the ACL system denies is an error, not a failed check.
- `memory`: `Snapshot`, a `Scan` or `Keys` with `Consistent`, and `SaveImage`
  observe one point in time across every shard. A view taken during writes could
  hold a later write without an earlier one, or part of an atomic batch.
- `memory`: each subscriber to a `Watch` receives its own `Value`, `Prev` and
  `Version`. One subscriber writing to its event changed what the others read.
- `memory`: `LoadImageFile` no longer ends the process when another program
  truncates the file during a load, and no longer loads bytes changed after the
  checksum was checked.
- `memory`: with `EngineCLHT`, a key deleted and created again could be read,
  then missed by a later read, then found again.
- `emulate`: `SetMany` keeps the last item for a repeated key.
- `WithTimeout` offers a working iterator over a store that has only a sequence.
- `namespace.Prefix` publishes `Bytes` as `Unknown`, so a strict `Require` for
  it fails.
- The tiered wrapper no longer serves a replaced value from L1 after an L2 write
  that may have been applied, and subscribes to its invalidation feed again when
  the feed ends.
- `SetMany` and `DeleteMany` on the sharded wrapper, and on the tiered wrapper
  outside write-back, return a `BatchError` with positions in the caller's
  batch.
- A batch error, from a driver or a wrapper, no longer hides an ambiguous item
  behind one that is safe to send again.
- An error returned by a caller's `View` or `Txn` function no longer opens the
  breaker, and one from `View` no longer switches a failover pair.
- The loader no longer replaces a write, delete or clear made through it while a
  load ran, and no longer caches a caller's cancellation as a miss. A panic in a
  load function reaches the waiting callers, who can recover it. With no caller
  waiting, it ends the program.
- The retry, breaker and failover wrappers no longer panic when a store returns
  no slice with a failed `GetMany` or `Append`.
- `codec/compress`: LZ4 no longer reads every value back as empty when
  `WithMaxDecoded` is `math.MaxInt`.
- An expiry close to the longest `time.Duration` no longer wraps into the past in
  the bbolt, pebble, etcd, memcached and file drivers, or in `legacy.Import`,
  which refuses it with `ErrInvalidTTL`.
- `legacy.Import`: `SetTTL` copies the value and stores nil as empty, `SetTTL`
  and `Increment` are ambiguous when the value was stored and its expiry failed,
  and `Touch` over Redis or an unnamed backend reports an absent key as not
  found.
- `legacy.WithAtomicExpire` writes saves of one key in order, and no longer loses
  a save when two are made at once.
- `driver/sqlite`: one store holds a database file, as the package
  documented and v0.9.1 did not do. Open takes an exclusive lock on
  `<path>-iqkvs.lck` before its first connection and releases it after its
  last; a second Open of the file, in the same process or another, waits
  `Config.LockTimeout` and is refused with `ErrConflict`, having opened
  nothing. The lock is the operating system's, flock(2) or a Windows share
  mode, so a process that dies leaves none behind; where the system has
  neither (wasm, plan9, illumos, Solaris, AIX) a file database is refused
  with `ErrUnsupported`.
- `driver/sqlite`: `Config.Memory` and the `sqlite+memory` scheme open an
  in-memory database private to the store; v0.9.1 refused them.
- `driver/postgres`, `driver/mysql`: `Clear` and `DeletePrefix` are
  published `EmulatedWeak`, which they are at READ COMMITTED (PostgreSQL's
  default, and MySQL's through Open), with a note saying what they still
  promise: indivisible against readers, but a writer's earlier insert into
  the range can survive the delete while its later update does not. They
  were published `Native`.
- `driver/mysql`: a write that waits for another transaction's row lock
  judges whether the key is live, and stamps its deadline, when it reaches
  the locked row (`SYSDATE(6)`), not at the statement's start, so a key that
  lapses while the write waits is no longer rewritten or extended as if
  live. The windows that remain, a MySQL batch's deadlines computed before
  its row locks and, on both networked engines, a deadline computed with an
  INSERT's values, are named in the descriptors' `deadline window:` and
  `insert deadline window:` notes, the last for a write that waits on
  another transaction's insert of the key, or on its delete of the key's
  row, and the first for one that waits on a holder of an existing row.
- `driver/postgres`: a write over an existing key that waits for another
  transaction's row lock judges whether the key is live, and counts its
  deadline, after the wait, by `clock_timestamp()`, so a key that lapses
  while Touch, Persist, GetAndTouch, Replace, Create, a compare-and-swap,
  CompareAndDelete, Increment or Swap waits is no longer rewritten or
  extended as if live, Set no longer keeps the life of a row that lapsed
  meanwhile, and a deadline set on an existing row is no longer early by
  the wait. The plain UPDATEs and DELETE lock the row first in a
  `MATERIALIZED` CTE, and an upsert's conflict arm reads the clock once for
  all its assignments; a read still judges at the statement's start. The
  descriptor's `lapse window:` and `deadline window:` notes are withdrawn,
  and only the `insert deadline window:` note remains.
- `driver/postgres`: `SetMany` and `AtomicSetMany` through `Open`, which run
  as one pgx batch in one implicit transaction, report a failure as
  ambiguous when the server ended the session, a FATAL such as a backend
  terminated while the batch's commit waited, as they do a cut connection:
  the server can end a session after the commit is durable. They reported
  it as definite. Only an ERROR, which rolls the batch back, is definite.
- `driver/mysql`: a store that probes the server sizes its prepared hot set
  at Open to the server's room for prepared statements, shared among its
  connections, as the SQL driver design says, so that the store with every connection
  open fits what the server had free when it opened. The room is read, not
  reserved: stores that open before the ones already open have prepared
  what they will, replicas started together among them, each see the same
  room and together can exceed `max_prepared_stmt_count`, and the server
  then refuses a preparation (1461), which fails that call with
  `ErrCapacity`, definitely.
- The shared SQL suite's item 25 writes each of MySQL's SetMany row buckets
  as a batch of its own before it measures what a store with an uncut
  prepared hot set keeps, so it measures the whole set: a SetMany of exactly
  one bucket's rows is one autocommit statement, which prepares that bucket
  and keeps it. It wrote one batch of 255 keys, which runs inside a
  transaction and prepared none of them, and so could not fail a sizing
  that stopped counting SetMany's statements. The sizing is unchanged.
- The integration stack's MariaDB 11.8 and 12 servers run with
  `performance_schema` on, as MySQL's do by default, so that item 25 counts
  what a store keeps prepared there and runs in CI rather than skipping. It
  is sized down to what item 25 reads, its threads, its statement classes and
  its prepared statements, which keeps it to about a seventh of the memory it
  takes at its defaults, and sqlci's socket server, which counts no prepared
  statements, runs with it off.
- `driver/sqlite`, `driver/postgres`, `driver/mysql`: a scan page holds at
  most `Config.ScanPageBytes` of values, or one row whose value is larger, as
  the configuration documented and v0.9.1 did not do: the setting was
  validated and never applied, so a walk with values buffered a page of
  `ScanPage` rows whatever their size, up to 256 values of the 32 MiB limit
  on SQLite's defaults. A row that would take a page past the bound is read
  on the next, and a page after one cut short asks for no more rows than it
  held.
- `driver/mysql`: a store that probes the server, as Open does by default,
  enforces and publishes the smaller of `Config.MaxValueBytes` and the
  server's `max_allowed_packet`, as the configuration documented and v0.9.1
  did not do. A store configured past the packet sent a larger value, which
  the server refused after the statement was sent, so that the write was
  reported ambiguous although nothing was applied; it is now refused with
  `ErrValueTooLarge` before anything is sent.
- `driver/redis`, `driver/goredis`, `driver/memcached`, `driver/nats`,
  `driver/consul`, `driver/dynamodb`: a TLS handshake the server refuses
  with an alert, over the protocol version, the cipher suites, a certificate
  or a name, is reported with a retry class of never rather than backoff, as
  the transport-security row of `kvtest.FaultShapes` requires. The same
  configuration is refused the same way however long a caller waits, so a
  caller that followed `IsRetryable`, as `middleware/retry` does, retried it
  for ever. The kind stays unavailable, a write that may have been applied
  stays ambiguous and unsafe, and a connection reset or lost during a
  handshake keeps backoff. An alert after a handshake that succeeded, such as
  the bad record MAC a record damaged in transit produces, is classified the
  same way, though a fresh connection would succeed: crypto/tls's error does
  not say which phase it came from. The fix is in the classifier these drivers
  share.
  The gRPC drivers, whose client libraries report a refused handshake as a
  status or a deadline, are unchanged; the SQL drivers' entry follows.
- `driver/postgres`, `driver/mysql`: a TLS handshake the server refuses on a
  connection the pool dials after Open, with an alert or with a record that is
  not TLS, is reported as `ErrInvalidArgument`, kind invalid, with a retry
  class of never, as Open reports a refused handshake and the pool a
  connection below the TLS floor Open reached. It was reported as an
  unavailable server with a backoff retry, which the same configuration meets
  the same way however long a caller waits. A write that may have been
  applied stays ambiguous and unsafe: an alert can arrive after a statement
  was sent.
- `driver/mysql`: Set, SetTTL, SetMany and Increment judge whether the row
  they meet has lapsed once, in the first assignment of their upsert, which
  keeps the judgement in the session variable `@iqkvs_lapsed` for the
  assignments after it. Each assignment read `SYSDATE(6)` for itself, so a
  row whose deadline passed between two of them kept its life and started its
  versions again at 1, which issued again the version token the row issued
  when it was created, and a CompareAndSwap holding that token succeeded
  against a value it never read; Increment also restarted the counter at the
  delta under the old life.
- `driver/redis`, `driver/goredis`: a write whose connection failed in the
  dial, a TLS handshake the server refused among such failures, is reported
  as never sent when the store built its own client: not ambiguous, and with
  the retry class its failure licenses, which for a refused handshake is
  never. Both drivers took a failure for the dial's only when the network
  error named the dial, which a handshake's alert does not, and reported such
  a write as possibly applied. A store over a client the caller lent dials
  with the caller's function, and a write there whose handshake was refused
  is still reported as possibly applied.
- `driver/postgres`, `driver/mysql`: a transaction is linearized at its
  flush, as the SQL driver design says: every write the flush applies judges whether its
  key is live, and counts its deadline, at the one instant the flush holds
  the transaction's reads to, read once every key it writes is locked. Each
  write read the clock for itself, later, so in a transaction that committed
  a key it read live, whose deadline fell during the flush, could be made
  persistent by its rewrite under PreserveTTL, or given a fresh life by a
  plain Set. MySQL's flush now also locks the keys a transaction writes
  without reading them, a statement each, and reads the server's clock,
  before it writes.
- `driver/postgres`, `driver/mysql`: the descriptors' `insert deadline
  window:` note also names a write that waits on another transaction's
  delete of the key's row, which commits and leaves the write inserting the
  key with a deadline computed before the wait, as one that waits on
  another transaction's insert does. The descriptors, the statements' notes
  and `driver/postgres`'s mapping said a lock wait never made a deadline
  early. Item 22 of the shared SQL suite holds both engines to the note
  with a holder that deletes the row and commits.
- `driver/mysql`, `driver/postgres`: a connection the pool dials after Open at
  a TLS floor, to a server that no longer offers TLS, is refused as the SQL driver design
  refuses a connection below the floor: `ErrInvalidArgument`, kind invalid,
  with a retry class of never, and with text that names the floor and says
  the server offers no TLS. It was reported as an unavailable server with a
  backoff retry, which the same configuration meets the same way however long
  a caller waits. It is never ambiguous: go-sql-driver refuses such a server
  while it reads its greeting, and pgx before it sends its startup message. A
  borrowed go-sql-driver or pgx pool whose caller set TLS without a fallback
  is refused the same way.
- `driver/mysql`: Expiration judges a key live and reports the now its
  remaining time is counted from by one reading of the server's clock, taken
  in a derived table of one row. It read `SYSDATE(6)` in its condition and
  again in its select list, so a key whose deadline passed between the two
  was reported scheduled with no time remaining, or less than none, which a
  hit never is. PostgreSQL's Expiration reads `statement_timestamp()`, which
  holds still through a statement.
- (dev) `iqkvs-bench`'s load record counts the time a virtual machine's processors ran
  once. The kernel puts it in the user and nice columns of `/proc/stat` and repeats it in
  guest and guest_nice, and the record added all four, so on a host that runs virtual
  machines, as the shared development hosts do, the busy time of the machine and of a
  allocated CPU set's processors, the total each is a share of, and the other work taken
  from them were all overstated.
- (dev) `integration-sql` runs backend families separately and serializes test
  packages. PostgreSQL subjects run in separate binaries to release their
  heaps between invocations.

- (dev) The integration stack disables MySQL binary logging because the
  isolated tests do not use replication logs.

- (dev) `actionscheck` refuses a workflow job that starts a container without naming it
  `$STACK` after the run and job, stopping it by that name in an `if: always()` step,
  and running `reclaim-runner.sh`, which the setup-go action runs. A container a job
  leaves on a self-hosted runner holds the runner's ports and disk until it is removed.
- (dev) The big-endian job stops its emulated test container when it ends, however it
  ends. It ran `docker run --rm` with no name and no teardown step, so a cancelled or
  timed-out job killed the docker client and left the container running its tests on
  the runner. The container is now named and labelled `org.iqhive.iqkvs.job` after the
  run and job, an `always()` step removes it, and the job runs `reclaim-runner.sh`,
  which now also removes a container so labelled that an earlier job left behind.
- (dev) A job on a self-hosted Linux runner first removes the container stacks that a
  job whose runner died left there, and frees disk when the runner is short of it.
  The setup-go action's `reclaim-runner.sh`
  removes every `iqkvs-<run id>-<attempt>-<job>` compose project but the running job's,
  since each runner runs one job at a time against a docker daemon of its own. Below
  20 GiB free it then removes docker's dangling images, build cache and unused anonymous
  volumes, the Go build cache, the Go module cache and last every unused image, stopping
  as soon as there is enough.
- (dev) Every workflow job but `bench-release.yml`'s measurement runs on a GitHub-hosted
  runner, and the repository variables `IQKVS_RUNS_ON` and `IQKVS_RUNS_ON_WINDOWS` are no
  longer read. The default labels named runners that do not take a public repository's
  jobs, so every run on main waited until GitHub cancelled it.
- `codec/compress`, `driver/bigtable`, `driver/firestore`, `driver/etcd`, `driver/nats`,
  `driver/pebble`, `drivers/standard`, `cmd/iqkvsctl`, `middleware/otel`: the dependencies
  with published advisories are raised to the versions that fix them.
  `golang.org/x/net` is v0.64.0 (GO-2026-7051), `github.com/klauspost/compress` v1.20.2
  (GO-2026-6865), and the OpenTelemetry SDK and trace modules v1.47.0 (GO-2026-6974).
- (dev) `benchtables` reports a regular file standing where a results directory belongs as
  an error on Windows too. Windows calls a path beneath a file missing, so the render there
  said that nothing had been measured.
- `kvtest`: the driver report leaves item 11 undecided, and says why, in a tree that has
  published no benchmark results. It failed every driver in a checkout without
  `dev/bench/results`, which is not committed because a run records the host it was measured
  on. A table that names a run, a rendered row or a release directory without the rest of
  the publication still fails.
- `kvtest`: the driver report creates the directory `Subject.ReportPath` names. The
  reports are not committed, so in a fresh checkout a driver with no other test data had
  nowhere to write one and its report failed.
- The capability matrix has a column for `driver/firestore`, captured against the Firestore
  emulator the integration stack pins. The driver's acceptance test requires the column and
  the matrix had none.

### Security

- `dsn` parse errors no longer quote the connection string, and parameter errors
  no longer quote the value. Both could put a credential in a log.
- `legacy.ParseRedisLocation` refuses `/password` and `tls:///password` with
  `ErrNoHost`. It returned the password as the address, which was then printed.

## [0.9.2] - 2026-11-06
### Added

- The application endpoint, with its examples and module declarations.

### Changed

- `hash.IQHash` now ports `github.com/iqhive/iqhash` v1.0.2 (commit `5ccb2796`,
  Apache-2.0), and its digests changed. The port shipped in 0.9.1 said it was of
  v1.0.0 and was of a pre-release commit, `04c3a78`, which computes a different
  function; v1.0.0, v1.0.1 and v1.0.2 compute the same one. No stored data is
  affected: `hash/maphash` is the default hasher and nothing here persists a
  digest.

### Security

- `driver/firestore`, `driver/bigtable`, `driver/etcd`, `drivers/standard`,
  `cmd/iqkvsctl` and `examples` require `golang.org/x/net` v0.60.0, with the
  `golang.org/x` modules it needs. This fixes GO-2026-6603, GO-2026-6610,
  GO-2026-6611, GO-2026-6612 and GO-2026-6617, which govulncheck found reachable
  in each module. The v0.8.0 tags carry v0.38.0 and the release gate refused
  them for it; v0.8.2 carried the v0.59.0 update.

## [0.9.1] - 2026-10-25

- (dev) Everything `make` runs, and every fuzz campaign and smoke run, keeps to
  `IQKVS_MAXPROCS` processors: 16 unless it is set, and no limit when it is 0. On Linux
  `dev/tools/cpucap/cpucap.sh` pins `make` to the least busy of them, and everything it
  starts inherits them, `GOMAXPROCS` and `go test`'s default `-p` included; where nothing
  can be pinned, as on macOS, `GOMAXPROCS` is set to the cap unless the caller set it.
The first public release, including the source changes from the internal
0.8.x milestones. Version 0.9.0 was reserved and not released. This entry is
a cumulative public-release overview; its feature inventory includes
components introduced in earlier milestones.
Changes to the repository's own tooling, marked (dev), follow this entry
rather than sit in it, so that its release notes fit the length GitHub
accepts.


### Known limitations

- **Pre-v1.** A minor release may still change the API before v1.0;
  [docs/versioning.md](docs/versioning.md#before-v1) says what will not change.
- **Provisional defaults, measured on amd64 alone.** Every default rests on
  benchmarks from `refbox-amd64`, a container on a shared host that the
  benchmark programme marks provisional, and no arm64 machine has been
  measured. On arm64 the standard library's `hash/maphash`, the default hasher
  of seven memory engines, spread keys sharing a prefix unevenly over shards in
  the distribution test, which is skipped there.
- **Tiered write-back is an experiment, with known defects; do not use it in
  production.** In write-back mode `middleware/tiered` acknowledges a write before L2 has
  it, and reviews found defects this release does not fix: an expired waiting write can
  take away the earlier acknowledged write it replaced without reporting it; while L2
  fails, L2 traffic grows with the square of the writes and nothing bounds what is held;
  one L2 write that never answers holds every flush, and `Close` with no deadline then
  does not return; and more, listed in
  [docs/middleware/tiered.md](docs/middleware/tiered.md). Write-through, the default,
  has none of them.
- **Codecs.** `codec/aead` binds a ciphertext to its version and key identifier but not to
  the store key, so whoever can write to the backend can move a sealed value to another key,
  or put back an older one, and it still opens; the package docs and
  [docs/security.md](docs/security.md) say what an application can do about it.
- **64-bit only.** A 32-bit build is refused with
  `undefined: iqkvs_requires_a_64_bit_platform` (the Go version policy).
- **Plain schemes stay plain.** `redis://`, `memcached://`, `etcd://` and `nats://`
  reach a remote host without TLS when asked to, as their schemes say; use `rediss://`,
  `etcds://` or `natss://` for anything that crosses a network you do not control
  ([docs/security.md](docs/security.md)). `BIGTABLE_EMULATOR_HOST` is read by Google's
  client library itself and turns TLS off without the driver seeing it.
- **A refused TLS handshake looks like an outage.** A server that refuses the handshake
  with an alert reaches the shared error classifier as a network error, so the drivers
  that use it classify it as unavailable and retryable after a pause, and retry, breaker
  and failover treat a certificate misconfiguration as an outage rather than a refusal.
- **Fuzzing** is short of the cumulative CPU-hours the v1.0 criterion asks for;
  [dev/fuzz/ledger.json](dev/fuzz/ledger.json) holds the running total.

### Added

- `driver/sqlite`, `driver/postgres` and `driver/mysql`: three SQL drivers over one
  engine-independent core, `internal/sqlkv`. Each offers the v1 common set: Get,
  Set and Delete; SetTTL, Expiration, Touch and Persist; Exists; Create and Replace;
  GetVersioned, CompareAndSwap and CompareAndDelete; Increment; ordered, keyset-paged Scan
  and Keys; DeletePrefix; GetMany, SetMany and DeleteMany; Len, Bytes and Clear. SQLite runs
  in process with no cgo; PostgreSQL's `Open` runs on pgx v5's pool and `New` borrows a
  `*sql.DB`; MySQL and MariaDB run on go-sql-driver. Each passes `kvtest.Conformance` at its
  default configuration: SQLite in `make verify`; PostgreSQL 15 and 18 (directly and through
  PgBouncer), MySQL 8.4 and 9, and MariaDB 11.8 and 12 under `IQKVS_IT` with the compose
  profile `sql`, which the `integration-sql` workflow runs.
- The SQL drivers also offer View, LenPrefix, Swap, GetAndTouch, CompareAndSwapValue,
  Revision, Txn, AtomicSetMany and AtomicDeleteMany, and a consistent scan for a walk that
  asks with `ScanOptions.Consistent`, each at the level its `MAPPING.md` publishes; Watch
  is refused. `Store.Sweep` removes lapsed rows on each driver, and a positive
  `SweepInterval` runs it in the background; by default nothing does, and expired rows
  accumulate. They are experimental, Tier 2, and maintained by `@iqhive/iqkvs-core`;
  the SQL driver design was accepted on 2026-09-28, with go-sql-driver/mysql's MPL-2.0 licence
  accepted for `driver/mysql`.
- The networked SQL drivers connect in the best transport the server allows when nothing is
  configured: verified TLS, then unverified TLS, then plaintext only when the server offers
  no TLS. The mode reached is reported and is the floor for the pool's later connections.
- `driver/firestore`, first published in v0.8.2: an experimental Tier 2 store over one
  collection of one Google Cloud Firestore database in Native mode, a document per key,
  through the Firestore v1 API with the client library's and gRPC's retries off (the Firestore driver,
  maintained by `@iqhive/iqkvs-core`). By default keys of any bytes become
  order-preserving document IDs, so scans are in key order and consistent at one read
  time; conditional writes, versions, counters and serializable transactions are offered,
  expiry is judged on read against the store's clock, and watch, held snapshots, `Clear`
  and prefix operations are refused with their reasons in `driver/firestore/MAPPING.md`.
  `KeyEncoding: firestore.KeyEncodingRaw` (`keys=raw`) uses the key itself as the document
  ID, for keys Firestore accepts as one, and leaves the fields other software keeps in a
  document alone; `docs/drivers/firestore.md` sets out the trade-offs. Every write moves a
  key's version; documents written by the driver's first commit, whose `w` field was a bare
  nonce, read as corrupt, so copy such a collection with that build or delete its
  documents. A server's error keeps its gRPC code and not its message or details, and a
  client the driver builds has the client library's logging and OpenTelemetry spans off.
- `firestore.Open` and `firestore.New` refuse, with `ErrInvalidArgument` and before any
  request, when `FIRESTORE_EMULATOR_HOST` is set and `Config.Emulator` is empty, because
  neither the driver nor its client connects to the address the variable holds
  (the design, the Firestore driver decision 10).
- `driver/firestore`'s conformance suite runs against the Firestore emulator in the
  integration stack and, when `IQKVS_FIRESTORE_LIVE=1`, `IQKVS_FIRESTORE_LIVE_PROJECT` and
  `IQKVS_FIRESTORE_LIVE_DATABASE` are set, against a real database. Where production
  differs from the emulator, the documentation and refusals say so: a descending key scan
  needs a `__name__` descending index, and `reverse=native` is refused at `Open` without
  one; 500 writes per commit is the driver's own bound; and a database in Datastore mode
  is refused at `Open`.
- Every remaining driver but NATS (etcd, Bigtable, Consul, DynamoDB, Pebble and bbolt)
  publishes a secure production `Example`: TLS on, or for the embedded stores owner-only
  files and fsynced writes, explicit timeouts, a strict `iqkvs.Require` and bounded scans. A
  source check holds each example to those clauses, so the driver report item 9 passes for those
  drivers, and `kvtest.DriverReport` lists item 9's source-check clause as undecided only for a
  driver that supplies no such check. `examples/tls` opens a store over TLS against a private
  certificate authority and shows a client that does not trust it refused.
- `driver/redis`, `driver/goredis`: `rediss-sentinel://` and `rediss-cluster://` are the TLS
  forms of the sentinel and cluster schemes. They dial every sentinel and every node with
  TLS and verify the certificates.
- `driver/nats`: `Config.TLS` (`nats.TLS`) and the `natss` scheme, with verification on
  unless `TLS.InsecureSkipVerify`; a `tls://` server address turns it on and `Config.TLS`
  configures it. A production `Example` is included. `driver/etcd` exports `etcd.TLS`, the
  name of `Config.TLS`'s type.
- `driver/nats`: `Config.Token`. A connection string's userinfo with no password is a token,
  as the client library reads it, so a server that authenticates by token can be reached
  from a connection string; `Token` beside `Username` or `Password` is refused.
- The modules this phase adds, each its own module so that a program links what it uses:
  `middleware/sharded`, `middleware/mirror`, `middleware/tiered`, `middleware/slog`,
  `middleware/otel`, `middleware/prometheus`, `drivers/standard`, `cmd/iqkvsctl`,
  `legacy` and `examples`. Each has its own `deps.allow`, tidy check, `CGO_ENABLED=0`
  build and line in `compatibility.json`. None carries a tier, because a tier is a
  driver's maintenance obligation and a wrapper has none.
- `middleware/sharded` spreads keys over independent backends by consistent hashing, with
  `AtomicSetMany` and `AtomicDeleteMany` refusing a grouping that spans members with a
  `CrossShardError`. `middleware/mirror` writes to two stores and reads from one; a
  half-completed write is classified rather than merely reported, and the descriptor
  states the acknowledgement policy. `middleware/tiered` puts a cache in front of a store,
  with four invalidation mechanisms and a descriptor that is deliberately not an
  intersection.
- `middleware/slog`, `middleware/otel` and `middleware/prometheus`, over one shared
  forwarder in `internal/observe`. No key and no value reaches a record unless a
  sanitizer is supplied, no error text unless it is asked for, and an instrumented call
  allocates nothing on the successful path.
- `drivers/standard`, the one import that registers every shipped driver's schemes, and
  `cmd/iqkvsctl`, the operator tool, built on that bundle. It never prints the connection
  string it was given, and a write to a store that is not in this process needs `-force`.
- `legacy`, the adapter for the incumbent, IQ Hive's earlier internal key-value package,
  with a register of twenty-three behaviours at `docs/migration/quirks.md`, each naming the
  incumbent file and line it was read from, the marker that preserves it and the test
  that fails if that code is removed. `dev/tools/cmd/compatcheck` holds the three to each
  other.
- `examples`, with `quickstart`, `logging` and `wrappers`, and a test that runs every
  program in it to completion, skipping one that needs a backend with the reason its
  documentation gives. Eleven packages gain an `Example` that `go test` runs.
- The documentation site answers all twenty-six of section 36's topics, with twenty-one
  new pages and five stubs filled; every fenced Go block in it is compiled and vetted.
  (dev) `navcheck` fails when a page is in no navigation entry, when an entry names no
  file, and when one of those topics has no page; `artefactcheck` fails the build on a
  tracked file that begins like an executable.
- `docs/acceptance.md` answers all twenty of the acceptance criteria's rows and carries the six
  non-code gaps with their stand-ins, and `dev/consumer/legacycallsite` answers item 20's
  first half by building an incumbent call site with one line changed.
- `kvtest.CheckIdentityCodec` and `kvtest.AssertIdentityCodec` hold a codec that
  declares itself an identity codec to what that declares, in both directions, and
  `kvtest.TypedCapabilityRules` decides the codec contract's capability-dropping rules over whatever
  store it is given. `kvtest.Nestings` gains a typed nesting over a codec that
  transforms, the only one where those rules apply, and `kvtest.TypedTransforming` is it
  for a driver's own table.
- `FuzzTyped`, which the design names: a caller's value through the typed
  layer, and bytes somebody else wrote read through a codec that cannot read them.
- A page for codecs and typed values, with every block compiled from a running example,
  and the README's typed block compiled with it.
- The conformance suite runs the prefix operations and the flush it only checked existed,
  refuses an expiry that has already passed on every write path, holds a store that
  declares a default expiry to it on every write path rather than on one, decides a
  published batch limit, and requires a watch event to say whether a value is empty or
  absent.
- `kvtest.WrapperConstructors` reads the repository's source, nested modules included, and
  reports every exported function whose first parameter is a store, or a list of stores,
  and whose first result has a `Descriptor` method or is the store interface; a store
  parameter is read the way a store result is, so narrowing what a constructor accepts
  does not take it out. Every wrapper constructor in the repository is built over several
  inner stores and held to `iqkvs.CheckDescriptorConsistency` and to `kvtest.Conformance`
  without `AllowDeclaredUnsupported`, and none may hand out an interface that only refuses.
- `iqkvs.ApplyRebuild` applies a `Rebuild` to a `Descriptor`; `RebuildDescriptor` now
  calls it.
- `iqkvs.FeatureSet.Within` removes from a wrapper's feature set every interface the store
  it wraps cannot serve, and `iqkvs.ScannerOf` returns a store's enumeration whichever
  shape it takes. Every wrapper now uses `Within` (see Fixed).
- `iqkvs.Descriptor.Claims` reports each thing a descriptor says about a capability it
  does not advertise.
- `middleware/breaker`: a closed, open and half-open state machine in front of a store,
  which counts failures by `ErrorKind` rather than by `iqkvs.IsRetryable`, which is false
  for every error that is not an `*OpError`. It starts no goroutine: an open
  breaker whose cooldown has expired becomes half-open when somebody calls it, and the
  descriptor gains a note and nothing else.
- `middleware/failover`: a primary and a secondary with health-driven switch-over and
  recovery by ping. Reads fall back; a write fails over only where the failure says it
  certainly did not reach the backend, and an ambiguous write is returned to the caller
  rather than reissued. The descriptor is `IntersectDescriptors` weakened
  further, because the caller can be moved between the backends without being told. Both classify errors through `internal/errkind`: an `*OpError`'s
  classification, else the sentinel's, else unknown.
- `middleware/loader`: a wrapper that fills a store from a caller's function when a read
  misses, with the four mechanisms section 25 names: single-flight, a negative cache,
  stale-while-revalidate and a probabilistic early refresh. A shared load runs under a
  context belonging to no caller, so one caller's cancellation releases that caller and
  nothing else, and a load outlives its last waiter. Failed loads are not remembered
  unless a caller asks. `internal/singleflight`, generic in the result, is shared
  by the loader and the tiered store; `golang.org/x/sync/singleflight` is third-party, so
  the root may not take it.
- `middleware/retry`: a wrapper that attempts an operation again only when
  `iqkvs.IsRetryable` says the failure permits it and an operation gate says repeating the
  operation is safe, because section 25 licenses a retry for idempotent operations only.
  Reads and the six keyed writes that converge on the same state are retried; create,
  replace, both compare-and-swaps, increment, swap, get-and-touch and transactions are
  refused, as is everything not named. An ambiguous write is never
  retried (the error and retry model, the retry wrapper's scope). A partly applied batch is handed back with its indexes
  intact. `internal/backoff` holds the randomised doubling wait `iqkvs.Update` used between
  compare-and-swap attempts, now shared with the retry wrapper.
- `docs/middleware/{breaker,failover,loader,retry}.md`, and a Middleware section in the
  documentation navigation, which had none.
- `codec/compress`: zstd, snappy and LZ4 as `codec.Transform` implementations, which
  `codec.Chain` puts in front of any codec. Every transform refuses a claimed decompressed
  size over the caller's limit before allocating for it, and refuses a value that expands
  past the limit while it is being read.
- `codec/aead`: AES-GCM and ChaCha20-Poly1305 as transforms, with the envelope version and
  the key identifier authenticated as associated data, rotation by key identifier with no
  implicit whole-store rewrite, and `aead.Rewrite` for a caller who wants one. No key and
  no key identifier appears under any of package fmt's verbs.
- `codec/cbor`, `codec/msgpack` and `codec/proto`: the three encodings section 24 names
  that need a third-party encoder, each a module of its own because the root module
  requires nothing. Each encodes into the caller's buffer rather than into a fresh one
  that is then copied, and none of them is an identity codec.
- `codec/msgpack` checks every stored value before it decodes one, because the library
  underneath allocates for the element count a container announces. The check refuses a
  container announcing more elements than the remaining bytes could pay for, a value
  nesting past `msgpack.MaxNesting`, and a value that does not end where its input does.
- `codec.JSONv2`, behind `goexperiment.jsonv2 && go1.27`, so that the older of the two
  supported Go releases builds the package without it. It refuses a duplicate object
  name, refuses a string that is not valid UTF-8 in both directions, matches object names
  exactly rather than by case, and writes a nil map or slice as `{}` or `[]` rather than
  as `null`, which is the difference most likely to change what a program does.
- The fuzz targets section 31 names for the codecs: a round trip and an arbitrary-bytes
  target for each of the three encodings, the compression bomb, and AEAD tampering, which
  changes one byte anywhere in an envelope and requires the value to be refused.
- `iqkvs.TypedStore` gains `Features`, `AtomicSetMany`, `AtomicDeleteMany`,
  `CompareAndSwapValue`, `Increment`, `Watch`, `Bytes`, `Flush`, `Txn`, `View`,
  `SaveImage`, `LoadImage`, `DeletePrefix`, `LenPrefix`, `Touch`, `Persist`,
  `GetAndTouch` and `Revision`. The counter, value compare-and-swap, view and image
  methods refuse with `ErrUnsupported` under a codec that is not the identity.
- `kvtest.WithDefaultExpiry` declares that a store gives a write naming no expiry one of
  its own, as `iqkvs.DefaultTTL` does, so the conformance suite checks for that expiry
  rather than expecting none.
- `kvtest.Fake` has `GetString`, `Append` and `SetString`, forwarded to its model, so its
  feature set can be its own. `SetString` applies the key and value limits `Set` applies.
- `kvtest`'s conformance suite gains `RefusesAWalkItDoesNotOffer` and
  `SaysItIsClosedBeforeItRefusesAWalk`, run over a store whose descriptor withholds a
  range and a reverse walk (no ordered scan), a consistent walk (no `CapConsistentScan`)
  or a cursor (no `Scan.Resumable`). Each such walk must be refused with
  `ErrUnsupported`: a consistent walk and a cursor through `Keys` and `Scan`, and all
  four through `NewIterator` when it is created rather than from the iterator's `Err`;
  and a closed managed store must report `ErrClosed` for each through all three. The
  memory engines, the model, `kvtest.Fake`, the root wrappers, the middleware modules
  and the drivers (the remote ones against the integration stack) pass both; neither
  runs over etcd, which offers all four walks, or over Memcached and `null`, whose scan
  cases the suite does not run.
- the write-back publishing rules, "What a write-back tier publishes, and what keeps a waiting write", records the
  write-back descriptor rule, the paths this change closed, and two write-back paths that
  are still open. It supersedes the sentence of the tiered descriptor's decision (5ii) that made
  write-back's `Retention` and `Durability` L1's.
- The codecs' arbitrary-bytes fuzz targets (msgpack, which now also reads
  `map[string]any`, CBOR, protobuf, the compression bomb, and the root's, Gob included)
  hold each decode to an allocation bound of 256 bytes for each byte of input plus
  16 KiB, measured cheaply and confirmed exactly, so a decode that allocates for a length
  its input does not carry becomes a finding with its input rather than a worker that
  dies of it. The root's target also decodes Gob as a struct with an interface field and
  as a struct lacking fields the stream has, and `FuzzCompressBomb` holds every input to
  a bound for its format and a claim refusal to the library's own verdict. Tests hold
  each decoder to that bound over hostile and honest values, and the inputs behind the
  fixes below are in the corpus.
- `middleware/tiered`: `Clock`, `Options.Clock` and `WithClock` supply the clock a
  write-back write's expiry deadline is taken on, the wall clock by default, so a test can
  drive an expiry without sleeping through it and a program can give the tier its L1's
  clock.
- Teeth tests run `kvtest`'s conformance suite and its driver report over 119
  deliberately broken stores and subjects, 91 for the suite and 28 for the report, and the
  memory engines' contract suite over forty-six broken tables, each required to fail the
  check written for its defect with that check's message; report cases also require the
  other steps to say nothing. 19 more cases require the Descriptor case and item 6 to
  refuse the model's descriptor with one statement removed or contradicted. The four table
  defects that show only while a write is in flight hold at `GOMAXPROCS=1`. The suite
  passes a store that answers -1 for every prefix count.
- `codec` tests require every message of a gob stream, cut short at each point, to be
  refused; every codec that can refuse a value to leave the caller's buffer as it was;
  `Text` to find a `MarshalText` declared on the pointer; and a chain to refuse as corrupt
  what it cannot reverse and to drop a buffer larger than `MaxPooledBuffer`.
- New tests cover the refusal order of the key-mapping, expiry and composing wrappers,
  `middleware/breaker` in every state, memory-engine paths that had none, and the bbolt,
  bigtable, consul, dynamodb, etcd, file, nats and pebble drivers' refusals, each held
  to its error kind.
- `kvtest.ErrUndecided`: `CheckLinearizable` wraps it when it could not decide a history
  within its search budget. It is no verdict; `dev/lincheck` decides such a history.
- `iqkvs-bench ab`, which runs one suite at a base commit and at the working
  tree with the rounds interleaved, and writes the report the `bench-pr`
  workflow posts on a pull request. The base is materialised with `git archive`
  so that nothing a worktree or a checkout would write is written, each side is
  built against its own workspace, and the order of the two swaps between
  rounds so that a machine drifting over the life of the job drifts through
  both. It reports relative timings without a gating verdict. What the report says first is whether the two sides compiled
  the same program at all: the suite the job runs imports nothing from this
  repository, so on most pull requests they did, and a table of percentages
  over two identical programs is this runner's own spread rather than a verdict
  on the change. Which of the two a run was is established from what each side
  actually compiled and not assumed from the suite's name: the source files of
  the closure, and the module and workspace files that decide how those sources
  are compiled, because a godebug directive or a changed language version
  alters the compiled program without altering a line of Go. The report says
  where that claim stops as well as what it covers, so that the next reader
  does not have to find its edge by driving it. `make bench-ab` runs the same
  comparison locally, against the same base commit and by the same expression,
  because a CI job with nothing local to run it rots and a local runner that
  compares against a different commit is not one.

### Changed

- The licence stays Apache-2.0. `NOTICE` is one copyright line, `TRADEMARKS.md` says how
  IQ Hive's marks may be used, and `CONTRIBUTING.md` states the contribution terms.
- `legacy`: `ParseRedisLocation` removes the `tls://` prefix before it looks for the
  password, so a `tls://` location always has `UseTLS` set. `tls://host` is `host:6379` with
  TLS and no password, where the incumbent dialled `tls:/` in plaintext with `host` as the
  password, and `tls://host/pw` gets the default port the incumbent never appended. Every
  location the incumbent parsed correctly gives the incumbent's result. Q-13 moves to the
  register's "Not preserved" table (the TLS location rule, which supersedes part of the legacy adapter's open questions). A caller
  whose server did not actually speak TLS now gets a handshake error instead of a
  plaintext connection.
- The XXH3 candidate for criterion 3 is gone from `internal/hash`, removed for its licence (it
  was transcribed from the BSD-licensed xxHash) rather than for anything the bake-off
  found, and `hash.IQHash`, a port of a pre-release commit of `github.com/iqhive/iqhash`
  (`04c3a78`, IQ Hive Limited; not v1.0.0, whose digests differ) whose digests are that
  commit's for every seed, pinned by that commit's vectors, takes its place with
  `NewIQHash` and `NewIQHashSeeded`.
  `hash/maphash` stays the default. The hash suite's second candidate is now `iqhash`, so
  older results carry `hasher=xxh3` rows, and B-MEM-01 has not yet measured the port
  (the hash encoding's amendment of 2026-09-30). The shared read helpers slice each word out of the
  key before assembling it, so wyhash and mix64 pay one bounds check a read rather than
  one a byte, with no digest moving.
- `codec/compress` and `codec/aead` `Apply` refuse a value larger than `WithMaxDecoded`
  with `codec.ErrTooLarge`; such a value was written and then refused on every read. Snappy
  refuses a value over 4 GiB rather than panicking. `codec.Gob`, `codec/msgpack`,
  `codec/cbor` and `codec/proto` refuse to write, with `iqkvs.ErrInvalidArgument`, a value
  nested past the depth their decoders read; a type that bounds its own depth is not
  walked. `codec/cbor` reads up to the library's maximum number of elements and pairs
  rather than its default of 131,072.
- `codec/msgpack` and `codec/cbor` refuse to write, with `ErrInvalidArgument`, a map whose
  key type is an interface holding an array or struct key, and in CBOR two keys that encode
  alike; they wrote such values and refused them on every read. A type that holds an
  interface anywhere, such as `any` or `map[string]any`, is decoded once after it is
  encoded; a type that holds none pays nothing. the codec contract and the design say `aead`
  authenticates the key identifier, with an amendment on why the store key is not bound.
- One maintainer's approval merges a change, from a core owner for core packages
  (`CONTRIBUTING.md`).
- the codec contract and the code state the same four capability-dropping rules. The record gains
  the two the code applied that it did not name, borrowed reads and images; "mark swap and
  scan values as decoded-only" is restated as the behaviour it is; and the logical value
  limit goes the code's way, because an encoder over an arbitrary type cannot state its
  overhead or its worst-case expansion. The record stays provisional.
- `GetResult`, `ScanEntry`, `SetItem`, `VersionedValue`, `Event` and `Tx` are aliases of
  the generic types `TypedResult`, `TypedEntry`, `TypedItem`, `TypedVersionedValue`,
  `TypedEvent` and `TypedTx` over `[]byte`. Existing code that uses them is unaffected.
- Breaking for typed callers: `TypedStore.GetMany` takes a destination slice and appends
  to it, `SetMany` takes `[]TypedItem[T]` rather than a map and carries a TTL per item,
  and `GetVersioned` returns a `TypedVersionedValue[T]`.
- `iqkvs.MapKeys` implements batch, atomic batch, conditional writes, versions, value
  compare-and-swap, swap, view, transactions, flush and the whole expiry family, and
  watch for a mapper that can map back. Len, bytes and clear are dropped, because the
  store underneath may hold keys the mapper never produced. Batch reads return the
  caller's keys. A scan applies the caller's prefix and limit after mapping back, refuses
  a range or a reverse enumeration, and no longer claims an order.
- `iqkvs.DefaultTTL` implements every capability it advertises, applies the default on
  every path that writes, and drops images, because loading one would restore permanent
  entries through a path the default never sees.
- `iqkvs.IntersectDescriptors` names the combination rather than its first member, takes
  the coarsest expiry resolution, the largest minimum and the smallest positive maximum,
  and keeps a revision only where every member states the same one. A `Rebuild` that
  drops expiry clears the expiry claim with it.
- the driver report's eleventh item holds a driver's published figures to the newest campaign in
  the tree rather than to the version the compatibility manifest is preparing, which
  cannot be measured until its code is settled. The release gate refuses what the release
  owes, from the results directory the tag names.
- `codec.JSON` documents what it does to a string that is not valid UTF-8:
  `encoding/json` replaces each invalid byte with U+FFFD, so the write and the read
  succeed and the string that comes back is not the string that went in. It is the one
  codec in this repository that changes a value without reporting it, and a test pins
  that.
- Every module and the compatibility manifest name `v0.9.1`, the first public release.
- `kvtest.Contract.Ordered` is now read from `CapOrderedScan` instead of `Scan.Ordered`, so
  the range and reverse-walk conformance cases hold a store to the capability `Require`
  checks.
- Breaking for a caller that asked for a range from a store with no order: the memory
  engines at their default (`Config.OrderedScan` off), `iqkvs.MapKeys` and
  `middleware/sharded` refuse a range (`ScanOptions.Start` or `End`) with `ErrUnsupported`,
  and `middleware/sharded` also refuses a reverse walk. They used to answer: the memory
  engines filtered by the bounds and answered in the order the table walked, `MapKeys`
  filtered after mapping back, and `sharded` passed the range or reverse walk to every
  member and joined the parts. A range with no order has no first key, so a limited range
  was an arbitrary part of it. Ask for a prefix instead, or use a store that publishes
  `CapOrderedScan`.
- Breaking for a caller that resumed an enumeration through `middleware/failover`: the pair
  publishes no resumable enumeration (`Scan.Resumable` false), whatever its two stores
  publish, and refuses every `ScanOptions.Cursor` with `ErrUnsupported` before either store
  sees it. A cursor belongs to the store that produced it, the pair hands out none, and the
  store current when a cursor is used can be the other one. The cursor used to go to
  whichever store was current, so after a switch-over one taken from the primary reached the
  secondary, which refused it (Pebble and the file store do) or read it as a position in its
  own keys (etcd does).
- `kvtest`'s reference model, and `kvtest.Fake`, which is built on it, publish no resumable
  enumeration and refuse a cursor with `ErrUnsupported` through `Keys`, `Scan` and
  `NewIterator`, `NewIterator` when it is created. The model claimed one, took any cursor and
  began the walk again from the start, so a caller resuming got the first page again with no
  error.
- `kvtest`'s `RangeBounds` asks an ordered store for the first two keys of a range as well as
  the whole range, through `Keys`, `Scan` and `NewIterator`, and `ReverseNeedsAnOrder` asks
  for its reverse walk through all three. Two kinds of store passed the suite before and fail
  it now: one that counted a range's limit from the start of the keyspace, and one whose
  `Scan` or `NewIterator` answered a range or reverse walk that its `Keys` refused. Its
  failure messages give counts and positions rather than keys.
- `middleware/tiered`: each change the tier makes to one key's L1 entry (a write's L1
  write, a fill, the removal after an operation on L2 alone, an expiry call, an
  `Invalidate` or a feed's event) is made under one of 256 striped locks, so it waits for
  any other such change in the same stripe for one L1 round trip. `Clear`, a feed's
  reset, lag, resync or failure, and `DeletePrefix` take each stripe's lock in turn.
  Write-back adds waits. A read that finds a write waiting takes the key's lock. One flush
  writes to L2 at a time, and `Flush`, `Clear`, a write at the limit and every operation
  that flushes before it asks L2 wait for a flush in progress until it ends or the
  caller's context does; `Close` waits for it to end. A `DeletePrefix` over an L1 that
  cannot delete by prefix holds every key's lock from its second flush to emptying L1,
  and no caller's context ends that wait except a reader's waiting to fill L1. No
  benchmark covers this shape, so the cost has not been measured.
- The definition of provisional now says the deciding benchmark has not run
  on an authoritative reference machine.
- The root test for `Version.String` requires versions whose tokens differ at every byte,
  at seven lengths from 1 to 4096 bytes, to render identically, so a rendering that
  printed the token in hex no longer passes.
- `middleware/otel` over the OpenTelemetry SDK's tracer refuses a call made with a nil
  context as `ErrInvalidArgument` and starts no span. The SDK's tracer used to start the
  span under `context.Background()` and hand the store that context, so the call went
  ahead and was spanned.
- `codec/msgpack` now refuses as corrupt these values, which it read before:
  - A map wrapped in an extension, where it is read into a map.
  - A value holding an extension registered with `RegisterExtDecoder` whose decoder starts
    reading its payload through the `Decoder`, unless the extension is a fixext1 whose
    byte is a fixint.

  Anything that reads a payload as bytes is read as before: timestamps, `Skip`, and
  extensions registered with `RegisterExt`.
- `codec/compress` reads the standard Snappy block format only, with the library's strict
  decoder. A block using S2's repeat-offset copy is refused; the lenient decoder read it,
  and with it five bytes describe sixteen megabytes. `Apply` writes standard Snappy, so
  nothing the transform wrote changes.
- `codec/compress` zstd returns `codec.ErrTooLarge`, where it returned `ErrCorrupt`, for
  three shapes:
  - a frame after the first, or behind a skippable frame, that states more than is left of
    the limit and no more than its blocks could produce;
  - a frame that states no size, whose window the decoder accepts, and that produces more
    than the limit by itself;
  - frames the decoder reads one at a time whose total passes the limit.
  
  Unchanged, and now documented:
  - The decoder accepts a window no larger than the limit or 512 MiB, whichever is
    smaller. A frame with a larger window is refused as corrupt before a block is read,
    whatever it would produce. This includes a frame the library's own streaming writer
    wrote with default settings, whose window was 8 MiB for 2 MiB of text, under a limit
    of 1 MiB.
  - A frame that states a size within what is left of the limit and produces more than
    that size is corrupt.
  
  Also changed: room for a frame's stated size is now made before the decoder reads the
  frame's header. So a frame that states its size, and whose header the decoder refuses
  for its window, a reserved bit or a dictionary ID other than zero, now costs room for
  that size before it is refused. That room is never more than its blocks could produce.
- `codec.Gob` now refuses as corrupt:
  - a value followed by bytes that state a message longer than they carry, though gob
    would not read them and this package never writes one;
  - a value nested more than 10,000 levels deep, counting the structs, arrays, slices,
    maps and interface values open at once, which `Encode` writes and gob reads;
  - a stream whose struct types would have gob compile decoders for more than 10,000 pairs
    of a struct type the stream defines and a Go struct type gob reads it into.
  
  An interface value whose name gob would not decode is refused with an error that says
  so.
- `middleware/tiered` write-back: a write that L2's descriptor says L2 refuses is refused
  before it is acknowledged, where it was acknowledged and then refused at every flush.
  An expiry where L2 takes none is refused as unsupported, as write-through refuses it; a
  key beyond L2's key limit or empty where L2 offers no `CapEmptyKey`, a value beyond its
  value limit, or an expiry beyond its `TTL.Max`, as invalid and never to be retried.
  The memory engine takes a `Delete` of a key beyond its key limit, so over it write-back
  now refuses one that write-through passes on. A flush drops a waiting write that L2
  refuses for good (invalid, unsupported, internal or full, never retried and not
  ambiguous), taking the driver's classification as given; it takes the write out of L1,
  unless a newer write of the key is waiting, within the fill timeout, writes in its
  place the write it replaced, and reports the drop as an `*iqkvs.OpError`
  naming the operation and not the key. A failure classified unknown leaves the write
  waiting. A write whose own flush dropped it is told it did not take effect, a write at
  the limit whose flush only dropped others gets `ErrConflict`, and an operation that
  flushes first and whose flush only dropped writes returns a conflict with
  `RetryImmediate`. The descriptor note states the drop and what it can lose;
  [docs/middleware/tiered.md](docs/middleware/tiered.md) has the full rules.
- `middleware/mirror` and `middleware/failover` drop `orderless`, which
  `IntersectDescriptors` had made dead code. Their documentation and
  `docs/middleware/{mirror,failover}.md` now say the intersection keeps no ordered scan
  from members ordered differently. No behaviour changes.
- Section 3's coverage floors are raised for two groups: the memory engines from 85 %
  `[target]` to 95 % `[target]`, and the drivers from 80 % `[target]` to 85 % `[target]`;
  the core stays at 90 % `[target]`. `dev/tools/cmd/coverage` judges each group against
  them and refuses to render a page from data measured against other floors.
  Coverage percentages remain pending a measurement with matching source and profile.
- On arm64 the standard library's `hash/maphash`, the default hasher of the swisslock,
  hamt, rmk, delta, cowsingle, freeze and seqlock engines, spread 200,000 keys sharing a
  prefix over 256 shards (by `internal/hash.Shard`, which reads its top bits) outside
  the interval chance allows, so those engines may shard such keys unevenly there. arm64
  is outside the machines this repository measures, so this is recorded rather than
  changed; on amd64 maphash stays inside the interval.

### Removed

- `legacy`: `ErrAmbiguousLocation` and `IsAmbiguousLocation`, which nothing returns any
  more. A location with no host is refused with the new `ErrNoHost`, which wraps
  `iqkvs.ErrInvalidArgument`, instead of becoming an address Go dials on the local machine
  (Q-24).

### Fixed

- `driver/redis`, `driver/goredis`: a server's refusal of a command it did not run, for a
  condition that clears (`BUSY`, `MISCONF`, `NOREPLICAS` and a server at its connection
  limit, beside `LOADING`, `READONLY`, `MASTERDOWN`, `CLUSTERDOWN` and `TRYAGAIN`), is
  classified as unavailable, not ambiguous and to be retried after a pause, where the first
  four were invalid and never retried; so is a transaction the server discarded for one of
  them. `BUSYKEY` and `BUSYGROUP` stay invalid. `middleware/retry`, `middleware/breaker` and
  `middleware/failover` now act on these refusals, and a write-back `middleware/tiered`
  keeps the write waiting.
- `driver/etcd`: a write the cluster refuses because its quota is exhausted is full and
  ambiguous, with a retry class of unsafe, where it was full, never retried and not
  ambiguous: etcd applies the write that crosses the quota and then refuses it, so such a
  write may be stored. A write with an expiry whose lease the cluster refuses for the quota
  is full, not ambiguous and retried after a pause, since the lease is granted before the
  write is sent. Reads keep full and never. A write-back `middleware/tiered` therefore drops
  no waiting write because an etcd L2's quota is exhausted.
- `driver/goredis`: an indivisible batch the server discarded because it would not queue one
  of its commands is classified as that command's refusal, as in `driver/redis`: full for
  the memory limit, invalid for the credentials. It was a conflict to be retried at once.
- `driver/memcached`: a server's reply that it is out of memory is full and to be retried
  after a pause, where it was never to be retried, over the text, meta and binary
  protocols. Over the binary protocol a value just over what the server holds gets the same
  status and is retried until it is written smaller.
- A memory store, a `memory/generic` store or a queued `memory.Writer` dropped without
  `Close` no longer keeps its goroutines, and what they hold, for the life of the process.
  The expiry sweeper holds its store weakly and the drain goroutine holds its writer only
  while it has work, so a store nothing refers to is collected, and a `runtime.AddCleanup`
  backstop that never blocks then stops its sweeper, its millisecond clock and its drain
  goroutine. A dropped writer first applies every write it accepted. A store stays alive
  while anything can still reach it: a reachable `Watch` sequence, including one abandoned
  with `iter.Pull`, or a `Config.Clock` that refers back to it. `Close` is unchanged and is
  still how a store is released. The go-cache migration guide no longer says a store runs no
  goroutine.
- Documentation: `docs/security.md` states each driver's transport security,
  `docs/drivers/etcd.md` shows TLS, and the design's illustrative connection strings
  (Redis `tls`/`pool`/`csc`, etcd `?prefix=`, memory `ttl`) now parse.
- `codec/msgpack` reads back every value in which a string from a field tagged `intern`
  repeats, whatever its index; it had refused indexes 128 to 223 as corrupt though it wrote
  them. The index byte is handed to the library, and a read that would take a map16's or
  map32's length from the bytes after it is refused, so the allocation checks still hold.
  It reads a map with keys that are not strings where it expects an interface as a
  `map[any]any`, where a `map[int]string` held in an `any` was written and then refused, and
  it refuses as corrupt a map key no Go map can hold, which panicked.
- `codec/compress`'s zstd reads back every value within a `WithMaxDecoded` below 2 KiB;
  below 1 KiB it refused every value. `codec/aead` holds `WithMaxDecoded` to the opened value
  rather than the sealed bytes, so a value within 16 bytes under the limit is no longer
  written and then refused. `codec.Gob` over an interface type, such as `any`, reads back
  what it writes; every value was refused. `codec/cbor` reads arrays and maps of more than
  131,072 elements, which it wrote and refused.
- `OpenDSN` in `driver/bbolt`, `bigtable`, `consul`, `dynamodb`, `etcd`, `file`,
  `goredis`, `nats`, `pebble` and `redis`, and `New` in `bbolt`, `bigtable`, `consul`,
  `dynamodb`, `file`, `nats` and `pebble`, return a nil store beside their error. A nil
  `*Store` inside a non-nil interface let an `if store != nil` check on the failure path pass
  and `Close` run on a nil pointer. A test registers every shipped scheme and holds each
  opener, and the registry, to it.
- `tiered.Open` returns an error, and closes both stores it opened, where `Wrap` would
  panic: `WithWatchInvalidation` over an L2 that cannot watch, one store returned for both
  connection strings, or an opener that returns no store. `sharded.Open` wraps a member's
  open failure, so `errors.Is` and `errors.As` reach it, and `sharded.Open` and `mirror.Open`
  return the refusal of a nil member or one store given twice, instead of panicking, and
  close what they built.
- Tiered write-back no longer loses an earlier acknowledged write when L2 refuses for good
  the two newer waiting writes of its key. A key keeps every write it replaced, up to the
  write-back limit and never fewer than two, and the flush writes the newest one L2 takes.
  The limit now counts writes, with a key a failed flush put back counting once, and a write
  of a key at its bound flushes first. A refusal a driver classifies as retryable or
  ambiguous leaves the write waiting, and the next flush sends it again.
- Every codec's refusal names the kind of failure and quotes no key or value. The error a
  library or a value's method returned (`encoding/json`, gob, `time`, `big.Int`, the CBOR
  decoder's duplicate key, an LZ4 checksum, a Marshal or Unmarshal method's own error) is
  wrapped rather than quoted, and `errors.Is` and `errors.As` still reach it; JSON, gob, Text
  and FromMarshaler encode refusals now wrap `ErrInvalidArgument`. `codec/aead` no longer
  quotes the key identifier or envelope version a stored value names. `codec/msgpack` no
  longer calls `UsePreallocateValues`, which `Reset` had always cleared and which, taking
  effect, kept a goroutine and 256 preallocated values per decoded type.
- `middleware/mirror`, `middleware/sharded`, `middleware/tiered` and `namespace` build over a
  store that publishes a capability at `Unknown`, as the Redis and etcd drivers publish
  Bytes and a probed driver may publish Watch; each weakened it to `EmulatedWeak`, which is a
  raise, and the rebuild panicked. Such a capability now keeps its level.
- `driver/bbolt` and `driver/pebble` connection strings can name an absolute Windows path,
  with the drive after the third slash (`bbolt:///C:/data/app.db`), as `driver/file` already
  allowed; such a path was opened as `/C:/...`, which Windows refuses. Tests that pasted a
  temporary directory after a scheme now build strings that parse on Windows.
- `driver/consul`: the client a store builds no longer keeps the store's live HTTP transport
  in its configuration, so printing `Store.Client()` no longer races the transport's
  goroutines. A `unix://` address now goes through the store's own transport, so an agent on
  a socket no longer receives the environment's namespace, partition or a placeholder token;
  a socket counts as this machine for the plain-HTTP rule, and `Open` refuses a client whose
  HTTP client the library replaced.
- `driver/dynamodb`: the client `Store.Client` returns no longer prints the secret access key
  or session token under any verb, through slog or as JSON; the store holds the credentials
  provider behind a wrapper of its own. A client lent through `Config.Client` is returned
  unchanged and still prints what it was built with.
- `kvtest`: the Watch cases no longer read the end of a subscription as an event, which made
  `DeliversChanges` fail a store whose subscription had failed with `the event was for ""`
  at random; each case reports the subscription's own error. `WatchAtARevision` reports a
  resumed subscription's failure rather than a shortfall.
- `middleware/tiered`: under write-through, the default, a write's copy into L1 is no
  longer made after a newer change to the key, or to another key in its stripe, that came
  after its L2 write (a concurrent Set or Delete, Touch, GetAndTouch, Invalidate, a feed
  event, DeletePrefix or Clear); the key is taken out of L1 instead. Before, L1 could serve
  a value L2 had replaced, deleted or expired, for ever with no `WithL1TTL`. A write L2
  took returns success whatever L1 does after it.
- `middleware/tiered`: a fill no longer caches a value whose expiry L2 cannot establish:
  L2 reports the key missing or its expiry due, the question fails or times out, or L2 can
  hold an expiry but cannot report one. The descriptor's notes say when a read fills L1,
  by what L2 can report, what L1 can hold and whether `WithL1TTL` is set.
- `memory` (engine conformance suite): ConcurrentReadsAndWrites holds some writes inside the
  table until a read has begun, instead of hoping the scheduler runs a reader during a write;
  it could pass a table that tears every read made during a write, and did once on macOS.
- `memory`: a key written with a time to live on a store using the default coarse clock no
  longer disappears before its time to live. Deadlines were measured from the clock's last
  refresh, so they were early by however far that refresh lagged: up to a tick normally, more
  when the refreshing goroutine ran late, and, for the first expiring write on a byte store,
  by the store's whole idle life. A deadline is now measured from a reading of the clock taken
  at the write, and a write given a time to live decides whether the key exists at that same
  reading, so a lapsed lease is no longer renewed by its old holder or refused to a new one.
  `Expiration`, `Touch`, `GetAndTouch` and `Persist` answer from a fresh reading too, so none
  reports more time than a key has. A conformance run over a store whose clock is running and
  lagging checks that a lease lasts for at least the requested duration.
- `driver/etcd`: a key written with an expiry no longer goes early when its write is accepted
  more than the margin after its lease's life was fixed (a slow cluster, or the early items of
  a large `dedicated` batch): the lease is renewed and leaves the pool, so only writes that had
  found it renew it; a failed renewal is `ErrExpiryNotKept`. `reuse` reads Windows' clock right.
- `driver/memcached`: an expiry past thirty days is sent as an absolute time rounded up to
  a whole second. It was cut to the second below the deadline, so such a key could expire
  up to a second before the caller asked.
- `driver/pebble`: a second process opening a directory one already holds is refused as
  `ErrConflict`, as documented, on every platform. It was refused as unavailable, because
  the system's refusal was recognised by a word it does not contain; only a second open
  from the holding process was a conflict.
- A nested module's release source archive carries the repository's `LICENSE` and `NOTICE`.
- The README's status paragraph said drivers, wrappers and middleware were not yet built.
- Documentation: production connection strings use `rediss://`. The connection-string
  table's Redis (`poolsize`) and etcd (prefix in the path, `etcds`) examples now parse. The
  README production checklist asks for TLS. The Bigtable `emulator` parameter's grammar
  text says it turns off authentication and TLS.
- `legacy`: `FuzzLegacyAdapter` closes the memory store it opens for each program, whose
  sweeper and millisecond clock had slowed a fuzzing worker until Go's hang detector killed
  it; the adapter itself was not at fault. `TestFuzzLegacyAdapterClosesEveryStore` fails if
  goroutines are left behind, and the inputs the 2026-09-30 campaign saved for it and for
  `FuzzEnvelope` are in the seed corpus.
- A 32-bit build fails with `undefined: iqkvs_requires_a_64_bit_platform` instead of
  constant-overflow errors, and `make cross-check` holds every released module's linux/386
  and linux/arm build to that. the design and 14 now agree with the Go version policy.
- `kvtest.FaultConfig.AmbiguousWriteRate` reaches every write rather than only `Set`,
  `SetTTL` and `Delete`, so it can produce an ambiguous increment, the error and retry model's own example
  of a write that must never be retried. The result is zeroed when the ambiguity is
  injected, because a caller whose response never arrived did not learn the result either.
- `codec/cbor` reads back a string that is not valid UTF-8 rather than refusing it, since
  the encoder underneath writes a Go string's bytes as it finds them; the round trip holds
  for every Go value, at the cost of that one value's interoperability.
- `IdentityCodec`'s documentation named only half of what declaring identity promises. It
  is also a promise about `Decode`, which must accept every input and return it unchanged,
  because a typed store over such a codec may hand a caller the stored bytes without
  decoding them at all.
- A capability is stated in a bit, in qualifier bits and in a sub-descriptor, and dropping
  the bit left the rest speaking: a store without watches kept a watch tier, one without
  enumeration kept the ordered-scan bit, and one without counters kept a counter encoding.
  `Descriptor.Claims` is the rule, and `validateDescriptor` refuses a descriptor that
  carries such a claim. `driver/redis` no longer publishes how counters are stored under
  a strategy that drops them.
- `iqkvs.MapKeys` asked the store underneath for an unbounded enumeration whenever the
  caller gave a limit, so a bounded scan read the whole keyspace, values included. It also
  admitted any stored key its mapper's `From` accepted, which for an escape-style mapper
  includes spellings its own `To` never produces, so a scan could hand back a key that
  reads a different stored key. It published the stored keyspace's key limit and key rules
  as its own, dropped the events that describe a subscription rather than a key, and
  printed the key its mapper refused.
- `iqkvs.DefaultTTL` accepted a store whose descriptor says it expires nothing, and then
  every write through it was permanent, which is the leak the wrapper exists to prevent.
  A write through it that asked to keep the expiry already there created a permanent
  entry when the key was absent, through `Create`, a compare-and-swap expecting the key to
  be absent, `Swap` and a `Set` inside a transaction.
- A typed `Swap` or `GetAndTouch` whose previous value would not decode reported that the
  write had not happened and that there had been no previous value; both were false. A
  typed scan entry that fails to decode now keeps its version and expiry, as a watch
  event already did. A typed batch read fills the caller's buffer rather than allocating
  a second one.
- `Swap`, `CompareAndSwap` and `CompareAndSwapValue` stored a negative expiry for ever
  instead of refusing it, in the reference model, in `driver/file` and in the batch
  `emulate` composes. A time to live computed from a deadline that has passed is negative,
  which is how a caller writes one by accident.
- `memory` with expiry disabled took an expiry and kept the entry for ever while its
  descriptor advertised none. Every path that takes a deadline now refuses it, and the
  four front ends withhold the expiry family from their feature sets.
- `driver/file` read a nil old value in `CompareAndSwapValue` as "only if absent", so
  reading a value and swapping against it created the key whenever the read found
  nothing, and refused whenever the key held no bytes.
- `driver/etcd` published a watch event with no value for a value holding no bytes,
  because protocol buffers cannot tell the two apart.
- `ApplyRebuild`'s `Mutate` and `Limits` hooks could add a capability, raise a support
  level, raise consistency or lift a limit, which is the hand-edit its own documentation
  refuses by name. Downgrading one capability left every support key carrying that bit at
  its old level.
- `iqkvs.Typed`, `iqkvs.MapKeys` and `iqkvs.DefaultTTL` advertised capabilities they had
  no method for: fourteen, thirteen and sixteen respectively over a store carrying
  everything. Each capability is now either implemented or dropped, decided one at a
  time.
- Every wrapper handed out interfaces the store underneath could not serve, because one
  capability covers several interfaces and the feature set was reduced a capability at a
  time, so every call through the missing members refused. `WithTimeout` also offered the
  string and append fast paths over stores that have none.
- A typed watch decodes values and previous values, as the design requires, and a
  typed store no longer hands the store underneath a nil value for an empty encoding.
- Dropping `CapScan`, `CapOrderedScan` or both through `RebuildDescriptor`, `ApplyRebuild`
  or `IntersectDescriptors` now makes a declared `Ordering` `Unordered`. Dropping
  `CapOrderedScan` also clears `Scan.Ordered`, and dropping `CapConsistentScan` clears
  `Scan.Snapshot`. Before this, a dropped `CapScan` cleared the scan descriptor and the two
  qualifier bits but kept the ordering, so a wrapper that dropped enumeration over a
  bytewise store still reported a bytewise ordering, and so did a `kvtest.Fake` withholding
  `CapScan`. Dropping only a qualifier took its bit and its support level and nothing else,
  so a wrapper or `kvtest.Fake` that withheld the order or the single point in time kept a
  scan descriptor claiming it. An ordering nobody declared stays `OrderingUnknown`.
- `IntersectDescriptors` now keeps `CapOrderedScan`, its support level and `Scan.Ordered`
  only where the members can be taken to share one order: every member declares a bytewise
  ordering, whatever its driver, or every member names the same driver and either all
  declare a custom ordering or none declares one. Otherwise the combination loses the
  ordered scan, and its ordering becomes `Unordered` unless no member declared one, when it
  stays `OrderingUnknown`. Before, it made the ordering `Unordered` only when two members'
  orderings differed, and kept the ordered scan whenever every member had one. So
  `middleware/failover` and `middleware/mirror` over a bytewise store and a custom-ordered
  one advertised an ordered scan beside an `Unordered` ordering, which names no order a
  caller could expect; over custom-ordered stores of two drivers, stores of two drivers
  that declare no ordering, or a store that declares no ordering beside one that does, they
  advertised an ordered scan nothing said the members share; and `Require` granted it in
  each case. Every store in this repository that advertises an ordered scan declares a
  bytewise ordering, so combinations of them are unchanged.
- `kvtest.Fake` withholding `CapOrderedScan` now refuses a range and a reverse walk, and
  withholding `CapConsistentScan` now refuses a consistent walk, both with
  `ErrUnsupported`, as the memory engines and the drivers that enumerate without those
  capabilities do. It refuses only after the model's checks of the context, the closed
  state and the options, so an invalid enumeration is still refused as invalid, a closed
  fake as closed and a cancelled context as cancelled. Its feature set is now built from
  the fake's own methods rather than the model's, so an enumeration, a string write or a
  write with an expiry reached through `Features` no longer bypasses what the fake
  withholds or the key and value limits it publishes.
- `null.Store` now publishes an empty scan descriptor, which agrees with its capability set
  and its unordered ordering; the capability matrix in the README and
  `docs/capabilities.md` shows it that way. Its `Scan` and `Keys` refuse a reverse walk, a
  range bound, a consistent walk and a cursor with `ErrUnsupported`, after validating the
  options. Before, it answered all four with nothing, beside a scan descriptor that claimed
  an ordered snapshot.
- The conformance suite's Descriptor case now fails a store whose statements about its
  enumeration contradict each other:
  - `CapOrderedScan` and `Scan.Ordered` disagree
  - an ordered scan descriptor has an unordered ordering
  - a bytewise or custom ordering has an unordered scan descriptor
  - `CapConsistentScan` and `Scan.Snapshot` disagree
  - a snapshot may miss or duplicate keys

  The rule is shared with the sixth the driver report item, which gains the third check.
- `middleware/failover` and `middleware/mirror` judge a range (`Start` or `End`), a reverse
  walk, a `Consistent` scan and a `Cursor` by the pair's own descriptor, before either store
  sees them, and refuse each with `ErrUnsupported` where the descriptor does not offer it.
  Each used to pass them unchanged to one store: the mirror to its primary, the failover to
  whichever store was current. Over an ordered store and an unordered one the pair's
  descriptor published no order, but the pair answered a range in the primary's order, and
  a failover's answer changed at a switch-over. The mirror still passes a cursor to its
  primary where both members resume enumerations.
- `middleware/sharded` refuses a `Cursor` with `ErrUnsupported` before any member sees it,
  as its descriptor (`Scan.Resumable` false) says. It passed the cursor to each member in
  turn, and a member that can resume, as etcd can, read it as a position in its own keys.
- `namespace.Prefix`, `iqkvs.MapKeys` and, over a store with only a sequence,
  `iqkvs.DefaultTTL` refuse from `NewIterator` itself a walk their descriptor does not
  offer (a range or a reverse walk without an ordered scan, a consistent walk without
  `CapConsistentScan`, a cursor without a resumable enumeration). The refusal reached the
  caller only from the iterator's `Err`, after `Next` had returned false, so a caller who
  tested the error `NewIterator` returned took the empty iterator for an empty answer.
  `MapKeys` also refuses a consistent walk and a cursor its descriptor withholds through
  `Keys` and `Scan`, rather than passing them to the store underneath.
- Where `namespace.Prefix`, `iqkvs.MapKeys`, `iqkvs.DefaultTTL`, `middleware/failover`,
  `middleware/mirror` or `middleware/sharded` refuses a walk itself, invalid options
  included, it reports a nil context as `ErrInvalidArgument`, a store closed through it as
  `ErrClosed` and a cancelled context as the context's own error ahead of the refusal. The
  first four use the order the memory engines at their default use: nil, closed,
  cancelled. The mirror and the sharded router report a closed store first, as they do for
  every operation they offer, then a nil and a cancelled context. `MapKeys` answered a range
  or a reverse walk after `Close` with `ErrUnsupported`, and the router answered a nil or
  cancelled context with `ErrUnsupported` for a range, a reverse walk and a consistent walk.
  After `Close`, `middleware/failover` answers every enumeration it offers itself with
  `ErrClosed`, behind a nil context.
- `middleware/failover` no longer panics on a nil context. A call it passed to a store that
  refused the nil context (`Get`, `Set`, `Delete`, `Keys`, `Scan` and `NewIterator` among
  them) then asked the nil context whether it had ended. It now returns the store's
  `ErrInvalidArgument` and moves the pair to neither store.
- `middleware/mirror` no longer panics on a nil context. `Get`, `GetString`, `Exists` and
  `Append`, once the primary had refused the nil context, asked it whether it had ended to
  decide whether to fall back to the secondary. They now return the primary's
  `ErrInvalidArgument` and do not ask the secondary.
- `middleware/sharded`'s `Watch` no longer panics on a nil context. The merged feed derived
  its own context from the caller's, and deriving one from a nil context panics. It now
  reports `ErrInvalidArgument`, after a closed router and ahead of refusing a
  `FromVersion`, which with a nil context it answered with `ErrUnsupported`.
- `go test ./kvtest` is cached, and `-failfast`, `-cpuprofile` and `-trace` work on the
  package. The test that runs the suite over broken stores gave each child process the
  parent's test log, profiles, trace and failfast flag. The children truncated and
  overwrote files the parent still held open, and under failfast a child stopped at a check
  other than the one its case names.
- `middleware/mirror`'s documentation said its consistency was eventual whatever its
  members were. It is at most eventual: over members that declare no consistency, the
  mirror publishes `ConsistencyUnknown`.
- `middleware/breaker` no longer panics on a nil context. Every call it passed on then
  asked the nil context whether it had ended, to decide whether the failure counted
  against the store. It now returns the store's `ErrInvalidArgument` and counts nothing.
- `middleware/tiered` write-back, still an experiment (see Known limitations):
  `Retention` and `Durability` were L1's, so a tier over a weaker L2 passed a `Require`
  that write-through failed; they are now the weaker of the two tiers', durability never
  better than `ProcessLocal` and retention may-evict when an invalidation feed is
  configured, as the write-back publishing rules records, superseding the tiered descriptor's decision (5ii). An acknowledged
  write could be lost to a fill writing L2's older value over it, to a read that took a
  miss or failure of L1 for the write being gone, to a `DeletePrefix` over an L1 that
  cannot delete by prefix, to a write recorded after `Close` had flushed, or to a `Clear`
  that failed after discarding what was waiting. Two flushes could write one key's writes
  to L2 out of order, and `Clear` could return while a flush was still writing. A read
  during the flush of a delete returned the deleted value; `Pending` now counts a write
  until L2 acknowledges it. A waiting write whose expiry passed was answered from L2's
  older value and flushed with its whole expiry; each write that names an expiry now takes
  a deadline when it is acknowledged. A write that L2 refused every time stayed waiting
  and failed every later flush and `Close`. A write whose flush at the limit failed now
  returns an ambiguous `*iqkvs.OpError` with `RetryUnsafe`. The descriptor notes no longer
  say that dropped operations run on L2 or that the `WithL1TTL` bound limits how stale a
  write-back value can be.
- `middleware/tiered`: under every policy, a fill could put an older value back in L1
  after a newer change to the key. The fill had read L2 before one of these: a write
  through the tier; a removal after an operation that runs on L2 alone; an `Invalidate`, a
  `Clear` or a `DeletePrefix`; a feed's event; or a `Touch` that gave the key an expiry.
  `GetAndTouch`'s refill of L1 did the same after a write or a delete made through the
  tier while it ran: under write-through and write-around, and under write-back once
  another caller had flushed that write. Reads through the same handle then returned the
  older value, a deleted one, or one past its expiry, for as long as L1 kept the entry.
  With no bound and a value with no expiry, that was for ever. A fill now writes L1 only
  if nothing counted a change for the key after its read looked at L1. `GetAndTouch`'s
  refill writes only if nothing did after it took its count, which it does before it
  flushes what write-back is holding and asks L2. Operations that change all of L1, or a
  prefix of it, count a change for every key.
- `middleware/tiered`: over an L1 whose feature set offers no `Clear`, `Clear` removed
  everything from L2, returned success and left L1 serving it, under every write policy.
  `DeletePrefix` did the same over such an L1 when it also cannot delete by prefix.
  `Clear` is now dropped over such an L1, and so is `DeletePrefix` over one that can
  neither be emptied nor delete by prefix. Each is refused with `ErrUnsupported` and is
  absent from the tier's capabilities and feature set. A feed's reset, lag, required
  resync or failure still cannot empty such an L1, and the descriptor's notes now say so.
- `middleware/tiered`: `Clear` empties L1 after L2 has been cleared, and so does
  `DeletePrefix` over an L1 that cannot delete by prefix, after L2's prefix delete. When
  L1's `Clear` failed, both returned success with L1 still serving what they had removed
  from L2. They now return L1's error. `Invalidations` counts an emptying of L1, by these
  calls or by a feed's reset, lag, resync or failure, only when L1 was emptied.
- `middleware/tiered`: a tier built with `WithWatchInvalidation` no longer says in its
  descriptor notes that nothing but an explicit call invalidates L1. The feed from L2's
  watch was built after the descriptor, so the notes never saw it.
- Instrumentation overhead comparisons require retained benchmark runs and their
  source revisions before they can justify a measured selection criterion.
- Benchmark target definitions do not establish measured reference qualification.
  Cross-architecture correctness checks remain separate from benchmark qualification.
- `driver/consul`: a watch ends with `ErrClosed` when its store is closed, and `Close`
  interrupts the blocking query the watch has in flight instead of waiting for the agent
  to answer it. Before, a watch ignored `Close`. Each time the agent answered a blocking
  query it asked another one, dialling a new connection whenever the old one had been
  closed, for as long as its context lived.
- `driver/consul`: a store that builds its own client keeps its connections between calls.
  It used the client library's non-pooled configuration, which dials a connection for
  every request and, over TLS, makes a handshake for each. It now builds on the pooled
  configuration, over a transport it owns and shares with `driver/dynamodb`
  (`internal/ownedhttp`). When either driver built its client, `Close` closes the client's
  idle connections straight away, even while a request is in flight, and each other
  connection once no request is in flight; that includes the connection of an HTTP/2
  request cancelled shortly before or after `Close`, which used to stay in the pool until
  its ninety-second idle timeout. A lent client's connections are left alone.
- `driver/consul`'s driver report now checks that a client lent through
  `Config.Client` still works after `Close`. The report used to say the driver had no
  client for a caller to lend.
- `memory`: `NewIterator` refuses a range, a reverse walk or a consistent walk the store
  cannot serve by returning `ErrUnsupported` itself. Before, it returned an iterator whose
  `Next` was false at once and whose `Err` carried the refusal, so a caller who tested the
  error from `NewIterator` to fall back to a full walk took the empty iterator for an
  empty range. The redis and file drivers and `middleware/sharded` already refused at
  creation.
- `memory`: a scan given a `ScanOptions.Cursor` is refused as unsupported instead of
  starting again from the first key. No memory store can resume an enumeration, and every
  descriptor says so. A caller resuming with a token from another store used to get the
  first page again, with no error. The drivers that cannot resume already refuse a cursor.
- `codec/compress`: `LZ4` refuses any level lz4 does not have when the transform is built,
  with `ErrInvalidArgument`. A level of 2^32 or more used to be truncated to its low 32
  bits, so it could run at a level the caller never asked for. A level such as 3 used to
  be accepted and then fail every write.
- `middleware/otel`, `middleware/prometheus` and `middleware/slog` refuse a call made with
  a nil context in the instrumented store itself. The refusal is `ErrInvalidArgument`
  (`KindInvalid`, `RetryNever`) and is recorded as a rejected operation. It comes after an
  operation the store underneath does not offer has been refused as `ErrUnsupported`, and
  before a span is started or the store is asked. `Ping` over a store that has none
  answers nil for a nil context, as it does for any context.
  - Before the fix, with spans on, the 32 methods of an `otel` store that start a span
    handed the nil context to the tracer. Under the API's no-op tracer, or the global
    tracer with no provider installed, they panicked.
  - The nine methods that start no span (`Bytes`, `Clear`, `Flush`, `Len`, `LenPrefix`,
    `LoadImage`, `Ping`, `SaveImage` and `Txn`), every method of `prometheus` and `slog`,
    and every method of `otel` with spans off handed the nil context to the store.
    `driver/redis`'s `Set`, `driver/file`'s `Get` and `Set`, and `kvtest.Faulty` adding
    latency panicked on it.
  - `otel`'s recorder records such a call under `context.Background()` rather than hand
    nil to an instrument.
- `middleware/retry` makes a call with a nil context once and returns the store's answer.
  `kvtest.Faulty`, when it injects failures, answers a nil context with a failure it calls
  retryable. That sent the wrapper into a backoff wait under the nil context, which
  panicked in each of the twenty methods that go through the retry loop.
- `middleware/loader`'s `Get`, `GetString`, `Append` and `View` refuse a nil context as
  `ErrInvalidArgument` before they consult the negative cache or load. The refusal comes
  after the capability check, so a read the store underneath does not offer is still
  `ErrUnsupported`. Before the fix, a caller with a nil context was told a remembered miss
  was a miss. Over the null store, which answers a nil context with a miss, `Get` panicked
  waiting for the load.
- A closed `middleware/loader` wrapper reports no miss from its negative cache, whether
  the miss was remembered before `Close` or after it. Before the fix, a remembered miss
  outlived `Close`, and a read after it reported a miss rather than `ErrClosed`. Now the
  store underneath is asked, and the memory engines and `kvtest.Fake` report that they are
  closed. Over the null store, which still answers after `Close`, a remembered miss is
  loaded again, as a key the wrapper never remembered already was.
- `kvtest`'s `Watch/SlowSubscriberNeverBlocksAWriter` times the writes made while a
  subscriber has stopped reading against the same thousand writes made first with no
  subscription open, and allows five seconds plus twenty times the unwatched run, where a
  fixed five seconds failed the Consul driver's integration suites intermittently on a
  loaded machine. A writer blocked behind the stalled subscriber still fails, saying how
  many of its writes returned. Every write carries a value its key did not hold, so a
  store that announces nothing for an unchanged value, as the Consul driver does, is
  still held to the check. A teeth test holds the check both ways.
- `codec/msgpack`: a decode no longer allocates for a length read out of an extension's
  payload.
  - The cause: wherever the library underneath expects a map, it reads a map out of an
    extension's payload. The check this module ran before decoding treated a payload as
    opaque bytes, so no length inside one was held to the input.
  - Seventeen bytes with a map32 header claiming about 808 million pairs inside a fixext8
    allocated about 80 MB. A bin32 claiming 3.2 GB in the same place is read through a
    buffer the library keeps in its decoder pool, and each such decode grew that buffer by
    a megabyte, until the `FuzzMsgpackDecodeNeverPanics` workers reached 0.5 to 2.5 GB
    resident and died.
  - The decoder now reads through a source that will not begin a value at the first byte
    of an extension's payload, except a fixext1 whose byte is a fixint. So every length it
    acts on has been held to the bytes after it.
- `codec/msgpack`: a decoder goes back to the library's pool only after a decode that
  succeeded. A decoder that failed while reading a `RawMessage`, or a type with its own
  `UnmarshalMsgpack`, was left recording, and every later decode that took it appended its
  bytes to one buffer. After one nine-byte value was refused, a thousand honest decodes of
  a 4,006-byte map cost 25.5 MB rather than 4.4 MB.
- `codec/compress`: snappy and zstd no longer allocate a claimed size their bytes cannot
  produce.
  - Both libraries make room for the whole of a value's stated size before they decompress
    a byte. The only check was the limit, a gigabyte by default, so six bytes of snappy or
    thirteen of zstd were allocated just under a gigabyte and then refused.
  - Now refused as corrupt before anything is allocated: a snappy claim over sixty-four
    bytes for every three after the header, and a zstd frame whose stated content size
    exceeds what its blocks could produce. A block counts only once its content is present
    and it is no larger than the frame's maximum block size.
- `codec/compress`: zstd reads a value of several frames one frame at a time, and grows
  the room for each frame's stated size by a factor. Given all the frames together, the
  decoder made room for each frame that states its size and did not fit by copying what it
  held into a buffer only that much, plus sixteen bytes, larger. A hundred honest frames
  of eighteen bytes, each stating 128 KiB, allocated 662 MB, and four hundred allocated
  10.5 GB. Four hundred now allocate 313.5 MB.
- `codec/compress`: zstd reads a value within the limit into a `dst` that already holds
  bytes. The decoder added what `dst` held to a frame's stated size and held the sum to
  the limit. A frame stating and producing 128 KiB under a limit of 200 KiB, reversed into
  80 KiB, was refused as corrupt.
- `codec/compress`: LZ4 returns its reader's two buffers after every reversal, refused or
  not. The buffers are the frame's block size, up to 4 MiB each, or 8 MiB for the legacy
  format.
  - Before, a frame that failed to read kept them, and eight reversals of a damaged
    501-byte frame allocated 64 MiB.
  - A value that is empty, or stops inside a frame or before a frame's end mark, is now
    refused as corrupt. It used to read back without an error, as empty or as whatever
    came before the cut.
  - A legacy frame has no end mark, so it is left to the reader. A legacy frame cut after
    a block's length or between blocks still reads back as what came before the cut.
- `codec.Gob` holds each message length a stream states to the bytes after it, and walks
  the whole input to do it, because gob reads another message when the one it is decoding
  ends where an interface value's type is to be read. Five bytes stating a message of
  about a gigabyte cost ten megabytes to refuse.
- `codec.Gob` walks the value as gob reads it, following the Go type field by field and
  the registered type of each interface value. It holds each slice's length and each map's
  count to the bytes after it, a byte or two apiece.
  - Before, twenty-three bytes decoded as a `map[string]bool` cost 447 MB, and as a
    `map[[128]byte]bool` 2.3 GB.
  - The size of the Go values gob makes of what a stream counts is still the caller's to
    bound. The documentation says so, with a measured example.
- `codec.Gob` bounds two recursions that a stream controls and gob does not bound: a
  value's depth, and the chain of struct types gob compiles decoders for before it reads
  the value. A stack grown past Go's limit ends the program. A chain of 100,000 struct
  types, two megabytes, grew the stack by 268 MB, and under a 64 MiB stack limit it ended
  the program with a fatal stack overflow while gob compiled its decoders. A value a
  million levels deep grew the stack by 268 MB.
- `codec.Gob`'s walk now looks at each type only once in a stream when it asks whether a
  struct is part of an interface value's type. Twenty thousand interface values in 640 KB,
  holding the types of one chain of slice types in turn, took 6.7 seconds before gob was
  shown the stream. Gob itself refuses that stream in under twenty milliseconds.
- `codec.Gob` returns `ErrCorrupt` where gob's decoder panics: on a field that the Go type
  promotes through a nil embedded pointer, and on a map key whose registered type cannot
  be hashed.
- `middleware/tiered`: a read that joined a fill already in flight was given what that
  fill read from L2, even when the read began after a write through the tier had
  returned. So it could return the value the write replaced, under write-through and
  write-around, and under write-back once the write had been flushed, whenever L1 no
  longer held the key. Where the fill's read failed, or the fill timed out, the read was
  given that failure instead of asking L2. The fill now carries the stripe count taken by
  the read that began it. A joining read whose own count is higher reads L2 once for
  itself, under its own context, without filling L1, whatever the fill produced. Where
  that read's own context has ended, it returns the context's error without reading L2.
- Tests that register DSN schemes, in `middleware/mirror`, `middleware/sharded` and
  `middleware/tiered`, no longer panic under `go test -count=2`.
- the write-back publishing rules gain amendments dated 2026-09-27 to 2026-10-02 recording the
  `middleware/tiered` fixes, the windows each leaves and the tests that failed before it.
- `middleware/breaker` now leaves a half-open breaker half-open after a probe that failed
  with a nil context, or with a context that had ended by the time the probe returned, and
  the next call probes. Before, such a probe closed the breaker, and the calls after it
  reached a backend that was still down until the breaker tripped again. A probe that
  succeeds still closes the breaker whatever its context says by then.
- `middleware/breaker` never lets `NewIterator`, or a `GetMany`, `SetMany`, `DeleteMany`,
  `AtomicSetMany` or `AtomicDeleteMany` with nothing in it, be the half-open probe.
  - The memory engines, `namespace.Prefix` and the redis, goredis, etcd, consul, NATS,
    DynamoDB, Bigtable, file, Pebble and bbolt drivers create an iterator without asking
    the backend.
  - The redis, goredis and etcd drivers answer an empty batch without asking the backend,
    and so does the memcached driver for an empty `GetMany`, `SetMany` or `DeleteMany`,
    the batch methods it has.
  - So each of these calls returned no error over a backend that was down, and as the
    probe it closed the breaker over that backend.
  - Both are now decided as `Scan` is: refused while the breaker is open or a probe is in
    flight, and let through otherwise. A failure they return is counted as a failed call's
    is while the breaker is closed.
  - The iterator `NewIterator` returns is the store underneath's, and advancing it is
    neither refused nor counted.
- `middleware/breaker` now reports a call it refuses in this order, ahead of its own
  `ErrUnavailable` refusal (DESIGN 7):
  - `ErrInvalidArgument` if the call's context is nil;
  - `ErrClosed` if the context is not nil and the breaker's `Close` has been called;
  - the context's own error if neither applies and the context has ended.

  Before, it answered every one of these as an unavailable backend worth retrying after a
  backoff. The descriptor note says so. A store underneath that was closed other than
  through the breaker is not seen.
- `middleware/breaker` judges the first failure a `Keys` walk or a `Scan` yields when it
  is yielded, before the caller sees it. It used to judge it when the walk ended, so a
  caller who cancelled its context on seeing the failure kept it from being counted.
- `middleware/sharded`'s `Watch` reports a context that has already ended with the
  context's own error. The order is: a closed router, then a nil context, then the ended
  context, all ahead of the refusal of a `FromVersion` and ahead of the merge. Before, it
  answered such a context with `ErrUnsupported` when a `FromVersion` was given. Without
  one, the merged feed could end with no error.
- `middleware/failover` leaves the recovery ping to a call whose context is live. A call
  made with a nil context, or with one the caller had already cancelled, used to claim the
  ping that returns the pair to its primary. At a primary that checks its context, that
  ping failed for the caller's reason, and a healed primary waited another interval. A
  context that ends while the ping is being made still spends it.
- `middleware/breaker`'s documentation had several things wrong. It now says:
  - `Close` and `Stats` go through in every state.
  - `Scan`, `Keys` and `Watch` are refused or let through when they are called, not when
    the sequence they return is ranged.
  - A walk called in half-open can reopen the breaker if a probe has closed it before the
    walk yields its first failure.
  - A probe that fails, with a live context, in a way that does not count closes the
    breaker.
- `driver/bigtable` and `examples` require `google.golang.org/grpc` v1.83.2 and
  `golang.org/x/text` v0.41.0. This fixes GO-2026-6443, GO-2026-6348 and GO-2026-5970,
  which govulncheck found reachable in each module on its own.
- `driver/etcd`: the credential test passes `go vet` against etcd client 3.7.2 as well as
  3.6.14.
- `driver/file`: `ConfigFromDSN` accepts a Windows drive path such as `file:///C:/data`,
  and a share. The crash test expects the stale lock that a kill leaves on Windows and
  reopens with `BreakStaleLock`.
- `kvtest`: on Windows, for a published value limit of 1 GiB or more, the driver report item 7
  records the value half as undecided instead of allocating past the limit. Watch
  conformance cases now wait ten seconds for an event.
- `kvtest`: the driver report's leak check (item 3, `CloseWithOperationsInFlight`) arms a timer
  before it first counts the process's descriptors, so the two descriptors the runtime's
  poller opens on the first timer are not counted as the store's under `-timeout 0`.
- `kvtest`: the driver report item 6 (`DescriptorIsConstantAndPerformsNoIO`) compares every read
  of the descriptor with the read before it rather than with the first. A difference
  across a write, a Ping or a Close is reported of that step, and one between two reads
  with nothing done between them as the two calls disagreeing, and no longer also of
  every later step.
- `kvtest`: the `PrefixLen` case accepts -1 from a store that does not claim
  `CapExactLen`, as `iqkvs.PrefixCounter` documents for an unknown count and as the `Size`
  case already accepts from `Len`. It fails only an answer below -1.
- `codec.Envelope` and `codec.Chain` return the caller's buffer unchanged when the codec
  or transform they wrap refuses a value, rather than with the envelope's header bytes or
  the transform's partial output on it.
- Every failure of a write that a memory store's table reports reaches the caller as an
  `*iqkvs.OpError`, as the error model in the design requires. Before this,
  `Delete`, `CompareAndDelete`, `CompareAndSwapValue`, `Touch`, `Persist` and
  `GetAndTouch` passed the table's error through bare. `LoadImage` and `LoadImageFile` did
  the same with a table's failure of the batch that swaps the contents: those now class
  damage as corrupt, an invalid argument as invalid, a capacity refusal as capacity and
  anything else as internal. `Increment` classed a table's failure as the caller's invalid
  argument; it now classes only its own refusals (a value that is not an integer, a sum
  that overflows) as invalid. `ViewValue` on a closed store returns the store's closed
  error for `OpGet`, which still matches `ErrClosed`, in place of the bare sentinel.
- `driver/consul` keeps a refused transaction's response body out of the error text. When
  the agent answers a transaction with neither 200 nor 409, the Consul client reports a
  plain error whose text is the agent's response body, and that body can quote a key. The
  driver passed it through whole and classified it as unknown and not ambiguous, even for
  a write the agent may have applied. Create, CompareAndSwap, GetMany, SetMany, DeleteMany
  and the atomic batches now report such a refusal without the body, as unknown and never
  retried, and as ambiguous for a write.
- A nil `*dsn.Params` holds no parameters. A `dsn.URL` built by hand has a nil `Query`,
  and every driver's generated `ApplyDSN` panicked on it.
- `driver/nats` classifies a publish that no stream answered (`ErrNoStreamResponse`) as
  unavailable, not ambiguous, with backoff retry. It had been grouped with a timeout, so a
  `Set` or `Delete` to a bucket whose stream was gone came back as a write that might have
  been applied and must not be retried. A `Scan`, `Keys` or `Watch` of a stream that is
  gone is now classified by the older JetStream API's status code, as `Ping`'s refusal
  already was, instead of as unknown. Refusals from both APIs are reduced to their status
  and error codes in the error text.
- `driver/pebble`: an `Open` that fails (a path that is a file, a directory another
  process holds, a corrupt birth record, a failed health check) no longer leaves Pebble's
  disk-health checker goroutine running. The store builds its own checked filesystem and
  stops the checker on every failure path and in `Close`.
- `kvtest.CheckLinearizable` remembers every configuration of placed operations and
  register state from which no ordering succeeded, checks first that every read of a value
  has a write of that value that began before the read returned, and stops after about a
  million configurations with `ErrUndecided`. A history whose operations all overlap was
  searched once for every order of the same sets, and one recorded on Windows kept the
  race tests searching for thirty minutes.
- `kvtest.UniquePrefix` adds random characters to the clock's nanoseconds, which repeated
  on Windows.
- Tests that depended on their platform no longer do: a Windows file-store connection
  string in `cmd/iqkvsctl`'s tests, expiries short enough to pass before an image loaded
  on a slow runner, rebuild times a coarse clock measures as zero, setup budgets under
  coverage instrumentation, a fenced key the s390x emulator reached second, the seqlock
  test on a runner with two processors, and the bounded-store expiry test under a late
  coarse clock. The hash distribution test no longer holds the standard library's maphash
  to the interval on arm64 (see the arm64 entry under Changed).

### Security

- `driver/consul`, `driver/nats`, `driver/bigtable`, `driver/dynamodb`: `Config` gains
  `String`, `GoString`, `Format`, `LogValue` and `MarshalJSON`, and `Store` renders it under
  every verb, so `%+v`, `%d`, `encoding/json` and slog's JSON handler no longer print the ACL
  token, a password, a token or password in a NATS server address, an API key or credentials
  file in `ClientOptions`, or static AWS credentials; a store holds its configuration behind
  a pointer, so one printed inside another type does not either. `dsn.URL` gains the same
  printers. The JSON form of these values is a redacted string rather than an object.
- `driver/dynamodb`: an `http://` endpoint, or SDK `BaseEndpoint`, on a host other than
  localhost, 127.0.0.1 or ::1 is refused unless `Config.InsecurePlaintext` is set; signed
  requests and session tokens crossed the network in cleartext. `driver/consul`: plain HTTP
  to an agent on another machine is refused unless `HTTPS`, `CONSUL_HTTP_SSL=true` or
  `Config.InsecurePlaintext`. `driver/bigtable`: an `Emulator` on another machine is refused
  unless `Config.InsecurePlaintext` is set, and the startup record says `emulator=true`.
  `driver/nats`: `ConfigFromDSN` refuses a scheme other than `nats` or `natss`, and
  `Config.TLS` beside a lent `Conn`.
- `dsn`: `Redact`, `URL.String` and every rendering of a URL remove a userinfo that has no
  password whole (`nats://***@host`), because a scheme may read it as the credential; a NATS
  token written as `nats://token@host` was printed in full. `redis://user@host` now renders
  as `redis://***@host`.
- `driver/consul`: a store builds its client from its `Config` alone. The `CONSUL_*`
  environment no longer supplies a token, basic authentication, TLS or an Enterprise
  namespace and partition unless `Config.ReadEnvironment` is set; `Config.TLS`
  (`consul.TLS`) configures a private authority, a client certificate and
  `InsecureSkipVerify`. `TLS` or `ReadEnvironment` beside a lent `Client` is refused, and the
  startup record says `read_environment`.
- `driver/bigtable`, `driver/etcd`, `drivers/standard`, `cmd/iqkvsctl` and `examples` no
  longer resolve the OpenTelemetry Go SDK at v1.44.0 or its OTLP trace exporters at versions
  GO-2026-6505 names; where they require `otel`, `metric`, `trace`, `sdk`, `sdk/metric` or
  the `otlptrace` exporters, they now require v1.46.0. grpc stays at v1.83.2.
- `driver/redis`: a store configured with TLS and a Sentinel master set dials the sentinels
  over TLS, with the master's dialer. They were reached in plaintext, sent the password, and
  dialled with no timeout.
- `driver/etcd`: `Validate` refuses an `http://` endpoint while `TLS.Enabled` is set, and
  `http://` beside `https://`. Either made the client library dial every endpoint without
  TLS.
- `driver/consul`: `CONSUL_HTTP_SSL_VERIFY=false` in the environment no longer turns
  certificate verification off for a client the store builds.
- `legacy`: `RedisLocation` gains `Format`, `LogValue` and `MarshalJSON`, so
  `encoding/json`, slog's JSON handler and verbs such as `%d` no longer print its password.

### Repository tooling in 0.9.1

Changes to the repository's own development and CI tooling between 0.3.0 and
0.9.1, which no released module contains.

### Added

- (dev) The `integration-sql` workflow runs the SQL driver suites against PostgreSQL 15 and
  18, PgBouncer, MySQL 8.4 and 9 and MariaDB 11.8 and 12 from the compose profile `sql`, and
  against the CA-signed, self-signed, no-TLS and socket servers `dev/integration/sqlci/up.sh`
  starts with a throwaway CA, on a change to the SQL code, `kvtest` or `dev/integration`.
- (dev) `dev/runner` runs the benchmark workflow's self-hosted runner as a container on any
  Linux host with Docker: one ephemeral runner at a time, as an unprivileged user with no
  host directory, docker socket or host credential, under a CPU quota of the host's
  processors less 20 (never under 16) from which `bench-release.yml` sizes the suite. It
  replaces the runner installed on `refbox-amd64` under its owner's account.
- (dev) `dev/gates/api-codec.txt`, an API snapshot for the `codec` package that every codec
  module extends, so a change to `Codec`, `Transform` or `Chain` reaches a reviewer the way
  a change to `TypedStore` does; and the `codec` benchmark suite, B-CD-01: the append
  shape against the same library's marshal shape through `codec.FromMarshaler`, over
  JSON, msgpack and protobuf at 100 B and 10 KiB. `B-CD-01` leaves the exemption table.
- (dev) `dev/tools/cmd/coverage --run` takes `--timeout`, each test binary's limit
  (45 minutes by default, 0 for none, passed from `make` through `COVERFLAGS`), and
  `dev/coverage/latest.json` lists under `unreached` each address variable an `IQKVS_IT`
  run had empty. `FUZZ_LEDGER` names the ledger the fuzz runners record in, so a trial of
  a runner can be recorded in a copy; the default is still `dev/fuzz/ledger.json`.
- (dev) `benchgate -provisional-before-v1` accepts a provisional machine exactly when
  `gate.PreV1` accepts the tag: a v0 tag, or any pre-release tag (one whose version has
  a hyphen, such as `vX.Y.Z-rc.N`), whatever its major version. The release workflow
  passes it for every tag (see Fixed); `-allow-provisional` is refused for any other tag
  and no longer passed. With neither flag, `benchgate` refuses a provisional machine.

- (dev) `iqkvs-bench run -procs <n>` raises the processors a suite is given above the
  default of 16, up to the machine's, and `-wait <duration>` waits for them to be free; a
  raised run is not comparable with one at 16, and cells that set `GOMAXPROCS` themselves
  keep their own count under it. `make published-check` builds every module
  with the workspace off, reporting one that requires an unpublished tag as pending.

### Changed

- (dev) CI: the long runs (`race-long`, `lincheck-campaign`, `fuzz-campaign`, `soak` and
  the new `big-endian`) share one weekly schedule in the new `campaigns` workflow and run
  only when main has moved; a pull request runs lint, the Linux race tests, the gates and
  the builds, and macOS, Windows, Go 1.26, coverage and `GOAMD64=v3` run on main or under
  the `ci:full` label. `integration` has no daily schedule, a change to prose alone runs
  only the docs workflow, CodeQL has its own workflow, and the Go
  cache is keyed per job. Section 3's race criterion now reads three consecutive green long
  race runs rather than nightlies.
- (dev) The development module's dependencies are at their newest minor and patch
  releases, except the clients the benchmarks compare against (rueidis, the etcd client,
  the Consul API and the DynamoDB SDK), which stay at the versions
  `dev/bench/competitors.lock` measured. `go.work` asks for Go 1.26.7, the oldest toolchain
  those dependencies build with; every released module still declares Go 1.26.
- (dev) Before the first release `dev/gates/apidiff.txt` names no release commit, and
  the release notes say the release is the first; the line moves to v0.9.1's commit once
  that is tagged. `make consumer-check` loops over the modules under `dev/consumer/`;
  the memory-only consumer still asserts a two-line module graph.
  `docs/requirements.txt` carries the whole resolved dependency set with hashes for
  `--require-hashes`, and no longer pins `mkdocs-material` at a version PyPI does not
  have. `go.work` carries versioned `replace` lines, and `lockstep` supplies every
  module by path, so a module requiring an unpublished sibling resolves and tidies.
- (dev) CI's coverage job runs `make coverage-integration` against the container stack
  only on a push to main, a manual run or a pull request labelled `integration`; any other
  pull request runs `make coverage` without the stack. The job prints each backend's log
  when it fails, and `docs/benchmarks/coverage.md` says which target its measurements come
  from. The fuzz runners' results lines gain a seventh field, the processors each worker
  was given, and `fuzzledger` refuses a line with any other number of fields, the
  six-field lines the runners wrote before included. `FUZZ_WORKERS` is now the processors
  a target may share among its workers.
- (dev) The bench-release workflow runs only on the self-hosted runner labelled with the
  dispatched machine's name, after a hosted job refuses a machine with no profile, or a
  provisional one dispatched without `allow_provisional`. It waits for the one-minute load
  average to fall under 20 and gives the suite every processor the runner may use beyond
  20, never fewer than 16 (44 on `refbox-amd64`, whose container may use 64 of the host's
  96 processors); refuses a runner that sees 16 or fewer; and skips the hosted build and
  module caches. `refbox-amd64` stays provisional, and the workflow has not been dispatched
  yet.
- (dev) The Makefile refuses GNU make older than 3.82: Make 3.81, which Xcode ships, ignores
  `.SHELLFLAGS`, so a failing module inside a loop did not fail the target. The macOS CI
  legs install Homebrew's make and may turn red for failures hidden until now. The hosted
  race, pointer-checked and `GOAMD64=v3` legs run in short mode; `make verify` still runs
  every test at full size, and its race pass's `-p` never exceeds the processors make may
  use.

### Fixed

- (dev) `TestBalsweepTTLChurnReclaimsInsideTheLoop` measures how late the machine woke a
  goroutine the way the sweeper is woken and allows that lateness, trying three fresh stores
  before blaming one; it failed on small CI runners, where a sweeper holding its store
  strongly failed the same way. The memory stores' sweep loops say that taking the store
  through its weak pointer can wait for the collector's marking to finish.
- (dev) The development module holds `google.golang.org/grpc` at v1.83.2 and
  `google.golang.org/api` at v0.298.0: the Go vulnerability database names every grpc 1.84
  release affected by GO-2026-6443, and through `go.work` this module's v1.84.0 put itself
  and `examples` on it.
- (dev) `dev/runner/supervise.sh` sizes its quota by the processors Docker can schedule, not
  the host's, and stops on a configuration Docker refuses instead of fetching a
  registration token every few seconds.
- (dev) The Windows CI legs pass: the TLS-hostile test listener reads until the client
  hangs up instead of closing with its handshake unread, whose reset made Windows drop the
  answer; the integration and Redis driver tests read Winsock's own reset and refused-connect
  numbers; `docsbuild`'s tests make a removal fail on Windows as on Unix, and it reports a
  block that does not compile on Windows against its page; and `benchtables` looks a
  driver's tier up under the manifest's slash-separated key, where on Windows it published
  tier 0 for six drivers.
- (dev) `dev/lincheck`'s publication column treats two operations with the same clock reading
  as concurrent rather than ordered; on Windows, whose monotonic clock advances only on a timer
  tick, it had refused every subject. It now also checks that two readers agree with each
  other, and `lincheck.Options.Resolution` runs every check on a coarse clock anywhere.
- (dev) `iqkvs-bench ab` finds the tree's files on Windows, where git and go list spell paths
  differently and it had found none, so every comparison would have read as two different
  programs; it also lists a side reached through a symbolic link and takes a relative `-work`.
- (dev) `driver/etcd`'s connection-loss watch test chooses the member it stops and the one it
  resumes through by role, not by start order; a cluster whose leader started last left the
  watcher with no member to resume through.
- (dev) `make test-race`, `make coverage` and `make coverage-integration` run every module,
  and test-race every tag set, before failing, and end with one list of every package that
  failed, so one CI run shows every failure.
- (dev) The in-process tests of the Redis decision suites no longer hold a cell to a limit
  declared for the pinned campaign server, which failed the coverage job on a busy runner,
  and a cell that fails under them prints what it said.
- (dev) `driver/etcd`'s embedded test members no longer sync to disk, which timed requests out
  on Windows runners, and its lease tests measure a key's life left from the write's return.
- (dev) The cross-build job restores no other job's build cache, which had filled the
  runner's disk, and `middleware/loader`'s goroutine-leak test waits for a closed store's
  goroutines to return rather than for the count to stop moving, which failed on macOS.
  The examples' test builds each program before giving it a minute to run, and the
  Windows CI legs run the default build tag set alone, inside their time limit.
  `middleware/loader` gains a test that `Close` waits for a refresh whose load is running.
  `dev/lincheck`'s stale-store test holds each read for two clock ticks and also runs on
  a clock as coarse as Windows', on which it had let the stale store through. The
  health check's bound test and the memory backstop tests leave room for a loaded Windows
  runner and for the emulated s390x run. The release notes name an overhead waiver whose
  cells the release's benchmark run did not measure, where they left it out.
- (dev) Fuzzing: the smoke run shows the go command's errors and fails when a module's
  tests cannot be listed or it selects no target, where it had passed having fuzzed
  nothing. Hosted `fuzz-campaign` hours reach the ledger through `fuzzledger -from <dir>`,
  which refuses a run already recorded; the campaign runs one worker per processor, as the
  ledger charges, its `minutes` input is read, an empty `dev/fuzz/targets.txt` fails it, and
  `actionscheck` refuses a workflow input nothing reads. A worker's standard error, which
  Go's fuzzing coordinator discards, is kept under `FUZZ_WORKER_OUTPUT` and uploaded, so a
  worker that dies of a panic in a goroutine leaves its trace. The crasher the hosted nightly
  wrote for `FuzzMemcachedDSN` (issue #3) is a false positive: the check compares
  renderings rather than searching them.
- (dev) The codecs' allocation tests measure bytes allocated per call at two value sizes
  rather than counting allocations, which cannot tell an encoder that marshals into a
  fresh slice and copies, and `make gates` decides them outside the race detector; the
  cross-build gate reads its modules from `compatibility.json`; and `readmecheck` no
  longer matches a snippet region's name as a substring.
- (dev) The fault-injection row for a request that never left the client no longer grades
  whichever error the machine's timing produced, nor does a retried arrangement leave its
  own toxic on the proxy; seven test tables no longer switch off the
  descriptor-consistency check; and the release notes no longer print a benchmark
  directory's several-revisions marker as though it were a commit.
- (dev) Coverage runs give each test binary 45 minutes rather than go test's ten, and a
  failed run's error lists its panics, build failures and failed tests. With `IQKVS_IT`
  set, the tool reads all fourteen addresses `make coverage-integration` exports and names
  an empty one with the tests that did not run rather than counting them as run; an empty
  `IQKVS_REDIS_SERVERS`, `IQKVS_MEMCACHED_ADDR` or `IQKVS_ETCD_ENDPOINTS` fails the run.
  `dev/integration`'s makefile test counts an address as reaching the coverage run only
  when the go command follows its export on the same shell line.
- (dev) The fuzz runners use the fuzzing cache `go test -fuzz` uses (the old layout's
  directories are not removed) and name every package by import path, so the ledger no
  longer counts the two Redis drivers' same-named targets as one.
  `FuzzEngineBatchMeetsSweep` runs with three processors per worker, and a run takes no
  more processors than it was given; the ledger refuses a line that charges seconds on
  zero processors, and a line's `race` flag is read word by word. A run is charged only
  for its targets' mutation phase, read from the coordinator's own elapsed lines, and a
  target with less than a second of it is recorded as `unfuzzed` rather than clean; a
  run that wrote a crasher is recorded even when no target fuzzed.
  `TestEveryFuzzTargetIsCampaigned` finds targets as the go command lists them and fails
  on one the repository lacks; `fuzzledger` keeps `recorded_seconds`. The
  credential-rendering fuzz targets of `driver/memcached` and `driver/etcd` now fail a
  renderer that leaks the credential's length or the credential itself.
- (dev) The release gate requires `refbox-amd64` alone and lists other declared machines
  with their status. The release workflow passes `benchgate -provisional-before-v1` for
  every tag; its computed `-allow-provisional` would have refused a `v1.0.0-rc.1` that the
  release notes passed. The release process states the rule as the code applies it and says
  why v0.2.0 and v0.3.0 were cut by hand.
- (dev) `dev/lincheck` reports a publication run whose reads all failed, all missed or all
  returned a value nobody wrote by that count, not as a run that checked nothing.
- (dev) `docsbuild` removes its scratch package on every failure path, and exits non-zero
  when it cannot.
- (dev) `iqkvs-bench`'s load gate counts processors as `/proc/stat` sums them, and it
  builds and tests on Windows; the bench-release load wait works under GNU awk 5.3; the
  Makefile lists modules without GNU find's `-printf`, and stops if the list is empty,
  which on macOS it had been, so those legs tested nothing; and the security workflow and
  CodeQL scan the `dev/consumer` fixtures with the workspace off.
- (dev) `iqkvs-bench` counts a skipped cell whose name other cells' names extend, and
  `SHA256SUMS` names files with forward slashes on every platform. `tagcheck` decodes
  `go mod edit -json` rather than searching it.

## [0.8.3] - 2026-10-20
### Added

- Complete benchmark registries, coverage accounting and dependency policy
  reporting after the client updates in 0.8.2.

### Notes

- This internal maintenance milestone prepares changes for the next public
  release.

## [0.8.2] - 2026-10-10
### Security

- `driver/firestore`, `driver/bigtable`, `driver/etcd`, `drivers/standard`,
  `cmd/iqkvsctl` and `examples`: `golang.org/x/net` v0.59.0, the update the
  release gate asked for after it refused v0.8.0 for the pin it carried.

## [0.8.0] - 2026-10-10
### Added

- Add Pebble and SQLite, further service adapters, DynamoDB and Bigtable,
  and an experimental Firestore driver with explicit conformance boundaries.
- Add the CLI, driver examples, migration checks, ownership audits and
  concurrent-history and wrapper-composition checks.
- Add coordinated fuzz campaigns and API, documentation and driver reviews.

### Changed

- Adopt Go 1.27 and updated codec and client behavior.

### Notes

- The root tag is `v0.8.0`; nested module tags use this version too.
  All tags are lightweight.

## [0.7.0] - 2026-03-25
### Added

- Extend memory engines with managed writers, layout controls and measured
  alternatives; add fault, ownership and composition checks.
- Add retry, circuit-breaker, loader, failover, mirror, shard and tiered
  middleware, plus shared SQL execution and PostgreSQL and MySQL adapters.
- Add memcached, bbolt, Redis and etcd adapters and their conformance suites.
- Add compression and binary codecs, observability and benchmark campaigns.

### Changed

- Adopt Go 1.26 after the intervening Go toolchain upgrades.
- Keep performance defaults provisional and distinguish partition-scoped
  atomicity from global multi-key atomicity.

### Notes

- Repository foundations and portable core
  contracts were established in 2023 and are not new in this release.

## [0.6.0] - 2024-02-01
### Added

- Add durable file storage, DSN parsing and generated driver grammars.
- Expose memory engine alternatives, bounded eviction, batched reads and
  saved images; add portable-key validation and optional-interface wrappers.
- Extend codecs and record API, escape and toolchain checks.

## [0.5.0] - 2023-09-04
### Added

- Establish the dependency-free root module, portable storage contracts,
  clocks, hashing helpers and primitive and JSON codecs.
- Introduce baseline ReadMostly and Balanced stores, ownership contracts,
  the reference model and executable conformance checks.
- Add typed and scoped wrappers with explicit capability metadata.
