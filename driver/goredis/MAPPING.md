---
driver: goredis
tier: 1
backend: Redis and Valkey, through the go-redis client
backend_versions: Redis 7.0 and later, Valkey 8 and later, as one server, a cluster or a sentinel set
maintainer: "@iqhive/iqkvs-maintainers"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/goredis

This is the document section 6 requires of every driver and the driver tier policy repeats:
what each portable operation becomes at the backend, how well the backend does
it, and what this driver refuses. It is checked rather than read, by two things
between them. The gate in `kvtest.CheckMapping` opens a running store and holds
the descriptor to every row: a capability the store advertises and this document
does not list fails, a row whose support level differs from the store's fails,
and a refusal of something the store advertises fails. The `Native` column is
the one part of a row that no toolkit can check, because it is about commands
and a toolkit knows no backend, so `mapping_test.go` holds it to the commands
the server received. What neither of them checks is the prose under the tables,
which is a reader's job.

Two drivers ship for this backend and neither is deprecated. This one is over
go-redis; `driver/redis` is over rueidis, and the table below is the same table
expressed against a second client library rather than a second opinion about
what the commands should be. A cross-driver test in the development module
opens both against one server and requires their descriptors to agree field by
field, so a row here that drifted from the other document would have to drift in
the code first, and the code cannot drift without that test going red.

## What the front matter's `probed: true` means here

This backend has a configuration somebody else owns, so the probe is not a
formality. `Open` issues the read-only diagnostics of section 4 inside its one
bounded check, and the descriptor is settled from what came back. A deployment
whose access control list refuses `CONFIG` opens perfectly well, with the
fields that command would have decided as `unknown` and
`Limits.ConfigDependent` set; a strict `Require` then refuses the store rather
than acting on a guess. What it reports for `probed` depends on what else the
list permits, and the stack's `redisacl` service is the case that shows why:
its default user is denied `CONFIG` and granted everything else, so the four
`CONFIG GET` diagnostics are refused, `FUNCTION LIST` answers, and `Probed` is
true while every field the refused commands would have decided is `unknown`.
That is the pair of facts section 4 asks for and that no single flag carries:
the flag says something was verified and the support levels say what was not. A
list that denied every diagnostic would leave the flag false. The front matter
states the probed case because that is the store the gate runs against and the
one a default deployment gets.

One row's level moves with that, and the row itself can go. `persistent` is
`native` when the probe read the persistence settings and found something
writing the data to disk, and `unknown` when the probe did not run or was
refused. The third case is a probe that answered and found neither an
append-only file nor a snapshot, which is what a container started with
`--save ""` and no append-only file is and what a cache deployment usually is:
the capability is then not advertised at all, because the data does not outlive
the process, and this document's `persistent` row is one the gate reports as a
row the store does not advertise. That is the document being right about a
different deployment rather than the store being wrong.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | SET PX, PEXPIRE, PERSIST with EXISTS beside it, GETEX PX, PTTL | native | TTL.Resolution |
| exists | Exists | EXISTS, never a GET whose value is thrown away | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | MGET grouped by slot; MSET for a batch with no expiry in one scope and pipelined SET otherwise; UNLINK grouped by slot | native | Support[batch] |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one MSET, or MULTI, a SET per item and EXEC when any item carries an expiry, each item written with PX or without one as the item asks; one UNLINK for the delete; a batch spanning hash slots is refused by name | native | Atomicity |
| conditional | Create, Replace | SET NX and SET XX, with PX for an expiry and KEEPTTL where the caller asked to keep one | native | Atomicity |
| counter | Increment | INCRBY, or MULTI, SET NX PX of zero, INCRBY and EXEC in one round trip when the call carries an expiry, so that the expiry applies only where this call created the key | native | CounterEncoding |
| swap | Swap | SET with GET, which returns the previous value and writes the new one in one command | native | Support[swap] |
| scan | Scan, Keys, NewIterator | SCAN MATCH COUNT per node, with MGET for the values when the caller asked for them | native | Scan.MayDuplicate |
| len | Len | DBSIZE, summed over the primaries, which are the servers whose keyspaces together hold these keys once | native | Support[len] |
| bytes | Bytes | nothing: Redis weighs the server and not this store's scope, so Bytes reports the documented unknown | unknown | Support[bytes] |
| prefix_delete | DeletePrefix | SCAN MATCH prefix* and UNLINK, in batches as the keys are found; an empty prefix is refused by name | emulated-weak | Support[prefix_delete] |
| persistent | the store itself | the persistence settings the probe read, appendonly and save | native | Durability |
| distributed | the store itself | every other client of the same server shares this keyspace | native | Consistency |
| binary_key | every keyed operation | a key is a RESP bulk string, which carries arbitrary bytes | native | Support[binary_key] |

Every `Native` cell above is the other driver's `Native` cell, word for word,
and that is the point of shipping two drivers rather than a coincidence. The
same call must become the same conversation with the server whichever client
library carries it, because a caller choosing between the drivers is choosing a
library and not a mapping. `mapping_test.go` holds these cells to the commands
an in-process Redis received, and B-RD-01 holds the two adapters to making the
same number of requests, opening the same number of connections, sending the
same number of wire bytes and taking the same number of round trips per cell,
refusing to publish a measurement whose arms held two different conversations.

## What this driver refuses, and why

| Capability | Why |
|---|---|
| version | this driver keeps no version, because keeping one changes what is stored: the envelope puts it in the value and every other strategy puts it in a second key. The five strategies of criterion 34 are implemented in `driver/redis`, and a caller who wants a version token opens a store there. Publishing one here that nothing maintained would be worse than publishing none. |
| value_cas | the same: this driver sends no comparison. Redis has no comparison a driver can send without being asked which strategy to use, because the five differ in what they store and in which capabilities survive. `driver/redis` has them. |
| txn | Redis has MULTI and EXEC and they are not this library's transactions: there is no rollback after EXEC has started, a command that fails at run time leaves the ones before it applied, and there is no isolation of the reads. Section 16 says to reach scripting through Client() rather than to approximate a transaction here, so Txn is absent and a type assertion for it fails. |
| watch | there is no subscription here. Whether this backend can publish one is the operator's decision rather than a driver's, since keyspace notifications need `notify-keyspace-events`, which is off by default; `driver/redis` has a store that reads what the probe found and refuses where the server publishes nothing. This driver's probe reads the same setting and reports it, so an operator can tell from either driver's report whether a watching store could be built against their server. |
| watch_values | there is no subscription on this store to carry a value. |
| watch_prev | Redis keeps no previous value anywhere a subscriber could read one. A notification is a message saying a key changed, not a record of what it changed from, and by the time one arrives the old value is gone. |
| clear | the portable Clear removes what a store is responsible for, and this store's scope is a logical database it shares with whatever else the operator put there. A clear of that scope removes keys this store never wrote, which is FLUSHDB reached by a longer route, so there is no Clear here at all and a type assertion for Clearer fails. `Store.DeletePrefix` removes a scope that exists, and is what a namespaced store clears itself by; `Store.FlushDB` empties the database under the name of the command it issues, and `Config.AllowFlush` has to permit it. This is the same deviation from the conformance criteria's Redis column that `driver/redis` records, and it is the same decision for the same reason. |
| ordered_scan | SCAN has no key order at all. Its cursor walks the hash table in an order that has nothing to do with the keys, so a reverse or ordered enumeration would be a different set rather than the same one rearranged. |
| consistent_scan | SCAN observes whatever the keyspace was as its cursor passed each part of it. A key added ahead of the cursor is seen and one added behind it is not, which is not a point in time and is published as MayDuplicate and MayMiss rather than dressed up. |
| exact_len | DBSIZE counts the keys the server still holds, including ones whose expiry has passed and which it has not yet reclaimed. It is a good estimate and it is not exact. |
| exact_bytes | there is no byte count at all, exact or otherwise. |
| snapshot | Redis has no cheap read-only view of a point in time that a caller could read through. BGSAVE writes a file and does not give this driver a handle on one. |
| image | the server's own persistence already writes the dataset out, and an image written by this driver would be a second copy with its own way of going stale. Moving data between backends is what a caller uses Scan and SetMany for. |
| flush | Flush means "block until writes issued before this call have reached the declared durability", and the only Redis command in that direction is WAIT, which counts replicas rather than disks. A Flush that returned when replicas had acknowledged would be answering a different question from the one the caller asked. |
| view | every value arrives over a socket and is already a copy by the time this driver sees it, so there is nothing to lend that Get does not already give. Append is the allocation-aware read here, and it fills the caller's own buffer. |
| prefix_len | there is no command that counts a prefix. Counting one means enumerating it, which is what the caller would be doing anyway, and reporting it as a capability would hide a full scan behind a method that looks like DBSIZE. |

## What a second client library changes

Three things, and only three, and none of them is in the table above.

**Retrying.** go-redis retries a failed command three times unless somebody
says otherwise. Section 6 forbids an adapter from retrying beyond what the
native client unavoidably does, because a retried write is an ambiguous write
the caller was never told about, so `Open` turns retries off and offers no way
to turn them on for a write. A caller who wants them builds their own client and uses `New`,
where the policy is theirs; `Store.RetryPolicy` reports it and the descriptor
carries a note saying so. `TestTheAdapterAddsNoRetryOfItsOwn` decides this by
counting the commands an in-process Redis received while answering every one of
them with a failure that a client which retried would resend.

Following a `MOVED` or an `ASK` on a cluster is not a retry and is not turned
off. It is how a cluster tells a client where a slot is, and the other driver's
library does the same thing.

The cluster client has a loop of its own for that, bounded by `MaxRedirects`,
and the same loop resends a command whose connection failed or whose reply timed
out, whatever `MaxRetries` says. Every write a store from `Open` sends is marked
as one the library must not repeat, which stops the resend and leaves the
redirection, for single commands, pipelines and transactions. A read is not
marked: sending one twice applies nothing, and the loop is how the library finds
a node that has taken over. A write over a cluster is therefore returned to the
caller where the library used to wait and repeat it: a refused dial, `TRYAGAIN`,
`CLUSTERDOWN` and `LOADING` arrive as errors that are not ambiguous and are to
be retried after a pause. A borrowed cluster client keeps its loop, and
`Store.RetryPolicy` counts it. `clusterretry_test.go` counts what arrives for
every write by each of the three routes.

**A miss.** go-redis reports a key that is not there as a sentinel error, and
the driver report item 5 forbids a miss from being an `*iqkvs.OpError`. Every read here
converts it before the error is looked at, and the portable model reports it
through the boolean beside the value. That conversion is not particular to this
client: every client reports a miss somehow, and `driver/redis` performs the
same conversion from the same protocol condition.

**Client-side caching.** go-redis has one and this driver does not offer it. In
the version window this driver supports, the library's own documentation marks
that API as one that may change in a minor release, and a capability in a
descriptor is a contract a caller writes code against. `driver/redis` offers it
over a library that has had one for longer. This is the one capability where the
two drivers' descriptors legitimately differ, and it is on the named list the
cross-driver descriptor comparison carries.

## Reading a store the other driver wrote

The boundary is the compare-and-swap keyspace. It runs in both directions and it
is not the same in each.

Reading the envelope here is opaque and harmless. `driver/redis` has the criterion 34
strategies and this driver does not, so a key written by the envelope strategy
reads here as the bytes `iq1|<ver>|payload`, which is what is stored. Nothing is
corrupted and nothing is reinterpreted, and a caller using that store reaches it
through `driver/redis`.

Writing here and reading through the envelope is reinterpretation. This driver
stores the caller's own bytes with nothing added and nothing escaped, so a value
beginning with `iq1|`, a positive decimal with no leading zero, and a bar is
byte for byte what an envelope is. The envelope store reads such a value as the
payload after the second bar, at the version the decimal names, and honours that
version in a later swap. That is not a defect in the decoder: the guards that
make an envelope recognisable are what make a lookalike indistinguishable from
one, and no rule over the stored bytes can tell them apart.

| Direction | What the reader sees |
|---|---|
| a key the envelope strategy wrote, read by a plain store of either driver | the stored bytes `iq1|<ver>|payload`, whole, with no version |
| a plain value shaped like an envelope, read by `driver/redis`'s envelope store | the bytes after the second bar, at the decimal's version, which a later compare-and-swap honours |
| a plain value of any other shape, read by the envelope store | the stored bytes, reported as foreign, matching no version |



## What the pinned containers decided

The tables in `integration_test.go` have run against the four servers
`dev/integration/compose.yml` pins, which are Redis 7.4, Redis 8.2, Valkey 8.1
and Valkey 9.1: the conformance suite unnested and through the four nestings
the driver report's fourth item names, the probe reading each server's own
configuration, and the sweep that leaves a shared server as it was found and is
now read back rather than trusted. The four nestings come from
`kvtest.Nestings`, which runs all four from one call; they used to be three
written out by hand, and the one that was not written out was the typed one,
which is the failure mode a single call exists to prevent. The tables in `integrationcluster_test.go` have run
against the three-node cluster it pins and the one in `integrationacl_test.go`
against the Redis whose access control list denies `CONFIG`.

The expiry cases are not in an ordinary integration run, and it is worth
spelling out rather than reading off a skip count. The suite moves an injected
clock when it has one and sleeps when it has not, and a server in a container
has a clock this process cannot move, so the suite is given no clock and every
case that waits for an expiry to arrive asks for more real time than the
contract allows a store with no clock: seven of the TTL cases, `PreserveTTL` and
the counter's expiry, in the unnested run and in each of the four nestings,
against every server.
`TestIntegrationConformanceWithRealExpiries` raises that bound and waits the
expiries out, which costs minutes per server and is therefore behind
`IQKVS_REDIS_REAL_EXPIRIES`, the same variable the other Redis driver reads.
One case still skips there, `ExpiryNeverArrivesEarly`, which asks for an
hour-long expiry and waits half of it.

criterion 37's premise was read off the servers rather than off the command
documentation, and it did not hold. `UNLINK` hands a value to the background
thread only when the object's free effort exceeds the server's threshold, and a
string's free effort is one whatever the string weighs, so every value this
driver writes is freed in the thread that answered whichever of the two commands
removed it. `TestIntegrationUnlinkDefersNoValueThisDriverWrites` holds that
against each of the four servers, by reading `lazyfreed_objects` from `INFO
memory` across a removal this driver performed and across a removal of an
aggregate written through the escape hatch, and requiring the second to move the
counter and the first to leave it alone. The two Valkey servers also carry
`lazyfree-lazy-user-del yes`, so on those two `DEL` defers whatever `UNLINK`
defers and `Config.BlockingDelete` is selecting between two names for one
behaviour. The same table stands in the other Redis driver, because the claim is
made in both packages and a reader of one of them should not have to open the
other to find out whether it is true.

### What this module's tests cover when the stack is up

Checkpoint 3.2c asks the other Redis driver to report its figure under `-cover`
with the integration environment running, to state that condition and to gate
nothing on it, and this driver's figure is worth recording beside it for the
same reason and from the same run. `go test -count=1 -cover ./` in this
directory, with `IQKVS_IT` set and the stack's addresses exported, reports 81.6
per cent of statements. The same command with `IQKVS_IT` unset reports 77.6 per
cent.

The condition is why both are here. With the variable unset every integration
table in this package skips, so the lower figure is a figure for the in-process
server alone, and the four points between them are the statements that only a
pinned container reaches. Which statements those are is not something a
percentage can say; a reader who needs that wants `go test -coverprofile`.

Neither figure gates anything, here or in `make verify`. Section 3 names
eighty per cent as a target for a driver rather than as a floor a build may fail
on, and the machine these were measured on is a container on a shared host.

### What the three-node cluster decided

The cluster tables are the same tables `driver/redis` runs, asking the same
questions of the same deployment through the other client library, which is what
the pair is for: whatever a cluster decides it must decide for both drivers, and
a difference between them under a cluster is exactly what the compatibility
promise is about. They found none. Every claim below was unfalsifiable before
the cluster existed, because the in-process runs put a cluster client in front
of one server owning every slot.

| What the cluster decided | How |
|---|---|
| The slot arithmetic is the protocol's | `CLUSTER KEYSLOT` is asked for fourteen keys, including an empty tag, an unclosed tag, a tag containing braces, two tags in one key and bytes above the ASCII range, and the cluster's answer is compared with `internal/rediswire`'s. Both drivers read that one copy, so a disagreement here would be both of them splitting batches the server would not have split. |
| A command reaches the node that owns its key | Keys written through the cluster store and then read from each node with cluster mode off: exactly one node answers each, the others answer `MOVED`, and the node that answered is compared with the one `CLUSTER SHARDS` puts that slot on. |
| A redirection is followed, and what one looks like when it is not | The cluster store reads every one of those keys. The plain store reports the redirection, and it arrives as `KindNotAvailable` with `RetryImmediate`. |
| A batch is grouped by slot and put back in the caller's order | `SetMany`, `GetMany` and `DeleteMany` over keys interleaved across the three nodes. |
| An indivisible batch holds within one slot and is refused across two | `AtomicSetMany` over three keys sharing a hash tag commits; over keys on two nodes it is refused as `crossSlotError` and every key is then confirmed absent. |
| An enumeration and a prefix removal reach every node | `Keys` with `Dedup` over a prefix whose keys are on all three nodes, then `DeletePrefix`, then the enumeration again. |
| `Len` is `DBSIZE` summed over the primaries | Each node's own count first and the store's afterwards, the store's strictly larger than the largest single node's. |

The portable conformance suite runs against the cluster inside one hash slot,
for the reason `driver/redis`'s mapping document states at length: `kvtest`'s
indivisible-batch case writes two keys of its own choosing, in two slots, and a
cluster commits within one. The two drivers take the same way out, so the two
runs are comparable.

### What the server that refuses `CONFIG` decided

Against the stack's `redisacl` service, whose default user is granted every
command except `CONFIG` and which refuses it in the words `NOPERM User default
has no permissions to run the 'config|get' command`: the store opens, the four
`CONFIG GET` diagnostics are recorded as refused and `FUNCTION LIST` as
answered, `Durability` is `Unknown`, `persistent` support is `Unknown`,
`Limits.ConfigDependent` is set, the published value limit is this driver's own
documented default, `Retention` is still backend-configured, a strict `Require`
refuses the store and names both reasons, the same requirement without `Strict`
is granted, and the store reads and writes. The probe's report is searched for
the server's own refusal text and does not carry it, which is the credential
rule held to a real refusal rather than to a scripted one.

This driver claims no watch, so the setting the other one would have read for it
decides nothing here. What both drivers must agree on is that a field the probe
could not read is unknown, and that is what every assertion above is.

### What the toxiproxy decided

`TestWireFaultsAgainstTheGoredisDriver` in `dev/integration` makes this driver a
subject of `RunWireFaults`, which causes each shape of `kvtest.FaultShapes` on a
connection and holds the error that comes back to the licence that table gives
the shape. Seven of the eight are produced, most of them against the stack's
toxiproxy in front of `redis7`, and this is what each of them arrived as. The
kind, the retry class and the ambiguity below are the store's own words, which
the run prints on a passing row as well as on a failing one. Every one of them
is reported at `set` rather than at `open`, because this client library opens a
connection when it is first used, where `driver/redis` reports four of them at
`open` for the opposite reason. The kind, the retry class and the ambiguity are
the same in every row for both drivers, which is what shipping two drivers for
one backend promises; where the answer is reported, and which error the client
library names underneath it, are not.

| Wire fault | How it is produced | What this driver reported |
|---|---|---|
| a reset before the request | an address that refuses a connection, and then a forwarder that resets what it is holding and stops accepting. A published port cannot produce it: the container runtime binds it and accepts before discovering there is nothing behind it | `unavailable`, `backoff`, not ambiguous, safe to retry, over a dial the kernel refused |
| a reset after the request | the proxy holds the answer and a forwarder cuts the connection while the request is upstream | `unavailable`, `unsafe`, ambiguous, over an end of file |
| a delay past the deadline | the answer is held for longer than the call's deadline | `timeout`, `unsafe`, ambiguous, over the caller's own deadline with the library's read timeout named underneath it |
| a name resolution failure | a host in the reserved invalid domain, which no resolver may answer | `unavailable`, `backoff`, not ambiguous, safe to retry |
| a transport security failure | a listener that answers a handshake with bytes that are not one | `unknown`, `never`, not ambiguous, not safe to retry. `unknown` is one of the two kinds the shape licenses, and it is the honest one for a driver that does not recognise a handshake failure as an unreachable backend |
| an authentication failure | the stack's `redisacl` server refusing a user it has never heard of | `invalid`, `never`, not ambiguous, not safe to retry, and the error does not carry the password that was refused |
| a backend restart | the proxy disabled under a call in flight and enabled again | `unavailable`, `unsafe`, ambiguous, over an end of file |

The first row is why the run exists. It failed when this driver first became a
subject of it: every write site passes the safe assumption, that the request was
sent, and nothing in this driver could turn that back off, so a connection
refused before anything was written was reported to the caller as a write that
might have been applied. `requestReachedTheSocket` now reads the network
operation the failure names, and a failure whose operation is the dial happened
before there was a connection to write to. So did a failure the store's own
dial function returned, which the client library dials through and which
completes the TLS handshake: a handshake the server refused with an alert names
no dial, and its alert's shape is one a failure after a request was written can
take too, so it is the dial function that marks it. Over a borrowed client the
dial function is the caller's, and a write whose handshake the server refused
is still reported as one that might have been applied.

Four of those shapes can be caused without a proxy, and
`TestTheDriverDecidesWhetherTheRequestWasSent` in this package causes them: the
server is taken away under an open store and the client's connections are
drained, the server takes a command and closes the connection without answering
it, the server holds an answer past the caller's deadline, and the server
refuses every handshake over the protocol version. Each row hands
the driver's own error to `kvtest.AssertFaultClassification`, so nothing about
the transport is supplied to the thing being checked, and the table fails when
`requestReachedTheSocket` is reverted in a scratch copy.

## What is not decided here, and what would decide it

