---
driver: redis
tier: 1
backend: Redis and Valkey, through the rueidis client
backend_versions: Redis 7.0 and later, Valkey 8 and later, as one server, a cluster or a sentinel set
maintainer: "@iqhive/iqkvs-maintainers"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/redis

This is the document section 6 requires of every driver and the driver tier policy repeats:
what each portable operation becomes at the backend, how well the backend does
it, and what this driver refuses. It is checked rather than read, by two things
between them. The gate in `kvtest.CheckMapping` opens a running store and holds
the descriptor to every row: a capability the store advertises and this document
does not list fails, a row whose support level differs from the store's fails,
and a refusal of something the store advertises fails. The `Native` column is
the one part of a row that no toolkit can check, because it is about commands
and a toolkit knows no backend, so `mapping_test.go` holds it to the commands
the server received. Between them the tables below cannot drift from the code
without a test going red, which is the only property that makes a document like
this worth writing. What neither of them checks is the prose under the tables,
which is a reader's job.

This driver uses rueidis.

## What the front matter's `probed: true` means here

Unlike `driver/file`, this backend has a configuration somebody else owns, so
the probe is not a formality. `Open` issues the read-only diagnostics of section
4 inside its one bounded check, and the descriptor is settled from what came
back. A deployment whose access control list refuses `CONFIG` opens perfectly
well and reports `probed: false`, with the fields that command would have
decided as `unknown` and `Limits.ConfigDependent` set; a strict `Require` then
refuses the store rather than acting on a guess. The front matter states the
probed case because that is the store the gate runs against and the one a
default deployment gets.

One row's level moves with that, and the row itself can go. `persistent` is
`native` when the probe read the persistence settings and found something
writing the data to disk, and `unknown` when the probe did not run or was
refused. The third case is a probe that answered and found neither an
append-only file nor a snapshot, which is what a container started with
`--save ""` and no append-only file is and what a cache deployment usually is:
the capability is then not advertised at all, because the data does not outlive
the process, and this document's `persistent` row is one the gate reports as a
row the store does not advertise. That is the document being right about a
different deployment rather than the store being wrong, and it is the reason the
front matter says which deployment this document is written for. Every other
row's level is a property of this code and does not move.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | SET PX, PEXPIRE, PERSIST with EXISTS beside it, GETEX PX, PTTL | native | TTL.Resolution |
| exists | Exists | EXISTS, never a GET whose value is thrown away | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | MGET grouped by slot; MSET for a batch with no expiry in one scope and pipelined SET otherwise; UNLINK grouped by slot | native | Support[batch] |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one MSET, or MULTI, a SET per item and EXEC when any item carries an expiry, each item written with PX or without one as the item asks; one UNLINK for the delete; a batch spanning hash slots is refused by name | native | Atomicity |
| conditional | Create, Replace | SET NX and SET XX, with PX for an expiry and KEEPTTL where the caller asked to keep one | native | Atomicity |
| counter | Increment | INCRBY, preceded by SET NX PX when the call carries an expiry, so that the expiry applies only where this call created the key | native | CounterEncoding |
| swap | Swap | SET with GET, which returns the previous value and writes the new one in one command | native | Support[swap] |
| scan | Scan, Keys, NewIterator | SCAN MATCH COUNT per node, with MGET for the values when the caller asked for them | native | Scan.MayDuplicate |
| len | Len | DBSIZE, summed over the primaries, which are the servers whose keyspaces together hold these keys once | native | Support[len] |
| bytes | Bytes | nothing: Redis weighs the server and not this store's scope, so Bytes reports the documented unknown | unknown | Support[bytes] |
| prefix_delete | DeletePrefix | SCAN MATCH prefix* and UNLINK, in batches as the keys are found; an empty prefix is refused by name | emulated-weak | Support[prefix_delete] |
| persistent | the store itself | the persistence settings the probe read, appendonly and save | native | Durability |
| distributed | the store itself | every other client of the same server shares this keyspace | native | Consistency |
| binary_key | every keyed operation | a key is a RESP bulk string, which carries arbitrary bytes | native | Support[binary_key] |

`empty_key` has no row because the store the gate runs against does not claim
it. Redis accepts the empty key and almost every empty key is a caller's bug, so
this driver refuses it unless `Config.AllowEmptyKey` or
`redis.WithAllowEmptyKey` says otherwise, and the descriptor claims the
capability only in that configuration.

## What this driver refuses, and why

| Capability | Why |
|---|---|
| version | which of the five compare-and-swap strategies Redis affords this driver uses is criterion 34, and it is not settled. A version token published before that decision would change under the callers who had already stored one, so no token is published at all. |
| value_cas | the same decision. Redis has no native compare-and-swap on a value; every way of getting one is a script, a sidecar key or a watched transaction, and which of them this driver uses is criterion 34's answer. |
| txn | Redis has MULTI and EXEC and they are not this library's transactions: there is no rollback after EXEC has started, a command that fails at run time leaves the ones before it applied, and there is no isolation of the reads. Section 16 says to reach scripting through Client() rather than to approximate a transaction here, so Txn is absent and a type assertion for it fails. |
| watch | keyspace notifications need notify-keyspace-events, which the probe reads and which is off by default, and they arrive over publish and subscribe, so nothing is delivered while the subscription is down. The capability is worth having and is owed by checkpoint 3.2c; claiming it before then would claim a best-effort feed as though it were a change log. |
| watch_values | there is no watch here to carry a value, and a keyspace notification does not carry one in any case: it names the key and the event, and a value would cost a follow-up GET that may read a later value than the event described. |
| watch_prev | there is no watch here, and Redis keeps no previous value to send. |
| clear | the portable Clear removes what a store is responsible for, and this store's scope is a logical database it shares with whatever else the operator put there. A clear of that scope removes keys this store never wrote, which is FLUSHDB reached by a longer route, so there is no Clear here at all and a type assertion for Clearer fails. `Store.DeletePrefix` removes a scope that exists, and is what a namespaced store clears itself by; `Store.FlushDB` empties the database under the name of the command it issues, and `Config.AllowFlush` has to permit it. This is a deviation from the conformance criteria, whose Redis column gives `Clear` as prefix-scoped: with no key prefix in `Config`, and that absence is the decision this checkpoint recorded, the prefix a clear would scope itself by is the empty one, which matches every key. Either the capability goes or the matrix cell does, and the capability is the one this driver can settle. |
| ordered_scan | SCAN has no key order at all. Its cursor walks the hash table in an order that has nothing to do with the keys, so a reverse or ordered enumeration would be a different set rather than the same one rearranged. |
| consistent_scan | SCAN observes whatever the keyspace was as its cursor passed each part of it. A key added ahead of the cursor is seen and one added behind it is not, which is not a point in time and is published as MayDuplicate and MayMiss rather than dressed up. |
| exact_len | DBSIZE counts the keys the server still holds, including ones whose expiry has passed and which it has not yet reclaimed. It is a good estimate and it is not exact. |
| exact_bytes | there is no byte count at all, exact or otherwise. |
| snapshot | Redis has no cheap read-only view of a point in time that a caller could read through. BGSAVE writes a file and does not give this driver a handle on one. |
| image | the server's own persistence already writes the dataset out, and an image written by this driver would be a second copy with its own way of going stale. Moving data between backends is what a caller uses Scan and SetMany for. |
| flush | Flush means "block until writes issued before this call have reached the declared durability", and the only Redis command in that direction is WAIT, which counts replicas rather than disks. A Flush that returned when replicas had acknowledged would be answering a different question from the one the caller asked. |
| view | every value arrives over a socket and is already a copy by the time this driver sees it, so there is nothing to lend that Get does not already give. Append is the allocation-aware read here, and it fills the caller's own buffer. |
| prefix_len | there is no command that counts a prefix. Counting one means enumerating it, which is what the caller would be doing anyway, and reporting it as a capability would hide a full scan behind a method that looks like DBSIZE. |

## What a caller should know that no table says

The server is shared, and this store has no way to stop anything else on it from
changing, expiring or evicting the keys it holds. That is also why there is no
`Clear`. This store's scope is the logical database it selected, it shares that
database with whatever else the operator put there, and the portable `Clear`
removes what a store is responsible for, so the only clear this driver could
perform would remove keys it never wrote. Rather than perform it behind a method
whose name sounds tidy, the driver does not implement `Clearer` at all: a type
assertion for it fails, the descriptor does not advertise `clear`, and the
conformance suite's clear cases do not run. Nor do they run over a namespaced
store, which performs the clear through `DeletePrefix` and advertises none
either: the `namespace` wrapper builds its capabilities from the store it wraps,
and this is the first store in the repository with no clear of its own. What
removes keys under a prefix is decided by this package's own tests instead.

What it has instead are the two honest halves. `Store.DeletePrefix` removes a
scope that exists, which is what the `namespace` wrapper clears itself by, and
it refuses the empty prefix, because the empty prefix is the database rather
than a scope within it. `Store.FlushDB` empties the database in one command,
under the name of the command it issues, and `Config.AllowFlush` has to permit
it. There is now exactly one way for this driver to remove a key nobody named,
and it is the one with the gate in front of it.

`Bytes` is the other capability this store cannot answer, and unlike `clear` it
cannot be dropped. `Len` and `Bytes` are one interface, so a store that answers
the count advertises the size as well, and a descriptor that dropped the bit
while the method stayed would be the disagreement between descriptor and method
set that the conformance suite exists to report. The support level is `unknown`,
which a strict `Require` refuses; a `Require` that is not strict accepts the
store, and what such a caller gets is minus one from every call. That is stated
here because no field can state it.

`Increment` is where this driver knowingly differs from the paragraph of the
plan that describes it. The plan says `INCRBY` with the `PEXPIRE` that applies
only when the call created the key; this driver writes the counter with
`SET NX PX` first and falls through to `INCRBY` when the key was there. The
reason is that `PEXPIRE` after `INCRBY` cannot tell a key this call created from
a key that already held zero, and the failure mode of getting it wrong is a
permanent key acquiring an expiry, which is data loss on a schedule.

What that costs is worth stating, because section 3 budgets a remote adapter
in round trips. The two commands are sequential rather than pipelined: the
second is built only after the first has answered, because what the first
answered is what decides whether the second is needed at all. So an increment
carrying an expiry against a key that is already there is the one operation in
this driver that puts two requests on the wire one after the other; an increment
carrying no expiry, and one that creates the key, are each a single request.
`sent_test.go` counts all three.

An indivisible batch holds within one hash slot in a cluster and within the
database on one server, which is what the descriptor's `multi-key-scoped`
atomicity means. A cluster commits a command within one slot and nothing wider,
so `AtomicSetMany` and `AtomicDeleteMany` refuse a batch that spans two by name
rather than splitting it into two batches that are each indivisible and together
are not. The fix a caller makes is a common `{hash tag}`, and the alternative is
`SetMany`, which has no such rule because it promises nothing about
indivisibility.

Four methods are this driver's own rather than the portable model's, and none of
them has a row above because none of them is a capability. `Store.FlushDB` is
the command described two paragraphs up. `Store.OpenConnections` reports how
many connections this store holds, counted at the dial function it gave the
client library, which is what section 10 asks of a remote driver.
`Store.ProbeReport` says what the probe at Open learnt and what it could not,
and `Store.Reprobe` asks the server again without changing the descriptor, which
is how an operator finds out that a setting has changed under a running store.

A store built by `New` over a client the caller dialled describes what the
client says rather than what the configuration says, because `New` refuses every
configuration field that describes how to dial. The deployment shape comes from
the client, which knows it. Consistency is `undeclared`, because the caller may
have built a client that sends reads to replicas and nothing this driver can ask
reports that it did; `Require` refuses every consistency requirement made of
such a store, which is the safe direction. The implementation string says the
transport security is the caller's rather than saying nothing, because a reader
takes nothing for "off".

No error this driver returns carries the password, and the reason it needed
saying is the handshake. The client library authenticates with `HELLO` and falls
back to `AUTH`, so the password is an argument of the one exchange that runs
before anything else, and a server that answers a command it does not have by
quoting the arguments sends it straight back. Redis answers exactly that, and so
do several proxies and managed services. Every error this driver builds from the
client library's therefore has the configuration's credentials taken out of its
text first, in the constructor, in the wrapping every operation shares, in the
ping and in the probe's report; a run of the credential is looked for as well as
the whole of it, because the server truncates what it quotes. An error whose
text carried one is replaced rather than wrapped, so it cannot be unwrapped back
into a log, and that one error is the only one in this driver that `errors.As`
cannot follow to the client library's own type. Every error that carried no
credential is returned exactly as it was.

The escape hatch is `Store.Client`, which returns the rueidis client itself.
Scripting, streams, sorted sets and every other Redis data type are reached
through it. A caller who closes it has closed this store's connection.

A batch that is split and a batch that is not are the same call to a caller and
different commands at the server. `GetMany`, `SetMany` and `DeleteMany` split a
batch larger than `Config.MaxKeysPerRequest` into several requests sent
together; `AtomicSetMany` and `AtomicDeleteMany` cannot be split, because two
requests that are each indivisible are not one batch that is, so they send one
command however large the batch is. The published `MaxBatchOps` is zero for both
because there is no size either refuses, and a caller handing an indivisible
batch a hundred thousand keys should know that it becomes one command with a
hundred thousand arguments.

`WithClientSideCache` changes where a read is answered and what the descriptor
says about it. `Get` and `Append` are then served from this process when the
client library holds the value, which needs a server that speaks RESP3 and
permits `CLIENT TRACKING`; `Open` fails against one that does not, rather than
carrying on without the cache a caller asked for. Consistency is reported as
`eventual` for such a store, because between a write somewhere else and the
server's invalidation arriving here a read observes the old value, and a caller
who cannot have that states `MinConsistency` and is refused. `GetMany` is not
cached, so a batch read can be fresher than a single-key read of the same key.

`Len`, an enumeration and `Store.FlushDB` go to the primaries rather than to
every server the client library is connected to. A replica answers all three
about its primary's keyspace, so a driver that used every connection would count
each key once per copy and enumerate it once per copy. Which connection is which
is not something the client library reports, so the servers are asked with
`ROLE`, once per call and only where there is more than one of them; a server
that will not say fails the call rather than being guessed at. The walk over
more than one primary is decided in process, against two in-process servers that
each answer `ROLE` as a master behind one client: `Len` adds their counts and an
enumeration yields both keyspaces. What that cannot decide is a cluster, which
is in the table below.

The `Native` column is the mapping and is checked rather than read.
`mapping_test.go` runs each row's operations against the in-process server,
compares what arrived with what the row claims, and fails when the row's text
does not name the commands that were sent. It is what stops `EXISTS` from
quietly becoming a `GET` whose value is thrown away, or `GETEX` from becoming a
`GET` and a `PEXPIRE`: both leave the keyspace in the same state and both change
what the server was asked, so only the record of what arrived can tell them
apart. The gate in `kvtest.CheckMapping` compares the capability bits, the
support levels and the refusals; the commands are this test's half of the same
job.

## What has been run, and against what

Everything above is decided in process. The conformance suite, the driver report, the fifteen items' checks and the transport handshake run against an
in-process Redis, which listens on a socket and answers the protocol, and in
cluster mode against the same server answering `CLUSTER SLOTS`, `SHARDS` and
`NODES` as a single node that owns every slot.

The descriptor's own claims are decided where a claim can be driven rather than
stated. `claims_test.go` drives the atomicity scope, the expiration model, both
expiry precisions and the scan's server-side filter, and `refusals_test.go`
drives the three scan fields against the options the enumeration refuses, so
each of those fields fails a test if it is given another value. Two do not:
`MayDuplicate` and `MayMiss` are properties of a rehash and of a slot moving
between two nodes, neither of which an in-process server produces, and both are
in the table below rather than claimed as checked.

That is a real client of a real protocol and it is not a deployment, so the
following are stated as untested rather than as passing, and each names what
would decide it.

