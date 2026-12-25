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

Two drivers ship for this backend and neither is deprecated. This one is over
rueidis; `driver/goredis` is over go-redis, and the mapping below is the same
mapping expressed against a second client library rather than a second opinion
about what the commands should be.

## What the front matter's `probed: true` means here

Unlike `driver/file`, this backend has a configuration somebody else owns, so
the probe is not a formality. `Open` issues the read-only diagnostics of section
4 inside its one bounded check, and the descriptor is settled from what came
back. A deployment whose access control list refuses `CONFIG` opens perfectly
well, with the fields that command would have decided as `unknown` and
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
| counter | Increment | INCRBY, or MULTI, SET NX PX of zero, INCRBY and EXEC in one round trip when the call carries an expiry, so that the expiry applies only where this call created the key | native | CounterEncoding |
| swap | Swap | SET with GET, which returns the previous value and writes the new one in one command | native | Support[swap] |
| scan | Scan, Keys, NewIterator | SCAN MATCH COUNT per node, with MGET for the values when the caller asked for them | native | Scan.MayDuplicate |
| len | Len | DBSIZE, summed over the primaries, which are the servers whose keyspaces together hold these keys once | native | Support[len] |
| bytes | Bytes | nothing: Redis weighs the server and not this store's scope, so Bytes reports the documented unknown | unknown | Support[bytes] |
| prefix_delete | DeletePrefix | SCAN MATCH prefix* and UNLINK, in batches as the keys are found; an empty prefix is refused by name | emulated-weak | Support[prefix_delete] |
| persistent | the store itself | the persistence settings the probe read, appendonly and save | native | Durability |
| distributed | the store itself | every other client of the same server shares this keyspace | native | Consistency |
| binary_key | every keyed operation | a key is a RESP bulk string, which carries arbitrary bytes | native | Support[binary_key] |

That table is the store `redis.Open` returns. A store from `redis.OpenCAS`
sends the same commands for most of those rows and different ones for the rest,
because a strategy that keeps a version has to maintain it on every write rather
than only on a swap; what changes is under "Portable operations under a
compare-and-swap store" below.

`empty_key` has no row because the store the gate runs against does not claim
it. Redis accepts the empty key and almost every empty key is a caller's bug, so
this driver refuses it unless `Config.AllowEmptyKey` or
`redis.WithAllowEmptyKey` says otherwise, and the descriptor claims the
capability only in that configuration.

## What this driver refuses, and why

| Capability | Why |
|---|---|
| version | the store `Open` returns keeps no version, because keeping one changes what is stored: the envelope puts it in the value and every other strategy puts it in a second key. A caller who wants one opens a different store with `redis.OpenCAS` and `redis.WithVersioning`, and the table under "The five compare-and-swap strategies" says what each of them gives and costs. |
| value_cas | the same: the store `Open` returns sends no comparison. `redis.OpenCAS` returns one that does, in whichever of the five strategies `redis.WithCAS` names. Redis has no comparison this driver can send without being asked which one, because the five differ in what they store and in which capabilities survive. |
| txn | Redis has MULTI and EXEC and they are not this library's transactions: there is no rollback after EXEC has started, a command that fails at run time leaves the ones before it applied, and there is no isolation of the reads. Section 16 says to reach scripting through Client() rather than to approximate a transaction here, so Txn is absent and a type assertion for it fails. |
| watch | the store `redis.Open` returns has no subscription, because whether this backend can publish one is the operator's decision rather than this driver's: keyspace notifications need `notify-keyspace-events`, which is off by default. A caller who wants one opens a different store with `redis.OpenWatching`, which reads what the probe found and refuses where the server publishes nothing, so a store with a `Watch` method is one whose server was publishing when it opened. The table under "The watching store" is what that store claims. |
| watch_values | there is no subscription on this store to carry a value. On the store `redis.OpenWatching` returns there is, and a notification still carries no value: it names the key and the event, so `WatchOptions.WithValues` is a follow-up `GET` this driver makes after the event arrived, which may read a later value than the event described. That is why its support level there is `emulated-weak` rather than `native`. |
| watch_prev | Redis keeps no previous value anywhere a subscriber could read one, so neither store claims it. A notification is a message saying a key changed, not a record of what it changed from, and by the time one arrives the old value is gone. |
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

## The five compare-and-swap strategies

`redis.Open` returns a store with no compare-and-swap at all. `redis.OpenCAS`
returns one built on whichever of criterion 34's five candidates
`redis.WithCAS` names, and `redis.WithVersioning` asks for a version token.
Those are two axes rather than one, because the version is what changes the
representation: without it every candidate stores exactly what the caller gave
and only the comparison differs, and with it the envelope travels inside the
value and every other candidate keeps a second key.

No default is promoted. criterion 34 is decided from **B-RD-03**, whose criterion is
the fewest round trips among the strategies that pass conformance everywhere, in
that order, and "everywhere" is not yet reachable from here.

| Mode | Versioning | Capability | Native | Support |
|---|---|---|---|---|
| envelope | values | value_cas | EVALSHA comparing the value already stored, and EVAL when the server's script cache has lost it | emulated-strong |
| envelope | versions | value_cas | EVALSHA over the value envelope, and EVAL when the server's script cache has lost it | emulated-strong |
| envelope | versions | version | EVALSHA over the value envelope, and EVAL when the server's script cache has lost it | emulated-strong |
| sidecar | values | value_cas | EVALSHA comparing the value already stored, and EVAL when the server's script cache has lost it | emulated-strong |
| sidecar | versions | value_cas | EVALSHA over the value and the version key beside it, and EVAL when the server's script cache has lost it | emulated-strong |
| sidecar | versions | version | EVALSHA over the value and the version key beside it, and EVAL when the server's script cache has lost it | emulated-strong |
| function | values | value_cas | FCALL comparing the value already stored | emulated-strong |
| function | versions | value_cas | FCALL over the value and the version key beside it | emulated-strong |
| function | versions | version | FCALL over the value and the version key beside it | emulated-strong |
| transaction | values | value_cas | WATCH, the read, MULTI, SET and EXEC on one connection, retried a bounded number of times | emulated-strong |
| transaction | versions | value_cas | WATCH, the read, MULTI, SET and EXEC on one connection, retried a bounded number of times | emulated-strong |
| transaction | versions | version | WATCH, the read, MULTI, SET and EXEC on one connection, retried a bounded number of times | emulated-strong |
| native | values | value_cas | SET with IFEQ | native |

## Portable operations under a compare-and-swap store

Every operation with no row here sends what the table of portable operations
says, and the rows below are what versioning changes. A candidate opened without
`redis.WithVersioning` keeps no version, stores exactly what the caller gave and
sends exactly what that table says for every row but the swap, which is the
point of measuring the two axes separately. The `function` mode sends `FCALL`
where the `sidecar` rows below say `EVALSHA`, and nothing else about it differs.

What a cell names is what this driver put on the wire. The commands a program
issues once the server is running it are the program's own and are not in these
cells; `casmapping_test.go` tells the two apart by the connection they arrive
on rather than by their names, because a program that sets a key and a driver
that sets a key both send `SET`.

| Operation | Representation | Native |
|---|---|---|
| Set, SetTTL, Create, Replace and Swap | envelope | EVALSHA of the set program, and EVAL when the server's script cache has lost it |
| Set, SetTTL, Create, Replace and Swap | sidecar | EVALSHA of the set program, over the value and its version key, and EVAL when the server's script cache has lost it |
| SetMany and AtomicSetMany | envelope | one EVALSHA of the batch program per group of keys that one node owns, and one for the whole batch when it is indivisible |
| SetMany and AtomicSetMany | sidecar | the same EVALSHA, with each value's version key beside it in the same call |
| GetVersioned and Revision | envelope | GET, whose value carries the version in front of it |
| GetVersioned and Revision | sidecar | MGET of the value and its version key together, so that no write can land between them |
| CompareAndDelete | envelope | EVALSHA of the drop program, and EVAL when the server's script cache has lost it |
| CompareAndDelete | sidecar | EVALSHA of the drop program, which removes the value and its version key together, and EVAL when the server's script cache has lost it |
| Touch | sidecar | two pipelined PEXPIRE commands, one for the value and one for its version key |
| Persist | sidecar | PERSIST, EXISTS and PERSIST, pipelined, the middle one telling a key that is not there from one that never expired |
| GetAndTouch | sidecar | GETEX PX and PEXPIRE, pipelined |
| Delete, DeleteMany and AtomicDeleteMany | sidecar | UNLINK carrying each value and its version key |

`Len` and `Bytes` have no row because a sidecar store advertises neither, and
`Increment` has none because no versioned mode advertises the counter. The two
paragraphs below say why.

Two things the design leaves open are settled here.

**A version and a counter cannot both hold.** Every versioned mode drops
`counter`, and the descriptor of such a store does not advertise it and has no
`Increment` method for a caller to assert. A counter is a value like any other
and a version has to move with every change to one, so an increment would have
to move the version too.

Under the envelope that cannot be done at all. `INCRBY` against an enveloped
value is a type error, so the increment would have to become a program, and a
number added up inside a program is Lua's arithmetic rather than the server's:
Lua's numbers stop being exact above the range a double represents, so a counter
carried that way would be wrong for large values instead of unavailable for all
of them.

Under the other versioned modes it could be done, and this is where the decision
rather than the arithmetic is. The watched transaction's `INCRBY` and the `INCR`
on the version key beside it are both the server's own, and a program can return
a counter it read back as a string, which is exactly what these programs already
do with the version. So the capability is dropped for every versioned mode
rather than kept in three of them and absent in one: a caller comparing the five
candidates reads one answer about the counter instead of four, and a caller who
needs one opens a store with no versioning, where `Increment` is the server's
own `INCRBY`. If criterion 34 settles on a mode that can carry it, that is the moment
to reopen this, and the reason recorded here is the one to reopen it against.

**The sidecar modes drop the count and the size.** `DBSIZE` counts every key in
the database, and those modes write one of their own beside each of the
caller's, so a count taken through them would be the caller's keys plus this
driver's bookkeeping. That is wrong rather than approximate, so `len` and
`bytes` are not advertised and `Len` and `Bytes` are absent from the store.

The version key is named `{tag}` followed by a reserved marker and the caller's
key, where the tag is whatever the caller's key hashes on. That is what puts the
pair in one hash slot, which a cluster needs because the programs read both. A
key whose own braces do not form a hash tag cannot be wrapped that way, and in
cluster mode such a key is refused by name with nothing sent rather than being
written to a node that does not own its version. Every key of that shape is this
driver's. A caller who names one is refused by name and before anything is sent,
because a value stored under one would be overwritten by this driver's own
bookkeeping and yielded by no enumeration, and a key that happened to be another
key's version key would leave that other key unswappable at the version its
holder read. A caller who writes one through `Client()` has written into the
driver's own space, and nothing here can refuse that.

The envelope is `iq1|<ver>|payload` and is a wire format rather than an
implementation detail: checkpoint 3.3 moves it into one place and `driver/goredis`
writes the same bytes. A value another client wrote is reported as having no
version of its own, and no comparison matches it, because this driver cannot say
what state a value it did not write is in.

**A version moves on by one with each write, and a key's first version is not
one.** A key that was removed and created again would otherwise hand out the
versions it had before, and a caller still holding one would swap against, or
delete, a value they had never read. The programs start a new life at the
server's clock, read with `TIME` inside the write and counted in steps of two
microseconds from the start of 2026. The transaction mode cannot use a reply in
a command it has already queued, so it starts at a random number below 2^46 and
seeds the version key with `SET NX` before the `INCR`. An earlier release of this driver writes back
correctly only a version below 1e14. The random start always is, and the clock
is until 2032, so the two releases can share a keyspace until then. A
key an earlier release creates still starts at one, so the repeat is closed only
once every writer is upgraded. A value already stored keeps its version and
moves on from it.

Two lives of a key could share a version again in three cases: where the
server's clock did not move between them, which takes a clock coarser than the
few microseconds a removal and a creation take, as the one on Windows is; where
it was set back in between and the new life began on a step the old one had
counted through; or where two random starts landed within a few writes of each
other.

That a foreign value has no version holds for every shape but one, and the
exception is the boundary of the cross-driver promise read in the direction the promise did not
state. A plain store of either driver stores the caller's own bytes with nothing
added and nothing escaped, so a value beginning with `iq1|`, a positive decimal
with no leading zero, and a bar is byte for byte what an envelope is. The
envelope store reads it as the payload after the second bar, at the version the
decimal names, and honours that version in a later swap.

| Direction | What the reader sees |
|---|---|
| a key the envelope strategy wrote, read by a plain store of either driver | the stored bytes `iq1|<ver>|payload`, whole, with no version |
| a plain value shaped like an envelope, read by the envelope store | the bytes after the second bar, at the decimal's version, which a later compare-and-swap honours |
| a plain value of any other shape, read by the envelope store | the stored bytes, reported as foreign, matching no version |



Every program passes its keys through `KEYS` and its arguments through `ARGV`
and names every command as a literal, which section 1 makes a control rather
than a style, and `casscripts_test.go` holds each of them to both rules and to
the key count they are registered with. The function mode runs the same programs
by name: `redis.FunctionLibrary` is built from the same sources, and a test holds
the library to carrying them byte for byte. Loading it is an operator's step,
because loading a library from a constructor is the provisioning principle 16
forbids, and a store in that mode refuses to open where the probe did not find
the library. It refuses a library from an earlier release too, which it tells by
the revision in each function's description: `FUNCTION LOAD REPLACE` puts the
new one in place, and a store that has not been upgraded goes on calling it by
the same names. The programs run `TIME`, so a user whose access control list
names its commands one at a time needs that one as well.

## The watching store

`redis.Open` returns a store with no subscription. `redis.OpenWatching` returns
one with a `Watch`, and it refuses to open where the probe found that the server
publishes nothing this driver could deliver: the capability is the operator's
configuration rather than this driver's code, so a store that has the method is
one whose server was publishing when it opened, and a server whose
`notify-keyspace-events` did not include the keyspace channel with the write or
the removal class is an error at construction naming the setting and the value
to set it to.

There are four different refusals, because there are four different things to do
about it. The server answered and named too little, which is fixed by setting
`notify-keyspace-events`. The server refused `CONFIG GET`, which is fixed by
granting this connection the command. The diagnostic failed for some other
reason, which `Store.ProbeReport` says more about and which is a proxy or a
connection rather than a configuration. And nobody asked, which is a store
opened with the probe off and is fixed by `redis.WithProbe(true)`.

| Subscription | Capability | Native | Support | Descriptor |
|---|---|---|---|---|
| changes | watch | PSUBSCRIBE of `__keyspace@<db>__:` and the prefix, one subscription per primary, on a connection of its own | native | Watch.Tier |
| named keys | watch | SUBSCRIBE of one `__keyspace@<db>__:` channel per key, which is the narrowest thing the server can be asked for | native | Watch.Tier |
| values | watch_values | GET per event, sent after the event arrived, on the store's own connection rather than through the client-side cache | emulated-weak | Watch.ValueBearing |

The tier is `best-effort` and each of the three ways it is best-effort costs a
caller something different. Nothing is delivered while the subscription is down,
and a subscription that is re-established delivers an `EventResyncRequired`
rather than the changes it missed, because the server kept none of them: publish
and subscribe sends each message once to whoever is listening. A subscriber that
falls behind this driver's own bounded ring loses its oldest events and is told
how many in one `EventLagged`, which is the only loss a caller is told about; a
loss at the server, which is what a subscriber whose output buffer overflows
gets, arrives as nothing at all. And an operator can change
`notify-keyspace-events` while the store runs, which changes what arrives and
not what the descriptor says.

Three event classes decide what a subscription can see, and a store opened
against a server missing one of them says so in its notes rather than in a
field: without `g` a removal publishes nothing, without the string class a write
publishes nothing, and without `x` and `e` an expiry and an eviction happen in
silence. A store whose server publishes neither writes nor removals is refused
rather than opened, because a feed with neither is not a feed.

What is deliberately not delivered is an event for a change to a key's expiry.
Redis publishes `expire` when a TTL is set and `persist` when one is removed,
and the portable model has no event for either; delivering one as a put would
tell a caller the value changed when it did not, so they are dropped, along with
every event about a data type this driver does not map.

In a cluster a node publishes only the events for the keys it holds, so a prefix
subscription is one subscription per primary and their events arrive
interleaved. A subscription holds one connection per primary for its lifetime,
from the same pool `Config.PoolSize` sizes, which is the second place in this
driver that holds a connection to itself; the first is the transaction an atomic
batch with expiries needs.

A channel names the logical database as well as the key, so the subscription has
to be made on the database the client selected. `redis.OpenWatching` selected it.
`redis.NewWatching` borrows a client somebody else built, and reads the `db` field
of the server's answer to `CLIENT INFO`; a server that does not answer, or answers
without it, refuses the watch, because a subscription to another database's
channels succeeds and delivers nothing.

A compare-and-swap store has no subscription either, and the two are separate
stores rather than one store with both: `redis.OpenCAS` returns a shape built
from a strategy and `redis.OpenWatching` returns one built from the server's
notification setting, and a caller who needs both swaps with one and watches
with the other against the same server. One consequence is worth knowing before
doing that. A watching store subscribed to a prefix sees every key under it that
the server publishes an event for, including the version keys a sidecar strategy
writes, because those are keys of the same database: the enumeration of a
compare-and-swap store skips them and a subscription is not that store's
enumeration.

**The second source, and why it is not used.** RESP3 client tracking is the
other way a Redis client can be told that a key changed, and it cannot serve
this interface. It reports an invalidation rather than an event, so there is no
type to deliver: a caller cannot tell a write from a deletion from an eviction.
It says nothing about a key this client never read, because tracking is a record
of what was cached for this connection, so a prefix subscription over keys this
process has not touched would report nothing at all. And it arrives for the
benefit of a cache rather than a subscriber, which is what this driver already
uses it for: `WithClientSideCache` turns it on inside the client library. So
criterion 39's two sources are a feed and a cache invalidation, and only the first can
answer `Watcher`.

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
only when the call created the key; this driver sends `SET NX PX` of zero and
`INCRBY` between `MULTI` and `EXEC`. The reason is that `PEXPIRE` after `INCRBY`
cannot tell a key this call created from a key that already held zero, and the
failure mode of getting it wrong is a permanent key acquiring an expiry, which is
data loss on a schedule. The two commands are in one transaction because a key
that expired between them would be created again by `INCRBY` with no expiry at
all.

What that costs is worth stating, because section 3 budgets a remote adapter in
round trips. The four commands travel together, so an increment carrying an
expiry is one round trip whether or not the key is there, and one carrying no
expiry is a single command. `sent_test.go` counts each. The connection's user
needs permission to run `MULTI` and `EXEC` for the first of them.

Removing a key is `UNLINK` or `DEL`, and which of the two is criterion
criterion 37 and a deployment's to make: `Config.BlockingDelete`, or `blockingdelete`
in a connection string, sends `DEL` and the default sends `UNLINK`. For the
values this driver stores there is nothing between them. The commands remove the
same key and differ in which thread frees the value, and the server chooses that
thread by the object's free effort rather than by the bytes it holds: a string's
free effort is one however long the string is, and every value this driver
writes is a string, so both commands free in the thread that answered.
**B-RD-02** measures the pair at the two sizes the design names and has
no difference to find at either of them.

What would bring a difference back is a value whose free effort exceeds the
server's threshold, which means an aggregate that has grown past its compact
encoding, and no command this driver sends creates one: a key of another type
gets into this keyspace through the escape hatch or through another program,
not through `Set`. A server with `lazyfree-lazy-user-del` turned on removes the
difference from the other end, because there `DEL` already behaves as `UNLINK`
does, and both Valkey servers the stack pins have it on. The default is `UNLINK`
because it is the command most Redis advice names and because a keyspace that
later holds an aggregate wants the deferring one, rather than because it costs a
caller here less; what the pinned servers said is in the section below.

There is one call site, so `Delete`, `DeleteMany`,
`AtomicDeleteMany` and the removal half of `DeletePrefix` all send whichever the
configuration chose, and `deletecommand_test.go` drives every one of them both
ways round. The programs a compare-and-swap store runs are the exception and
say `UNLINK` whatever this is set to: a program is cached by the text of its
source, so a text that varied with a flag would be two programs rather than one.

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

## Who maintains this, and how a security fix reaches you

The front matter names both, because the driver report's fifteenth item asks for a
named maintainer and a security-update plan rather than for a promise. The
maintainer is `@iqhive/iqkvs-maintainers` and the plan is the repository's
[SECURITY.md](../../SECURITY.md), which the gate in `kvtest.CheckMapping`
resolves and fails on when the file is not there.

What is specific to this driver is where a vulnerability would come from. This
module has one dependency a caller links, the rueidis client, and one that only
its tests use; a report about either arrives through the plan above. The module
is its own, so `govulncheck` runs against it separately from the root and
separately from every other driver, which is why the release gate runs it per
module rather than once at the top: a root with no third-party dependency at all
is clean whatever this module requires.

Two failure modes are this driver's own rather than the client library's, and
both have a test that fails rather than a paragraph that reassures. A credential
must never reach a log, an error, a trace or a metric, which
`credentials_test.go` and `cascredentials_test.go` decide by driving every
method of every shape through a server that quotes the handshake back. And
transport security is on where a caller asked for it and cannot be turned off
from a connection string: the one field that turns verification off is
`InsecureSkipVerify` in Go source, `FuzzDSN` decides that no connection string
reaches it, and the example in this package is the configuration a reader is
invited to copy.

## What has been run, and against what

Everything above is decided in process. The conformance suite, the driver report, the fifteen items' checks and the transport handshake run against an
in-process Redis, which listens on a socket and answers the protocol, and in
cluster mode against the same server answering `CLUSTER SLOTS`, `SHARDS` and
`NODES` as a single node that owns every slot.

The conformance suite runs twice more than it used to. Once over the store
`redis.OpenCAS` returns, for each of the nine subjects criterion 34 compares, and once
over the store `redis.OpenWatching` returns, which is the first store in this
repository whose descriptor sends the toolkit down its best-effort watch branch.
Three of that branch's cases skip, and the skip is the branch: a suite that
asserted a particular event had arrived would be asserting something a
best-effort feed does not promise. The case that does run is the one that
matters, which is that a subscriber who stops reading cannot hold up a writer.
`FuzzRedisAdapter` drives this driver and the reference model with the same
decoded program and compares them at every step, with the expiry comparisons
switched off because the server keeps the expiry and the run's clock cannot move
a server.

The descriptor's own claims are decided where a claim can be driven rather than
stated. `claims_test.go` drives the atomicity scope, the expiration model, both
expiry precisions and the scan's server-side filter, and `refusals_test.go`
drives the three scan fields against the options the enumeration refuses, so
each of those fields fails a test if it is given another value. Two do not:
`MayDuplicate` and `MayMiss` are properties of a rehash and of a slot moving
between two nodes, neither of which an in-process server produces, and both are
in the table below rather than claimed as checked.

## What the pinned containers decided

The tables in `integration_test.go` have run against the four servers
`dev/integration/compose.yml` pins, which are Redis 7.4, Redis 8.2, Valkey 8.1
and Valkey 9.1; the tables in `integrationcluster_test.go` against the
three-node cluster it pins; and the tables in `integrationacl_test.go` against
the Redis whose access control list denies `CONFIG`. What follows is what those
runs settled and nothing wider: a deployment the stack does not carry is still
in the table after it.

The expiry cases are not in an ordinary integration run, and the skip count is
worth spelling out rather than reading off a summary. The suite moves an
injected clock when it has one and sleeps when it has not, and a server in a
container has a clock this process cannot move, so the suite is given no clock
and every case that waits for an expiry to arrive asks for more real time than
the contract allows a store with no clock: seven of the TTL cases, `PreserveTTL`
and the counter's expiry, in the unnested run and in each of the four nestings,
against every server. The nestings are the four the driver report's fourth item names
and they come from `kvtest.Nestings`, which runs all four from one call. They
used to be three written out by hand, and the one that was not written out was
the typed one, which is the failure mode a single call exists to prevent: a list
of three says nothing about which fourth is missing.
`TestIntegrationConformanceWithRealExpiries` raises that bound and waits the
expiries out, which costs minutes per server and is therefore behind
`IQKVS_REDIS_REAL_EXPIRIES`. One case still skips there, `ExpiryNeverArrivesEarly`,
which asks for an hour-long expiry and waits half of it.

criterion 34 is that a candidate passes conformance everywhere, and
everywhere is now a list rather than a word.
`TestIntegrationEveryCompareAndSwapStrategyHoldsOnARealServer` prints the list
at the end of a run, and this is the list it printed.

| Candidate | Passed conformance against | Refused by, and what the probe said |
|---|---|---|
| envelope, with values and with versions | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing refused it |
| sidecar, with values and with versions | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing refused it |
| function, with values and with versions | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing refused it |
| transaction, with values and with versions | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing refused it |
| native, with values | Valkey 8.1, Valkey 9.1 | Redis 7.4 and Redis 8.2, each refusing to open with `redis: the native mode needs a server whose SET has the IFEQ modifier, and this server's own command documentation does not name it` |

The refusal is the probe reading the server rather than this repository reading
a release note, and the server agrees with it: `SET k v IFEQ w` answers `ERR
syntax error` on Redis 7.4.11 and 8.2.9 and `OK` on Valkey 8.1.10 and 9.1.2.
Four of the five candidates therefore pass conformance everywhere that
"everywhere" now means, and the fifth passes on the two Valkey versions and is
refused by both Redis versions. That is the list criterion 34 is applied
to, and it is a run rather than an expectation.

What is still not in it is the cluster. The compare-and-swap table runs against
the servers `IQKVS_REDIS_SERVERS` names, and a cluster is not one of them: three
of the five candidates write a second key or pin a connection, so each has its
own rule about what may travel together, and driving the whole table against a
cluster is a piece of work rather than another row in a list. The cluster tables
that do run are in the section below.

The function candidate opens only where the library is loaded, and the table
loads it: it asks the server for the library, loads it where it is absent,
removes it again when the row is over and leaves a library it found alone. That
is not the provisioning the constructor refuses to do. The refusal is about what
a library may do to a caller's server while answering a request for a
connection; a test is the operator rather than the library, and `FUNCTION LOAD`
is the step the refusal tells an operator to perform.

criterion 37's premise was read off the servers rather than off the command
documentation, and it did not hold. `UNLINK` hands a value to the background
thread only when the object's free effort exceeds the server's threshold, and a
string's free effort is one whatever the string weighs, so every value this
driver writes is freed in the thread that answered whichever of the two commands
removed it. `TestIntegrationUnlinkDefersNoValueThisDriverWrites` is what says so
on each server: it reads `lazyfreed_objects` from `INFO memory` either side of a
removal of a value this driver wrote, and either side of a removal of an
aggregate written through the escape hatch, and requires the first to leave the
counter where it was and the second to move it. The second arm is there so that
a server which has stopped deferring anything fails the test rather than passing
it while proving nothing.

| Server | a value this driver wrote, removed | an aggregate past its compact encoding, removed |
|---|---|---|
| Redis 7.4.11 | freed in the answering thread | handed to the background thread |
| Redis 8.2.9 | freed in the answering thread | handed to the background thread |
| Valkey 8.1.10 | freed in the answering thread | handed to the background thread |
| Valkey 9.1.2 | freed in the answering thread | handed to the background thread |

The threshold is an encoding boundary rather than a byte count, which is the
part a reader is most likely to get wrong. On the Redis 8.2 this stack pins,
whose `hash-max-listpack-entries` reads five hundred and twelve, a hash of that
many fields is still a listpack and is freed in the answering thread, while one
field more makes it a hash table and the free is handed over; a string of a
mebibyte is freed in the answering thread either way. The two Valkey servers
carry `lazyfree-lazy-user-del yes`, so on those two `DEL` defers whatever
`UNLINK` defers and `Config.BlockingDelete` is selecting between two names for
one behaviour. None of that is a reason to change the default, and all of it is
a reason not to explain the default by what it costs.

### What this module's tests cover when the stack is up

Checkpoint 3.2c asks this driver to report the module's figure under `-cover`
with the integration environment running, to state that condition, and to gate
nothing on the answer. Nothing in the tree recorded one, so here it is.
`go test -count=1 -cover ./` in this directory, with `IQKVS_IT` set and the
stack's addresses exported, reports 86.4 per cent of statements. The same
command with `IQKVS_IT` unset reports 86.2 per cent.

The second figure is written beside the first because the condition is the whole
of what makes the first one mean anything. With the variable unset every
integration table in this package skips, so a figure taken that way is a figure
for the in-process server alone. The two are close, and what that says is that
the tables against the containers are here to decide what an in-process server
cannot rather than to reach statements nothing else reaches. It does not say
which statements only a container reaches, because a percentage of statements
names no statement; a reader who needs that wants `go test -coverprofile` and
not this paragraph.

Neither figure gates anything, here or in `make verify`. Section 3 names
eighty per cent as a target for a driver rather than as a floor a build may fail
on, the machine these were measured on is a container on a shared host, and a
number a build refuses to go below is a number people write tests for rather
than against. `driver/goredis` records its own figure the same way in its own
mapping document, measured in the same run of the same stack.

### What the three-node cluster decided

`integrationcluster_test.go` runs against the cluster
`dev/integration/compose.yml` pins, which is three primaries covering all
16384 slots and announcing addresses a client outside the compose network can
reach. Every claim below was unfalsifiable before it existed, because the
in-process runs put a cluster client in front of one server that owns every
slot: a driver that sent every command to its first seed, or grouped a batch by
the wrong key, or followed no redirection at all, passed all of them.

| What the cluster decided | How |
|---|---|
| The slot arithmetic is the protocol's | `CLUSTER KEYSLOT` is asked for fourteen keys, including an empty tag, an unclosed tag, a tag containing braces, two tags in one key and bytes above the ASCII range, and the cluster's answer is compared with `internal/rediswire`'s. Both Redis drivers read that one copy, so this is the arithmetic both of them group batches with. |
| A command reaches the node that owns its key | Keys are written through the cluster store and then read from each node with cluster mode off. Exactly one node answers each key and the others answer `MOVED`, and the node that answered is compared with the one the cluster's own `CLUSTER SHARDS` puts that slot on. |
| A redirection is followed, and what one looks like when it is not | The cluster store reads every one of those keys without error. The plain store pointed at a single node reports the redirection instead, and it arrives as `KindNotAvailable` with `RetryImmediate`, which is the classification a synthetic error was previously held to. |
| A batch is grouped by slot and put back in the caller's order | `SetMany`, `GetMany` and `DeleteMany` over keys interleaved across the three nodes, so that consecutive positions in the caller's slice are usually on different nodes. A regrouping that returned each node's answers in the order the nodes replied fails on the first such batch. |
| An indivisible batch holds within one slot and is refused across two | `AtomicSetMany` over three keys sharing a hash tag commits and reads back; over keys on two nodes it is refused as `crossSlotError`, and every key of the refused batch is then confirmed absent. |
| An enumeration and a prefix removal reach every node | Keys on all three nodes under one prefix; `Keys` with `Dedup` yields each exactly once and yields nothing outside the prefix, and `DeletePrefix` then leaves none. A driver that enumerated its first node and stopped returns only the keys that node holds. |
| `Len` is `DBSIZE` summed over the primaries | Each node's own count is read first and the store's afterwards, and the store's is strictly larger than the largest single node's. The comparison is an inequality rather than an equality because the cluster is shared, and a writer arriving between the two reads can only make the store's answer larger. |

The portable conformance suite runs against the cluster too, inside one hash
slot. That is not a convenience: `kvtest`'s indivisible-batch case writes two
keys of its own choosing, `a` and `b`, which are in different slots, and a
cluster commits a command within one slot. `kvtest.Contract` carries the store's
`Atomicity` and that case does not read it, so a store whose atomicity is
`MultiKeyScoped` cannot be handed a keyspace wider than its scope and still
pass. Wrapping the run in a hash tag is what a caller who wanted indivisible
batches on a cluster would do. What it costs is that the suite reaches one node,
which is why the routing, the grouping and the per-node walk are the separate
tables above.

Two things a reader should know about that run. The table was written before
there was a cluster, and its first run against one produced one pass, one skip
and forty-odd failures, every one of them "store is closed": it shared a single
store across the whole suite and the suite closes the store it is given. And
nothing about a slot migration is decided here. Moving a slot is what would
decide `MayMiss` and `MayDuplicate`, and it would reconfigure a deployment this
process shares.

### What the server that refuses `CONFIG` decided

`integrationacl_test.go` runs against the stack's `redisacl` service, whose
default user is granted every command except `CONFIG`. It is reached by
`IQKVS_REDIS_ACL_ADDR` rather than through the server matrix, because every
table in that matrix expects a server that answers the probe.

The server's own words are `NOPERM User default has no permissions to run the
'config|get' command`. Against them: the store opens, the four `CONFIG GET`
diagnostics are recorded as refused and `FUNCTION LIST` as answered, `Durability`
is `Unknown`, `persistent` support is `Unknown`, `Limits.ConfigDependent` is set,
the published value limit is this driver's own documented default because
nothing read one, `Retention` is still backend-configured, a strict `Require`
refuses the store and names both reasons, the same requirement without `Strict`
is granted, and the store reads and writes.

Two of those are worth more than the rest. The probe's report names the command
and drops the server's reply, which is a rule about credentials that had never
been held to a real refusal: a server's refusal quotes the user it refused and
can quote the arguments of the command, and the report is what an operator
prints. The test now holds the report to a refusal text it obtained itself.

And `OpenWatching` refuses, on a server that is started with
`--notify-keyspace-events KEA` and would in fact have delivered the events. The
driver cannot read that setting, because reading it is `CONFIG GET`, so what it
has is a setting it could not read rather than a setting that is off. A driver
reaching for the common case would have been right here and would have been
guessing. That is the clause section 4 is about, and being refused by a server
that would have worked is the shape of it.

### What the toxiproxy decided

`TestWireFaultsAgainstTheRedisDriver` in `dev/integration` makes this driver a
subject of `RunWireFaults`, which causes each shape of `kvtest.FaultShapes` on a
connection and holds the error that comes back to the licence that table gives
the shape. Seven of the eight are produced, most of them against the stack's
toxiproxy in front of `redis7`, and this is what each of them arrived as. The
kind, the retry class and the ambiguity below are the store's own words, which
the run prints on a passing row as well as on a failing one.

| Wire fault | How it is produced | What this driver reported |
|---|---|---|
| a reset before the request | an address that refuses a connection, and then a forwarder that resets what it is holding and stops accepting. A published port cannot produce it: the container runtime binds it and accepts before discovering there is nothing behind it | `unavailable`, `backoff`, not ambiguous, safe to retry, over a dial the kernel refused. Reported at `open` for the address that was never up, because this client library connects when it is constructed, and at `set` for the backend that went away under a store that was already running |
| a reset after the request | the proxy holds the answer and a forwarder cuts the connection once it has carried a request's worth of bytes towards the server | `unavailable`, `unsafe`, ambiguous, over a connection reset by the peer |
| a delay past the deadline | the answer is held for longer than the call's deadline | `timeout`, `unsafe`, ambiguous, over the caller's own deadline |
| a name resolution failure | a host in the reserved invalid domain, which no resolver may answer | `unavailable`, `backoff`, not ambiguous, safe to retry, reported at `open` |
| a transport security failure | a listener that answers a handshake with bytes that are not one | `unknown`, `never`, not ambiguous, not safe to retry, reported at `open`. `unknown` is one of the two kinds the shape licenses, and it is the honest one for a driver that does not recognise a handshake failure as an unreachable backend |
| an authentication failure | the stack's `redisacl` server refusing a user it has never heard of | `invalid`, `never`, not ambiguous, not safe to retry, reported at `open`, and the error does not carry the password that was refused |
| a backend restart | the proxy disabled under a call in flight and enabled again | `unavailable`, `unsafe`, ambiguous, over an end of file |

`driver/goredis` is a subject of the same run, and the kind, the retry class and
the ambiguity it reports are the same in every row. Where the answer is reported
is not: that client library opens a connection when it is first used, so it
reports at the write what this one reports at `open`.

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
`requestReachedTheSocket` is reverted in a scratch copy. The table it replaces
stated whether the request had been sent and asked only what the classifier did
with the answer, and it passed either way.

That is what a deployment decided. Everything above this section is a real
client of a real protocol talking to something that is not a deployment, so the
following are stated as untested rather than as passing, and each names what
would decide it.

| Not yet decided | What would decide it |
|---|---|
| a slot moving while an enumeration runs, and the duplicate and the miss the scan descriptor claims | a slot migration on the three-node cluster, which the tables above deliberately do not perform: `CLUSTER SETSLOT` reconfigures a deployment this process shares with whatever else is pointed at it. The redirection, the routing, the grouping, the per-node walk and the summed `DBSIZE` are decided against that cluster and are in the section above; what a migration would add is the one case in which an enumeration legitimately yields a key twice or misses one. |
| a replica of a real primary | the replica filter is decided here against two in-process servers scripted to answer `ROLE`, which decides this driver's handling and not a replication topology. |
| a partially applied transaction against a real server | the per-command results inside `EXEC` are read, and the failure is driven in process by a scripted `EXEC` answering with one success and one refusal. What a real server does at that moment, which is a write refused at its memory limit or an access rule changed between `MULTI` and `EXEC`, needs the pinned container and an operator to change the rule underneath it. |
| client-side caching that goes stale and is invalidated | a server that speaks RESP3 and tracks what this connection has read. In process the two `CLIENT` subcommands are scripted, which decides where a read is answered from and nothing about how long a stale answer can last. |
| a sentinel set | no environment in this phase runs one. The scheme parses and opens. |
| pool exhaustion, which is the one of the eight wire faults nobody has produced against this driver | a subject that declares how large its connection pool is. The shape is the client's own pool rather than anything a proxy can do to a connection, so `RunWireFaults` fills the pool with calls whose answers it is holding and has to be told how many connections that takes; the run that drives this driver declares none, so the row skips with that reason rather than passing. The other seven are in the section above. |
| the version window beyond what the conformance tables issue | the pinned containers, which now carry all four servers section 30 names. The conformance tables, the probe and every compare-and-swap candidate have run against Redis 7.4, Redis 8.2, Valkey 8.1 and Valkey 9.1, so a command those tables issue that one of them has dropped would show up there. A command no table issues still would not, which is what this row is about and what no run of these tables can close. |
| what happens to the function mode of criterion 34, candidate (c), when the library is replaced underneath a running store, and what `FCALL` costs beside `EVALSHA` | the pinned containers with an operator changing the library while a store holds it, and a benchmark campaign against them. The delivery itself is no longer owed: the integration table loads the library and the candidate passes conformance against all three servers. What the in-process runs still drive through a double is the emulator's half, because the emulator has no Redis Functions: there the conformance run, the contention generator and the suite answer `FUNCTION LIST` and run the library's own program as a script. |
| a server whose real `SET` with `IFEQ` disagrees with the reading the in-process double is built from | a server that has the modifier and behaves otherwise. Valkey 8.1 and Valkey 9.1 both have it and the candidate passes conformance against both, so the reading is confirmed against two versions of one implementation and against no other; Redis 7.4 and Redis 8.2 refuse the candidate, because their own command documentation does not name the modifier, which is the probe working rather than a gap. The emulator's `SET` has no modifier at all, so the in-process runs drive this candidate against a double built from the command's documentation. |
| B-RD-03 on the servers its criterion names | a campaign against the pinned containers. The criterion's other half is now settled without it: every candidate has passed conformance against all four servers the stack pins, and which of them opened on which is the table above, so what B-RD-03 still owes is the round-trip ordering rather than the list of what passes. The suite runs here against the in-process server, which is a real client speaking the real protocol to something that is not a deployment, so its figures are evidence about the suite rather than about the strategies. Its script-cache dimension flushes the server's cache between calls and reports what each candidate then costs, which is the part of section 34's criterion that needs no deployment. |
| which commands a real server publishes as which keyspace events | the pinned containers. miniredis publishes nothing when its keyspace changes, so the conformance run and the watch tests drive the feed through a double that publishes for the command rather than for its effect and publishes before the command is applied rather than after. That decides this driver's half: the channel a subscription asks for, the decoding of every event name, the filtering, the bounded ring, the follow-up read for a value and the refusals. It decides nothing about which commands a server publishes, in what order, or whether a deletion of a key that was not there publishes anything at all. |
| loss at the backend, which is the loss a subscriber is never told about | a pinned Redis with `client-output-buffer-limit pubsub` set, and a subscriber slow enough to overflow it. The in-process server hands each message to the subscriber's connection and waits, so it never overflows and never disconnects anybody: B-RD-04's backend-lost figure is nought here because the double cannot produce the case, which is a property of the double rather than a measurement. |
| a prefix watch across a real cluster | the three-node cluster and a subscriber on it. A node publishes only the events for the keys it holds, so a prefix subscription is one per primary; in process there is one primary, so the per-node subscription is exercised and the interleaving and a slot moving under a live subscription are not. The cluster is in the stack now and the watch tables have not been pointed at it, which is the remaining half of this row. |
| what the two delete commands cost a server once one of them really does defer a free, which is the case criterion 37 was written for | a value this driver cannot write. The half that concerns this driver is now settled against the pinned containers rather than owed: `TestIntegrationUnlinkDefersNoValueThisDriverWrites` shows that a string is freed in the answering thread by either command on all four of them, so what is left undecided is what an aggregate past its compact encoding would cost, and nothing this driver sends creates one. The in-process server frees a value the way Go frees anything and has no background thread at all, so it cannot decide the remainder either. |
| the round trips a strategy costs on a network | the same containers. The counts B-RD-03 reports are counted at this driver's own seam and are right about how many times it waits for the server; what a wait costs over a socket is not decided in one process. |
