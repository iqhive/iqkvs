# The Redis driver

`driver/redis` adapts Redis and Valkey to the portable store this library
defines, over the [rueidis](https://github.com/redis/rueidis) client. It is a
module of its own, so a program that never opens a Redis store never acquires
the client library:

```go
import redis "github.com/iqhive/iqkvs/driver/redis"
```

Two drivers ship for this backend and neither is deprecated. This one is over
rueidis, and [`driver/goredis`](goredis.md) is over go-redis with the same
mapping, the same conformance obligations and a descriptor that differs only
where the two client libraries genuinely differ.
No retained client-comparison benchmark is configured, so this page establishes
no measured performance advantage for either driver. Choose between them using
their capabilities and your application's existing client integration. A caller
who already owns a go-redis client can use the other driver directly.

What is here and not there is the reason a caller with no client is pointed this
way: the five compare-and-swap strategies below, the subscription below that,
and the client library's own client-side cache. The
[go-redis page](goredis.md) states the difference from the other side, field by
field, and is the one to read if you are choosing.

## The version window

Redis 7.0 and later, and Valkey 8 and later. The floor is where the commands
this driver issues all exist. A server older than that answers "ERR unknown
command" for one of them, which this driver reports as an unsupported operation
rather than as a failure of the store. That sentence is what the code does and
not what a run showed: the stack pins no server old enough to say it, so the
behaviour below the floor is written down rather than driven.

The configured integration stack is narrower than that window and does not
establish a completed test run for a particular deployment. It carries Redis 7.4, Redis
8.2, Valkey 8.1 and Valkey 9.1 as single servers, one Redis 8.2 whose access
control list
denies `CONFIG`, and a three-node Redis 8.2 cluster. A sentinel set parses and
opens, and no environment in this phase runs one, so it is untested rather than
unsupported, and `driver/redis/MAPPING.md` lists it as such.

## Opening a store

`Open` builds the client and owns it, so `Close` closes the connection:

```go
store, err := redis.Open(ctx, redis.Config{
	Addrs:         []string{"redis.example:6380"},
	TLS:           redis.TLS{Enabled: true, ServerName: "redis.example"},
	Username:      os.Getenv("REDIS_USERNAME"),
	Password:      os.Getenv("REDIS_PASSWORD"),
	DialTimeout:   250 * time.Millisecond,
	HealthTimeout: 2 * time.Second,
	WriteTimeout:  5 * time.Second,
})
```

`New` borrows a client the caller already has, and `Close` then releases
nothing: the client belongs to whoever built it, and closing it would break
everything else in the program that shares it. There is no flag that selects
between the two; which constructor was used is what decides ownership. `New`
also refuses every configuration field that describes how to dial, because those
fields would describe a connection somebody else already made.

One consequence of borrowing surprises people, so it is stated here rather than
discovered. Probing is off by default over a borrowed client, since a caller who
dialled may not want this driver issuing diagnostics on their connection, and
two of the shapes below cannot be built without one. `redis.WithProbe(true)`
asks for the diagnostics anyway. `NewWatching` also asks the server which logical
database the client is on, with `CLIENT INFO`, because a notification's channel
names the database. A server that does not say refuses the watch: the wrong
database's channels would deliver nothing and report no error.

A connection string is the other way in, once `Register` has added the schemes to
a registry:

```go
import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/redis"
	"github.com/iqhive/iqkvs/dsn"
)

func open(ctx context.Context) (iqkvs.Store, error) {
	registry := dsn.NewRegistry()
	if err := redis.Register(registry); err != nil {
		return nil, err
	}
	return registry.Open(ctx, "rediss://user:secret@redis.example:6380/0?scanbatch=512")
}
```

Six schemes rather than one, because the deployment shape is part of the
address and a reader should not have to know which query parameter carries it:
`redis`, `redis-sentinel` and `redis-cluster`, and the same three with `rediss`
in place of `redis`, which turn transport security on. The path is the logical
database, except under the two sentinel schemes, where it is the master set:

```text
rediss://user:secret@redis.example:6380/0
rediss-cluster://a.example:6380,b.example:6380
rediss-sentinel://s1.example:26380,s2.example:26380/mymaster
```

Under `rediss-sentinel` the sentinels are dialled with the same TLS
configuration and dialer as the servers they name, so the credentials the
sentinels are asked with do not cross the network in the clear, and under
`rediss-cluster` every node is. The grammar
is generated from `Config`, every parameter is a field, and an unknown parameter
is refused by name with the accepted list beside it rather than ignored. A
password in the string is redacted wherever the configuration or an error is
rendered, and nothing in a query string can turn transport security off: the
fields that would are set in Go, where a reviewer sees them.

Both Redis drivers answer to those same six schemes, so a program registers one
or the other in a registry and never both. A connection string names a backend,
so `redis://` has to mean one driver in one process, and a program that
registers both is telling the registry two different things about one scheme.
That is a programming error and the second `Register` fails with the scheme's
name rather than letting whichever driver was registered first quietly win. A program that
genuinely wants both drivers reachable by string builds its own registry with
`dsn.NewRegistry` and registers each driver's `OpenDSN` under schemes it chooses.

## Three stores rather than one

`Open`, `OpenCAS` and `OpenWatching` return three different Go types, and the
difference is deliberate. A compare-and-swap strategy changes what is stored and
which other capabilities survive, and a subscription depends on a server setting
this driver does not own, so a caller's type assertion is the truth rather than a
method that exists and yields nothing:

| Constructor | What it returns | What it adds |
| --- | --- | --- |
| `Open`, `New` | `*redis.Store` | the portable store, with no version, no compare-and-swap and no subscription |
| `OpenCAS`, `NewCAS` | `redis.CASStore` | one of the five strategies below, and a version token when `WithVersioning` asks for one |
| `OpenWatching`, `NewWatching` | `*redis.WatchingStore` | a best-effort subscription, where the probe found the server publishing |

A caller who needs both a swap and a subscription against one server opens two
stores, because the two shapes are built from different things: one from a
strategy the caller named, and one from the server's own notification setting.

## Scope, and why there is no `Clear`

This store's scope is the logical database it selected, and it shares that
database with whatever else the operator put there. The portable `Clear` removes
what a store is responsible for, so the only clear this driver could perform
would remove keys it never wrote. Rather than do that behind a method whose name
sounds tidy, there is no `Clear` at all: the descriptor does not advertise it and
a type assertion for `iqkvs.Clearer` fails.

What there is instead are the two honest halves. `Store.DeletePrefix` removes a
scope that exists, which is what a namespaced store clears itself by, and it
refuses the empty prefix, because the empty prefix is the database rather than a
scope within it. `Store.FlushDB` empties the database under the name of the
command it issues, and `Config.AllowFlush` has to permit it. The refusal of the
empty prefix names the other, because a caller who asked for it wanted the whole
database and there is a way to say so:

```text
redis: the empty prefix matches every key in the database, including keys this
store did not write, so it is not a scope within it; Store.FlushDB empties the
database and Config.AllowFlush has to permit it
```

`FlushDB` without `Config.AllowFlush` names the field and nothing else, because
a caller who reached that call already meant the database:

```text
redis: FLUSHDB empties the whole database, including keys this store did not
write, so Config.AllowFlush has to say so
```

The same sharing is why `Bytes` is unknown for ever. Redis can weigh the whole
server and not this store's scope, so a size reported here would be somebody
else's number. The capability is advertised because `Len` and `Bytes` are one
interface and the descriptor must agree with the method set, its support level
is the unknown that a strict `iqkvs.Require` refuses, and a caller who accepts
the store without `Strict` gets minus one from every call. `Len` is `DBSIZE`
summed over the primaries, which counts keys whose expiry has passed and which
the server has not yet reclaimed, so it is an estimate and the descriptor says
so.

## Expiry

An expiry is the server's own, sent as `SET PX` or `PEXPIRE`, read back with
`PTTL`, removed with `PERSIST` and extended by `GETEX PX`. It is native and
exact to the millisecond, which is the finest thing the commands express, and
there is no maximum this driver imposes.

A key can also go for a reason the caller did not ask for, and that is the part
worth planning around. Retention is published as backend-configured rather than
as a fact, because `maxmemory-policy` is one command away from changing while a
store runs; a store opened against a server set to `noeviction` says so in its
descriptor's notes, and the note is about what the server said at `Open` rather
than about what it will do next.

## Counters

`Increment` is the server's own `INCRBY`, and a counter is stored as its decimal
digits, so a number another client wrote as text is one this store can add to
and a number this store wrote is one anything else on the server can read.

An increment that carries an expiry is a transaction of two commands, sent in one
round trip: `SET NX PX` writes a zero with the expiry where the key is absent,
and `INCRBY` adds to whatever is then there. The expiry therefore applies to the
key this call created and to no other. A `PEXPIRE` sent after an `INCRBY` cannot
tell a key this call created from a key that already held zero, and getting that
wrong gives a permanent key an expiry, which is data loss on a schedule. The two
commands are in one transaction because a key that expired between them would
come back with no expiry at all. The connection's user needs permission to run
`MULTI` and `EXEC` for it.

## Batches, and removals

`GetMany`, `SetMany` and `DeleteMany` split a batch larger than
`Config.MaxKeysPerRequest` into several requests sent together, so the limit is
not a size a caller may not ask for and the descriptor's batch limit is
correspondingly no limit at all. `AtomicSetMany` and `AtomicDeleteMany` cannot be
split, because two requests that are each indivisible are not one batch that is,
so they become one command however large the batch is. A caller who hands the
indivisible pair a hundred thousand keys has written one command with a hundred
thousand arguments, which the server holds in memory while it parses it, and
that is worth knowing precisely because nothing refuses it.

Indivisibility reaches one hash slot in a cluster and the database on one
server, which is what the descriptor's `multi-key-scoped` atomicity means. The
cluster's half of that rule is below.

Removing a key is `UNLINK`, or `DEL` where `Config.BlockingDelete` asks for it,
and for the values this driver writes the setting changes which command arrives
and nothing else. The two commands remove the same key and differ in which
thread frees the value, and the server chooses that thread by the object's free
effort rather than by the bytes it holds: a string's free effort is one however
long the string is, and every value written through this driver is a string. A
caller reaches for the setting when a deployment's rules name the command rather
than the behaviour, which is an access rule granting one of the two or an audit
reading the server's command statistics. What would make the two differ is an
aggregate that has grown past its compact encoding, and nothing this driver
sends creates one: a key of another type reaches this keyspace through the
escape hatch or through another program.

## The five compare-and-swap strategies

The store `Open` returns keeps no version and sends no comparison. Redis affords
no single command that replaces a value only if nobody changed it, and every way
of building one changes something the caller can see: what is stored, which
other capabilities survive, or which servers will run it. So the choice is the
caller's, `OpenCAS` refuses to open until `WithCAS` names a strategy, and
`WithVersioning` is a second axis that asks for a version token as well as the
value comparison every mode already has.

```text
redis: OpenCAS needs a strategy; pass redis.WithCAS with one of the five modes,
or use redis.Open for a store with no compare-and-swap
```

There is no default, and the absence is a decision rather than an omission.
criterion 34's criterion is the fewest round trips among the strategies
that pass conformance everywhere, and
the Redis client choice
applies it and reports what it settled and what it did not.

It settled two of the five. `CASTransaction` is out, because a swap through it
waits on the server twice where the others wait once, which is a property of
what it sends rather than a timing anybody took. `CASNative` is out, because it
does not pass conformance on the Redis line at all, which the readiness table
below is the live form of. What the criterion cannot separate is the remaining
three, which send one call each and tie on it, and promoting one of those would
be promoting a preference and calling it a measurement. So the record promotes
none, `OpenCAS` keeps asking, and this page names none.

Being out of the criterion is not being out of the driver, and both survivors
have a caller. `CASTransaction` is the only candidate that needs no scripting
at all, which is the whole answer for a server that has it disabled, and paying
a second wait is the price of that. `CASNative` is the only candidate whose
comparison is the server's own rather than emulated, which is what a Valkey
deployment gets by asking for it.

The "where the version lives" column is about a store that asked for
versioning. Without `WithVersioning` the three modes that would keep a second
key keep none, and such a store keeps its counter, its count, its size and the
full key limit; the section after the tables is what a version costs.

| Strategy | Where the version lives | What a swap sends | What the server must have |
| --- | --- | --- | --- |
| `CASEnvelope` | inside the value, in front of the payload | one scripted call over the value | scripting |
| `CASSidecar` | in a key beside the value | one scripted call over both keys | scripting |
| `CASFunction` | in a key beside the value | one `FCALL` of the same program | the library, loaded by an operator |
| `CASTransaction` | in a key beside the value | `WATCH`, the read, `MULTI`, `SET` and `EXEC` on one pinned connection, with a bounded retry loop | nothing, not even scripting |
| `CASNative` | nowhere: there is no version at all | one `SET` with the `IFEQ` modifier | a `SET` whose own documentation names `IFEQ` |

`CASNative` compares values and keeps no version at all, so asking it for
versioning is refused at `Open` rather than answered with a token it cannot
produce.

Opening one and swapping through it looks like this, and the two type
assertions are the point rather than ceremony:

```go
store, err := redis.OpenCAS(ctx, redis.Config{Addrs: []string{"redis-0:6379"}},
    redis.WithCAS(redis.CASSidecar), redis.WithVersioning())

reader, ok := store.(iqkvs.VersionedReader)
swapper, ok2 := store.(iqkvs.CompareAndSwapper)
if !ok || !ok2 {
    // A mode that keeps no version has neither, which is what
    // redis.CASNative is; its comparison is CompareAndSwapValue.
}

current, found, err := reader.GetVersioned(ctx, "account/42")

swapped, next, err := swapper.CompareAndSwap(ctx, "account/42",
    current.Version, []byte("500"), iqkvs.WriteOptions{})
```

`OpenCAS` returns a `redis.CASStore`, and what it implements beyond that depends
on the strategy and on whether versioning was asked for. A mode that keeps no
version has no version methods at all rather than methods that always fail, so
the assertion answering false is the honest report that this store cannot do it.

`WithVersioning` takes no argument. It is a request for the version token rather
than a setting with an off position, and a store built without it is not a
`VersionedReader`.

`CompareAndSwap` answers false and no error when somebody else got there first,
because losing a swap is the ordinary outcome of one rather than a failure. The
version it returns is the one the key now carries, so a caller looping over a
value need not read it back.

### Which servers accept which

This is a list rather than a guess, because the criterion's word "everywhere"
had to be turned into one. The integration table drives every candidate
against the four standalone servers the stack pins, and the following is what
opening each of them against each of those servers returns today:

| Strategy | Opens against | Refused by |
| --- | --- | --- |
| `CASEnvelope` | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing |
| `CASSidecar` | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing |
| `CASFunction` | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1, once an operator has loaded the library | any server where nobody has loaded it |
| `CASTransaction` | Redis 7.4, Redis 8.2, Valkey 8.1, Valkey 9.1 | nothing |
| `CASNative` | Valkey 8.1, Valkey 9.1 | Redis 7.4 and Redis 8.2 |

The two refusals are the probe reading the server rather than this repository
reading a release note, and each names what the server would have to have:

```text
redis: the native mode needs a server whose SET has the IFEQ modifier, and this
server's own command documentation does not name it

redis: the function mode needs the library loaded on the server, and the probe
did not find it; an operator loads it with FUNCTION LOAD from
redis.FunctionLibrary, because loading it from a constructor would be
provisioning
```

Loading the library is an operator's step and not this driver's, because a
constructor that wrote to a caller's server while answering a request for a
connection would be provisioning it. `redis.FunctionLibrary()` returns the text
to load.

The library changes with the programs in it, so a server carrying the library of
an earlier release is refused as well, and the refusal names the step: load the
new text with `FUNCTION LOAD REPLACE`. Do that before upgrading the stores. The
library and its functions keep their names, so a store that has not been upgraded
goes on calling them.

Five different answers are possible and the refusals say which, because the
advice that fixes one fixes nothing about another: the server has it; the server
answered and does not have it; the server has an earlier release's library,
which only the function mode can be told; the server refused the diagnostic, which is what an access control list that does not grant
the command looks like and which no amount of probing will fix; and nobody
asked, which is a store opened with the probe off and is answered by
`redis.WithProbe(true)`.

None of this has been run against the three-node cluster. The candidates that
keep a key beside the value have their own rule about what may travel together,
so pointing the table at a cluster is a piece of work rather than another row,
and `driver/redis/MAPPING.md` records it as owed.

### What a versioned store gives up

A version is not free, and what it costs is in the descriptor rather than
discovered at run time.

**Every versioned mode drops the counter.** A counter is a value like any other
and a version has to move with every change to one. Under the envelope that
cannot be done at all: `INCRBY` against an enveloped value is a type error, and a
number added up inside a program is Lua's arithmetic rather than the server's,
which stops being exact beyond the range a double represents, so a counter
carried that way would be wrong for large values rather than unavailable for all
of them. Under the other versioned modes it could be done and it is not, so that
a caller comparing the five candidates reads one answer about the counter
instead of four. A caller who needs a counter opens a store with no versioning,
where `Increment` is the server's own `INCRBY`.

**The modes that keep a key beside the value drop the count and the size.**
`DBSIZE` counts every key in the database, including the version keys, so a count
taken through such a store would be the caller's data plus this driver's
bookkeeping. That is wrong rather than approximate, so `Len` and `Bytes` are
absent from the store and unadvertised in the descriptor. Their published key
limit is smaller as well, because the version key has to fit on the server too.

**The native mode gives up the version and keeps everything else.** It has the
value comparison, the counter and the count, and no version token at all.

### What a version counts from

A version moves on by one with each write this store makes, and the first
version of a key is not one. If it were, a key that was deleted or expired and
then created again would hand out the versions it had before, and a caller
holding one of those would swap against a value they had never read. The
scripted modes start a new key from the server's clock, and the transaction mode
starts it from a random number. Compare versions for equality, and read nothing
into where they begin.

Values stored by an earlier release keep their versions and can be swapped as
before, and the two releases can share a keyspace until 2032. A key that an
earlier release creates still starts at one, so the repeat is closed for a
keyspace once every store writing to it is upgraded. The scripts and the library
run `TIME`, which a user whose access control list names commands one at a time
has to be granted.

### The value envelope, and the value that looks like one

`CASEnvelope` stores `iq1|<ver>|payload`, so the version travels with the value
and no second key exists. A value this store wrote is therefore not a value a
plain `GET` reads. Written through the envelope store, the bytes `payload` come
back from a plain store as `iq1|<ver>|payload`, whole, with no version. Nothing is
corrupted and nothing is reinterpreted: it is opaque, and a caller reaches that
keyspace through `OpenCAS`.

The other direction is reinterpretation, and it is the one to know about. A
plain store of either Redis driver stores the caller's own bytes with nothing
added and nothing escaped. So a caller who writes bytes that begin with `iq1|`,
a positive decimal with no leading zero, and a bar has written what an envelope
is, byte for byte, and the envelope store cannot tell it from one of its own:

```text
a plain store wrote  "iq1|41|mine"
the envelope store reads it as  value "mine"  at version 41
a compare-and-swap at version 41 succeeds, and the key moves to version 42
```

A caller handed part of their own value back has not found a defect in the
decoder. The guards that make an envelope recognisable, a tag and a positive
canonical decimal, are exactly what make a lookalike indistinguishable from one,
and no rule over the stored bytes can separate them. A plain value of any other
shape is reported as foreign, at no version, and matches no comparison, because
this driver cannot say what state a value it did not write is in.

The rule that follows is a rule rather than a warning. **A key reached by the
envelope compare-and-swap store belongs to that store, and a plain store of
either Redis driver must not write arbitrary caller bytes into it.** Whether the
envelope should carry something a caller's value cannot accidentally be is an
open question recorded against criterion 34, and
`TestAPlainValueShapedLikeAnEnvelopeIsReadAsOne` holds this driver to the
behaviour above, so a change to the envelope changes that test and whoever
changes it has to restate this section.

### The version key, and the keys it reserves

The other three versioned modes reserve a key space instead. A version key is a
hash tag, a marker containing NUL bytes, and the caller's key, so the version
of `session/42` is stored under `{session/42}` followed by that marker and the
key again.

Three things follow, and each of them is a refusal or an omission a caller can
see. An enumeration through the store never yields a version key, because a
caller asking for every key in their scope means their keys rather than this
driver's bookkeeping; a plain store enumerating the same database does see them,
because they are keys of that database like any other. A caller who hands the
store a key of the reserved shape is refused by name and before anything is
sent, because a value stored under it would be overwritten by the bookkeeping
and yielded by no enumeration. And on a cluster, a key whose own braces do not
form a hash tag is refused by name too, because the version key built around it
would land on another node and the program that reads both would not reach it:

```text
redis: this key has no hash tag and its own braces do not form one, so the
version key that goes beside it would be on another node of the cluster; give
the key a {tag}, or choose the envelope mode, which keeps the version in the
value
```

A key that carries no braces at all is fine on a cluster, because it hashes
whole and its version key is tagged with the whole of it. The envelope mode
reserves nothing and has no such rule, which is the trade it offers against
changing what is stored.

## The cluster

`Config.Cluster`, or the `redis-cluster` scheme, addresses the servers as a
cluster and discovers the rest from the addresses given. A cluster has only
database zero and the configuration refuses any other, and `ReadFromReplicas`
needs a cluster, because outside one this driver has no way to learn where the
replicas are.

Four things change, and all four are the cluster's rules rather than this
driver's preferences.

A batch is grouped by slot and put back in the caller's order, so `GetMany`
answers position by position however the keys are spread. An indivisible batch
holds within one hash slot and is refused across two, by name, because a cluster
commits a command within one slot and two batches that are each indivisible are
not one batch that is:

```text
redis: the keys of an indivisible batch are not in one hash slot; a cluster
commits a command within one slot, so give the keys a common {tag} or use the
batch that is not indivisible
```

The fix a caller makes is a common `{tag}`, and the alternative is `SetMany`,
which has no such rule because it promises nothing about indivisibility. An
enumeration and a prefix removal reach every primary rather than the first seed,
and `Len` sums `DBSIZE` over the primaries rather than over every connection,
because a replica would answer about its primary's keyspace and each key would
be counted once per copy. A subscription is one subscription per primary, whose
events arrive interleaved, because a node publishes only the events for the keys
it holds.

What a cluster is not yet decided on is in the mapping document rather than
assumed away: nothing here has moved a slot under a running enumeration, which
is the case that would decide the duplicate and the miss the scan descriptor
claims, because `CLUSTER SETSLOT` reconfigures a deployment the test process
shares.

## Watching for changes

`OpenWatching` returns a store whose `Watch` reports what happens to keys as it
happens. It is Redis keyspace notifications carried over publish and subscribe,
it is best-effort, and the descriptor says so in `iqkvs.WatchDescriptor.Tier`
rather than leaving a caller to find out.

**This is not the watch `driver/etcd` has, and the two must not be treated as
one.** An etcd subscription carries a revision on every change, lets a
subscriber resume from one it has seen, and is told when the history it asked
for has been compacted. This one carries no revision, resumes from nothing and
has no history to compact, because publish and subscribe sends each message once
to whoever is listening at that moment and keeps nothing. A caller who branches
on the word "watch" rather than on the tier has treated a hint that something
changed as a record of what did.

Three consequences follow and a caller has to plan for all three:

- Nothing is delivered while the subscription is down, and a subscription that
  is re-established delivers an `iqkvs.EventResyncRequired` rather than the
  changes it missed, because the server kept none of them.
- A subscriber that falls behind this driver's own bounded ring loses its oldest
  events and is told how many in one `iqkvs.EventLagged`. That is the only loss
  a caller is told about: a loss at the server, which is what a subscriber whose
  output buffer overflows gets, arrives as nothing at all.
- A notification carries no value, so `WatchOptions.WithValues` costs a `GET`
  this driver sends after the event arrived, which can read a value written
  after the change the event described.

```go
store, err := redis.OpenWatching(ctx, redis.Config{Addrs: []string{"cache:6379"}})
if err != nil {
	log.Fatal(err)
}
defer store.Close()

for event, err := range store.Watch(ctx, iqkvs.WatchOptions{Prefix: "session/", WithValues: true}) {
	if err != nil {
		log.Fatal(err)
	}
	switch event.Type {
	case iqkvs.EventLagged:
		// The feed cannot replay what was lost, so the keys that matter are
		// read again rather than waited for.
		log.Printf("%d changes were lost before they reached this program", event.Dropped)
	case iqkvs.EventResyncRequired:
		log.Print("the subscription was re-established, so this program's picture is stale")
	default:
		log.Printf("%s changed: %v", event.Key, event.Type)
	}
}
```

The capability is advertised only where the probe confirmed it, which is why
this is a constructor of its own. Keyspace notifications need
`notify-keyspace-events`, which is off by default, so a store that has a `Watch`
is one whose server was publishing when it opened, and a server that was not
publishing is an error at construction naming the setting and the value to set
it to. There are four refusals, because there are four different things to do
about it: the server named too little, which the setting fixes; the server
refused `CONFIG GET`, which a grant fixes; the diagnostic failed for some other
reason, which `Store.ProbeReport` says more about; and nobody asked, which
`redis.WithProbe(true)` answers. `NewWatching` has a fifth: the server would not
say which logical database the borrowed client is on, which a grant of
`CLIENT INFO` fixes.

Which event classes the server publishes decides what can arrive, and a store
opened against a server missing one says so in its descriptor's notes rather
than in a field: without the generic class a removal publishes nothing, without
the string class a write publishes nothing, and without `x` and `e` an expiry
and an eviction happen in silence. A change to a key's expiry is deliberately
not delivered at all, because Redis publishes `expire` and `persist` and the
portable model has no event for either; delivering one as a write would tell a
caller the value changed when it did not.

RESP3 client tracking is the other way a Redis client can be told that a key
changed, and it cannot serve this interface: it reports an invalidation rather
than an event, so there is no type to deliver, and it says nothing about a key
this client has never read, so a prefix subscription over keys this process has
not touched would report nothing at all. It is in use here for what it can do,
which is the client-side cache behind `WithClientSideCache`.

## What the descriptor publishes, and what it leaves unknown

Four fields of the descriptor are the server's configuration rather than this
driver's code, and the probe reads all four inside the one bounded check the
constructor is allowed. The persistence settings decide durability and whether
the store is persistent at all; `maxmemory-policy` decides whether values
disappear on their own; `notify-keyspace-events` decides whether a watch is
possible; and `proto-max-bulk-len` decides the largest value the server will
accept. Every diagnostic is read-only, and two more are issued only for the
compare-and-swap mode that needs them.

A deployment whose access control list denies `CONFIG` is the case that shows
why this matters, and the stack runs one so that the behaviour is driven rather
than described. Against it the store opens and works, the four `CONFIG GET`
diagnostics are recorded as refused, `Durability` and the persistent capability
are unknown, the published limits are this driver's documented defaults because
nothing read one, and `Limits.ConfigDependent` is set. A strict
`iqkvs.Require` then refuses the store and names the reason:

```text
iqkvs: store redis/rueidis, one server [cache linearizable unknown] does not
meet requirements:
  - the store's limits depend on unverified backend configuration
```

That is a correctly locked-down deployment rather than a failure. The store
works; what it may not do is claim what it could not read. `Store.ProbeReport`
says which commands were answered and which were refused, and `Store.Reprobe`
asks the server again without changing the descriptor, which is how an operator
finds out that a setting has changed underneath a running store.

`WithClientSideCache` changes two of those answers. `Get` and `Append` are then
served from this process when the client library holds the value, which needs a
server that speaks RESP3 and permits `CLIENT TRACKING`. The client library
refuses to build a client that cannot cache, so `Open` fails against a server
that will not track rather than quietly running without the cache a caller asked
for and believes they have. Consistency is then reported as eventual, because
between a write somewhere else and the server's invalidation arriving here a
read observes the old value, and a caller who cannot have that states
`MinConsistency` and is refused. `GetMany` is not cached, so a batch read can be
fresher than a single-key read of the same key.

## When the server refuses

A reply the server sends in place of running a command is never ambiguous: the
server decided, and a write it refused did not happen. What a caller does next
depends on whether the refusal clears, and the classification says which.

| The server answers | Kind | Retry class |
| --- | --- | --- |
| `LOADING`, while it reads its dataset from disk | unavailable | backoff |
| `BUSY`, while a script, function or module command runs past the busy threshold | unavailable | backoff |
| `MISCONF`, while it cannot persist and is configured to refuse writes until it can | unavailable | backoff |
| `NOREPLICAS`, while fewer replicas are current than `min-replicas-to-write` asks for | unavailable | backoff |
| `READONLY` or `MASTERDOWN`, from a replica | unavailable | backoff |
| `CLUSTERDOWN` or `TRYAGAIN`, from a cluster | unavailable | backoff |
| `ERR max number of clients reached`, from a server at its connection limit | unavailable | backoff |
| `MOVED` or `ASK`, for a slot this connection does not own | unavailable | immediate |
| `OOM`, at its memory limit with a policy that refuses writes | capacity | backoff |
| `NOAUTH`, `WRONGPASS` or `NOPERM` | invalid | never |
| `WRONGTYPE`, for a key holding another Redis type | corrupt | never |
| anything else, `BUSYKEY` and `BUSYGROUP` included | invalid | never |

Each refusal that clears is checked by the server before it runs the command,
so `iqkvs.IsRetryable` reports true for it, `middleware/retry` tries again after
a pause, `middleware/breaker` counts it, `middleware/failover` tries the other
backend, and a write-back `middleware/tiered` keeps the write waiting for the
next flush. A transaction the server discarded ran none of its commands. Where
it would not queue one of them, the transaction is classified as that refusal,
whatever it is, so an indivisible batch refused for the memory limit is full
and one refused for its credentials is invalid, as a single write would be;
where it refused `EXEC` itself for a refusal that clears, as that refusal; and
otherwise as a conflict to be retried at once. `driver/goredis` classifies every
one of these replies, and every discarded transaction, the same way, which a
test in `dev/drivers/redis` holds both drivers to.

## Transport security and credentials

Verification is on by default and the one opt-out is named `InsecureSkipVerify`,
which is a field of Go source that nothing in a connection string can reach.
`rediss`, `rediss-sentinel` and `rediss-cluster` turn transport security on for
every connection the store makes; the certificate authority, the server name and
a client certificate are `Config.TLS` fields.

A username and password are redacted wherever the configuration is rendered,
under every printing route rather than one: `String`, `GoString`, `Format`,
`LogValue` and `MarshalJSON` all produce the same redacted text, because a
program that dumps its whole configuration as JSON at startup reaches none of
the others.

No error this driver returns carries the password either, and the reason it
needed saying is the handshake. The client library authenticates with `HELLO`
and falls back to `AUTH`, so the password is an argument of the one exchange
that runs before anything else, and a server that answers a command it does not
have by quoting the arguments sends it straight back. Every error this driver
builds from the client library's therefore has the configuration's credentials
taken out of its text first, in the constructor, in the wrapping every operation
shares, in the ping and in the probe's report, and a run of the credential is
looked for as well as the whole of it, because a server truncates what it
quotes.

## The escape hatch

`Store.Client` and `Store.Unwrap` both return the rueidis client this store
issues its commands through, which is how a caller reaches what this driver
deliberately does not map: Redis data types other than strings, scripting,
streams, and any command added after this was written. A caller who closes it
has closed the store's connection. A write made through it does not go through a
compare-and-swap strategy, so in a mode that keeps a version the version is not
maintained for it, and a key the sidecar modes reserve can be written through it
by a caller who insists, which nothing here can refuse.

Four methods on `Store` are this driver's own rather than the portable model's.
`FlushDB` empties the database in one command and is the only thing here that
removes a key nobody named. `OpenConnections` reports how many connections this
store's client holds, counted at the dial function the driver gave the client
library, which no portable surface can answer. `ProbeReport` and `Reprobe` are
described above.

## What is not supported, and where the evidence is

`driver/redis/MAPPING.md` beside the driver is the row-by-row statement of what
each portable operation maps to, what support level it carries and which
descriptor field says so, and a gate holds every row of it to a running store in
both directions, so a row that drifts from the code fails a test rather than
misleading a reader. The refusals are there too, each with its reason: no
transaction, because Redis has `MULTI` and `EXEC` and they have neither rollback
nor the isolation this library's `Txn` declares; no snapshot and no image; no
ordered or consistent enumeration, because `SCAN` walks a hash table in an order
that has nothing to do with the keys; no exact count and no size; no previous
value on a notification, because Redis keeps none anywhere a subscriber could
read one; and no `Flush`, because the only command in that direction counts
replicas rather than disks.

The driver report for this driver is generated by its own test suite into
`driver/redis/testdata/driver-report.txt`, item by item, with the items nobody
mechanised printed as unchecked rather than as passed. Reading it is how anybody
finds out what this driver has been shown to do, as against what it has been
written to do.

## Measuring overhead

The paired raw-client and adapter cells are in `dev/bench/drivers/redis`.
No completed run or comparative performance result is retained here.
