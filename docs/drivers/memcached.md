# The memcached driver

`driver/memcached` adapts memcached to the portable store this library defines.
It is a module of its own, so a program that never opens a memcached store never
acquires a memcached client library:

```go
import "github.com/iqhive/iqkvs/driver/memcached"
```

Among the remote backends here it is the one whose semantics are **weaker** than
the portable model rather than stronger, and most of this page is about that.
memcached writes nothing to a disk, discards the least recently used item
whenever it
wants the memory, has no enumeration, no change feed and no transaction, and
shares every server with whatever else is using it. A driver over it is worth
having because it publishes all of that in a descriptor a program can act on,
rather than leaving it to be discovered one incident at a time.

It is also the one driver with four wire implementations behind one seam, chosen
by `Config.Protocol`, and they do not all publish the same capabilities. That is
the first thing to decide, so it comes first.

## Choosing a protocol

| `Config.Protocol` | What it is | Why you would ask for it |
| --- | --- | --- |
| `meta` | the meta text protocol, written here | it is what a caller who names none gets, and it is the only one that can read a remaining expiry with its own commands or answer an existence question without fetching the value |
| `adapter` | `github.com/bradfitz/gomemcache`, the maintained client | a deployment that already owns that client, and the only variant `New` can borrow |
| `text` | the classic text protocol, written here | a deployment behind a proxy that speaks nothing else |
| `binary` | the binary protocol, written here | a deployment that still speaks it; it is deprecated upstream and ships marked legacy |

The capability set follows the protocol, which is why this is a configuration
field rather than an implementation detail:

| Capability | `adapter` | `text` | `binary` | `meta` |
| --- | --- | --- | --- | --- |
| `version`, which is `GetVersioned`, `CompareAndSwap` and `CompareAndDelete` | no | no | yes | yes |
| `exists`, which is `Exists` without fetching the value | no | no | no | yes |
| everything else the store claims | yes | yes | yes | yes |

Two columns are short and each for its own reason. The portable version
capability needs both halves of a compare-and-swap, a write conditioned on a
token and a delete conditioned on one, and neither the classic text protocol nor
the maintained client has the second; half a mechanism is not something a caller
can build on. An existence check is the meta protocol's alone, because section
16 forbids answering it with a read whose value is thrown away, and no other
protocol here has a command that answers it.

A capability a variant does not advertise is a **method its store does not
have**, not a method that returns an error, so a caller asks with a type
assertion and gets a compile-time shape rather than a runtime surprise:

```go
store, err := memcached.Open(ctx, memcached.Config{Addrs: []string{"cache:11211"}})
if err != nil {
	log.Fatal(err)
}
defer store.Close()

if exister, ok := iqkvs.Store(store).(iqkvs.Exister); ok {
    present, err := exister.Exists(ctx, "session/42")
    if err == nil && present {
        log.Print("the session is there")
    }
}
```

`iqkvs.FeaturesOf` is the composable way to ask the same question.

### Which one to choose

Name none and you get the meta protocol. It is the one memcached recommends for
new clients, it is the one that can answer the most questions, and the
design names it as the expected long-term default with the text adapter
kept as a compatibility fallback.

That default is **provisional**, and the honest statement of why is in the memcached protocol choice.
The selection criterion is "fastest conformant on memcached 1.6.x"; the suite
that would rank the four has run only on a machine whose own calibration says it
cannot decide a difference of the size the criterion names, so the ranking is
unmeasured, and some of the criterion's terms have no cell at all. The choice
therefore rests where the design put it and on the capability argument,
which is that a default claiming less than the driver can do would be the wrong
default whatever the timings said. Nothing on this page ranks the four, and
nothing here should be read as saying the question is closed.

The adapter over the maintained client is the compatibility fallback that
sentence names. Choose it when the client is already in the program, or when a
caller wants to lend one. Its methods take no context, so a cancellation is
honoured by refusing a call before it starts rather than by interrupting one in
flight, and `Config.Timeout` is what bounds a call instead. It also cannot issue
a `stats` command, so a store on it opens one small classic connection of this
driver's own beside it.

Choose the classic text protocol when something between the program and the
server speaks only that.

### The binary variant, and what "deprecated" rests on

It is deprecated, and that is a fact somebody checked rather than a figure
anybody measured. memcached's own protocol documentation says there is "a
deprecated 'binary' which no longer receives updates", and the 1.6.0 release
notes say the binary protocol "is now officially deprecated", promising fixes
rather than removal. The legacy label reflects that upstream policy.
MAPPING.md links to the protocol documentation and release notes.

Whether a server still answers the binary protocol depends on that server
build. Verify support with the conformance suite against the intended
deployment; upstream deprecation alone does not establish availability.

## The version window

This driver targets **memcached 1.6 and later**, and the
floor binds all four variants rather than only the meta one.

The reason is an asymmetry in the protocol. Every memcached storage command
carries an expiry that replaces whatever the item had, so a write that means
"change the value and leave the expiry alone" has to read the expiry first, and
`mg` is the only command that returns one. `iqkvs.WriteOptions.PreserveTTL` and
`iqkvs.ExpirationReader.Expiration` are the two operations that need that read,
every variant offers both, and so every variant issues a meta get: the meta and
text clients on their own connections, the binary client and the adapter on the
small classic connection this driver opens beside theirs.

An older server is refused for the meta protocol and described rather than
refused for the other three. `Open` fails with an error naming the protocol when
the probe finds the meta commands missing, because a silent fall-back would hand
a program a store with fewer capabilities than its code was written against, and
it would find out at its first call rather than at construction. The three
classic variants open, because the classic protocol is every memcached's, and
such a store publishes the TTL, conditional and counter families as **unknown**
with `Limits.ConfigDependent` set, carries a note naming the calls that fail, and
is refused by a strict `iqkvs.Require`. Those calls answer with
`iqkvs.ErrUnsupported`, which is the branch a caller writes for an operation a
backend cannot perform.

The counter is in that list because part of it is an expiry read rather than
arithmetic. Creating a counter and adding to one are single commands that carry
their own expiry or leave the item's alone, and both work against such a server.
A decrement, and an increment of a value the server will not add to, are a read
and a write back, and the write back has to carry the expiry it must not change.
Those fail rather than rewriting the item with no expiry at all, which would turn
a counter the caller gave an hour into one that never goes away.

That whole paragraph is decided against an in-process server: the integration
stack pins no memcached old enough to lack the meta commands, and MAPPING.md
records the row as owed rather than passing.

## Opening a store

`Open` builds the connections and owns them, so `Close` closes them:

```go
store, err := memcached.Open(ctx, memcached.Config{
    Addrs:    []string{"cache-0:11211", "cache-1:11211"},
    Protocol: memcached.ProtocolMeta,
    Timeout:  250 * time.Millisecond,
})
```

`Config.Timeout` bounds one request and its reply and is the deadline a call
whose context carries none is given. memcached is a cache, so a request that has
not been answered by then is usually one the caller would rather fail than wait
for.

`New` borrows a `*memcache.Client` the caller already has, and `Close` then
releases only the one connection this driver opened for itself, because the
client belongs to whoever built it. Only the adapter can be borrowed, since it is
the only variant with a client somebody else's code could have built, and a
`Config` naming another protocol is refused rather than quietly resolved.

Two fields behave differently over a borrowed client, and both are about what
this driver cannot see inside it. `Config.Addrs` is still required, which is the
one place this constructor pair differs from the other remote drivers here: the
maintained client does not disclose the servers it holds, so the addresses are
the only way `Len`, `Bytes`, the probe and the expiry read can reach a server,
and an item the client placed on a server nobody named is invisible to all four.
The store's own notes say so rather than leaving it to be found, and its
consistency is published as `Sequential` whatever the address list says, because
a store that cannot count its servers cannot promise that there is one. The
other is `Config.TLS`, which `New` refuses outright: a lent client dials for
itself and discloses nothing about how,
so a store built here would have secured its own small connection and left the
caller's own traffic travelling over whatever they built, which is an operator
believing in a transport they do not have. A secured store is built with `Open`.

A connection string is the other way in, once `Register` has added the schemes to
a registry:

```go
import (
    "context"

    "github.com/iqhive/iqkvs"
    "github.com/iqhive/iqkvs/driver/memcached"
    "github.com/iqhive/iqkvs/dsn"
)

func open(ctx context.Context) (iqkvs.Store, error) {
    registry := dsn.NewRegistry()
    if err := memcached.Register(registry); err != nil {
        return nil, err
    }
    return registry.Open(ctx, "memcacheds://cache.example:11211?protocol=meta&requesttimeout=250ms")
}
```

There is no path, because memcached has no database to select. The grammar is
generated from `Config`, every parameter is a field, and an unknown parameter is
refused by name rather than ignored: `protcol` comes back as `unknown parameter
"protcol"; did you mean "protocol"?`. The request timeout is spelled
`requesttimeout` rather than `timeout` because the registry owns that name and
means something else by it.

## Retention is eviction, and what follows from it

`Retention` is `MayEvict` and `Durability` is `Volatile`, and neither is a
setting anybody can change. The server discards the least recently used item when
it wants the memory, and a restart loses everything, which is the design rather
than a failure mode. A value can therefore disappear with nobody having deleted
it, and this store must never be the only copy of anything.

State that as a requirement rather than trusting it to be remembered, and the
check happens at startup:

```go
store, err := memcached.Open(ctx, memcached.Config{Addrs: []string{"cache:11211"}})
if err != nil {
	log.Fatal(err)
}
defer store.Close()

err = iqkvs.Require(store, iqkvs.Requirements{NoEviction: true})
// "the store may evict entries"
```

The same call is how a program finds out that this backend has no enumeration:
`iqkvs.Requirements{Capabilities: iqkvs.CapScan}` reports that scan is not
supported.

What is absent is absent as a method rather than as an error, so
`store.(iqkvs.Scanner)`, `store.(iqkvs.Watcher)`, `store.(iqkvs.Transactor)`,
`store.(iqkvs.Imager)`, `store.(iqkvs.Flusher)`, `store.(iqkvs.Swapper)`,
`store.(iqkvs.AtomicBatcher)`, `store.(iqkvs.Clearer)` and
`store.(iqkvs.PrefixDeleter)` all fail. There is no enumeration because
`stats cachedump` is a debugging command limited to one slab class and a fixed
number of keys, which has been removed and reinstated more than once; building a
scan on it would be building on something the server does not promise. There is
no watch because memcached tells nobody when a key changes, and polling is not a
watch. There is no transaction and nothing to roll back to. There is no `Flush`
because flushing means waiting until a write has reached the declared durability,
and this store's durability is volatile, so there is nothing for a write to
reach.

There is no `Clear`, and that one is this driver's decision rather than a gap in
the backend. The portable `Clear` removes what a store is responsible for, and
this store's scope is servers it shares with every other program using them, so
the only clear it could perform would remove keys it never wrote.
`Store.FlushAll` is that command under the name of the command it issues, and
`Config.AllowFlush` has to permit it; without that field the call is refused and
the refusal names the field.

`Len` and `Bytes` are the servers' own numbers for the same reason. memcached has
no scope smaller than a server, so they count every key every program sharing the
servers has written, and they include items whose expiry has passed and which the
server has not yet reclaimed. They are estimates, which is what the absence of the
exact-count capabilities says.

A batch is several commands: a read of several keys is one command per server
where the protocol allows it, and a write is one command per item. None of it is
indivisible, so a batch write that fails part way through has applied the part
that succeeded, which is why the batch support level is `emulated-weak` and why
there is no atomic batch to ask for.

## A server with no memory

A server with no memory for a write refuses it before storing anything, and says
so in each protocol's own words: `SERVER_ERROR out of memory storing object`
over the text and meta protocols, and the out-of-memory status over the binary
one. The error is `iqkvs.KindCapacity`, not ambiguous, and to be retried after a
pause, so `iqkvs.IsRetryable` reports true, `middleware/retry` tries the write
again, and a write-back `middleware/tiered` keeps it waiting rather than dropping
it. A server started with `-M` refuses while it is full and takes the same write
once items have been deleted or have expired, and any server refuses for a
moment when its eviction cannot free a slot.

A value too large for the server is refused before it is stored as well, and is
classified as internal and never to be retried, because waiting does not make it
smaller. The two can look alike over the binary protocol: a server has answered
a value just over what it holds, inside the item size limit this driver
publishes, with the out-of-memory status, and that refusal is retried like any
other although only a smaller value or a server with more memory clears it. The
text and meta protocols name the same value as too large. Through the adapter,
the maintained client reports the server's reply as a line it did not expect,
which is classified as unknown.

## Keys are bounded, and refused here rather than at the server

A memcached key is at most 250 bytes and carries no whitespace and no control
bytes, and an empty key cannot be expressed at all, because a command's tokens
are separated by spaces and an empty key would be a command with a token
missing.

This driver checks all of that before anything is sent, and the reason is
stronger than saving a round trip. A space or a newline inside a key would be
read by the server as the separator it is, so a command built from such a key is
a different command from the one this driver meant to issue. Refusing it here is
what closes that, and a store pointed at an address nothing is listening on still
refuses the key rather than failing to dial, which is how a reader can tell where
the rule lives. The refusal says which rule fired:

```text
iqkvs: memcached: set: invalid: memcached: the key carries whitespace, which separates the tokens of a command
iqkvs: memcached: set: invalid: memcached: the key carries a control byte
iqkvs: memcached: set: invalid: iqkvs: key too large: iqkvs: invalid argument
```

A caller whose keys are not legal memcached keys sets `Config.KeyEncoding`.
`base64url` accepts arbitrary bytes and is reversible, and the published key
limit falls to 187 bytes with it, because base64 makes a key longer. `sha256`
turns any key into the same sixty-four characters and cannot be undone, which
costs this store nothing it could otherwise have done, since nothing here
enumerates. Either encoding is what lets the store claim the binary-key
capability, at `emulated-strong`, because the server accepts no such key and it
is this driver that makes one work.

**Neither encoding raises the length limit, and `sha256` in particular does
not.** The hash would make any key fit the wire, and the limit published with it
is still the protocol's 250 bytes, because a caller handing this store a
gigabyte-long key is better refused than hashed: a limit that disappears when an
encoding is switched on is one nothing in a program is holding to. So a key too
long is refused under every encoding, and what an encoding changes is which
bytes a key may contain rather than how many.

The limit the descriptor publishes is the length of **the caller's** key rather
than the encoded one, because a caller cannot act on a limit expressed in a form
they never see.

## Expiry, including the thirty-day boundary

An expiry is a whole number of seconds and is always rounded up, never down: a
key that disappears before the caller asked is data loss, and one that lingers a
fraction of a second is untidiness. A request for a second and a half comes back
as two seconds, and `TTL.Resolution` in the descriptor says so. Zero is
`iqkvs.ErrInvalidTTL` on `SetTTL` and on `Touch` rather than meaning "no expiry",
because those calls are spelled differently from an ordinary write precisely
because they carry an intention.

**An expiry beyond thirty days becomes an absolute time**, and a caller should
know it because the conversion is the difference between a key that lives and a
key that vanishes. The protocol reads any exptime above 2592000 as a Unix
timestamp rather than as a number of seconds from now, so a duration passed
through unconverted would set an expiry in January 1970, which is to say
immediately, and nothing in the reply would indicate that anything had gone
wrong. This driver converts, and the read back at a month, a month and a second,
and a year is checked against the pinned container on all four protocols.

Two more rules follow from memcached rather than from this library. A plain `Set`
clears an expiry, because every storage command carries one; a write that means
to keep the existing expiry is `Replace` with `iqkvs.WriteOptions.PreserveTTL`,
which costs a read of the item's own expiry and a write conditioned on the token
that came back with it, and that composition is why the conditional family is
reported as `emulated-strong` rather than as native. And `Increment`'s expiry
applies only when the call creates the key, so a second increment carrying a
different duration leaves the first one's expiry alone.

Because memcached's arithmetic is unsigned, a negative increment and a value the
server will not add to are a bounded compare-and-swap loop rather than one
command, and an overflow is detected, compensated and reported as
`iqkvs.ErrOverflow` with the stored value put back. The compensation is not
atomic, and it cannot be made atomic against a backend whose arithmetic cannot be
conditioned on a range, so another client reading between the two commands sees
the overflowed value. That is why the counter is `emulated-strong` and not
native.

## What the descriptor publishes, and what it leaves unknown

Two things in the descriptor belong to the server rather than to this driver, and
the probe at `Open` reads both inside the one bounded check a constructor is
allowed. The first is the item size limit an operator sets with `-I`, which
decides the largest value this store accepts and validates against, and therefore
the largest reply its parsers will read. The second is whether the server has the
meta commands, which decides whether the protocol a caller asked for exists on it.
`Store.ProbeReport` says what answered:

```text
{Ran:true Answered:[stats settings mg] Denied:[] Errors:[] Fields:map[127.0.0.1:21211 item_size_max:2097152 meta:available]}
```

A store that did not probe publishes the item size limit as memcached's own
default with `Limits.ConfigDependent` set, and publishes as unknown every
capability that depended on the answer nobody asked for. A bare strict
`iqkvs.Require` then refuses it for the limits alone:

```text
  - the store's limits depend on unverified backend configuration
```

A requirement reports an unknown capability only where the caller named that
capability, because a strict check is about what the caller asked for rather
than an audit of everything the store left open. So the unknown expiry support
appears when the requirement names it:

```text
iqkvs.Require(store, iqkvs.Requirements{Strict: true, Capabilities: iqkvs.CapTTL})

  - ttl support is unknown and strict checking was requested
  - the store's limits depend on unverified backend configuration
```

That is the honest outcome for a store publishing numbers nobody read off a
server, and it is what a caller gets from `WithProbe(false)`, from
`DisableHealthCheck`, and by default over a borrowed client, where the
diagnostics would be commands the client's owner did not ask for.

`Store.Reprobe` asks the servers again and reports what answered. It never
changes the descriptor, because a descriptor is fixed for the store's lifetime
and a program that read a capability at startup must not have it removed
underneath.

## Several servers, and why changing the protocol can empty a cache

memcached servers do not know about each other. There is no cluster here and
nothing to discover: which server holds a key is entirely the client's decision,
so two clients that decide differently see two different caches.

The three clients written here use ketama consistent hashing, which is what
section 32 names. The maintained client does not; it takes a CRC-32 of the key
modulo the number of servers. They therefore do not agree, and the consequence is
blunt: **a deployment with more than one server must not change
`Config.Protocol` between the adapter and any of the three written here and
expect its cache to survive**. It presents as a cache that has lost everything
rather than as an error. `Config.KeyEncoding` does the same thing for the same
reason, on one server as well as on several: an encoding changes the key that
goes on the wire, so turning one on or off puts every key somewhere the last
deployment never wrote. With one server the question does not arise, because
every key is on it whatever decides. A thousand keys written through the adapter
across the stack's two servers and read back through the meta client come back
only where the two rules agree, which is the prediction the test pins.

Consistency follows the same fact. One server is `Linearizable`, because every
operation goes to it and it applies them one at a time. More than one is
`Sequential`, because two operations on two keys held by two servers have no
real-time order anybody can observe. A borrowed client is always `Sequential`
whatever the address list says, since a store that cannot see inside the client
cannot count its servers and so cannot promise that there is one.

## Transport security and credentials

The scheme carries whether the transport is secured, `memcached` or
`memcacheds`, because a parameter that could turn verification off is a parameter
somebody pastes into a deployment to make an error go away. Verification is on in
the zero value, and the one opt-out is named `InsecureSkipVerify` and is a field
of `Config.TLS`, set in Go where a reviewer sees it. Nothing in a query string
can reach it. The handshake itself is untested against a server, because a
secured memcached needs a build with `--enable-ssl` and the stock image is not
one; what is tested is the configuration and the dialler, which is shared with
every other remote driver here.

SASL credentials are accepted, validated and **never sent**, and a configuration
that carries them is refused rather than opened:

```text
Username is set and no variant of this driver authenticates yet, so it would be sent nowhere; see MAPPING.md
```

Carrying the fields and refusing them is deliberate. A connection string that
named a user and was silently ignored is how an operator comes to believe a cache
is authenticated when every request on it is anonymous.

A password is redacted by field rather than by searching the text, so one that
happened to look like a host name is still removed, and the redaction holds on
every route a value reaches a log by: `String`, `%v`, `%#v`, `%q`, any other
verb, `encoding/json` and `log/slog` all print `Password: ***`. `Config.Logger`
receives the lifecycle events only, and never a key, a value or a credential.

## The escape hatch

`Store.Client` and `Store.Unwrap` both return the client this store issues its
commands through. Its type is the protocol's, which is why the declared type is
`any`: the adapter hands back a `*memcache.Client` and the three written here
hand back this package's own. `memcached.AdapterClient` returns it with its type
for the one a caller is likely to want:

<!-- fragment: the type in the comment is the adapter's, from a module this repository does not require -->

```go
if client, ok := memcached.AdapterClient(store); ok {
    _ = client // *memcache.Client
}
```

A caller who closes it has closed this store's connections too.

`Store.Protocol` says which of the four this store is speaking, which is worth
reading back in a program that took the protocol from configuration rather than
writing it down.

Three other methods sit outside the portable interface. `Store.FlushAll` empties
every server, including the keys of every other program sharing them, and is
refused unless `Config.AllowFlush` permits it. `Store.OpenConnections` reports how
many connections this store holds, counted where this driver dials, and
`Store.OperationDials` reports how many it has opened altogether for its callers'
operations, which is the figure that shows a pool opening a socket for the work
rather than for the callers sharing it. A store over a borrowed client answers
minus one there, because that pool is the caller's and a number invented here
would be a number about nothing.

## What is not supported, and where the evidence is

The mapping document beside the driver, `driver/memcached/MAPPING.md`, is the row
by row statement of what each portable operation becomes at the backend, what
support level it carries and which descriptor field says so. It is checked
rather than read: a gate opens a running store and holds its descriptor to every
row, and the table that states a level per protocol has a gate of its own that
opens one store per variant. The refusals are there too, each with its reason:
the atomic batch, the swap, the value compare-and-swap, every form of scan, the
watch, the snapshot, the image, the transaction, the borrowed view, the flush,
persistence, the prefix operations, the exact counts, the empty key and `Clear`.

The driver suite writes local acceptance reports, one per protocol. These
reports distinguish unchecked items from passes. Acceptance also requires the
benchmark evidence requested by the report; protocol conformance alone does
not establish that evidence.

Use the pinned container to exercise conformance for all four protocols. The
skip lists are checked in and compared in both directions so changes require
review. The nine cases per protocol that the ordinary run skips are the ones that
need a clock this suite cannot move against a real server; eight of them run
behind `IQKVS_MEMCACHED_REAL_EXPIRIES`, at the cost of minutes, and the ninth
asks for an hour-long expiry and is decided in process instead.

What is still owed against a real server is named in MAPPING.md rather than left
to be inferred. The largest of those is eviction itself and everything that
follows from `Retention: MayEvict`, which needs a server with a memory limit and
more data than fits; the others are a server old enough to lack the meta
commands, the transport handshake, authentication, and several of the wire
faults. The two faults the integration stack's proxy does decide are the
ambiguous half of section 30: a reset after the request reached the server and
before its answer reached the store is reported as ambiguous and as not safe to
retry on all four variants, and the server's own counters, read either side of
the fault, show that one faulted write cost exactly one storage command and no
retrieval command, so nothing was retried behind the caller. On the adapter that
count is recorded rather than required, because what the maintained client does
with a broken connection is somebody else's code.

## Where the numbers are

