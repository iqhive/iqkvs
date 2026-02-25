---
driver: memcached
tier: 1
backend: memcached, through four protocols, one of them the maintained client
backend_versions: memcached 1.6 and later, one server or several that do not know about each other
maintainer: "@iqhive/iqkvs-maintainers"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/memcached

This is the document section 6 requires of every driver and the driver tier policy repeats:
what each portable operation becomes at the backend, how well the backend does
it, and what this driver refuses. It is checked rather than read. The gate in
`kvtest.CheckMapping` opens a running store and holds the descriptor to every
row: a capability the store advertises and this document does not list fails, a
row whose support level differs from the store's fails, and a refusal of
something the store advertises fails. The `Native` column is the one part of a
row no toolkit can check, because it is about commands and a toolkit knows no
backend, so `mapping_test.go` holds it to the commands the in-process server
actually received. What neither of them checks is the prose under the tables,
which is a reader's job.

## Why this document has a second table

Every other driver in this repository has one wire protocol. This one has four,
they are not interchangeable, and criterion 35 ships all of them
permanently rather than deleting the losers. The capability set follows the
protocol, so a single support level per capability would be a claim about
whichever store the gate happened to open.

The first table below is therefore one variant's, the meta protocol's, which is
what `Config.Protocol` resolves to when a caller names none and what the front
matter's `probed: true` describes. The second table states a level for every
value of `Config.Protocol`, and its gate opens a store per variant and holds
each column to the descriptor that store reports. No column reads as not yet
built: all four ship.

## Portable operations (the meta protocol, which is the default)

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | ms with T, mg with T, mg with T0, mg v f c T, mg t c | native | TTL.Resolution |
| exists | Exists | mg with no value flag, never a read whose value is thrown away | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | pipelined mg v f c q O per key ended by mn; one ms per item; one md per key | emulated-weak | Support[batch] |
| conditional | Create, Replace | ms with ME and ms with MR; PreserveTTL is mg t c and then ms C with the token it returned | emulated-strong | Atomicity |
| counter | Increment | ma D with N and J so that a key that is not there is created in the same command; a negative delta and a value the server will not add to are a bounded compare-and-swap loop over mg and ms C; an overflow is detected in both its shapes and compensated | emulated-strong | CounterEncoding |
| version | GetVersioned, CompareAndSwap, CompareAndDelete | mg c for the token, ms C for the conditional write and md C for the conditional delete | native | Support[version] |
| len | Len | stats, summed over the servers, reading curr_items | native | Support[len] |
| bytes | Bytes | stats, summed over the servers, reading bytes | native | Support[bytes] |
| distributed | the store itself | every other client of the same servers shares this keyspace | native | Consistency |

## A level per `Config.Protocol`

A dash is a capability that variant does not advertise, which is also a method
its store does not have: `Open` returns a type whose method set matches, so a
caller's type assertion fails rather than a method returning an error.

| Capability | adapter | text | binary | meta |
|---|---|---|---|---|
| ttl | native | native | native | native |
| batch | emulated-weak | emulated-weak | emulated-weak | emulated-weak |
| conditional | emulated-strong | emulated-strong | emulated-strong | emulated-strong |
| counter | emulated-strong | emulated-strong | emulated-strong | emulated-strong |
| len | native | native | native | native |
| bytes | native | native | native | native |
| distributed | native | native | native | native |
| version | – | – | native | native |
| exists | – | – | – | native |

Two columns differ from the other two and each for its own reason. `version`
needs both halves of a compare-and-swap, a write conditioned on a token and a
delete conditioned on one. The classic text protocol has `cas` and no
conditional delete at all; the maintained client exposes the token as
`Item.CasID` and a `CompareAndSwap` method and has no conditional delete
either. Half a mechanism is not something a caller can build on, so neither
variant claims it. `exists` is the meta protocol's alone, because section 16
forbids answering the question with a read whose value is thrown away and no
other protocol here has a command that answers it. The section below on the
expiry read says why `Expiration` is not the same case.

## Section 32's meta mapping, transcribed

Portable operations map to the meta protocol as follows. Mode, version and
expiry flags are part of the operation's semantics, so similarly named tokens
cannot be substituted for one another.

| Portable operation | This driver sends | Rationale |
|---|---|---|
| `Get` | `mg <key> v f c` | The flags word is read because a value carries one and this driver's items do not, so a value another client wrote keeps its flags on a read. The remaining time is not asked for on an ordinary read, because nothing portable does anything with it there; `Expiration` is the call that asks. |
| `SetTTL` | `ms <key> <len> T<exptime> F<flags> c` | Two further tokens preserve the portable contract: the flags word every item carries, and the request for the item's new token, because the portable compare-and-swap returns the version a write produced and reading it in a second command would report a version somebody else may already have replaced. |
| `Create` | `ms <key> <len> ME T<exptime> F<flags> c` | The mode letters are `E` add, `A` append, `P` prepend, `R` replace and `S` set (<https://docs.memcached.org/protocols/#meta-set>). Create needs `ME`; `MA` would append to an existing value instead of refusing the overwrite. |
| `Replace` | `ms <key> <len> MR T<exptime> F<flags> c` | The mode or token selects the required conditional operation. |
| `CAS` | `ms <key> <len> T<exptime> F<flags> C<cas> c` | The mode or token selects the required conditional operation. |
| `Delete` | `md <key>`, and `md <key> C<cas>` for the conditional delete | The conditional form requires the observed token. |
| `Increment` | `ma <key> D<delta> N<exptime> J<initial> v`, and the same with `MD` for the decrement half of the emulated counter | The portable counter also needs: the initial value a creating command stores, and the request for the new value to come back rather than a bare acknowledgement. Increment is the default mode and needs no letter; decrement is `MD`. |
| `GetMany→` pipelined `mg`+`mn` | pipelined `mg <key> v f c q O<index>` ended by `mn` | The mode or token selects the required conditional operation. The opaque token carries the key's position in the group, because a quiet `mg` sends nothing for a miss and a reader that matched replies by position would attribute one key's value to another. |
| `GetAndTouch→mg T` | `mg <key> v f c T<exptime>` | The mode or token selects the required conditional operation. |
| `Touch→mg T` | `mg <key> T<exptime>` | As written, with no value flag, because a touch is not a read and transferring the value would make it one. |
| `Expiration→mg t` | `mg <key> t c` | As written, with the token, because the one caller that needs the expiry needs the token that went with it and reading them in two commands would read two states of one item. |

Nothing else in section 32's rules differs: keys are at most two hundred and
fifty bytes with no whitespace and no control characters, validated here and
refused before anything is sent, with the optional key encoder; the expiry
resolution is one second; a duration past the thirty-day boundary is converted
to an absolute Unix time; a value is checked against the item size limit the
probe reads from `-I`; nothing claims scan, watch, transaction or persistence;
`flush_all` is opt-in; and retention is `MayEvict`.

## What this driver refuses, and why

| Capability | Why |
|---|---|
| atomic_batch | memcached has no multi-key write at all, so there is nothing to make indivisible. A batch here is one command per item and the descriptor's atomicity says single-key. |
| swap | nothing returns a previous value and writes a new one in the same command. Composing one from a read and a write would be two round trips and a race, and the descriptor would have to call it weak, which is worse than not offering it. |
| value_cas | there is no comparison against a value anywhere in the protocol. What memcached has is a comparison against a token, which is the version capability two of the four variants claim. |
| scan | there is no enumeration. `stats cachedump` is a debugging command, is limited to one slab class and a fixed number of keys, and has been removed and reinstated more than once; building an enumeration on it would be building on something the server does not promise. |
| ordered_scan | there is no enumeration to order. |
| consistent_scan | there is no enumeration to make consistent. |
| watch | there is no change feed. memcached tells nobody when a key changes, and polling is not a watch. |
| watch_values | there is no watch here to carry a value. |
| watch_prev | there is no watch here, and memcached keeps no previous value. |
| snapshot | there is no point-in-time view of a memcached, and nothing that could produce one without stopping the server. |
| image | there is no way to read the contents out. Moving data between backends is what a caller uses their own keys and SetMany for. |
| txn | there is no transaction, no isolation and nothing to roll back to. |
| view | every value arrives over a socket and is already a copy by the time this driver sees it, so there is nothing to lend that Get does not already give. Append is the allocation-aware read here, and it fills the caller's own buffer. |
| flush | Flush means "block until writes issued before this call have reached the declared durability", and this store's durability is volatile: there is nothing for a write to reach. |
| persistent | nothing is written to a disk. A restart of the server loses every item, which is the design rather than a failure mode. |
| clear | the portable Clear removes what a store is responsible for, and this store's scope is servers it shares with every other program using them, so the only clear it could perform is `flush_all` by another route. `Store.FlushAll` is that command under its own name and `Config.AllowFlush` has to permit it. This is a deviation from the conformance criteria, whose memcached column gives Clear as flush_all opt-in: an opt-in that changed a method set could not exist, because a Go type cannot gain or lose a method from a configuration field, and a Clear that always existed and sometimes refused would be the disagreement between descriptor and method set that the conformance suite exists to report. |
| prefix_delete | removing every key under a prefix means finding them, and there is no enumeration. |
| prefix_len | counting a prefix means enumerating it, and there is no enumeration. |
| exact_len | `stats curr_items` counts items the server has not yet reclaimed after their expiry, and it counts every program's keys rather than this store's. It is a good estimate and it is not exact. |
| exact_bytes | `stats bytes` is the same number in bytes, with the same two reasons for being an estimate. |
| empty_key | the protocol has no way to express an empty key: a command's tokens are separated by spaces, so an empty key would be a command with a token missing rather than a command with an empty one. |

`binary_key` has no row in either table because the store the gate opens does
not claim it. memcached refuses whitespace, control bytes and anything over two
hundred and fifty bytes, so arbitrary keys work only through
`Config.KeyEncoding`, and the descriptor claims the capability, at
`emulated-strong`, only in that configuration.

## The four protocols, and what choosing one costs

`Config.Protocol` selects the wire implementation. The meta protocol is what a
caller who names none gets, and there is no fall-back: a server that does not
have it fails `Open` with an error naming the protocol rather than opening a
store with fewer capabilities than the caller's code was written against. That
rule is this checkpoint's decision rather than the design's, which does
not settle it, and the reason is that a silent fall-back changes a capability
set underneath somebody.

**adapter** is `github.com/bradfitz/gomemcache`, the maintained client, and is
the only variant that adds a requirement to this module. Two things about it
were read off the pinned version rather than taken from the memcached protocol choice, which recorded
the adapter as having no compare-and-swap token, no expiry read and no existence
check. At `v0.0.0-20250403213759-d7e81fcaebc2` the token is an exported field,
`Item.CasID`, and a compare-and-swap write is a method, so the first of those
three is wrong; the other two are right. What the client still cannot express is
a delete conditioned on that token, so the variant claims no version anyway, for
a different reason from the one recorded. It also takes no context: its methods
have no `ctx` parameter, so a caller's cancellation is honoured by refusing a
call before it starts and not by interrupting one in flight, which is bounded
instead by `Config.Timeout`. And it has no way to issue a `stats` command at
all, which is why a store on this variant opens one connection of this driver's
own beside the client's.

**text** is the classic protocol, written here. It is the smallest parser of the
three and the one whose framing is the largest part of the work: a line, a
counted body, and an end-of-stream condition that a reader which stopped at the
first value would get wrong, leaving the rest of a batch on the connection for
whoever took it next.

There is a second way to read that stream wrongly and this parser had it. A
reply line is a slice into the connection's own buffer, reading the body that
follows refills that buffer as soon as the body is longer than what is left in
it, and a key copied out of the line after the body was read is a copy of
whatever the refill put there. A batch then loses every item whose value line
straddled a buffer: the caller is told the key is not there, the server reports
no eviction and no error, and the reply was complete. It was found by reading a
hundred keys at once, it is pinned by
`TestAMultigetKeepsEveryKeyWhenItsReplyOutgrowsOneConnectionBuffer`, and the
rule it leaves behind is that a reply token is copied before the next read and
not after it.

**binary** is deprecated upstream. The protocol documentation describes the
binary protocol as deprecated and receiving no updates
(<https://docs.memcached.org/protocols/>). The 1.6.0 release notes promise
maintenance fixes without new commands or updates
(<https://github.com/memcached/memcached/wiki/ReleaseNotes160>).
The descriptor therefore marks this variant as legacy. Deprecation does not
establish whether a particular server build still supports the protocol.

**meta** is the most code and the most capable. Its flags encode both the
request and the response, its opaque tokens match a pipelined reply to its
request, `mn` ends a batch, and it alone can read a remaining expiry and ask
whether a key exists without fetching it.

## The one place every variant speaks meta

Two things need an expiry read and no memcached storage command can give one:
every one of them carries an exptime that replaces whatever the item had. So
`Replace` with `PreserveTTL`, which asks for the value to change and the expiry
to stay, has to read the expiry first; and `Expiration`, which reports it, is
that read. `mg` is the only command that returns one.

Every variant therefore issues a meta get for both: the meta and text clients on
their own connections, and the binary client and the adapter on a small classic
connection this driver opens for them, which is the same connection the
adapter's `stats` reads go over. That is why the backend version window is
memcached 1.6 and later for all four variants rather than for the meta one
alone, and it is the reason `conditional` is `emulated-strong` everywhere rather
than `native`.

### What a server without the meta commands costs the other three

`Open` refuses a store on the meta protocol against such a server, because every
command it would send is one the server does not have. The other three open,
because the classic text protocol is every memcached's and refusing there would
delete the variant the text column exists for: a deployment behind a proxy that
speaks nothing else.

What those three lose is stated rather than discovered. The probe has already
asked the question, so a descriptor that went on reporting the TTL family at
`native` would publish as verified something the same probe refuted. Against a
server the probe finds has no meta commands, a classic store publishes `ttl`,
`conditional` and `counter` as **unknown**, sets `Limits.ConfigDependent`,
carries a note saying which calls fail, and is refused by a strict
`iqkvs.Require`. The level is `unknown` rather than `unsupported` because the
rest of each family works: a caller who only ever writes with an expiry, touches
and persists is served perfectly by such a store, and refusing them outright
would be a second wrong answer. There is no level meaning "this family except
one member", which is why the note exists.

The counter is in that list for a reason worth stating, because it is the one
that looks like arithmetic and is really an expiry. Creating a counter and
adding to one are commands that carry their own expiry or leave the item's
alone, so both work against such a server. A decrement and a value the server
will not add to are not: they are a read and a write back under the token, and
every memcached storage command replaces the item's expiry with the one it
carries. So a rewrite has to read the expiry it must preserve, that read is the
meta get, and against a server without it the call fails with
`iqkvs.ErrUnsupported` rather than writing the item back with no expiry at all.
Writing it back is what the driver used to do, and it is the worse of the two by
a long way: a counter the caller created with an hour on it would quietly become
a counter that never goes away, section 7's rule that an expiry applies only
on creation would be broken by a call that created nothing, and nothing in the
reply or the descriptor would say so.

The two calls themselves fail with `iqkvs.ErrUnsupported`. A bare `ERROR` reply
is memcached saying it has no such command, and it arrives as
`*UnknownCommandError`, which is `KindUnsupported` and matches
`errors.Is(err, iqkvs.ErrUnsupported)`; the binary protocol's status `0x81` is
the same fact in its own spelling and arrives the same way. It is deliberately
not a `*ServerError`: a server error is a deployment declining a request it
understood, and a caller can do nothing with it, whereas a missing command is
the one thing a caller has a branch for.

`Expiration` is on every variant and `Exists` is on the meta one alone, and the
difference is the portable model rather than the protocol. The TTL capability is
a family: a store claiming it claims the expiring write, the touch, the persist,
the get-and-touch and the expiry read together, and a wrapper that forwards the
family keeps the read whatever the store underneath has, so a store claiming TTL
without it fails the moment it is nested. There is no way to claim a family in
halves. `exists` is its own capability bit, a store can honestly not claim it,
and its whole purpose is to avoid a cost that answering it over a second
connection would put straight back.

## The counter, and the two shapes of an overflow

memcached's arithmetic is unsigned and sixty-four bits wide; the portable
counter is signed. Section 7 says an overflow leaves the value alone, and
there are two ways for one to happen here, not one.

The first is a sum that stays below the unsigned bound and rises above the
signed one. It is visible in the reply, and the compensation is the matching
decrement, which is exact because the value is far above the delta and so cannot
reach the floor at zero that makes memcached's decrement lossy.

The second is a sum that goes round. The server's addition wraps at two to the
sixty-fourth, so a value another client wrote near the top plus a delta that
carries past the bound comes back as a small positive number, and nothing in
the reply says the arithmetic went round. The test is the arithmetic's own and
is exact rather than a heuristic: without a wrap the sum is at least the delta,
because the stored value cannot be negative, and with one it is the sum less two
to the sixty-fourth, which is below the delta because the stored value is below
that same bound. So a post-add value below the delta is a wrap and nothing else.
The compensation there is another increment rather than a decrement, by the
delta's two's complement, which wraps the value round once more and lands on
exactly what was stored before; a decrement could not, because it floors at zero
rather than borrowing and would leave a zero where a large number had been.

Both are `iqkvs.ErrOverflow` to the caller, and in both the stored value is put
back. Neither compensation is atomic, and there is no way to make one against a
backend whose arithmetic cannot be conditioned on a range: another client reading
between the two commands sees the overflowed value. That is stated rather than
hidden, and it is why the capability is `emulated-strong` rather than `native`.

## What a re-probe may and may not do

`Store.Reprobe` issues the section 4 diagnostics again and reports what
answered. It never changes the descriptor, which section 4 requires and the
toolkit enforces by working on a clone. What it does change is the store's own
record of whether the server has the meta commands, and that record is one
atomic word rather than a pair of booleans, because a health check on a timer
beside a request handler is the ordinary way two goroutines come to re-probe one
store at the same moment. Two writes of a pair of booleans at once is a race
whose outcome is that nobody can say what the store believes afterwards.
`TestReprobingFromSeveralGoroutinesAtOnce` decides it, and it decides nothing
when it is run without the race detector.

## Where a key lives, and why changing `Config.Protocol` can empty a cache

memcached servers do not know about each other. Which server holds a key is
entirely the client's decision, so two clients that decide differently see two
different caches, and a deployment that changes its mind about the decision
presents as a cache that has lost everything rather than as an error.

The three clients written here use ketama consistent hashing, which is what
section 32 names: one hundred and sixty points per server, taken from the MD5
digest of the address and an index, read four bytes at a time little-endian.
The maintained client does not. `ServerList.PickServer` in
`github.com/bradfitz/gomemcache` computes `crc32.ChecksumIEEE(key) % len(addrs)`,
which is a modulus over the number of servers.

They therefore do not agree.

That has one consequence inside this driver as well as outside it. The small
classic connection the adapter uses for `stats` and for the expiry read is this
driver's own, so it would place a key by this driver's own rule unless it were
told otherwise; against more than one server it would then ask a server that
does not hold the key, and an item that exists would be reported as having no
expiry and as not being there. So that connection mirrors the maintained
client's rule instead, which is written out in `ketama.go` from the client's
source rather than called, and `TestTheHelperAsksTheServerTheClientWouldHaveAsked`
fails if it stops doing so.

A client the caller lends to `New` is the case where there is no rule to mirror
at all. `*memcache.Client` does not disclose the servers it holds, so this
driver has never seen the list its own connection would have to hash over, and
`Config.Addrs` is a list it was handed rather than one it can compare with
anything. Hashing over that list would agree with the client only by luck. So a
borrowed store's helper asks **every** named server for an item instead, which
cannot be wrong that way whatever the order, and costs one command per server
until the item is found. What stays wrong, and is stated in `New`'s
documentation and in the store's own descriptor notes rather than left to be
discovered, is a server the caller never named: `Len`, `Bytes`, the probe and the
expiry read all reach the named servers alone. For the same reason a borrowed
store publishes `Sequential` consistency whatever the address list says, and its
`Implementation` names whose servers they are rather than how many there are.

`New` refuses `Config.TLS` outright for the same reason it cannot mirror the
hashing rule. A lent client dials for itself and discloses nothing about how, so
transport security set here would have secured the one connection this driver
opens for its own stats read and left the store's own requests travelling over
whatever the caller built, which is an operator believing in a transport they do
not have. The refusal names `TLS.Enabled`, and material configured with that
field off is refused where the dialler is built, so the whole struct is refused
without a list of field names to fall behind the type. A secured store is built
with `Open`.

`ketama_test.go` pins the outward answer: it writes a
thousand keys through the adapter against two in-process servers and reads them
through the meta client, and records how many land on the same server as a
proportion. **A deployment with more than one server must not change
`Config.Protocol` between the adapter and any of the three written here and
expect its cache to survive.** With one server the question does not arise: every
key is on it whatever decides.

The same thousand keys have now been written across the stack's two memcacheds.
`TestIntegrationTheAdapterAndTheMetaClientDisagreeAboutWhereAKeyLives` writes
them through the adapter, asks each server by name which of them it holds, and
reads the lot back through the meta client. Every key was on the server the
maintained client's rule names, and the meta client found exactly the keys the
two rules agree about, which is about half of them and has been between four
hundred and ninety and five hundred and twenty in the runs so far.

The count is not the pinned answer and must not be read as one. Both rules hash
the key and the address, so the count is a property of the thousand keys and of
the two addresses, and the keys carry a prefix of the run's own because the
servers are shared with everything else using the stack. What the test pins is
therefore the prediction rather than the number: the two rules are different
functions, the live placement is the predicted one key for key, the meta client
finds exactly the keys the two rules agree about, and the proportion is neither
none nor all.

There is one thing no comparison of the two rules can decide, and it took a
mutation to see it. Every other check on the ring compares the ring with itself:
the comparison above predicts with the same function the meta client places
with, the order-independence case builds a second ring the same way, and the
removal case asks what moves. Build the ring with a hundred and twenty points
per server instead of a hundred and sixty, which is a different ring on which
every key can move to a different server, and the whole of this package passes
and so does the run against the two live servers. So
`TestTheRingPlacesTheseKeysOnTheseServers` pins the placement of fifteen keys
over three named servers, computed outside this repository from the published
libketama algorithm, and it fails on a changed number of points and on a changed
byte order where nothing else does.

## The one thing a fuzzer said about a credential, and why it was not a leak

`FuzzMemcachedDSN` asserts that no refusal and no rendered configuration carries
the password out of a connection string. Running it produced
`A://:ter2@?ter2`, whose password and whose query parameter are the same four
bytes, and the refusal names the parameter because section 26 requires an
unknown parameter to be refused by name. The credential did not escape; the
bytes were in the query string as well, where this driver is entitled to quote
them.

The property was made precise rather than relaxed. It now asks whether the
password is distinctive, which is whether those bytes appear anywhere in the
connection string other than in the credential position, and it fails only when
the sole route into the text was the credential. The input is kept in the
target's corpus so that the collision is answered every run rather than
rediscovered, and the property was checked against a deliberate leak to make
sure it still fails on one. Nine shapes of refusal were driven by hand beside
it, including a bad scheme, a path, a misspelled parameter, a bad duration, a
bad size and a bad enumeration, and none of them carries a credential.

## What has been run, and against what

Almost everything above is decided in process. The conformance suite, the
driver report, the fifteen items' checks, the mapping gate and the ketama
comparison all run against an in-process server written for these tests, which
listens on a socket and answers the classic text protocol, the meta commands and
the binary protocol on one listener, choosing per connection by the first byte,
as a real server does.

What has now also run against the pinned memcached 1.6 container is named here
rather than left to be inferred, because most of the table at the end of this
section is still owed and a reader needs to know which rows moved.
`TestIntegrationConformance` runs the portable contract against the container on
all four protocols and passes. `TestIntegrationConformanceWithRealExpiries` runs
it again with the contract's bound on waiting raised so that the expiry cases run
rather than skip, which is the only place this backend's whole expiry mapping,
arithmetic on a number of seconds that a server interprets, meets a server that
was not written in this repository. `TestIntegrationFaultsThroughTheProxy` and
`TestIntegrationNothingIsRetriedBehindTheCaller` are the two rows below that the
toxiproxy in the stack decided.
`TestIntegrationAnExpiryPastTheThirtyDayBoundaryIsReadBack` is the read the
conversion exists to prevent, taken against the container on all four protocols
at one second below the boundary, on it, one second above it and at a year: the
value is read back and the expiry the server reports is the one that was asked
for. `TestIntegrationTheAdapterAndTheMetaClientDisagreeAboutWhereAKeyLives` is
the placement question against the stack's two memcacheds.

`TestIntegrationNestedConformance` runs the same contract against the container
through the wrappers, and the four it runs are now the four the driver report's fourth
item names, taken from `kvtest.Nestings`, which runs all four from one call.
They used to be four written out by hand and they were not the item's four: the
typed nesting was absent and a prefix over the emulating wrapper stood where it
should have been. That composition is still here, beside the item's four rather
than in place of one of them, because it is this driver's own question and
dropping it to make the list match the item would have removed a check rather
than tidied one. The typed nesting costs the run its descriptor-consistency
check, for the reason this driver's driver report already gives: the
toolkit's typed wrapper is a concrete type, so it carries `Clear` and
`CompareAndSwap` whatever the store beneath it carries and this driver publishes
neither.

The half of that clause this driver cannot discharge is the prefix, and it is
recorded here rather than left to look like an oversight. Every run takes its
keyspace from `kvtest.UniquePrefix`, and the clause asks for that prefix to be
asserted empty when the test ends. An assertion that a prefix is empty is an
enumeration of it, and this backend has none: its protocols offer no listing a
client may rely on, this store therefore implements no `Scan` and no prefix
removal, and `Len` is the server's own item count, which covers every key on the
server rather than this run's prefix and would answer the same number whether or
not this run left anything behind. Both Redis drivers scan their own prefix and
`driver/etcd` counts under its own; this driver can do neither, and the
assertion is impossible here rather than omitted. What takes its place is the
prefix being unique: an abandoned key of one run is unreachable by the next, and
a memcached entry is cache the server reclaims under memory pressure in a
container started for the run, so the keyspace this driver leaves behind is
bounded even though nothing here reads it back.

The cases that run and the cases that are skipped are both recorded.
`testdata/conformance-skips.txt` is the list of conformance cases the four
protocol runs are allowed to skip, and it is empty: against the in-process
server every capability all four variants advertise can be driven, including
every expiry case, because that server's clock is the test's to move.
`TestTheConformanceRunIsTheOneCheckedIn` runs the suite, prints what each
protocol skipped and fails on anything the list does not name, which is what
stops section 7's rounding rule going unchecked in the one driver whose expiry
is the server's own.

There is a second list beside it, `testdata/conformance-families.txt`, and it
exists because a skip is the smaller of the two ways a run can shrink. The suite
gates each capability family on what the store advertises and prints nothing at
all for one it does not run, so a capability that quietly stopped being
advertised is a run that still passes with a whole family missing from it. That
file names the families each variant's run contains, which is also where the
four columns differ: the meta protocol runs `Exists` and the two that carry a
compare-and-swap token both ways run `Version`. The same check reads it.

The container run's list is a different list. It was predicted here before a
container existed, by taking the controllable clock away from the in-process run,
which is the same condition a real server imposes, and the prediction was nine
cases per protocol: `Conditional/PreserveTTL`,
`Counter/ExpiryAppliesOnlyOnCreation`, `TTL/ExpiryNeverArrivesEarly`,
`TTL/ExpiryReplacesTheValueAndTheExpiry`, `TTL/GetAndTouch`, `TTL/Persist`,
`TTL/PersistentWriteClearsAnExpiry`, `TTL/Touch` and `TTL/ValueExpires`. The run
against the container skips exactly those nine on each of the four protocols,
thirty six in all, which says that the prediction was a measurement of this suite
against a clock it cannot move rather than a guess about memcached.

Eight of the nine are not left skipped.
`TestIntegrationConformanceWithRealExpiries` raises the contract's bound on
waiting and runs them against the container, at the cost of minutes, which is why
it is behind `IQKVS_MEMCACHED_REAL_EXPIRIES` rather than in the ordinary
integration run. The ninth, `TTL/ExpiryNeverArrivesEarly`, asks for an hour-long
expiry and waits half of it, so admitting it would cost half an hour per
protocol; what decides that property here is `TestExpiryIsNeverShortened` against
the in-process server. The list for the container run is checked in beside the
other, as `testdata/conformance-skips-container.txt`, and
`TestIntegrationTheContainerRunIsTheOneCheckedIn` holds the run to it in both
directions: a case the run skipped and the list does not name fails, and a case
the list names and the run drove fails as well, so neither a new skip nor a case
that stopped skipping can pass unread.

### The two wire faults the proxy decided

A reset **after** the write and **before** the response is what only something
between the client and the server can arrange, and it is the whole of the
ambiguous half of section 30. It is caused by a `reset_peer` fault on the
proxy's downstream stream, which waits for the server's answer to arrive at the
proxy and then resets the connection instead of forwarding it. The request
therefore certainly reached the server and the answer certainly did not reach the
store. All four variants report it as ambiguous and as not safe to retry, and the
key is then read back through the direct address and is there, which is what
makes the classification right rather than lucky.

A failure **before** the request is the certain half, and the proxy cannot
produce it. The compose file publishes the proxy's listener on the host, and a
published port is bound by the container runtime whether or not anything inside
the container is listening, so turning the proxy off does not refuse a dial: the
connection is accepted and then reset, which is a reset after the connection
exists and is ambiguous, however many times it is repeated. The certain half is
therefore caused by a port nothing is listening on, which this machine's own
kernel refuses. Both halves are asserted, including the one about the apparatus,
so that the next reader does not spend an afternoon rediscovering why turning the
proxy off is not enough.

Section 6's no-hidden-retry claim is decided beside them, by reading `cmd_set`
and `cmd_get` from the server's own `stats` over a second connection to the
direct port, sampled either side of the fault. One faulted write costs exactly
one storage command and no retrieval command, on all four variants including the
adapter, whose number is recorded rather than required because what the
maintained client does with a broken connection is somebody else's code. The
counters belong to the server rather than to the store, so the check refuses to
run when two readings taken with nothing of its own in between already differ:
on a shared container a delta somebody else contributed to would decide nothing.

That server is a protocol and not a deployment, and the following are therefore
stated as untested rather than as passing. Each names what would decide it.

