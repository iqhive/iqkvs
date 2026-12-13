# The go-redis Redis driver

`driver/goredis` adapts Redis and Valkey to the portable store this library
defines, over the `github.com/redis/go-redis/v9` client. It is a module of its
own, so a program that never opens one of these stores never acquires that
client library:

```go
import goredis "github.com/iqhive/iqkvs/driver/goredis"
```

It is the second of two Redis drivers and neither is deprecated.
[`driver/redis`](redis.md) is the same backend over rueidis, with the same
mapping, the same conformance obligations and the same descriptor, so this page
is mostly about what a second client library changes. A reader choosing between
the two is the person it is for.

## Which of the two to use

the Redis client choice
recommends `driver/redis` in the documentation. criterion 38 is a
recommendation rather than an elimination: this driver ships permanently, is
held to the same conformance table and the same mapping gate, and takes a column
of its own in the capability matrix.

**If your program already has a go-redis client, that is a valid reason to use
this driver, and it does not expire.** The recommendation has two halves and
that sentence outlives both. The half that does not depend on a measurement is
feature completeness, which the table below states. The half that does depend on
one was measured on a machine whose own manifest records it as provisional,
which is why no comparison between the two drivers appears on this page, in
words or in digits.

| What only `driver/redis` has | What only `driver/goredis` has |
|---|---|
| compare-and-swap and version tokens, through `redis.OpenCAS` and the five strategies of criterion 34 | the go-redis client itself at the escape hatch, which is the whole reason a second driver exists |
| a watch, through `redis.OpenWatching`, where the server publishes keyspace notifications | `Config.ReadTimeout`, which bounds the wait for one reply, because go-redis sets a read deadline per command and rueidis derives one from its own idle interval |
| a client-side cache, over a library that has had one for longer | `Config.MinIdleConns`, which opens connections before they are needed so that a burst does not pay for a dial |

The client-side cache is the one capability where the two descriptors
legitimately differ, and it is a judgement rather than a gap. go-redis has one
in the version window this driver supports, and the library marks that API as
one which may change in a minor release; a capability in a descriptor is a
contract a caller writes code against, so this driver does not claim it.

## The version window

Redis 7.0 and later, and Valkey 8 and later, which is the other Redis driver's
window because the window is the backend's rather than the client library's. The
floor is where the commands this driver issues all exist, and an older server
answers "ERR unknown command" for one of them, which arrives as an unsupported
operation rather than as a failure of the store. That last part is what the code
does rather than what a run showed, because the stack pins no server old enough
to say it.

The conformance tables and the probe have run against the four servers the
integration stack pins, which are Redis 7.4, Redis 8.2, Valkey 8.1 and Valkey
9.1, against a three-node cluster, and against a server whose access control
list denies `CONFIG`. A sentinel set parses and builds a failover client, and
nothing in this phase has run one, which `driver/goredis/MAPPING.md` records as
untested rather than as working.

## Opening a store

`Open` dials and owns what it dialled, so `Close` closes the connection:

```go
store, err := goredis.Open(ctx, goredis.Config{
    Addrs:         []string{"redis-0:6379"},
    TLS:           goredis.TLS{Enabled: true, ServerName: "redis-0"},
    Username:      os.Getenv("REDIS_USERNAME"),
    Password:      os.Getenv("REDIS_PASSWORD"),
    DialTimeout:   250 * time.Millisecond,
    HealthTimeout: 2 * time.Second,
})
```

`New` borrows a client the caller built and still owns, so `Close` releases
nothing and the client works afterwards. Every field that describes how to dial
is refused by name rather than ignored, because a field read by nothing is how
an operator comes to believe transport security is on when it is the caller's
client that decides:

```go
import goredislib "github.com/redis/go-redis/v9"

client := goredislib.NewClient(&goredislib.Options{Addr: "cache:6379"})
store, err := goredis.New(ctx, client, goredis.Config{}, goredis.WithProbe(true))
```

`WithProbe` is needed because probing is off by default over a borrowed client:
the credentials are the caller's, and the diagnostics of section 4 are
administrative commands they may not have asked for.

A connection string is the other way in, once `Register` has added the schemes to
a registry:

```go
import (
    "context"

    "github.com/iqhive/iqkvs"
    "github.com/iqhive/iqkvs/driver/goredis"
    "github.com/iqhive/iqkvs/dsn"
)

func open(ctx context.Context) (iqkvs.Store, error) {
    registry := dsn.NewRegistry()
    if err := goredis.Register(registry); err != nil {
        return nil, err
    }
    return registry.Open(ctx, "rediss://user:secret@redis-0:6380/0?clientname=billing")
}
```

The grammar is generated from `Config`, every parameter is a field, and an
unknown parameter is refused by name with the accepted ones listed. A password
in the string is redacted wherever the configuration or an error is rendered.

The grammar is the other driver's wherever the field is the same field, so a
connection string that opened one store opens the other. It parts company where
the client libraries do, and the parting is a refusal rather than a shrug:
`readtimeout` and `minidle` are this driver's and `driver/redis` refuses them by
name, while `clientsidecache`, `connections` and `keepalive` are that driver's
and are refused here. The two `Config` structs are separate for the same reason,
because a shared struct would carry a field one of the two ignores, which is how
an operator comes to believe a setting is in force.

Both Redis drivers answer to `redis`, `rediss`, `redis-sentinel`,
`rediss-sentinel`, `redis-cluster` and `rediss-cluster`, because the
design gives Redis the first four, the other two are the sentinel and
cluster shapes with transport security on, and a connection string names a
backend rather than a client library. A program therefore imports one of the
two `register` subpackages and not both: importing both panics at
initialisation, naming the scheme already taken, rather than letting whichever
driver loaded first quietly win. A program that wants both
drivers reachable by string builds its own registry with `dsn.NewRegistry` and
registers each driver's `OpenDSN` under schemes it chooses.

## One store, reached two ways

The evidence is `dev/drivers/redis`, which imports both modules. One conformance
table drives both drivers, a descriptor comparison requires every field to agree
except those on a list with a written reason beside each, a cross-read drives
both directions against a real server, and a differential fuzz target runs one
generated program through both and compares every answer. Each of those four
checks has been broken on purpose in a scratch tree and the failure recorded, because a check nobody has
broken is a check nobody has tested.

The one boundary is the compare-and-swap keyspace, which only `driver/redis`
writes. It runs in both directions and it is not the same in each.

**Reading an envelope here is harmless.** A key written by the envelope strategy
holds a tag, a version and the payload, with bars between them:

```text
iq1|<version>|<payload>
```

This driver reads that key as the ordinary value it is, which is what those
bytes are. Nothing is corrupted and nothing is reinterpreted, and a caller who
uses the compare-and-swap store reaches it through `driver/redis`.

**Writing here and reading through the envelope is reinterpretation, and it is
the direction to know about.** This driver stores the caller's own bytes with
nothing added, so a caller value beginning with that tag, a positive decimal
with no leading zero and a bar is byte for byte what an envelope is. The
envelope store reads such a value as the payload after the second bar, at the
version the
decimal names, and honours that version in a later swap. No rule over the stored
bytes can separate a lookalike from the real thing, which is why the rule is
about keys instead: a key reached by the envelope store belongs to it, and a
plain store of either driver must not write arbitrary caller bytes there.

## What the descriptor publishes, and what it leaves unknown

`Open` issues the read-only diagnostics of section 4 inside its one bounded
check, and the descriptor is settled from what came back. That matters here
because the configuration belongs to somebody else.

**Durability** follows the persistence settings, conservatively. An append-only
file flushed on every write is the only arrangement in which a returned write
has reached the disk; an append-only file flushed periodically means the
operating system has it; a server with nothing but snapshots reports volatile
durability, because the process can end with a returned write in memory and
nowhere else. **Retention** is published as backend-configured whatever
`maxmemory-policy` says, since an operator can change the policy with one
command while this store runs and a descriptor is fixed for the store's
lifetime, and what the policy was at `Open` is in the notes.
**The value limit** is the server's own `proto-max-bulk-len` where the probe
could read it. **Consistency** is linearizable, and `Config.ReadFromReplicas`
makes it eventual because a replica may not yet hold the write a caller just
made; that option needs a cluster, since outside one this driver cannot learn
where the replicas are.

A deployment whose access control list denies `CONFIG` opens perfectly well. The
four `CONFIG GET` diagnostics are recorded as refused, every field they would
have decided is unknown, `Limits.ConfigDependent` is set, and a strict
`iqkvs.Require` then refuses the store while the same requirement without
`Strict` is granted and the store reads and writes as usual. That is the honest
outcome for a store publishing numbers nobody read off a server, and
`Store.ProbeReport` is where a caller sees which diagnostics answered.

A borrowed client leaves more unknown, deliberately. Its dial options, its
routing, its transport security and its retry policy were chosen by somebody
else, and a client built with `ReadOnly` answers reads from a replica without
anything this driver can ask reporting that it does. Consistency over a borrowed
client is therefore undeclared rather than stated as what `Open` would have
built, and a caller who needs linearizable reads is refused by `iqkvs.Require`
rather than told in a note.

## Retrying, which this driver turns off

go-redis retries a failed command three times unless somebody says otherwise.
Section 6 forbids an adapter from retrying beyond what the native client
unavoidably does, because a retried write is an ambiguous write the caller was
never told about: a `SET` that reached the server and lost its reply may have
been applied, and sending it again either does nothing or overwrites what
somebody else wrote in between, while the caller sees one success. So `Open`
turns retries off and offers no way to turn them back on.

On a cluster that setting is not enough. The cluster client has a loop of its
own, bounded by `MaxRedirects`, which follows a redirection and also resends a
command whose connection failed or whose reply timed out, whatever `MaxRetries`
says. A store from `Open` marks each write as one the library must not repeat, so
a write is sent to the slot's owner once, in a pipeline and in a transaction as
well as by itself, and a moved slot is still followed. A read may be sent again,
which applies nothing twice. A write that meets a refused connection,
`TRYAGAIN`, `CLUSTERDOWN` or `LOADING` comes back to the caller as an error that
is safe to retry after a pause, where the library used to wait and repeat it.

A caller who wants them has a supported way to have them, which is to build the
client themselves and use `New`. The policy is then theirs, is visible in their
own code, and is published rather than hidden: `Store.RetryPolicy` reports what
the client this store talks through was configured to do, and a borrowed client
that retries adds a note to the descriptor saying so. A borrowed cluster client
retries even with `MaxRetries` off, up to `MaxRedirects` times, which is three
unless it is set, and both the report and the note count that. `Open` also sets the
client option that makes the caller's context bound the wait for a reply, which
go-redis leaves off by default, and reports rather than corrects a borrowed
client that lacks it.

What a caller gets instead is a classification: an error says what kind of
failure it was, whether retrying could succeed, and whether the write may have
been applied, so a failure that happened before anything reached the socket is
reported as unambiguous and one that lost its reply is not. Following a `MOVED`
or an `ASK` on a cluster is neither a retry nor turned off, because it is how a
cluster tells a client where a slot is and the other driver's library does the
same.

## When the server refuses

A reply the server sends in place of running a command is classified by what it
says, the same way [`driver/redis`](redis.md#when-the-server-refuses) classifies
it, reply for reply, and a test in `dev/drivers/redis` drives each reply through
both drivers and requires the same answer. None of them is ambiguous, because
the server decided. `LOADING`, `BUSY`, `MISCONF`, `NOREPLICAS`, `READONLY`,
`MASTERDOWN`, `CLUSTERDOWN`, `TRYAGAIN` and a server at its connection limit
are refusals the server makes before running the command, for a condition that
clears, so they are unavailable and to be retried after a pause: a retrying
wrapper tries again, a breaker counts them, a failover tries the other backend,
and a write-back tier keeps the write waiting. `OOM` is full and to be retried
after a pause. Refused credentials and a reply this driver has no case for,
`BUSYKEY` and `BUSYGROUP` among them, are invalid and never retried. A
transaction the server discarded because it would not queue one of the commands
is classified as that refusal, whatever it is, as a single write meeting it
would be; one whose `EXEC` the server refused for a refusal that clears is
classified as that refusal; and any other is a conflict to be retried at once.

## Removing a key

`UNLINK` by default and `DEL` when `Config.BlockingDelete` says so, which is
criterion 37. For the values this driver stores there is nothing between
them: the two remove the same key and differ in which thread frees the value,
and the server chooses that thread by the object's free effort rather than by
the bytes it holds, so a string is freed in the thread that answered whichever
command removed it. What brings the difference back is an aggregate that reached
this keyspace through something other than this driver. The default is the other
Redis driver's default, because the choice is a property of the server and a
deployment that moved between the drivers must not find a different command
reaching it.

## The scope, and why there is no `Clear`

This store's scope is a logical database it shares with whatever else the
operator put there, so the only clear it could perform would remove keys it
never wrote. There is therefore no `Clear` at all, and a type assertion for
`iqkvs.Clearer` fails rather than a method refusing at run time.
`Store.DeletePrefix` removes a scope that does exist and is what a namespaced
store clears itself by; `Store.FlushDB` empties the database under the name of
the command it issues and is refused unless `Config.AllowFlush` permits it. The
empty prefix is refused for the same reason, being every key in the database
rather than a scope within it.

`Len` is `DBSIZE`, so it counts keys whose expiry has passed and which the
server has not yet reclaimed, and is an estimate. `Bytes` reports the documented
unknown for ever, because Redis weighs the server rather than this store's scope.
An enumeration walks `SCAN` node by node, so it may return a key twice and may
miss one whose slot moved, and it must carry a limit or `ScanOptions.Unbounded`,
so that an unbounded walk of a shared server is something a caller asked for.

On a cluster the scope narrows again, to a hash slot. `SetMany`, `GetMany` and
`DeleteMany` are grouped by slot and the results are put back in the caller's
order, so a batch whose keys live on three nodes is still one call for the
caller. The indivisible pair is not
divisible in that way: `AtomicSetMany` and `AtomicDeleteMany` are refused by
name when their keys do not share a slot, because a cluster commits a command
within one slot and two commands that are each indivisible are not one that is.
A common `{tag}` is how a caller puts the keys of an indivisible batch together.

## Transport security and credentials

Verification is on by default, the one opt-out is named `InsecureSkipVerify`,
and it is a field of Go source that no connection string can reach. `rediss`,
`rediss-sentinel` and `rediss-cluster` turn transport security on, and the
dialer this driver builds carries it to every connection, the sentinels'
included. A password
and a client certificate are redacted wherever the configuration is rendered,
under every verb a printer has, through `log/slog` and through `encoding/json`,
and no error, log, trace or metric carries one. A credential the server rejects
comes back as the server's own refusal with the credential taken out of it.

## The escape hatch

`Store.Client` and `Store.Unwrap` both return the go-redis client this store
issues its commands through. This driver is not a Redis client: it maps one
portable key-value model onto the string commands, and lists, sets, sorted sets,
streams, scripting and the administrative commands are reached through that
client instead. A caller who closes it has closed this store's connection, and a
key something else in the program has turned into an aggregate is reported by a
portable read as a wrong-type error rather than as a miss.

Five methods sit beside the portable interface because no `Store` surface can
answer them. `Store.FlushDB` empties the database in one command and is the only
thing here that removes a key nobody named. `Store.OpenConnections` counts the
connections this driver's client holds. `Store.ProbeReport` says what the probe
learnt and what it could not, and `Store.Reprobe` asks the server again without
changing the descriptor. `Store.RetryPolicy` is the fifth, described above, and
the one `driver/redis` has no counterpart for, because rueidis has no retry
policy of its own to report.

## What is not supported, and where the evidence is

The mapping document beside the driver, `driver/goredis/MAPPING.md`, is the row
by row statement of what each portable operation becomes at the backend, what
support level it carries and which descriptor field says so. A gate holds every
row of it to the descriptor of a running store and to the commands the server
received, so a row that drifts from the code fails a test rather than misleading
a reader.

The refusals are there too, with a reason each: versions and compare-and-swap,
which are `driver/redis`'s; transactions, because Redis's `MULTI` and `EXEC`
have neither rollback nor the isolation this library's `Txn` declares; a watch,
which is `driver/redis`'s and rests on a server setting that is off by default;
a snapshot, an image and a flush, none of which Redis affords; and an ordered or
consistent enumeration, an exact count and an exact size, none of which `SCAN`
and `DBSIZE` can give.

The driver report for this driver is generated by its own test suite into
`driver/goredis/testdata/driver-report.txt`, item by item, with the items nobody
mechanised printed as unchecked rather than as passed.
