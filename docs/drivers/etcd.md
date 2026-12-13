# The etcd driver

`driver/etcd` adapts etcd to the portable store this library defines. It is a
module of its own, so a program that never opens an etcd store never acquires
the etcd client library:

```go
import etcd "github.com/iqhive/iqkvs/driver/etcd"
```

## The version window

This driver is written and tested against **etcd 3.6 and 3.7**.

The design's own window begins at 3.5. Nothing in this repository reaches
a 3.5 node: the integration stack pins the two versions above and the conformance
suite runs against an in-process server built from the same release line. The
narrower window is therefore what is tested, and it is stated here, in the
package documentation and in the mapping document from one constant that a test
compares all of them against. Whether the window is the right one to support is
a judgement rather than a check, and it is recorded as one.

## Opening a store

`Open` builds the client and owns it, so `Close` closes the connection:

```go
store, err := etcd.Open(ctx, etcd.Config{
    Endpoints: []string{"etcd-0:2379", "etcd-1:2379", "etcd-2:2379"},
    Prefix:    "/myapp/",
})
```

`New` borrows a client the caller already has, and `Close` then releases nothing:
the client belongs to whoever built it, and closing it would break everything
else in the program that shares it. There is no flag that selects between the
two; which constructor was used is what decides ownership.

A connection string is the other way in, once `Register` has added the scheme to
a registry:

```go
import (
    "context"

    "github.com/iqhive/iqkvs"
    "github.com/iqhive/iqkvs/driver/etcd"
    "github.com/iqhive/iqkvs/dsn"
)

func open(ctx context.Context) (iqkvs.Store, error) {
    registry := dsn.NewRegistry()
    if err := etcd.Register(registry); err != nil {
        return nil, err
    }
    return registry.Open(ctx, "etcds://user:secret@etcd-0:2379,etcd-1:2379/myapp/?leases=dedicated")
}
```

The grammar is generated from `Config`, every parameter is a field, and an
unknown parameter is refused by name rather than ignored. A password in the
string is redacted wherever the configuration or an error is rendered.

## Transport security

The `etcds` scheme turns TLS on, and so does `Config.TLS`, which is where a
cluster with a private certificate authority and client certificates is
configured:

```go
store, err := etcd.Open(ctx, etcd.Config{
    Endpoints: []string{"etcd-0.internal:2379", "etcd-1.internal:2379", "etcd-2.internal:2379"},
    Prefix:    "/myapp/",
    Username:  "myapp",
    Password:  os.Getenv("ETCD_PASSWORD"),
    TLS: etcd.TLS{
        Enabled:        true,
        ServerName:     "etcd.internal",
        RootCAFile:     "/etc/myapp/etcd-ca.pem",
        ClientCertFile: "/etc/myapp/etcd-client.pem",
        ClientKeyFile:  "/etc/myapp/etcd-client-key.pem",
    },
    DialTimeout:   2 * time.Second,
    HealthTimeout: 5 * time.Second,
})
```

The members' certificates are verified against the authority `RootCAFile`
names, or against the host's own authorities when it names none, and each must
carry `ServerName`. `etcd.TLS` is the configuration every remote driver in this
repository shares, so the same fields mean the same thing for Redis, memcached
and NATS. `TLS.InsecureSkipVerify` is the one way to turn verification off: it
is a field of Go source, and nothing in a connection string can reach it. An
endpoint written as `http://` beside TLS is refused, because the client library
would dial it in plaintext whatever `Config.TLS` says, and the certificate and
key files are read by `Open`, so a path that cannot be read fails there rather
than at the first handshake.

## Scope, and why `Clear` is conditional

`Config.Prefix` is the store's scope: what it enumerates, counts, watches and
clears is inside it. A store with no prefix has the whole cluster's keyspace as
its scope, and section 16 of the design forbids a `Clearer` to be that,
so such a store does not advertise the capability and refuses `Clear`.
`Config.AllowFlush` is how a caller says that emptying the cluster is what they
meant. `Len` counts the same scope, and the descriptor's notes say so.

## Expiry, and the lease strategies

An expiry is a lease, and a lease is a whole number of seconds. Every expiry is
raised to the cluster's minimum lease life, raised again by a margin that covers
the interval between fixing a lease's life, by granting it or by reading what it
has left, and the cluster accepting the write, and rounded up to a second; under
a pooled strategy it is rounded up again to the width of the bucket its keys
share. The margin covers that interval only while it is short.
A cluster slow to accept the write lengthens it, and so does a large batch
under `dedicated`, whose leases are granted one after another before the batch
is sent. A write whose lease no longer covers its expiry once the cluster has
accepted it renews the lease, which restarts the lease's life from after the
write, and a quick write sends nothing more. A key therefore lives at least as
long as the caller asked, from the moment the cluster accepted the write, and
never less. A renewal that fails leaves the write applied and its error
ambiguous, carrying `etcd.ErrExpiryNotKept`; read the key back if it matters.

`TTL.Resolution` in the descriptor is the bound on how much longer than that it
may live, counted from the write, or from the last renewal of its lease where
there was one. Because those steps are applied one after another the field is
their sum rather than the largest of them, and the life a key actually gets is
a multiple of a second, or of the bucket, rather than of that sum. A caller who
reads the field as "my key will not outlive what I asked for by more than this"
is reading it correctly when nothing renewed the key's lease after the write.
When something did, the bound runs from the last renewal instead, and under
`bucketed` and `hybrid` that can be another, later write's renewal of the lease
the key shares, so the key can outlive its expiry by more than the field says,
by as much as that write was late. A renewed lease leaves the pool, so only
writes that had already found it there renew it, and a run of late writes moves
on to new leases. Under `reuse` a key can sit on a lease granted for an earlier
write's longer expiry, and when that lease is renewed the key lives the longer
life from the renewal. `TTL.Max` is the longest expiry the driver accepts,
which is the longest lease the cluster will grant less that margin; an expiry
beyond it is refused rather than quietly shortened.

Four strategies ship behind `Config.Leases`:

| Strategy | What it does | Expiration model |
| --- | --- | --- |
| `dedicated` | one lease per expiring write | native, coarse |
| `reuse` | reuses a lease the cluster reports as holding exactly the life this write needs and one second more | native, coarse |
| `bucketed` | rounds the life up to a bucket boundary and shares one lease per bucket | approximate |
| `hybrid` | dedicated above `LeaseHybridThreshold`, bucketed below it | approximate |

`dedicated` is the default, because it is the only one whose expiry is what the
caller asked for plus the margin. A pooled strategy becomes the default only if
it is markedly quicker **and** provably never shortens a requested life, which is
the etcd lease strategy's criterion; the proof half is a pure function, a property test and a
fuzz target, and the speed half is suite `B-ET-01`, which has not run on an
authoritative machine.

`reuse` is worth a paragraph of warning, because the obvious reading of its name
is wrong and measurement is what settled it. It attaches an existing lease only
when the life the cluster reports for that lease is the life this write needs and
one second more. Both ends of that are load-bearing. A lease with less life left
than the request is refused, because a caller must never get a shorter expiry
than they asked for. A lease with more is refused too, because a key attached to
some other write's much longer expiry would outlive what its own caller was told.

The cluster truncates the life it reports to a whole second, so the only report
that satisfies both ends at once is one second above the request. A workload
whose expiries are all the same length therefore takes a lease per write, much as
`dedicated` does, and so does one whose expiries step down by a second at a time:
driven against the pinned servers and the three-member cluster, a descent of
eleven writes from forty seconds down to twenty-nine takes six distinct leases,
not one. Choose this strategy only if your expiries fall in steps of about two
seconds, and expect `dedicated` otherwise.

A fifth strategy, an application-provided lease, is implemented behind the same
seam and refused at `Open`. A key on such a lease lives until that lease goes, so
the store would have to report either the lease's life, which is not the expiry
the caller asked for, or the caller's expiry, which is not when the key will go.

## Batched reads

`Config.BatchReads` selects between one transaction of range requests per chunk
and one request per key with a bounded number in flight. The transaction form is
the default and is the only one that answers every key at a single revision; the
concurrent form reads each key at whatever revision its own request reached, and
the descriptor's support level for batches says which is in force. Suite
`B-ET-02` measures the price of the difference.

`SetMany` and `DeleteMany` are divisible: they split at the cluster's operation
limit, at the published batch-byte limit and at a repeated key, because etcd
refuses a transaction that writes one key twice. `AtomicSetMany` and
`AtomicDeleteMany` are one transaction whatever the size, and a batch beyond
either limit is refused by name rather than split, because two indivisible
transactions are not one.

## Enumeration and watching

Every enumeration is pinned to the revision its first page returned, so a scan is
a single point in time whether or not the caller asked for one, and a resumption
continues that same observation. The cost is that a cluster which compacts past
that revision ends the enumeration with a classified error rather than returning
a short answer, because a short answer to an enumeration cannot be told from a
complete one.

A subscription can name a revision and resume from one. When the history it asks
for has been discarded the subscriber is given an `EventResyncRequired` carrying
`Compacted`, which is section 35's answer rather than section 7's, and the
mapping document records that as a choice between two sentences of the
design. An expiry arrives as a deletion: etcd deletes the key whose lease
has gone and says nothing about why, so this driver does not invent the
distinction. Closing the store ends its watches with `ErrClosed`, over a
borrowed client too.

## Reads, and what consistency the descriptor publishes

A read is linearizable by default. `Config.Serializable` asks for serialisable
reads, which may be answered by a member that is behind, and such a store
publishes `Eventual` consistency: the design lists a configurable
consistency that the root module has no constant for, and a descriptor is fixed
for the store's lifetime, so the level is a configuration field and the store
reports what it was configured for. A caller who requires linearizability is then
refused by `iqkvs.Require` rather than told in a note.

## What the cluster will not tell the driver

Three things that bound what the store accepts are not readable through the
client API: `--max-txn-ops`, `--max-request-bytes` and the minimum lease life.
`Config.MaxTxnOps`, `Config.MaxRequestBytes` and `Config.MinLeaseTTL` state them.
A store that took the defaults publishes `Limits.ConfigDependent`, and a strict
`iqkvs.Require` then refuses it, which is the honest outcome for a store
publishing numbers nobody read off a server.

What the probe does read is `Status` and `MemberList`, inside the one bounded
health check the constructor is allowed. The member count decides the durability
the descriptor publishes, because a cluster of one member writes to one disk.

Nor will the cluster say whether a write it refused for an exhausted quota was
stored. etcd refuses every write that stores data once its backend quota is
exhausted, until an operator compacts, defragments or raises the quota, and it
refuses most of them before proposing them. But it applies the write that
crosses the quota and then gives it the same refusal, and a client cannot tell
the two apart. So a write that met the refusal is classified as full and
ambiguous (`iqkvs.IsAmbiguous`), with a retry class of unsafe: it may be stored,
`iqkvs.IsRetryable` reports false, and nothing in this repository retries it. A
caller for whom the difference matters reads the key back.

A write with an expiry meets the quota earlier where the driver grants its lease
before sending it, as it does under the default lease strategy: the cluster
refuses the grant, and the write never leaves this process. That refusal is
full, not ambiguous and to be retried after a pause, so `iqkvs.IsRetryable`
reports true, because the write certainly was not stored and the same write
succeeds once space is freed. etcd may have created the lease it refused, as it
applies the request that crosses the quota, and that lease carries no key and
expires on its own. A read never meets the refusal.

## Transport security and credentials

Verification is on by default and the one opt-out is named `InsecureSkipVerify`.
A username and password, and a client certificate, are redacted wherever the
configuration is rendered and never appear in an error, a log or a trace.

## A production configuration

The package's `Example`, in
[`driver/etcd/example_production_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/etcd/example_production_test.go),
is the configuration the driver report's ninth item asks a driver to publish. Transport
security is on, with the members' certificates verified against the cluster's
own authority, and the credentials are read from the environment. The dial, the
keepalive probe and the health check are bounded, and `iqkvs.WithTimeout` bounds
every operation whose context carries no deadline. The three limits the cluster
cannot report are stated, so a strict `iqkvs.Require` admits the store, and that
requirement also asks for linearizable reads, and for replicated durability,
which a cluster of one member does not have. Its enumeration carries a limit.

`go test` compiles it and does not run it, because running it needs a cluster.
`TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source and fails
the build when one of those clauses leaves it, and the driver report prints
the item as decided by that check.

## The escape hatch

`Store.Client` and `Store.Unwrap` both return the etcd client the store issues
its requests through, which is how a caller reaches what this driver deliberately
does not wrap: the member API, authentication, maintenance, elections and locks.
A caller who closes it has closed the store's connection too.

## What is not supported, and where the evidence is

The mapping document beside the driver, `driver/etcd/MAPPING.md`, is the row by
row statement of what each portable operation maps to, what support level it
carries and which descriptor field says so, and a test compares every row of it
with a running store. The refusals are there too: the empty key, which etcd
rejects; a value compare-and-swap, which the cluster has no primitive for; and
`Flusher`, which nothing in etcd corresponds to.

The driver report for this driver is generated by its own test suite into
`driver/etcd/testdata/driver-report.txt`, item by item, with the items nobody
mechanised printed as unchecked rather than as passed.
