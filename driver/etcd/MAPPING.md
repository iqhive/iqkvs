---
driver: etcd
tier: 1
backend: etcd, through go.etcd.io/etcd/client/v3
backend_versions: etcd 3.6 and 3.7
maintainer: "@iqhive/iqkvs-maintainers"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/etcd

This is the document section 6 requires of every driver and the driver tier policy repeats:
what each portable operation becomes at the backend, how well the backend does
it, and what this driver refuses. It is checked rather than read. The gate in
`kvtest.CheckMapping` opens a running store and holds the descriptor to every
row: a capability the store advertises and this document does not list fails, a
row whose support level differs from the store's fails, and a refusal of
something the store advertises fails. The `Native` column is the one part of a
row no toolkit can check, because it is about requests and a toolkit knows no
backend, so `mapping_test.go` holds it to the requests the cluster received.
What neither of them checks is the prose under the tables, which is a reader's
job.

etcd is the one backend in this repository whose semantics are stronger than
the portable model rather than weaker. Most of this document is therefore about
publishing a strength honestly rather than about approximating something that
is missing, and the two places where it is the other way about, the counter and
the transaction, say so in their support level.

## The version window, and where it departs from the design

The front matter states `etcd 3.6 and 3.7`. The design's own window for
this backend begins at 3.5, and nothing in this repository reaches a 3.5 node:
the integration stack pins 3.6.7 and 3.7.1, and the in-process server these
tests run against is 3.6.14. So the window stated here is the window that is
tested, and the departure from the design is recorded rather than
implied. Whether 3.5 ought to be supported is a judgement somebody has to make;
this document says what is tested and `doc.go` says the same sentence, which a
test compares.

## What the front matter's `probed: true` means here

`Open` issues the read-only diagnostics of section 4, which are `Status` and
`MemberList`, inside its one bounded check, and the descriptor is settled from
what came back. A deployment whose access control refuses them opens perfectly
well and publishes what each refusal cost, which is per diagnostic rather than
per store. Which of the two an ordinary user is refused is the server's
decision and depends on its version. `MemberList` needs no administrator.
`Status` is a maintenance call that etcd 3.6.7 admits only for the root role
and 3.6.14 admits for any authenticated user. So against the older server a
store whose user may read and write its own keyspace and administer nothing
learns its durability from the member list, publishes `persistent` as
`unknown` because the call that would have decided it was refused, and reports
`probed: true` because something answered, and against the newer one it learns
both. A strict `Require` refuses a store for whichever half nobody verified. `probed: false` is what a store reports when every diagnostic was
refused or when probing was never asked for, which is the default over a
borrowed client.

The member count is what the probe is really for. A cluster of one member
writes to one disk, so the durability it publishes is `fsynced`; a cluster of
more publishes `replicated`. Calling a single node replicated would be exactly
the sort of claim this repository exists to stop a driver making.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | LeaseGrant and Put with the lease; Touch and GetAndTouch are a range read and a transaction on the modification revision that rewrites the value under a new lease; Persist is the same with no lease, which detaches; Expiration is a range read and LeaseTimeToLive | native | TTL.Resolution |
| exists | Exists | a count-only range request, never a read whose value is thrown away | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | GetMany is a transaction of range requests per chunk, every chunk after the first pinned to the revision the first returned, or one range request per key under Config.BatchReads=concurrent; SetMany and DeleteMany are a transaction of puts or deletes per chunk, split at Config.MaxKeysPerRequest, at the published Limits.MaxBatchBytes and at a repeated key | emulated-strong | Support[batch] |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one transaction whatever the batch's size; a batch beyond Config.MaxTxnOps, beyond the published Limits.MaxBatchBytes, or naming one key twice is refused by name rather than split | native | Atomicity |
| conditional | Create, Replace | a transaction comparing the key's Version with zero, or with greater than zero, and putting in the then branch | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete, Revision | the key's ModRevision as the token; a transaction comparing ModRevision, or comparing Version with zero when the caller expects the key to be absent | native | Support[version] |
| counter | Increment | a range read, an addition in this process and a transaction comparing the ModRevision that was read, retried a bounded number of times; the write carries WithIgnoreLease against an existing key so that the expiry is not this call's business | emulated-strong | CounterEncoding |
| swap | Swap | one Put with WithPrevKV, which returns the previous value and writes the new one in one request | native | Support[swap] |
| scan | Scan, Keys, NewIterator, Enumerate | a ranged range request with a limit, paged, every page after the first pinned to the revision the first returned | native | Scan.Snapshot |
| ordered_scan | Scan with a direction | WithSort by key, ascending or descending, with the page's last key becoming the next page's bound | native | Ordering |
| consistent_scan | Scan with Consistent | the same pinned revision every enumeration takes, so the option costs nothing and changes nothing | native | Scan.Snapshot |
| watch | Watch | a watch over the store's range, from a revision when the caller names one | native | Watch.Tier |
| watch_values | Watch with WithValues | the value etcd sends with every put event | native | Watch.ValueBearing |
| watch_prev | Watch with PrevValue | WithPrevKV, which is where Event.Prev comes from | native | Watch.PrevBearing |
| len | Len, LenPrefix | a count-only range request over the store's scope or over a prefix inside it | native | Support[len] |
| exact_len | Len | the count is the cluster's own at the revision it answered, rather than an estimate | native | Support[exact_len] |
| bytes | Bytes | nothing: etcd weighs its whole backend database and not this store's scope, so Bytes reports the documented unknown | unknown | Support[bytes] |
| clear | Clear | one ranged delete over the store's scope, advertised only when that scope is the store's own | native | Support[clear] |
| txn | Txn, TxnWithOptions | an optimistic commit: the closure's reads are remembered with the revisions they came at, and the commit is one etcd transaction whose comparisons are those revisions and whose operations are the closure's writes | emulated-strong | TxnIsolation |
| persistent | the store itself | every accepted proposal is written to a raft log on disk before the cluster answers | native | Durability |
| distributed | the store itself | every other client of the same cluster shares this keyspace | native | Consistency |
| binary_key | every keyed operation | a key is bytes on the wire and in the store, so any byte sequence is a key | native | Support[binary_key] |
| prefix_delete | DeletePrefix | one ranged delete; an empty prefix is refused by name | native | Support[prefix_delete] |
| prefix_len | LenPrefix | a count-only ranged range request | native | Support[prefix_len] |

## What this driver refuses

| Capability | Why |
|---|---|
| empty_key | etcd refuses the empty key, so there is no configuration in which this driver could accept one. There is no AllowEmptyKey here for that reason: an option that could never be honoured would be worse than none. |
| value_cas | A compare-and-swap on the value is not something etcd has. Its transaction compares a key's revision or its version, not its contents, so this would be a read and a write with a window between them wearing the name of something indivisible. Callers who have a version use CompareAndSwap, which is native. |
| view | A value arrives here as bytes decoded from a reply that nothing else holds, so there is no stored memory to borrow and a zero-copy read would be a copy wearing a different name. |
| image | etcd has a snapshot of its whole backend database, which is the cluster's and not this store's scope. Writing one out under a portable name would hand a caller somebody else's data. |
| flush | There is nothing to flush. A write is durable when the cluster answers it, so a call that forced writes to the durability the descriptor declares would have nothing to do. |
| snapshot | The portable snapshot is a view a caller holds and reads from, and etcd's revision is not that: it is a number, and holding one open past the compaction window fails rather than degrades. The revision is published where it belongs, in the enumeration's cursor and in the watch's resumption point. |

## The escape hatch, and the one credential rule it breaks

`Store.Client`, `Store.Unwrap` and `Store.NativeClient` all return the
`*clientv3.Client` this store issues its requests through, which is what section
6 asks a driver for. That value carries the credential in two independent
places: the user name and the password it authenticated with sit in exported
fields called `Username` and `Password`, and the whole `clientv3.Config` it was
built from, credential included, is kept by value in an unexported field.
Package fmt writes an unexported field's contents as readily as an exported
one, so any printer that walks the struct writes the password twice over: `%v`,
`%+v`, `%#v`, `%s`, every other verb, both `log/slog` handlers and every
debugger.

Section 1's rule that a credential appears in no log, error, trace or metric
therefore holds for everything this driver builds and stops at this one value.
It cannot be closed here, because a `Format` method answers only for a type its
own package declares and this type is `go.etcd.io`'s. Returning something that
is not the native client would defeat the hatch; clearing the exported fields
would break the client's own re-authentication, which reads them again whenever
a server refuses its token, and would leave the copy in the configuration
untouched; and a client built without the credential is one that cannot
authenticate and is not the one the store uses.

So it is documented instead, in `doc.go`, on all three methods, and here; and
`TestTheEscapeHatchStillPrintsItsCredential` asserts that both sources are still
there, still populated after an `Open` that carried a password, and still
printed, so that the release in which `go.etcd.io` fixes this is the release in
which the warning is deleted rather than one in which it quietly becomes false.
Holding both matters: a library that unexported the two fields and went on
keeping the configuration by value would have changed the mechanism and fixed
nothing.
The driver report carries the same fact beside item 1, where it says which
values its printing check drove and that this one is not among them.

## Three expiry rules the mapping's own sentence does not state

A put with no lease detaches the lease the key had, so a persistent write clears
an expiry by construction rather than by a second call. A write that must keep
the key's existing expiry carries `WithIgnoreLease`, which etcd refuses against
a key that does not exist, and the portable contract says such a write against
an absent key is an ordinary write with no expiry. Every write shape therefore
has to know which of the two cases it is in before it asks, and they know it in
three different ways. `Set`, `SetWithOptions` and `Swap` make the absent case
the other branch of one transaction. `Create`, and `CompareAndSwap` against a
zero version, are creates: the branch that runs is the one where the key was
absent, so there is nothing to preserve and the ignore-lease flag is not sent at
all. `Tx.Set` reads the key, because one etcd transaction has no branch per
operation, and the read joins the commit's compare list so that the answer still
holds when the transaction applies. An `Increment` against an existing key
always carries `WithIgnoreLease`, because the interface says a counter's expiry
applies only where the call created the key.

A lease carrying several keys is never revoked by this driver. `Delete` deletes
the key and leaves the lease, `Persist` detaches and leaves it, and `Close`
leaves every lease it granted: under a pooled strategy a lease carries keys
written by calls that have already returned successfully, and revoking one would
delete them.

Rounding is upwards everywhere, and by more than a reader might expect. Every
expiry is raised to the cluster's minimum lease life, raised again by a margin
that covers the interval between fixing a lease's life, by granting it or by
reading what it has left, and the cluster accepting the write, rounded up to a
whole second, and under a pooled strategy rounded up again to the width of the
bucket its keys share. `TTL.Resolution` publishes what those
steps add up to, because each is applied to the result of the one before it: the
margin, plus the second a lease is granted in, plus the bucket where there is
one, plus one further second under `reuse`, which attaches to a lease on a
report of its remaining life that the cluster truncates to a whole second and so
may attach to a lease holding that second more than the comparison saw. A store
bucketing at half a minute with a five second skew bound therefore publishes
thirty six seconds and not thirty, and a caller who asked for twenty five
seconds and reads a minute of remaining life through `iqkvs.ExpirationReader` is
inside what they were told rather than outside it.

The margin covers that interval only while it is short. An expiry runs from
the moment the cluster accepts the write, and a lease's life from the grant or
the read that fixed it, a request or more earlier. A cluster slow to accept the
write lengthens the interval, which CI's Windows legs, syncing every entry to a
slow disk, showed as a key written for twenty seconds with nineteen left; so
does a large batch under `dedicated`, whose leases are granted one after
another before the batch is sent, on a cluster of any speed. So a write whose
lease's known life no longer covers its expiry once the cluster has accepted
it renews the lease, restarting its life from after the write, and reports a
renewal it could not make as a write in doubt carrying `ErrExpiryNotKept`. A
quick write sends nothing more.

A renewal lengthens every key the lease carries, so `TTL.Resolution` is
counted from the last renewal of a key's lease where there was one, rather
than from its write. It is bounded: the lease leaves the pool before it is
renewed, so only writes that had already found it there renew it, at most
once each, and a run of late writes moves on to new leases rather than keeping
one alive. Under `dedicated`, `bucketed` and `hybrid` a lease is granted for no
more than any key on it asked, raised to `TTL.Min`, plus `TTL.Resolution`, so
that bound holds from the renewal; a cluster that raises a grant above the
configured minimum lease life lengthens it by the difference. Under `bucketed`
and `hybrid` the renewal can be a later write's, on the lease a key shares, so
counted from that key's own write the overrun can exceed `TTL.Resolution` by
as much as that write was late. Under `reuse` a key can sit on a lease granted
for an earlier write's longer expiry, and when such a lease is renewed the key
lives that longer life from the renewal; the descriptor's notes say so. No key
goes early.

Two readings of that field are current and this driver takes the stronger one
for a caller. The root module documents `TTL.Resolution` as the granularity a
requested expiry is rounded up to a multiple of; what a key gets here is a
multiple of a second, or of the bucket under a pooled strategy, rather than a
multiple of the number published. The number is the bound on how much longer
than they asked a key may live, which is what the portable suite waits on and
what the expiry-reporting interface is compared against, and publishing the
modulus instead would publish a number smaller than the overrun a caller can
observe. `TestExpiryResolutionBoundsTheOverrun` holds the running store to the
published bound at the moment of the grant, which is where the cluster's own
answer is exact.

`TTL.Max` is the other half of the same honesty. The driver refuses an expiry
longer than the longest lease the cluster will grant, less that margin, so the
descriptor publishes that number rather than the zero the root module reads as
"no maximum".

## Watch compaction and `EventResyncRequired`
and section 7 says a subscription that cannot continue surfaces as
`EventReset`. This driver follows 9.4, because `Event.Compacted` exists for
exactly this case and `ContractOf` reads it, and a consumer that branched on it
would never see it if the event were a reset. This is a choice between two
sentences rather than a reading of one, and it is recorded here as a choice.

An expiry arrives as a deletion. etcd deletes a key whose lease has gone and its
event says delete; nothing in the response distinguishes that from a deletion
somebody asked for, so this driver does not invent the distinction and
`EventExpire` is never produced.

## A TLS handshake the server refuses

A server that refuses the TLS handshake, over the protocol version, the cipher
suites, a certificate or a name, refuses the same configuration the same way
however long a caller waits, which is why the transport-security row of
`kvtest.FaultShapes` asks for a retry class of never. This driver cannot tell
such a refusal from an outage. gRPC reports it as an `Unavailable` status, or
as a deadline to a call that waits for a connection, which is how Open meets
it. The status carries the handshake's error as text alone, `connection error:
desc = "transport: authentication handshake failed: remote error: tls:
protocol version not supported"` for a server that refuses the protocol
version: grpc-go makes the status from the error's text, so it has no details
and nothing errors.As can reach (grpc-go v1.83.2, against a listener that
refuses every handshake by its version). That text is grpc-go's own, and
grpc-go documents none of it, so this driver does not read it. It is
classified as the code says, an unavailable backend or a timeout, with a
backoff retry for a read, and a write reported ambiguous, and a caller that
follows the retry class retries a refused handshake until its own policy stops
it. What would settle it is grpc-go carrying the handshake's error in a form a
caller can read without its text.

## Criteria

criterion 41 is the lease strategy. Four strategies ship and are selectable at every
bucket width, which is what `TTL.Resolution` costs them: a strategy that
attaches to a lease adds to the resolution it publishes, a bucket's width where
it buckets and a second where it reuses on a report, and the portable
expiry-reporting contract is then satisfied at any width rather than only at the
width where the bucket holds exactly one request's requirement. The fifth, an
application-provided lease, is implemented behind the same seam and refused at
`Open`: a key on such a lease lives until the lease goes, so its
expiry is the lease's rather than the one the caller asked for, and a store
cannot report both. The default is `dedicated`, and it stays the default until
a measurement on an authoritative machine shows a pooled strategy several times
quicker. Suite `B-ET-01` is that measurement and is registered; no authoritative
run of it exists, and the etcd lease strategy says so rather than reading as though a default
had been chosen.

One property of `reuse` belongs here rather than only in its own documentation,
because a reader choosing a strategy from this table would otherwise be
surprised: a lease granted for exactly what one request needed has less than
that left a moment later, so under expiries that are all the same length the
strategy takes a lease per write. It pools when a shorter expiry follows a
longer one and the longer one's lease has left what the shorter one needs, and
not when it has left a great deal more, because a key on a much longer lease
would outlive what its caller was told. Its published resolution is a second
wider than `dedicated`'s, and that second is the one the cluster's truncated
report can hide.

Both ends together leave one report, and the arithmetic is worth stating here
because it decides whether a caller can use this strategy at all. The cluster
reports a lease's remaining life truncated to a whole second, so the only report
that clears the requirement and stays under the ceiling is the requirement and
one second more. A shorter expiry therefore has to be two seconds shorter, not
one, and the write has to arrive within a second of the grant it is reusing; a
lease granted for a longer expiry than that becomes reusable later, for the one
second it has run down to that report. A caller who cannot arrange expiries two
seconds apart gets a lease per write, and makes the requests `dedicated` makes
and no others, because a pool holding nothing that could be accepted offers
nothing and no lease is read.
`bucketed` is the strategy that pools whatever the expiries are, and its wider
window is what its wider published resolution buys. `B-ET-01` writes the
two-second step, so its `reuse` row is that strategy doing what it can rather
than the `dedicated` row under another name.

criterion 42 is the batched read. Both forms are implemented. The transaction form is
the default and is what the `batch` row's support level is written for; the
concurrent form reports `emulated-weak` instead, because a batch it answers can
contain two keys read at two different moments. A store configured with
`Config.BatchReads=concurrent` therefore disagrees with this document's `batch`
row, which is the document being written for one configuration rather than the
store being wrong, and is the same shape as `driver/redis`'s `persistent` row.

## What a three-member deployment decided, and what it could not

Everything above about a cluster was decided for a long time against three
embedded members, which are three raft nodes inside the test process. The
integration stack now carries a three-member service, and
`integrationcluster_test.go` is what runs against it under
`IQKVS_ETCD_CLUSTER`. The two files ask the same questions and are not
interchangeable, so what each of them settles is written here rather than left
to be worked out from the skips.

The deployment is shared with everybody else working on this tree, so no test
here may stop any part of it. Every failure the file needs is therefore produced
either through the cluster's own interfaces, which is a leadership transfer and
a compaction, or through the connection this process dials, which a listener of
the test's own can take away at a moment the test chooses. That is what replaces
stopping a member, and it is also what the wire-fault proxy was wanted for,
except for a cut at a chosen byte of a reply, which is still owed.

| what | decided against the deployment | what the embedded members still decide alone |
|---|---|---|
| three members | a member list of three, over the published addresses | the same, against members this process started |
| a leadership change | the term is handed from one member to another again and again while writes are in flight; every write completes or is classified as possibly applied, at least one of them is a failure the cluster could not account for, and one portable write is one request at the transport throughout | a leader that is stopped outright rather than handing over |
| a write that fails | a term that keeps moving, and a connection taken away under a request in flight, each fail a write, mark it as possibly applied and forbid retrying it, and the request count shows nothing was sent twice | a write no quorum could commit, which needs two of three members stopped |
| a watch across a lost connection | a subscription replays from the version it names, survives its connection being cut and delivers everything between the two revisions in order, on a connection the client dialled again | a member that goes away rather than a connection that does |
| a compaction past a live watcher | the cluster's own compaction, reaching a resumption as a resynchronisation that says the history was discarded | the same over one node, which is what the conformance suite uses |
| serialisable against linearizable | the option reaches the request and the default does not, counted at the transport over a live three-member deployment | the difference in the answers, which needs a member held back or a quorum taken away, and therefore a cluster the test may stop |

The last row is the one worth reading twice. A serialisable read is answered
from what the member it reached has applied, so the difference in the answers
shows up only while that member is behind. Over three members on one host that
window closed before a read could see it in every sample taken, which is
reported by the case rather than asserted away. What the deployment does decide
is that the two levels are two different requests, which is the half a driver's
option can get wrong.
