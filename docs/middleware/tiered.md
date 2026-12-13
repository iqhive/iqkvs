# The tiered wrapper

`middleware/tiered` puts a cache in front of a store:

```go
import "github.com/iqhive/iqkvs/middleware/tiered"
```

Throughout this page `l1` is the cache in front and `l2` the store behind it.
Both are memory here so that the examples run; in a deployment `l2` is usually
a remote store:

<!-- preamble -->

```go
l1 := memory.NewBalancedCache(memory.Config{MaxEntries: 10000})
l2 := memory.NewBalanced(memory.Config{})
```

```go
import "time"

store := tiered.Wrap(l1, l2,
    tiered.WithL1TTL(30*time.Second),
)
defer store.Close()
```

L1 answers what it has and L2 answers the rest, filling L1 on the terms the
section on fills below gives.

## Its descriptor is not an intersection

This is the one thing to carry away from this page, because it is what a reader
of the sharded and mirror pages will get wrong here.

Under write-through and write-around, `Retention` is L2's and **not** the
weaker of the two. A tier over an evicting L1 and a non-evicting L2 loses
nothing: an L1 entry going away is a cache miss and a refill. An intersection
would set `MayEvict` on the disagreement, and `Require` with `NoEviction` fails
on exactly that, so a caller who needs a store that does not discard data would
be refused by a store that does not discard data.

Worse than the false refusal is the false licence. The conformance suite reads
`MayEvict` as permission for a value to disappear without being deleted, which
is the one defect a read-through tier must not have. A tier that published
`MayEvict` would tell its own test suite to stop asserting the property the tier
exists for.

`Durability` follows retention and is L2's under those two policies. Under
write-back both are the weaker of the two tiers', durability is no better than
`ProcessLocal`, and an invalidation feed makes retention `MayEvict`, for the
reasons the section on write-back below gives.
`Consistency` is the weaker of the two and **never better than `Eventual`**,
whatever the tiers are and whichever invalidation mechanism is in use, because
none of the mechanisms is both exact and synchronous. This wrapper never claims
global linearizability, and that is a rule about a descriptor field rather than
a sentence on a page.

Limits are the tighter of the two, because every value this store serves has
been through L1.

## Where each operation runs

| Operation | Tier | Why |
|---|---|---|
| `Get`, `GetString`, `Append`, `View` | L1, then L2, filling L1 as below | read-through |
| `Set`, `Delete`, `SetTTL`, `SetMany`, `DeleteMany` | the write policy | below |
| `Increment` | L2, L1 entry removed | an increment served by a cache is a lost update |
| `Create`, `Replace` | L2, L1 entry removed | a key's absence is a fact about the store, not the cache |
| `GetVersioned`, `Revision`, `CompareAndSwap*`, `Swap` | L2 | a version token that is not L2's means nothing |
| `Txn` | L2, keys written removed from L1 on commit | the window is staleness, which the consistency accounts for |
| `Scan`, `Keys`, `NewIterator`, `Watch` | L2 | L2 is what this store holds |
| `Clear`, `DeletePrefix` | L2, then L1 emptied or its prefix deleted | refused over an L1 that cannot remove the same keys, which would go on serving them |
| `Len`, `Bytes`, `LenPrefix` | refused | a key in both tiers is one key and a sum counts it twice |

## One L2 read per key, however many callers missed

The single flight on the fill is a correctness requirement rather than an
optimisation. N concurrent misses on one key that became N L2 reads would be N
chances to fill L1 from N different moments, and the last of them to land is the
one L1 keeps — which is not necessarily the newest.

A read that joins a fill already in flight is given what the fill produced, the
value it read or its failure, only if nothing counted a change in the key's
stripe (see below) between the read that began the fill looking at L1 and this
read doing so. Otherwise the fill may have read L2 before a write through the
tier that returned before this read began, so this read reads L2 once for
itself, under its own context, without filling L1, and returns neither the value
that write replaced nor the failure of a read made before it; where its own
context has ended, it returns that context's error and does not read L2. A
change to another key in the same stripe costs such a read that one extra L2
read.

## A fill takes L2's expiry, or does not fill

After a fill has read a value it asks L2 how long the value has left, and L1's
copy expires then, or at the bound if that comes first. A value L2 says has no
expiry, or one from an L2 that holds no expiry, is held under the bound alone.
Any other answer leaves L1 as it was, and the read still returns the value it
found: L2 says the key is missing, because it expired or was deleted after the
read; the expiry is due; the question fails or times out; or L2 can give a value
an expiry and has no way to report one. These used to be taken for "no expiry",
and L1 went on serving a value L2 had expired, until the bound or, with no
bound, for as long as L1 kept it. A fill left undone sends the next read of the
key to L2 as well. Over an L2 that holds expiries and cannot report them, no
read fills L1, with the bound or without it, and L1 holds only what the tier's
writes under write-through and write-back, and `GetAndTouch`, put there.

What L1 can hold decides as well. Under the bound every copy needs an expiry,
the bound's or a shorter one, so over an L1 that cannot hold an expiry no read
fills L1, whatever L2 is, and no write-through write is copied into it. With no
bound, a value L2 says has no expiry, and every value from an L2 that holds
none, is cached with no expiry, which any L1 holds, and a value with an expiry
only by an L1 that can hold one. So over an L1 that cannot hold an expiry, with
no bound, a read fills L1 only with a value L2 says has no expiry, or with any
value from an L2 that holds none. The descriptor's notes say which of these the
tier does, and its note on the single flight says whether a read fills L1
never, always, or only where the first note says.

## A lock for each key's L1 entry

Each change the tier makes to one key's L1 entry, a write's, a removal or a
fill, is made under a lock for the key, one of 256 striped locks, and each but
a fill is counted. A fill writes L1 only if nothing counted a change for the
key after its read looked at L1, and `GetAndTouch`'s refill only if nothing did
after `GetAndTouch` took the count, which it does before it flushes what
write-back is holding and asks L2, so that neither puts back a value older than
what a write through the tier, a removal or an invalidation left. Emptying L1
and deleting a prefix from it count a change for every key, so that a fill that
read L2 before them does not land after them.

A write-through write takes the count before it writes L2, and copies its value
into L1 only if nothing has counted a change for the key since; otherwise it
takes the key out of L1. A change counted in between, another write's copy or
removal, an expiry call, an invalidation, a `DeletePrefix` or a `Clear`, may
have been made after the write reached L2, and the copy, made whatever had
changed, used to put back over it a value L2 had replaced, deleted or expired,
for as long as L1 kept it.

The cost is that a change waits for a change to any key that shares its stripe,
for that change's L1 round trip, and that a write-through write that races a
change to its own key or to another in its stripe leaves its key out of L1, so
that reads of the key go to L2 until one fills L1 or a later write copies it
there. Over an L2 that holds expiries and cannot report them no read fills L1,
so that lasts until the next write whose copy is made. No benchmark has
measured either.

## A write-through write's copy in L1

A write-through write's copy is given the expiry the write named, or the bound
if that comes first, and a write that names none is copied with no expiry but
the bound. That is so over an L2 that gives such a write an expiry of its own
as well, as a store `iqkvs.DefaultTTL` built does, and there L1 serves the value
after L2 has expired it, until the bound or, with no bound, for as long as L1
keeps it.

A copy's expiry, a fill's as well, is counted from when L1 takes the copy, so L1
may serve the value after L2 has expired it by as long as passed between L2
taking the write, or answering the fill's question about the expiry, and L1
taking the copy, a wait for the key's lock that the caller's context does not
end included; and by as much again as L1 adds to the expiry where it rounds one
up to the resolution it publishes or raises it to the shortest it publishes, as
the memcached driver rounds one up to a whole second.

Where L1 does not take a write's copy, it keeps what it held, which may be the
value the write replaced, and serves it until it expires or, with no bound, for
as long as L1 keeps it, and the write returns success, because L2 has it. L1
refusing the value, as one beyond the value limit L1 publishes, which is also
the tier's; the caller's context ending before L1 is changed, over an L1 that
refuses a change under an ended context, as the memory engine does by default;
and a write with an expiry over an L1 that cannot hold one, where L1 holds an
earlier write's copy, each do that, and so does a failure of the removal a write
makes in its copy's place. These are open.

## Write policies

```go
store := tiered.Wrap(l1, l2, tiered.WithWritePolicy(tiered.WriteAround))
```

- **Write-through** (the default) writes to L2 and then to L1, and returns once
  L2 has the write. What L1's copy holds, and what L1 keeps where it does not
  take one, are above.
- **Write-around** writes to L2 alone and removes the key from L1, so the next
  read is answered by L2 and fills L1 from what L2 holds then, where a read
  fills L1 at all (above). It is what a write-heavy workload wants: writing
  through a cache nobody reads is work spent on a key nobody asked for.
- **Write-back** is an experiment. See below.

A write L2 fails ambiguously may have been made, so under write-through and
write-around it takes the key out of L1, and the caller is still given L2's
error. Every operation that changes a key does this, a batch, a transaction, a
prefix delete and a clear included, and it does so after the caller's context
has ended as well. The next read asks L2, so it settles what happened. One case
stays open: a request still on its way to L2 when that read is made lands after
it, and L1 then serves the older value until it expires or is invalidated.

`SetMany` and `DeleteMany` report a failure as an `iqkvs.BatchError` that names
the items that failed by position, says whether any was applied, and is
ambiguous if any item was. Under write-back they do not; see below.

## Invalidation, four ways

<!-- fragment: four mechanisms side by side; three are options and the fourth is a call on a store built above -->

```go
tiered.WithL1TTL(30 * time.Second)   // bounded entries; needs nothing from the backend
tiered.WithWatchInvalidation()       // L2's own watch, one goroutine
tiered.WithInvalidationFeed(feed)    // a feed the backend pushes, such as Redis client tracking
store.Invalidate(ctx, "a", "b")      // an explicit call
```

A feed that fails, or that reports a reset, a lag or a required resync, empties
L1 rather than carrying on: those events say that some unknown set of keys
changed, and a cache nobody is invalidating is worse than no cache. An L1 whose
feature set offers no `Clear` cannot be emptied, so over one those events leave
every entry in place, and the descriptor's notes say so.

A feed that ends is subscribed to again, whether it failed or not, until the
tier is closed. The pause before each attempt starts at about a tenth of a
second and grows to a few seconds while the feed delivers nothing, and L1 is
emptied before each attempt, because what changed in between was reported to
nobody. A change made between that and the new subscription taking hold is still
missed, so a tier that cannot accept that sets `WithL1TTL` as well.

A tier with no mechanism and no bound is one whose staleness has no bound
either, and its descriptor says so in its notes.

## Write-back, and what it costs

### Known defects; do not use it in production

Reviews of write-back found these, and they are not fixed in this release; a
rework of the mode did not yet survive review:

- A waiting write with an expiry, of a value L2 would refuse for good, whose
  deadline passes before the flush, takes away the earlier acknowledged write it
  replaced without reporting it; so does a read that finds the newest waiting
  write expired.
- While L2 fails writes, every write of any key flushes every key held, so L2
  traffic grows with the square of the writes, and the tier holds the writes of
  every key written, with no bound.
- A flush sends its L2 writes one after another under one caller's context, with
  no bound for each: one L2 write that never answers holds every flush, every
  write that reaches the limit waits out its deadline, and `Close` with no
  deadline does not return.
- A `SetTTL` with an expiry that is not positive goes straight to L2; over an L2
  that takes it, the older waiting write is later flushed over it.
- While one key's write fails, `Expiration`, `Touch`, `Persist`, `GetAndTouch`,
  `Scan`, `Keys`, `NewIterator` and `DeletePrefix` fail for every key.
- `SetMany` and `DeleteMany` report a joined error, not an `iqkvs.BatchError`
  naming the items that failed.
- A plain write over an L2 that gives such writes an expiry of its own
  (`iqkvs.DefaultTTL`) is held in L1 with none, so L1 serves it after L2 has
  expired it.

```go
store := tiered.Wrap(l1, l2, tiered.WithWriteBack(1024))
```

`WriteBack` is not reachable through `WithWritePolicy`, which panics on it. It
is reached through `WithWriteBack`, which says in its own name what it costs:
until something flushes it, an acknowledged write has reached L1 and this
process and not L2, so the store may genuinely lose a write it told a caller it
had taken.

The descriptor says so rather than this page saying it. `Retention` and
`Durability` become the weaker of the two tiers': until the flush a write has
reached L1 and not L2, and after it the lasting copy is L2's. `Durability` is
also no better than `ProcessLocal`, whatever the tiers are. What says that a
write is waiting for the flush lives in this process's memory, and for a delete
it is all there is: L1 no longer has the key and L2 still has its value, so a
process that ends before the flush leaves that value to be read again. So
`Require` refuses a caller who asked for either when one of the tiers does not
promise it, and a caller who asked for a write to reach more than this
process's memory; an L2 that promises nothing leaves the tier promising
nothing; and every capability whose result depends on what L2 currently holds
is dropped — the counter, the conditional writes, the versions,
compare-and-swap, swap, transactions, the indivisible batch, and watching.

An invalidation feed, L2's watch among them, removes from L1 values that are
waiting for the flush, and a waiting value L1 no longer has is taken to be gone,
as an evicted one is: a read before the flush forgets it and the flush leaves it
out. So a write-back tier with a feed publishes `MayEvict` whatever its tiers
promise. `Invalidate` does the same to a key it names, and is not counted
against retention because the caller asked for it; flush first to keep the
write.

Without a feed, retention is what the tiers promise, and that is true only
because nothing else the tier does loses a waiting write. Under the key locks a
fill does not write over a waiting write, `Touch`, `Persist` and `GetAndTouch`
leave one alone, and a read asks L1 again under the lock before it takes one to
be gone. One flush writes to L2 at a time, and each write it has taken counts as
waiting until L2 has it; a `Clear` counts what it discards as waiting until L2
has been cleared, and keeps it if L2's `Clear` fails. A `DeletePrefix` over an
L1 that cannot delete by prefix, which it therefore empties, flushes and then
holds write-back writes out from a second flush, of what was written since, to
emptying L1, and a write recorded once `Close` has begun flushes itself. What
can still take a waiting write out of L1, or lose it, is its expiry,
`Invalidate`, a `Clear` or a `DeletePrefix` of its prefix that overlapped it, L1
evicting it, a feed, L1 losing what it held, L2 refusing it for good at a
flush, and more writes of its key than it keeps, made while flushes failed to
write the key, followed by L2 refusing every write the key kept for good, below,
each of which the flush reports, and each is the caller's doing or is in the
descriptor.
The concurrency and loss cases need distinct checks: waiting-write expiry,
permanent L2 refusals, bounded write chains and L1 removal errors must not be
inferred from ordinary read/write conformance. The relevant tests are in
`middleware/tiered/race_test.go`, `writeback_test.go`, `descriptor_test.go` and
`tiered_test.go`.

That costs waiting, which no benchmark has measured. `Flush`, `Clear`, a write
that reaches the limit, and each operation that flushes before it asks L2 (the
enumerations, the expiry calls, `Expiration` and `DeletePrefix`) wait for a
flush already in progress, whether or not they have anything of their own
waiting, until that flush ends or their own context does. One whose context ends
first returns the context's error and takes nothing more, so a write that was
waiting is left to the flush that had taken it or to the next one. A write that
reached the limit has been written to L1 and recorded by then, so its error says
it may have taken effect (`IsAmbiguous`), as it does when L2 fails to take what
its flush sends, unless that flush dropped the write itself, below. `Close`
waits for the flush to end. A `DeletePrefix` over an L1 that cannot
delete by prefix holds every key's lock from its second flush through L2's
prefix delete to emptying L1. For that long every change to L1 waits for it
whatever the key, a write-back write and a fill included, and so does a read of
a key with a write waiting; a caller's context does not end that wait, except
that a reader waiting for a fill leaves by its own.

A write-back write that names an expiry is given a deadline on the tier's clock
(`WithClock`, the wall clock by default) when it is acknowledged, before L1 is
written, and L1 holds it under the whole expiry on L1's own clock. A read is
answered by L1 while L1 has the value. Once L1 no longer has it, a read made
while the write is waiting, or while the flush in progress is writing it, is
decided by the deadline. If the deadline has passed, or is no further ahead than
the expiry resolution L1 publishes, the key reads as absent and a delete of the
key waits in the write's place for the next flush, which makes it on L2, unless
the flush in progress had taken the write and drops it, below; otherwise the
write is taken to be gone, as an evicted one is. The flush gives L2 what is left
of the expiry on the tier's clock when it reaches the write, or a delete when
nothing is left, and L2 measures what it was given on its own clock from when
the flush's write arrives. A program whose L1 runs on a clock of its own hands
the tier the same one with `WithClock`.

What decides whether the clocks agree is how far each advances, and not what
each reads: L1 expires the write once its clock has advanced by the expiry since
L1 took it, and the deadline passes once the tier's clock has advanced by the
expiry since the tier took it, just before. A fixed offset between them changes
nothing. On clocks that advance alike, L1 expires the write up to the resolution
it publishes before or after the deadline, as a coarse clock whose reading lags
by up to that much does, and until then it serves the value, after the deadline
as well. Once L1 has expired it, a read before the flush has written it answers
absent and leaves the delete waiting, so the key goes on reading as absent and
L2 loses the value at the next flush, including where the flush in progress had
taken the write and gives L2 the value with what it found left, unless that
flush drops the write because L2 refuses it for good, when the delete goes with
the write and the key reads as L2 has it after the drop, below. A write the
flush gave L2 before any read found it expired is L2's: L2 keeps it past the
deadline by as long as the flush's write took to arrive, and by as much again as
L2 adds to what it was given where it rounds an expiry up to the resolution it
publishes or raises it to the shortest it publishes, as the memcached driver
rounds one up to a whole second, and a read in that time returns it. Where the
clocks do not advance alike, the tiers' clocks win over the deadline. If L1's
clock advances further than the tier's between the write and a read, by more
than that resolution, as one that jumps forward or runs fast does, L1 expires
the write before its deadline, and a read before the flush takes it to be gone
and forgets it, so the read after that returns what L2 holds, which may be the
value the write replaced. If L1's clock advances less, L1 serves the value after
the deadline until its own expiry, after the flush as well as before. And L2
expires what the flush gave it earlier or later than the deadline as its clock
advances further or less than the tier's from the flush on.

A write under write-back that L2's descriptor says L2 refuses is refused before
it is acknowledged: a `Set`, `SetTTL` or `Delete`, or an item of `SetMany` or
`DeleteMany`, whose key is beyond the limit L2 publishes, or empty where L2
offers no empty key (`CapEmptyKey`), and a `Set`, `SetTTL` or item of `SetMany`
whose value is beyond the limit L2 publishes, whose expiry is longer than the
longest L2 publishes (`TTL.Max` in its descriptor), or which names an expiry
where L2 takes none. An expiry where L2 takes none is refused first, with the
unsupported error write-through gives it before L2 is asked anything. Then the
key, the value and the expiry are checked in that order, which is the order the
etcd driver, the one driver in this repository that publishes a longest expiry,
checks them in, so that a write beyond more than one of them is refused for what
write-through over that driver refuses it for. Each is refused as invalid and
never to be retried, naming L2's driver and the write's own operation, and
wrapping `ErrInvalidKey` or `ErrKeyTooLarge` for a key, `ErrValueTooLarge` for a
value and `ErrInvalidTTL` for an expiry, as the drivers named next refuse a key
or a value and the etcd driver an expiry. The etcd, memcached, redis, goredis,
bbolt, pebble, file, nats, bigtable, dynamodb, consul and firestore drivers
check a delete's key as they check a written one. The memory engine does not: it takes a
`Delete` of a key beyond its key limit, so over it such a delete is refused
under write-back where write-through passes it on and it succeeds. That key is
beyond the limit the tier publishes, which is the tighter of the two tiers'. A
refusal L2's descriptor does not predict is left to the flush, below: of a key
carrying bytes an L2 without `CapBinaryKey` refuses, as memcached without a key
encoder refuses whitespace and control bytes, since the descriptor does not say
which bytes, and of a write inside every limit L2 publishes that L2 refuses all
the same.

A waiting write that L2 refuses at a flush as invalid, unsupported, internal or
full, with a retry class of never and not ambiguous, or with no classification
and a sentinel the error model classifies as invalid or unsupported, is one
whose refusal L2's driver says retrying cannot help, and that flush drops it: it
is no longer waiting, and the flush reports it as a write that did not take
effect, naming its operation and not its key. The flush takes the driver's
classification as given; below is what that costs where a driver gives it to a
refusal that clears. A write that replaces a waiting write of its key keeps that
one behind it, and that one keeps the one it replaced, and so on back to the
oldest write of the key L2 has not taken, as far as the bound below allows.
Where a flush drops the newest, it writes to L2 in that one's place the write
that one kept, with what is left of its expiry; if L2 refuses that one for good
as well, the flush drops it too and writes the one it kept, and so on, newest
first, until L2 takes one or none is left. So the key ends as the newest of them
that L2 takes, as under write-through, where a refused write leaves what the
write before it wrote, and each write the flush drops is one L2 refused and the
flush reported. If L2 fails to take one of them for now, none is dropped, and
the refused write waits again with every write it kept behind it, behind any
write of the key recorded while that flush had them that is still waiting when
it ends: a newer write, or the delete a read left because the refused write's
expiry had passed, above, which the next flush makes first. A newer write that a
read has forgotten by then, because `Invalidate`, an eviction or a feed took it
out of L1, is not waiting, and leaves them waiting as they were. Where the write
ahead of them is the read's delete and L2 takes it at the next flush, the key
ends absent, and none of them is written to L2 or reported, as where no read
found the refused write expired and the next flush comes after its deadline, and
so makes a delete in its place. The dropped write is taken out of L1 unless a
newer write of the key is waiting, so that the key reads as L2 has it: the
newest write the dropped one kept that L2 took, where there was one, and
otherwise what L2 held before.

A delete a read left waiting in the dropped write's place because its expiry had
passed, above, goes with it: the flush takes it away when it drops the write,
whether it is waiting or kept behind newer writes of the key made since, and a
read that found the write waiting before the drop and decides after it that the
write has expired leaves none. The expiry is the dropped write's, and the write
did not take effect; kept, the delete removed from L2 at the next flush what the
drop had left there, and the key read as absent. A read that finds the write
waiting and expired answers absent, whether it decides before the drop or after
it, as a read that finds it in L1 before the drop answers with its value.

A key written many times between flushes therefore holds every write of it L2
has not taken, and not only the newest, up to a bound. The limit `WithWriteBack`
sets counts each write recorded since a flush last took what was waiting, so a
key written that many times flushes at the last of them, as that many keys
written once each do; a key a flush failed to write counts once more, however
many writes it keeps. A key keeps no more waiting writes than the limit, and
never fewer than two. A write of a key that already keeps that many flushes
first, waiting for a flush in progress as a write at the limit does, so that the
key's writes reach L2 before it is made; where its context ends while it waits,
it is not made, and its error says so, not ambiguous. Where that flush fails to
write the key for now, the write is made all the same and the key's oldest
waiting write is let go, and so it is where a merge of the writes a failed flush
puts back with those made meanwhile, or writers racing past that flush, would
take the key beyond the bound. A write let go is lost only where L2 then
refuses for good every write the key kept, and the flush that drops the last of
them says that earlier writes were lost with it; otherwise a newer write that L2
took has replaced it, as it would have under write-through. Refusing the write
instead would leave a key L2 fails to take for now no way to be written again,
smaller or as a delete, which L2 may take.

A flush still tries the newest write first, so where L2 takes it the flush makes
one round trip for the key, whatever the key holds behind it. No benchmark has
measured what counting every write, or flushing before a write of a key at its
bound, costs a key written many times between flushes. Retaining only one predecessor would lose earlier writes if L2 permanently
refused both the newest write and that predecessor. The bounded chain lets a
flush try retained earlier writes and report any writes that had to be shed.

The removal from L1 is made under the caller's values but not its cancellation
or deadline, bounded by the fill timeout (`WithFillTimeout`), so a caller whose
context ends during the flush does not leave the value in L1. It needs the key's
lock, which a flush does not take while it writes to L2, so the caller whose
flush dropped the write makes it once that flush has ended and let the next one
begin, and until then a read may return the dropped value from L1, a read by a
caller whose own flush waited for that one and has returned included. If L1
fails to make it, the flush reports L1's failure, and each later flush makes the
removal again until L1 makes it or a newer write of the key is waiting; until
then L1 may go on serving the dropped value. Later flushes do not otherwise fail
over a dropped write.

Who is told is the caller whose flush dropped the write. A write whose own flush
drops it is told that it did not take effect, with the drop's report first. A
write that reaches the limit and whose flush dropped only other writes, failing
in no other way, is told that it may have taken effect, as a conflict with a
retry class of unsafe, carrying the reports. It was written to L1 and recorded
as waiting, where a read finds it, and from then on it fares as any waiting
write does: a flush writes it to L2, or drops it where L2 refuses it for good
and tells that flush's caller, or a newer write of its key replaces it before a
flush takes it. In the last case it is not necessarily in either tier when its
own flush returns. Where that flush dropped every write of the key newer than
this one, it wrote to L2 in their place the newest of the key's older waiting
writes that L2 took, which is this one unless a read's delete for an expiry
waited between them, and took the key out of L1; where L2 refused this one for
good as well, this one's error says that it did not take effect, with its drop's
report first. And where the key was given more writes than it keeps while
flushes failed to write it, this one may have been let go, and is lost where
that flush drops every write the key kept, as above. `Flush` and `Close` return
the reports. A `Flush` whose flush did nothing worse than drop writes then
pushes L2's own buffers, as it does after a flush that dropped nothing, and
where L2 fails to, that failure comes ahead of the reports; a `Flush` whose
flush failed in another way, or whose removals from L1 failed, returns that
failure without pushing them, and a `Flush` made again pushes them once its
flush does nothing worse than drop writes and none of its removals from L1
fails, those it makes again because L1 failed them before (above) included:
while L1 goes on failing one, no `Flush` pushes them. Any other operation that
flushes before it asks L2, and whose flush did nothing worse than drop writes,
does not run: its error names its own operation, is classified as a conflict,
not ambiguous and to be retried at once (`IsRetryable`), and carries the
reports, and the same call made again runs, because the drop is not repeated.
Every other failure leaves the write waiting for the next flush: a timeout, an
L2 that could not be reached or is closed, a conflict or a corrupt value, a
refusal whose retry class is not never, as one from a store that is full for now
is, a failure classified unknown, whatever its retry class, or classified by
nothing, and one that may have taken effect. Where one flush both drops writes
and fails in another way, or L1 fails to take a dropped write out, its error is
classified by that failure, after which a retry may succeed, unless the flush
dropped the caller's own write, and carries the reports as well. The error model
reads the first classification in a joined error, so a failure that carries
none, of L2's to take a write the flush sent or to push its buffers after drops,
or of L1's to make a removal, is given one before it is joined: the kind of its
context or network error, or else of its sentinel, and, because the request was
sent, one that may have taken effect, with a retry class of unsafe. The reports
keep their own sentinels, which `errors.Is` finds through any of these errors,
so a caller reads the kind and `IsAmbiguous` rather than matching a sentinel.

Because the flush takes the driver's classification as given, a driver that
classifies as never to be retried a refusal that clears has the flush drop, and
report, acknowledged writes L2 would take once it had cleared. The refusals of
that kind known in this repository, from the etcd, redis, goredis and memcached
drivers, are now classified otherwise, as below.

A flush made while an etcd L2's quota is exhausted drops nothing for the quota.
The etcd driver classifies the refusal of a write it sent as full and
ambiguous, with a retry class of unsafe, because etcd applies the write that
crosses the quota and then gives it the same refusal as the writes it refuses
unapplied; and it classifies the refusal of the lease a write with an expiry
needs, which it asks for before sending the write, as full, not ambiguous and to
be retried after a pause, because that write certainly was not stored. Neither
is a refusal for good, so each waiting `Set`, with an expiry or without, waits,
and the next flush sends it again, which stores it whether or not etcd had.
etcd takes deletes meanwhile, so a waiting `Delete` is written. Every flush fails
with L2's error while the quota is exhausted, and so does every operation that
flushes before it asks L2, and `Close`, and a write that reaches the limit is
told that it may have taken effect; once an operator gives the cluster room, the
next flush writes what was waiting.

The refusals the redis and goredis drivers know to clear do not drop a write
either. They classify `NOREPLICAS`, `MISCONF`, `BUSY`, `LOADING`, `READONLY`,
`MASTERDOWN`, `CLUSTERDOWN`, `TRYAGAIN` and a server at its connection limit,
each a refusal the server makes before running the command, as unavailable and
to be retried after a pause, and a write L2 refuses with one of them waits for
the next flush. So does a write the memcached driver's server refuses because it
is out of memory, over the text, meta and binary protocols, which the driver
classifies as full and to be retried after a pause: a server started with `-M`
gives that reply to a `Set` while it is full, and takes the same `Set` once
items have been deleted to give it room. Every flush while the condition lasts
fails with L2's error, as for any failure that leaves a write waiting.

Whatever the driver, a refusal it classifies with any retry class but never, or
as one that may have taken effect, whatever its kind, leaves the write waiting,
served from L1, and the next flush sends it again. Sending it again is safe
whether or not L2 took it the first time: a flush sends a whole value, a whole
value with what is left of its expiry, or a delete, none of which depends on
what L2 holds, so a second sending leaves L2 as the first did, but for the
expiry being counted from the second.

And a write L2 refuses every time with a failure classified unknown, inside the
limits it publishes, still waits: every later flush fails with L2's error, and
so does every operation that flushes before it asks L2, and `Close`. Unknown is
left waiting even where its retry class is never, because unknown is the kind a
driver gives a failure it does not recognise, and never is the class this
repository's drivers give it then, which says nothing about the write: dropping
on it would drop writes on any failure a driver did not anticipate, those that
clear included. The case known in this repository is memcached as L2 through
the adapter. The server in its integration stack refuses values smaller than the
item size limit the driver publishes for it, and the driver classifies that
refusal as unknown through the adapter, which leaves the write waiting; as
internal over the text and meta protocols, and as invalid over the binary
protocol with the status for a value too large, each never to be retried, which
the flush drops. Over the binary protocol the server also refuses such a value
with the status it gives when it has no memory, which the driver classifies as
full and to be retried after a pause, because the status does not say which of
the two it is. That leaves the write waiting, and every later flush fails with
it, until the value is written again smaller or the server is given more
memory.

A key whose writes L2 fails to take for now keeps no more of them than the
limit, and never fewer than two, above, so a key written many times while that
lasts holds a bounded number of values; and it counts once against the limit,
however many it keeps, so that the other keys' writes are flushed together as
before, a flush in every limit of them failing with the key's failure.

`Retention` and `Durability` are unchanged. A drop takes away an acknowledged
write, the dropped one, which the flush reports, whether or not the refusal
would have cleared: the writes it kept are written in its place or dropped and
reported in turn. And where a key was given more writes than it keeps while
flushes failed to write it, a flush that drops every write it kept takes away
the ones let go as well, and reports that too. The notes state both, and the
classification the flush goes by, as the write-back publishing rules's reconsideration trigger asks of
any path that loses a waiting write if retention is to stay what the tiers
promise.

A value written under write-back is held in L1 under its own expiry and not
under the `WithL1TTL` bound, before the flush and after it, so the bound does
not limit how stale a read of it can be. The descriptor's notes say so.

Nothing runs on a timer. Pending writes reach L2 when the limit is reached,
counted as above, when a write is made of a key that keeps as many writes as it
may, when `Flush` is called, before an enumeration, a `DeletePrefix` or an
operation on a key's expiry, and at `Close`; `Clear` discards them instead. `Pending()` is how
many keys have an acknowledged write that L2 has not yet acknowledged, a write
the flush in progress is sending, or a `Clear` in progress has taken, included,
which is the size of what this store would lose if the process ended now.

## Statistics

`Stats` reports this wrapper's own traffic, with `Hits` counting what the tier
answered. `L1Hits()` is what it answered without touching L2, which is the cache
hit rate a tiered deployment is tuned on and which `iqkvs.Stats` has no field
for, because a store with one backend has no such distinction to report.

## The records

the tiered descriptor
settles the descriptor and what write-back costs, except for one part of its
decision (5ii): it made write-back's `Retention` and `Durability` L1's.
the write-back publishing rules
supersedes that part with what this page describes, and records what keeps a
waiting write.
the composite publishing rules
settles what every composite publishes, counts and closes.
