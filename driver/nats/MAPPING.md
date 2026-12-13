---
driver: nats
tier: 2
backend: NATS JetStream key-value buckets, through github.com/nats-io/nats.go; tests run github.com/nats-io/nats-server/v2 in process
backend_versions: servers with JetStream from 2.10, and 2.11 for per-key expiry; the client and server versions this module's go.mod requires, recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/nats

What each portable operation becomes in a JetStream bucket, how well it does
it, and what this driver refuses. `kvtest.CheckMapping` opens a running store,
against a server started in the test process, and holds every row to it.

A key is the subject `$KV.<bucket>.<key>` and its value is the last message on
it. The message's stream sequence is the key's revision. Reads fetch the last
message for the subject from the stream's leader, with its headers, rather than
by a direct get a replica may answer, whether or not the bucket allows direct
gets, so a connection with restricted permissions needs
`$JS.API.STREAM.MSG.GET.KV_<bucket>`. The descriptor is built from the bucket's
stream configuration, read at Open.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | a Nats-TTL header on the message, in whole seconds, which the server enforces; touching or persisting writes the value again, conditioned on the revision read | native | Expiration |
| conditional | Create, Replace | a publish with Nats-Expected-Last-Subject-Sequence set to the revision read, zero or a tombstone's for Create | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete, Revision | the revision; a publish, or a delete, conditioned on it | native | Support[version] |
| value_cas | CompareAndSwapValue | a read, a comparison, and a publish conditioned on the revision read, repeated if refused | emulated-strong | Support[value_cas] |
| counter | Increment | a read, decimal arithmetic, and a publish conditioned on the revision read, repeated if refused | emulated-strong | CounterEncoding |
| swap | Swap | a read and a publish conditioned on the revision read, repeated if refused | emulated-strong | Atomicity |
| scan | Scan, Keys, NewIterator | the bucket's key list, filtered by prefix here, with each value read as it is yielded | native | Scan.MayMiss |
| watch | Watch | an ordered consumer over the bucket, from new messages or, with FromVersion, from the revision after it | native | Watch.Tier |
| watch_values | Watch with WithValues | the message's data; without it, the consumer asks for headers only | native | Watch.ValueBearing |
| persistent | the store itself | the bucket outlives the connection | native | Durability |
| distributed | the store itself | any number of clients share a bucket | native | Consistency |
| binary_key | every keyed operation, with KeyEncoding base64url | the key encoded with unpadded url-safe base64, whose alphabet is inside the subject-token one | native | Support[binary_key] |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| exists | there is no read of a key's existence that does not fetch its message. The emulate wrapper composes one. |
| batch | JetStream has no multi-key read or write for a bucket. |
| atomic_batch | the same. |
| ordered_scan | a bucket's keys have no order. |
| consistent_scan | the key list and the values are read separately, so a scan is not one point in time. |
| snapshot | the same. |
| watch_prev | a message does not carry the value it replaced. |
| image | the stream is the image. |
| len | the bucket's message count includes history and tombstones, so it is not the number of keys, and counting them is a full listing. |
| exact_len | the same. |
| bytes | the same, for the stream's byte count. |
| exact_bytes | the same. |
| clear | purging every key is a deletion per key and not one operation; purging the stream removes the bucket's configuration's history for everyone. |
| flush | an acknowledged publish is stored; there is nothing to flush. |
| txn | there are no transactions across keys. |
| view | a message's data arrives in a buffer the client library has already handed over; there is nothing to lend. |
| empty_key | a subject token cannot be empty, encoded or not. |
| prefix_delete | a deletion per key, and not one operation. |
| prefix_len | a full listing. |

## What a caller should know that no table says

Keys are sent as they are by default, and a key a subject token cannot carry,
anything but letters, digits and `-/_=.` or one with an empty token between
dots, is refused before anything is sent. `KeyEncoding: base64url` accepts any
non-empty key and makes the bucket's keys unreadable to other clients; a store
with encoded keys skips, when listing, any key it could not have written.

Per-key expiry is offered only when the bucket allows per-message TTLs and
keeps one message per key. A bucket that keeps history has none, with delete
markers or without: the server places a marker only for a key's last remaining
message, so an expired value with an older one behind it would give way to
that older one. Touching or persisting a key writes its value again, which
gives it a new revision. An expiry past 36,500 days is refused, because the
server wraps one that ends after 2262 into the past.

A resumed watch replays what the stream still holds. A bucket keeps a bounded
history per key, and a superseded value is a change the watcher did not see,
so a resumption across any message the stream no longer holds opens with
EventResyncRequired and Compacted rather than a silent gap. A bucket keeping
one message per key resynchronises a resumption across any update.

A running watch that falls behind loses changes the same way, when a key is
written more times than its history holds before they are delivered. It is told
with EventLagged, whose Dropped is the number of stream messages missing before
the event that follows. The count is for the whole bucket, so a watch with
Prefix or Keys can be told of changes it did not ask for, and a message that
was removed undelivered is reported once a later one arrives. Messages the
watch has already had are not counted when they are superseded or purged.

A deletion and a purge arrive as EventDelete, and so does an expiry on a bucket
that places delete markers. Without markers the server removes an expired
message and no event says so. Closing the store ends a watch with ErrClosed,
over a lent connection too.

A publish that timed out waiting for its acknowledgement may have been stored,
and is reported as ambiguous. Error text carries a JetStream error's codes and
not its description, which can quote the subject and so the key.
