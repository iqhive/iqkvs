---
driver: consul
tier: 2
backend: a Consul agent's key-value store, through github.com/hashicorp/consul/api
backend_versions: agents serving the v1 HTTP API with KV transactions, 1.10 and later; the client version this module's go.mod requires, recorded for each release in compatibility.json; the hashicorp/consul image dev/integration/compose.yml pins
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/consul

What each portable operation becomes at a Consul agent, how well Consul does
it, and what this driver refuses. `kvtest.CheckMapping` opens a running store
against an agent under IQKVS_IT and holds every row to it.

A key is a path under the store's prefix. Its version is its modify index,
which the agent raises on every write that changes the key and never reuses. A
write of the value a key already holds changes nothing, and the index does not
move.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| batch | GetMany, SetMany, DeleteMany | KV transactions of up to sixty-four get-or-empty, set or delete operations, each atomic, the batch not | native | Limits.MaxBatchOps |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one KV transaction | native | Atomicity |
| conditional | Create, Replace | Create is a check-and-set at index zero; Replace is a read and a check-and-set at the index read, repeated if refused | emulated-strong | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete, Revision | the modify index; a check-and-set in a transaction that reads the key back, and a delete in a transaction that checks the index, which fails for an absent key where the agent's own delete-cas succeeds | native | Support[version] |
| value_cas | CompareAndSwapValue | a read, a comparison and a check-and-set at the index read, repeated if refused | emulated-strong | Support[value_cas] |
| counter | Increment | a read, decimal arithmetic and a check-and-set, repeated if refused | emulated-strong | CounterEncoding |
| swap | Swap | a read and a check-and-set, repeated if refused | emulated-strong | Atomicity |
| scan | Scan, Keys, NewIterator | one recursive listing, or one key listing without values | native | Scan.Snapshot |
| ordered_scan | Scan with Start, End or Reverse | the listing is in byte order; the range and the direction are applied to it | native | Ordering |
| consistent_scan | Scan with Consistent | one listing is answered at one index | native | Scan.Snapshot |
| watch | Watch | blocking queries on the prefix's listing, compared with the listing before | native | Watch.Tier |
| watch_values | Watch with WithValues | the listing carries the values | native | Watch.ValueBearing |
| len | Len | one key listing, counted | native | Support[exact_len] |
| exact_len | Len | the same, which counts rather than estimates | native | Support[exact_len] |
| bytes | Bytes | one recursive listing, summed | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same | native | Support[exact_bytes] |
| clear | Clear, on a store with a prefix | one recursive delete of the prefix | native | Support[clear] |
| prefix_delete | DeletePrefix, on a store with a prefix | one recursive delete | native | Support[prefix_delete] |
| prefix_len | LenPrefix | one key listing of the prefix, counted | native | Support[prefix_len] |
| persistent | the store itself | the servers' raft log | native | Durability |
| distributed | the store itself | any number of clients share an agent's store | native | Consistency |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| ttl | Consul has no per-key expiry. A session's TTL deletes keys only through a lock the session holds, which is a coordination primitive and not a store expiry. |
| exists | a read of a key's existence transfers its value. The emulate wrapper composes one. |
| snapshot | a snapshot is the agent's backup API, not a read. |
| watch_prev | a listing does not carry the values it replaced. |
| image | the same backup API. |
| flush | a write is in the raft log when it returns. |
| txn | a KV transaction's operations cannot depend on each other's reads. |
| view | a value arrives decoded from JSON; there is no buffer to lend. |
| empty_key | a key travels in a URL path, and an empty one names the prefix. |
| binary_key | a key travels in a URL path, so it is UTF-8 with no empty, '.' or '..' segment; an HTTP server would merge or resolve those, and two keys would name one entry. Anything else is refused before a request. |

## What a caller should know that no table says

A watch compares successive listings, so it sees states rather than writes: a
key written twice between two answers is one event, a key deleted and written
again between them is a put, and a write of the value a key already holds is no
event at all. That is the best-effort tier, and Consul keeps no history for a
watch to resume from.

Without `Consistent`, reads use the agent's default mode, which can be stale
during a leader change, and the descriptor says Eventual. A store with no
prefix has the agent's whole key-value store as its scope, and refuses Clear
and a DeletePrefix of everything.

Error text carries the agent's status code and not its body, which can quote
the key.
