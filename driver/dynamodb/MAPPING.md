---
driver: dynamodb
tier: 2
backend: Amazon DynamoDB, through the aws-sdk-go-v2 dynamodb service client; DynamoDB Local for the integration tests
backend_versions: the DynamoDB API as the aws-sdk-go-v2 dynamodb module this module's go.mod requires speaks it, recorded for each release in compatibility.json; DynamoDB Local at the digest dev/integration/compose.yml pins
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/dynamodb

What each portable operation becomes in DynamoDB, how well DynamoDB does it,
and what this driver refuses. `kvtest.CheckMapping` opens a running store
against DynamoDB Local under IQKVS_IT and holds every row to it.

The table is section 33's default schema: a string partition key `pk`, and on
every item this driver writes, the value in `v` (binary), the write counter in
`ver`, a random number identifying this life of the key in `life`, and the
expiry in `exp`, unix seconds. Every condition that asks whether a key is there
asks whether it is live, against this driver's clock.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | exp, judged on every read, condition and scan filter; DynamoDB's time to live removes a lapsed item when it gets to it, which can be days | emulated-strong | Expiration |
| exists | Exists | GetItem projecting pk and exp, so the value is not transferred | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | BatchGetItem, a hundred keys a request; BatchWriteItem, twenty-five writes a request; an unprocessed item reported at its position | native | Limits.MaxBatchOps |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | TransactWriteItems, up to a hundred items | native | Atomicity |
| conditional | Create, Replace | UpdateItem with a condition that the key is absent or lapsed, or live | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete | life and ver as a sixteen-byte token; UpdateItem or DeleteItem conditioned on both | native | Support[version] |
| value_cas | CompareAndSwapValue | UpdateItem conditioned on v equal to the old value | native | Support[value_cas] |
| counter | Increment | GetItem, decimal arithmetic, and UpdateItem conditioned on the life and counter read, repeated if refused | emulated-strong | CounterEncoding |
| swap | Swap | UpdateItem returning the item as it was | native | Atomicity |
| scan | Scan, Keys, NewIterator | Scan, a page a request, filtered by begins_with and by expiry | native | Scan.MayMiss |
| persistent | the store itself | the table outlives every client | native | Durability |
| distributed | the store itself | any number of clients share a table | native | Consistency |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| ordered_scan | a table scan visits partitions in no order the caller can use. |
| consistent_scan | a scan is a sequence of pages, each read separately. |
| snapshot | the same; point-in-time recovery is a table restore, not a read. |
| watch | DynamoDB Streams is another API, with its own shards and its own retention. |
| watch_values | there is no watch. |
| watch_prev | there is no watch. |
| image | a table export is an operation on the table, not on the store. |
| len | the only count is a scan of the whole table. |
| exact_len | the same. |
| bytes | the table's size is updated every six hours or so. |
| exact_bytes | the same. |
| clear | deleting every item is a scan and a write per item. |
| flush | a write is durable when it returns. |
| txn | TransactWriteItems has no reads that later writes can depend on. |
| view | a value arrives decoded from JSON; there is no buffer to lend. |
| empty_key | DynamoDB refuses an empty partition key. |
| binary_key | a string partition key must be valid UTF-8, and the SDK sends it as JSON, where other bytes would become replacement characters and two keys could name one item. A key that is not UTF-8 is refused before any request. |
| prefix_delete | a scan and a write per item. |
| prefix_len | a scan of the whole table. |

## What a caller should know that no table says

A scan reads every item of the table and filters after reading, so a scan with a
prefix costs what a scan without one does.

A batch write puts whole items, which begins a new life for every key it
writes; a version token read before a batch write never matches after it. An
item DynamoDB leaves unprocessed is reported at its position in a BatchError
and is not retried here.

Every write is sent once, whatever retries the SDK configuration or a lent
client asks for. A write that failed and may have been applied says so in its
error, and a throttled one is reported as a capacity failure rather than waited
out. Reads keep the retries the caller configured.

Without ConsistentRead a read may not see a write that has returned, and the
descriptor says Eventual. A table whose time to live does not name `exp` never
has a lapsed item removed; reads treat it as absent regardless.

Error text carries a service error's code and not its message, which can quote
the request and so the key.
