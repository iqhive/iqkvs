---
driver: bigtable
tier: 2
backend: Google Cloud Bigtable, through the Cloud Bigtable data API v2, and the gcloud emulator and bttest for tests
backend_versions: any instance the data API v2 serves; the cloud.google.com/go/bigtable version this module's go.mod requires, recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/bigtable

What each portable operation becomes in Bigtable, how well Bigtable does it,
and what this driver refuses. `kvtest.CheckMapping` opens a running store,
against bttest in every build, and holds every row to it.

A key is a row. Its value is the latest cell of the value column, `cfn:cn`
unless configured, which is the incumbent's layout, and its counter is the
latest cell of the counter column, `cfn:ctr` unless configured. Every write
to a key is one row mutation, and Bigtable applies a row mutation whole. The
descriptor is built from configuration: whether the app profile routes to
several clusters is something the data API cannot report, so the caller says
it, and the table's garbage-collection policies are not read, because that
needs the admin API.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| exists | Exists | ReadRow with the column filters and StripValueFilter | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | ReadRows over a RowList; ApplyBulk, a chunk of BulkChunk rows per request, with each row's failure reported at its position | native | Limits.MaxBatchOps |
| conditional | Create, Replace | CheckAndMutateRow with a predicate that matches the key's value or counter cell | native | Atomicity |
| value_cas | CompareAndSwapValue | CheckAndMutateRow with the latest value cell filtered by a value range from the old value to the next string after it, which is exact for any bytes | native | Support[value_cas] |
| counter | Increment | ReadModifyWriteRow increment, big-endian signed 64-bit; a key holding a value is refused by a read first, and a result that wrapped is undone by a second increment of the negated delta | native | CounterEncoding |
| scan | Scan, Keys, NewIterator | ReadRows over a row range with RowsLimit of ScanPage, resuming after the last row key | native | Scan.Ordered |
| ordered_scan | Scan with Start, End or Reverse | row keys are in byte order; reverse is ReadRows with reversed set | native | Ordering |
| persistent | the store itself | the table outlives every client | native | Durability |
| distributed | the store itself | any number of processes share a table | native | Consistency |
| binary_key | every keyed operation | a row key is bytes | native | Support[binary_key] |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| ttl | Bigtable has no per-key expiry. A column family's garbage-collection policy applies to every cell of the family, is enforced when compaction reaches it, and leaves the cell readable until then, so it is not an expiry and is never presented as one. |
| atomic_batch | a mutation is atomic for one row and ApplyBulk is not atomic across rows. |
| version | a cell's timestamp is the only version Bigtable has, and a client may set it, so it is not monotonic. Compare-and-swap is on the value instead. |
| swap | Bigtable has no operation that reads a value and writes another in one step, and a loop of compare-and-swaps is left to a caller who wants one. |
| consistent_scan | a read of several rows is not a snapshot, and Bigtable offers none. |
| snapshot | the same. |
| watch | the data API publishes no change feed; change streams are a separate product with its own API. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |
| image | the table is the image. |
| len | counting rows is a read of every row in the table; SampleRowKeys is an estimate of split points, not a count. |
| exact_len | the same. |
| bytes | the same. |
| exact_bytes | the same. |
| clear | dropping a row range is the admin API, which this driver does not hold. |
| flush | a write is replicated and durable when it returns; there is nothing to flush. |
| txn | Bigtable has no transactions across rows. |
| view | a value arrives in a response message this driver has already decoded; there is no buffer to lend. |
| empty_key | Bigtable has no empty row key. It is refused before any request. |
| prefix_delete | dropping a row range is the admin API. |
| prefix_len | counting is a read of every row with the prefix. |

## What a caller should know that no table says

A key holds a value or a counter, not both. An ordinary read of a counter
returns its eight big-endian bytes, which is what the native counter encoding
means; a Set over a counter replaces it, in the same mutation that writes the
value; and Increment on a key that holds a value is refused with
ErrNotAnInteger. The refusal is a read before the increment, so a Set that
lands between the two leaves both cells, and the value is what every read then
returns until the key is written or deleted again.

With `IncumbentCounters`, counters are in the value column, as the incumbent
kept them. A value of exactly eight bytes can then be incremented, whatever it
holds, which is what the incumbent did.

Set writes at the server's timestamp, so a writer whose clock is behind
another's cannot write a value that the latest-cell rule then ignores. A write
at the server's timestamp is not idempotent, so the client library does not
retry it: a write that fails with Unavailable or a deadline may have been
applied, and the error says so. The library does retry a deletion, and one sent
again takes whatever another client wrote in between, so a deletion here writes a
cell at the server's timestamp and removes it in the same mutation, which leaves
the row as it would have been.

The library also sends a whole ApplyBulk again when the request itself fails,
whatever its rows carry. The driver stops that with an interceptor on the
connection. A connection lent through `option.WithGRPCConn`, or dialled by the
library for `BIGTABLE_EMULATOR_HOST`, has no such interceptor, so SetMany and
DeleteMany send one MutateRow per row over it.

Error text never carries the server's message, which can quote the request and
so the row key; it carries the status code.

A server that refuses the TLS handshake, over the protocol version, the cipher
suites, a certificate or a name, refuses the same configuration the same way
however long a caller waits, which is why the transport-security row of
`kvtest.FaultShapes` asks for a retry class of never. This driver cannot tell
such a refusal from an outage. gRPC reports it as an `Unavailable` status, or
as `DeadlineExceeded` to a call that waits for a connection. The status
carries the handshake's error as text alone, `connection error: desc =
"transport: authentication handshake failed: remote error: tls: protocol
version not supported"` for a server that refuses the protocol version:
grpc-go makes the status from the error's text, so it has no details and
nothing errors.As can reach (grpc-go v1.83.2, against a listener that refuses
every handshake by its version). That text is grpc-go's own, and grpc-go
documents none of it, so this driver does not read it. It is classified as the
code says, an unavailable backend or a timeout, with a backoff retry for a
read, and a write reported ambiguous, and a caller that follows the retry
class retries a refused handshake until its own policy stops it. What would
settle it is grpc-go carrying the handshake's error in a form a caller can
read without its text.
