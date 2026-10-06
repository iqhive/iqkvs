---
driver: firestore
tier: 2
backend: Google Cloud Firestore in Native mode, through the Firestore v1 API (cloud.google.com/go/firestore/apiv1); the gcloud Firestore emulator for the integration tests
backend_versions: the Firestore v1 API as the cloud.google.com/go/firestore version this module's go.mod requires speaks it, recorded for each release in compatibility.json; the emulator in the google-cloud-cli emulators image at the digest dev/integration/compose.yml pins
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/firestore

What each portable operation becomes in Firestore, how well Firestore does it,
and what this driver refuses. `kvtest.CheckMapping` opens a running store
against the Firestore emulator under IQKVS_IT, and against a real database
under IQKVS_FIRESTORE_LIVE, and holds every row to it, in the default
configuration. Two rows depend on what Open probes, and the support level
written here is the one the emulator and a production database with the
default indexes both give; the Native column says what a database that answers
the probe differently gives.

The store is one collection of one Native-mode database. A key is a document
whose ID is `k` followed by the key's encoding, sorted base64 (alphabet
`-0-9A-Z_a-z`, unpadded) by default or lowercase hexadecimal, both of which
keep the keys' byte order in the IDs' order, or, with `keys=raw`, the key
itself. The value is the bytes field `v`, the expiry the timestamp field `e`,
absent for a persistent key, and the bytes field `w` a byte naming the key
encoding and eight random bytes, which every write sets anew. Every condition
that asks whether a key is there asks whether it is live, against this
driver's clock. Every request carries an option that turns the client
library's retries off.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| exists | Exists | BatchGetDocuments with a mask of `e` and `w`, so the value is not transferred | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | BatchGetDocuments, GetChunk names a request, re-aligned to the keys' order with duplicates answered; BatchWrite, WriteChunk writes a request, each write's status at its position, a key named twice sent in a later request | native | Limits.MaxBatchOps |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one Commit, at most 500 writes and Limits.MaxBatchBytes of keys and values, refused before it is sent beyond either; 500 is this driver's bound, since neither the emulator nor production enforces a count, and the request is held to 10 MiB serialized, inside production's 11 MiB | native | Atomicity |
| conditional | Create, Replace | Create is a Commit on `exists=false`; Firestore cannot test whether a document has lapsed, so a lapsed one, and every Replace, is a read and a Commit on the update time it saw | emulated-strong | Support[conditional] |
| version | GetVersioned, CompareAndSwap, CompareAndDelete | the update time, the expiry, a store tag and a key tag as a 32-byte token; one Commit on the update time; the zero version is Create | emulated-strong | Support[version] |
| value_cas | CompareAndSwapValue | a read, a comparison of the bytes, and a Commit on the update time it saw | emulated-strong | Support[value_cas] |
| counter | Increment | a read, decimal arithmetic checked for overflow, and a Commit on the update time read, or on `exists=false` | emulated-strong | CounterEncoding |
| swap | Swap | a read and a Commit on what it saw | emulated-strong | Support[swap] |
| scan | Scan, Keys, NewIterator | RunQuery ordered by `__name__` over the key space's reference range, a page a request, bounded in documents and in value bytes, every page at the first page's read time | native | Scan.ServerSide |
| ordered_scan | Scan with Start, End or Reverse | forward is the query's order; reverse is a descending query where the database serves one, which makes this native, and on a database that refuses descending key scans, as the emulator and a production database without a `__name__` descending index do, a COUNT and an ascending page read with an offset, both at one read time | emulated-strong | Scan.Ordered |
| consistent_scan | Scan with Consistent | every page reads at the first page's read time | native | Scan.Snapshot |
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | `e`, judged against this driver's clock on every read, condition, scan and count; Touch and Persist are a read and a masked Commit on the update time | emulated-strong | Expiration |
| len | Len | RunAggregationQuery COUNT over the key space | native | Support[len] |
| exact_len | Len | the COUNT less a COUNT of the documents whose `e` is at or before now, both at one read time; claimed only when Open's probe finds `e` queryable, which the emulator does | native | Support[exact_len] |
| bytes | Bytes | Firestore reports no size for a collection, so Bytes returns -1; the bit comes with the Sizer interface | unknown | Support[bytes] |
| txn | Txn | BeginTransaction, transactional BatchGetDocuments, the function's writes buffered for read-your-writes, Commit with the transaction; Aborted reruns the function | native | TxnIsolation |
| persistent | the store itself | the collection outlives every client | native | Durability |
| distributed | the store itself | any number of clients share a collection | native | Consistency |
| binary_key | every keyed operation | any bytes, encoded into the document ID; not offered with `keys=raw`, which refuses a key that is not UTF-8 | native | Support[binary_key] |
| empty_key | every keyed operation | the empty key is the document ID `k`; not offered with `keys=raw`, which refuses the empty key | native | Support[empty_key] |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| snapshot | a held view is a read time, and Firestore keeps a read time readable for an hour, so a held view fails rather than degrades. |
| watch | Firestore's listeners coalesce changes between consistency points and reconnect silently, which is best-effort at most, and a whole-collection listener holds the result set in memory; it is deferred by decision. |
| watch_values | there is no watch. |
| watch_prev | there is no watch. |
| image | an export is a database-level administrative operation, not this store's. |
| exact_bytes | Firestore reports no size for a collection. |
| clear | there is no range delete; clearing would be a scan and a write per document. |
| prefix_delete | the same. |
| prefix_len | not offered in this version; the count Len sends is already a range of the document name and the expiry, so a prefix count can be claimed when that probe succeeds, by decision. |
| flush | a write is durable when it returns. |
| view | a value arrives decoded from protobuf; there is no buffer to lend. |

## Raw document IDs

With `keys=raw` (`KeyEncodingRaw`) a key is its document's ID, so that software
outside this library addresses the document by its natural key. Everything in
the table above holds for it except the two rows that say otherwise, and what
follows is what changes.

- **The key domain.** A raw key is valid UTF-8 of 1 to 1500 bytes, without `/`,
  not `.` or `..`, and not of the form `__x__` at five bytes or more. Every other
  key is refused before a request is sent, as an invalid argument that is never
  retried and names its rule and not the key: `ErrInvalidKey` for an empty key,
  invalid UTF-8, a `/`, the dot IDs and the reserved form, and `ErrKeyTooLarge`
  for one over 1500 bytes. These are exactly the IDs Firestore refuses, on the
  emulator and in production, widened by the numeric IDs, `__id7__`, which
  Firestore accepts but stores as numbers that order before every string.
  `Limits.MaxKeyBytes` is 1500; the value limit is the default encoding's.
- **The key space** is every string ID from NUL up, which is every raw key and
  no numeric ID. `Len`, the probes, the ping and the reverse walk's count use it.
- **Scan bounds** are any bytes. Each is sent as the least valid ID at or above
  it, which selects the same keys: `a/` becomes `a0`, `.` becomes `.` and NUL,
  and `__id5__` becomes itself and NUL rather than a numeric ID. A bound longer
  than any key is widened on the server and every entry is held to the range
  here: a lower bound is sent as its longest prefix that is a valid ID, an
  upper bound not at all, and a walk ends at the first entry past the range in
  its direction, so it reads and drops only the documents between the widened
  bound and the real one.
- **Writes** are updates of `v`, `e` and `w` and nothing else, creating the
  document when it is missing, so fields another program put in a document
  survive every write. Those fields count toward Firestore's document size
  limit, which `Limits.MaxValueBytes` does not know about, so a value within it
  can overflow a document that carries them, and the server refuses that write
  as an invalid argument rather than the driver as `ErrValueTooLarge`.
  `Delete` removes the document.
- **Documents this driver did not write.** Every string ID in the collection is
  in the key space. A document with no `w`, or a `w` this store did not write,
  is reported as corrupt by every read, conditional writes included, which then
  write nothing; a scan that reaches it ends with `ErrCorrupt`, and `Len` counts
  it. A document that keeps this store's `w` and holds no value it can read is
  corrupt to every read of the value and present to `Exists`. A miss is still a
  document that is not there, or one that has lapsed.
- **One encoding per collection.** `w` begins with a byte naming the encoding
  every write was made under, in every mode, and a store reads a document
  written under another as corrupt; `Open` refuses a collection whose first
  document shows another encoding. Documents written by the driver as first
  committed, whose `w` is the eight-byte nonce with no encoding byte, read as
  corrupt too, and `Open` under an encoded key refuses a collection whose first
  document is one: copy such a collection's keys into a new one with that
  build, or delete its documents.
- **Conformance.** The suite's own keys contain `/`, so it runs over raw keys
  through a test wrapper that maps every key to `r` and its hexadecimal, which
  keeps order and prefixes; `TestConformanceRawKeys` runs it plain and nested.
  Through the wrapper the driver only ever sees ASCII hexadecimal keys and
  scans with a valid, bounded prefix, so what is particular to raw keys is
  tested on the raw store itself: `TestRawScansAgreeWithAModel` holds scans of
  non-ASCII and long keys, over the whole key space and bounds of any bytes,
  to a byte-order model, `TestRawScanBoundsAreAnyBytes` and
  `TestRawScanFromAWidenedLowerBoundReadsNothingBelowIt` the mapped and widened
  bounds, `TestStubRawKeyRulesBeforeAnyRequest` the rules, and
  `FuzzFirestoreRawKey` the rules and the bound mapping.

## What a caller should know that no table says

Every write moves the version. Firestore keeps a document's update time when a
write leaves it unchanged, on the emulator and in production alike, which would let a token read before somebody else's
identical write still match after it, and let two compare-and-swaps from one
version both succeed when the first rewrote identical content. Every write
therefore sets the nonce `w` anew, so every write changes the document and its
update time, as the reference model's one revision per write requires. With its
encoding byte, `w` costs eleven bytes of every document, which the published
value limit already leaves out. That limit follows Firestore's storage-size
formula for the document's name, `v`, `e` and `w`, with raw IDs counted by their UTF-8 bytes.

A reverse scan on a database without descending key scans, which includes the
emulator, counts its range and reads each page with an offset; Firestore reads
every document an offset skips, so each page costs as much as the range below
it and a whole reverse walk is quadratic in the range. A production database
serves the descending path only once a `__name__` descending index exists for
the collection group, which this driver does not create, and refuses it with
the same code as the emulator until then; the continuous-integration run, which
is against the emulator, never reaches it, and only its request shape is
tested, against a scripted server.

Expiry is judged against this process's clock, so writers whose clocks
disagree disagree about when a key lapses by the skew. A Firestore TTL policy on
`e`, for the collection group, reclaims lapsed documents, which Google
documents as typically within a day; the emulator implements no TTL-policy reclamation. This driver does not need one and does
not create one.

The driver creates nothing, so index configuration is advice: exempt `v` and
`w` from single-field indexing, which otherwise indexes and bills the start of
every value and every nonce, and keep `e` indexed if Len should be exact. With `e` exempted, Open's
probe drops exact_len and Len counts lapsed documents not yet reclaimed.

A write blocked by a transaction may conflict or reach its caller deadline.
The driver reports a definite aborted write as a conflict and an uncertain
deadline outcome as ambiguous. No retained probe establishes a lock-wait
duration or emulator/production timing equivalence.

Nothing is retried. Every request carries an option that turns the client
library's retries off, and every connection the driver dials has gRPC's own
retries off, so an Aborted answer means a write was not applied and a write
that failed with Unavailable, Internal, Unknown, a deadline or a cancellation
is reported ambiguous and not re-sent. A client lent in Config.Client keeps its
own options: a lent connection with a gRPC retry policy can re-send a committed
transaction's commit, which Firestore answers Aborted, and the driver then runs
the transaction's function again; a lent client's library debug logging
writes whole requests, keys and values with them; and its OpenTelemetry
instrumentation records a span per call whose status carries the server's
message, which names the document. All three are the lender's to configure. A
client the driver builds has the library's logging and telemetry off. A
connection lent in Config.ClientOptions with option.WithGRPCConn is the
caller's: the driver builds its client over it, and Close and a failed Open
leave it open, and its retry policy, transport security and interceptors are
the lender's, as a lent client's are.

Config.Emulator is the only way to reach an emulator. Open refuses, with
ErrInvalidArgument and before any request, when FIRESTORE_EMULATOR_HOST is set
and Emulator is empty, because a program that exports the variable expects an
emulator, and neither the driver nor its client connects to the address the
variable holds. The refusal names the variable and not its value; the variable
never configures anything (the Firestore driver decision 10). It covers a client lent in
Config.Client and a connection lent with option.WithGRPCConn too, which go
wherever their lender dialled them and beside which Emulator cannot be set, so
for those the only way to open a store is to unset the variable, which is what
the refusal then says.

A non-atomic batch write may apply its writes in any order. A key named twice
in one SetMany has its later write sent in a later request, after the earlier
one has been answered.

Sequential keys, such as timestamps, become adjacent document IDs, because the
encoding keeps key order, which ordered scans need. Firestore's guidance is to
avoid that under heavy write load; a caller with sequential keys can put a
well-distributed prefix in front of them, at the cost of scanning in their
natural order.

Transaction callbacks should remain short. Aborted commits can retry within
`TxnAttempts`; uncertain outcomes are not replayed. The driver enforces
its write count and serialized request bounds before sending a commit.

Len and every scan see only the key space: document IDs from `k` up to but not
including `l` for an encoded key, and every string ID for a raw one. A document
outside it, which this driver never writes, is never counted or yielded; one
inside it that this driver did not write is reported as corrupt, naming
neither its ID nor its fields.

Error text carries a server error's code and not its message, which quotes the
document name and so the key; the code stays reachable through
status.FromError, status.Code and errors.As with a GRPCStatus method, and
Canceled and DeadlineExceeded also match context.Canceled and
context.DeadlineExceeded, so a context that ends while a request is in flight
is recognised as one that ended before it. The native *status.Status and its
details are not kept, which is a named deviation from section 5's preservation
of the native error for errors.As (the driver report item 8), the same one the Bigtable
driver makes: no detail survives, RetryInfo included. A transport or context
error that carries no server status is preserved as it is.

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
