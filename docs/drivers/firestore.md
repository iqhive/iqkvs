# The Firestore driver

`driver/firestore` keeps values in one collection of one Google Cloud Firestore
database in Native mode, a document per key. It is Tier 2, maintained by
`@iqhive/iqkvs-core`, and experimental: it was added after the design's
tier lists were written, by the Firestore driver, which the maintainer accepted on
2026-10-05.

```go
store, err := firestore.Open(ctx, firestore.Config{
	ProjectID: "my-project", DatabaseID: "(default)", Collection: "sessions",
	OpenTimeout: 5 * time.Second,
})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Or by connection string, `firestore://my-project/(default)/sessions`. The
database is always written out, `(default)` for the default one, and a nested
collection is a longer path, as in `firestore://my-project/orders/tenants/acme/kv`.
A connection string never carries a credential: those come from the
environment's default credentials or from `Config.ClientOptions`.

## What it is for

A process that wants a managed, replicated key-value store on Google Cloud and
already runs Firestore, or would rather not run anything. By default any byte
string is a key, the empty one included; with raw document IDs, below, a key
is its document's ID, so other software reads and writes the same documents by
their natural keys. Reads are linearizable; scans are in key order;
conditional writes, versions, counters, expiry and serializable transactions
are all offered. What it does not offer is listed below, and every refusal is in
the mapping with its reason.

## Supported backend versions

Any Native-mode database the Firestore v1 API serves, through the
`cloud.google.com/go/firestore` version this module's `go.mod` requires, which
`compatibility.json` records for each release; and the gcloud Firestore
emulator, at the image digest `dev/integration/compose.yml` pins, which the
integration tests run against. A database in Datastore mode is refused at
`Open`, whether the server answers it as a failed precondition or, as the
Datastore-mode emulator does, as an invalid argument; a production database in
Datastore mode has not been tried.

Integration tests target the pinned emulator. The optional live conformance
suite can exercise a configured Native-mode database under each key
encoding. No production probe outputs are retained, so this page does
not establish observed production timing bounds or emulator parity.

## Transport security

A store reaches Firestore over TLS, verified and authenticated by the client
library with the environment's default credentials or those in
`ClientOptions`. `Emulator` turns both off and sends the emulator's owner
credential, so it is accepted on `localhost`, `127.0.0.1` or `::1` and refused on
any other host unless `InsecurePlaintext` is set in Go, which no connection
string can reach. The startup log record says `emulator=true`, and
`insecure_plaintext=true` when an emulator on another machine was permitted.
The configuration and the store print each client option as its type, never as
the key or credentials it holds.

**`Open` refuses when `FIRESTORE_EMULATOR_HOST` is set and `Emulator` is
empty.** Neither the driver nor the generated client it speaks connects to the
address the variable holds, so a program that exports it expecting an emulator
would otherwise reach production with its default credentials. The refusal is
`ErrInvalidArgument`, a configuration error that names the variable and not its
value, and it comes before any request, whatever else the configuration lends.
For a store the driver dials, set `Emulator` to reach an emulator, with the
variable or without it, or unset the variable to reach Firestore. A client lent
in `Config.Client`, or a connection lent with `option.WithGRPCConn`, goes
wherever its lender dialled it, and `Emulator` cannot be set beside either, so
with one of those the only way to open a store is to unset the variable; the
refusal says so, and does not claim such a store would reach production. The
variable is read only to refuse and never configures anything, which is the one
named exception to the design's rule that a constructor reads no
environment variable (section 2, the Firestore driver).
This is the opposite of Bigtable, whose client library reads its variable
itself.

## The data model

A key is a document. Its ID is `k` followed by the key's encoding, sorted
base64 by default or lowercase hexadecimal (`KeyEncoding`), both of which keep
the keys' byte order in the IDs' order; or, with `KeyEncoding: raw`, the key
itself, which the next section describes. The value is the bytes field `v`, the
expiry the timestamp field `e`, absent for a persistent key, and the bytes field
`w` a byte naming the key encoding the document was written under followed by
eight random bytes, all of which every write sets anew. An encoded key's
document has no other fields. `Open` creates nothing: not the database, not the
collection, not an index and not a policy. Firestore creates a collection when
the first document is written to it.

Sequential keys, such as timestamps, become adjacent document IDs, because the
encoding keeps key order. Firestore's guidance is to avoid that under heavy
write load; a well-distributed prefix in front of such keys spreads them, at the
cost of scanning them in their natural order.

## Raw document IDs

By default a key's document ID is an encoding of the key, so any byte string is a
key. With `KeyEncoding: firestore.KeyEncodingRaw`, or `keys=raw` in a connection
string, the document ID is the key itself, with nothing added. Firebase clients,
security rules, Cloud Functions and the console then address a document by its
natural key, as `sessions/user:42`.

| | Encoded (`sortedbase64`, `hex`) | Raw (`raw`) |
|---|---|---|
| Key domain | any bytes, the empty key included; up to 1124 bytes (`sortedbase64`) or 749 (`hex`) | valid UTF-8 of 1 to 1500 bytes, without `/`, not `.` or `..`, and not beginning and ending with `__` at five bytes or more; any other key is refused with `ErrInvalidKey` or `ErrKeyTooLarge` before a request is sent |
| Descriptor | `binary_key` and `empty_key` | neither; everything else is the same, `ordered_scan` included |
| Order | byte order of the keys | byte order of the keys, which for UTF-8 is code-point order and is the order Firestore keeps string IDs in |
| Other software | must decode the ID to find the key | uses the key as the ID; reads `v` (bytes), `e` (timestamp) and `w` |
| Console | IDs are `k` and an encoding | IDs are the keys; control characters and invisible code points show badly |
| Hot spots | sequential keys are adjacent IDs | the same |
| Sharing a collection | documents outside `k`…`l` are invisible to the store | every document with a string ID is in the store's key space; one not in the store's layout is reported as corrupt |
| A write | replaces the whole document | updates `v`, `e` and `w` and keeps every other field |
| Document size | `v`, `e`, `w` and the ID are the whole document | other fields count toward Firestore's 1 MiB document limit too, so a value within the published `MaxValueBytes` can overflow it, which the server refuses as an invalid argument (`ErrInvalidArgument`), not `ErrValueTooLarge` |
| Aliasing | none within one encoding | none within one encoding; a collection keeps one encoding for its life |
| Existing collections | — | not convertible in place; copy into a new collection |

Enable it in Go:

```go
store, err := firestore.Open(ctx, firestore.Config{
	ProjectID: "my-project", DatabaseID: "(default)", Collection: "sessions",
	KeyEncoding: firestore.KeyEncodingRaw,
	OpenTimeout: 5 * time.Second,
})
```

or by connection string, `firestore://my-project/(default)/sessions?keys=raw`.

**Which keys are refused, and why.** Firestore refuses an empty ID, `.`, `..`,
any ID holding `/`, which separates a path's segments, and any of more than
1500 bytes, counted in bytes; it reserves IDs that begin and end with `__`, and
it stores the ones of the form `__id7__` as numeric IDs that order before every
string. The raw mode refuses all of them before any request, so that a read and
a write of one key always agree, and so that no key can name a numeric ID and
break the byte order a scan promises. It refuses invalid UTF-8 too, which the
client library cannot send. Everything else Firestore accepts is a key: NUL and
other control characters, noncharacters, and leading or trailing spaces. A refusal names the rule it applies, never the key.

**What other programs see and must respect.** A document holds the value in the
bytes field `v`, the expiry in the timestamp field `e`, absent for a persistent
key, and in `w` a byte naming the key encoding, `r` for raw, followed by eight
random bytes that every write renews. These three field names belong to this
driver. A document can carry other fields: the driver ignores them when it
reads and keeps them when it writes, because a write updates only `v`, `e` and
`w`. Fields another program adds count toward Firestore's document size
limit, which the published `MaxValueBytes` does not know about: a value within
it that, with those fields, overflows the document is refused by the server as
an invalid argument, not as `ErrValueTooLarge`. A `Delete` removes the whole
document. A program that writes a value for
this driver to read sets `v`, and `e` if the value lapses, and keeps `w`. It
keeps `w` by updating with a merge, or by writing a fresh `w` of the byte `r`
and eight random bytes. A plain replace that drops `w` makes the document one
this driver did not write, which is reported as corrupt to every operation that
reads it, `Len` counts, and a scan that reaches it ends with `ErrCorrupt`; a
document that keeps `w` and holds no value this driver can read is corrupt to
every read of the value and present to `Exists`. The driver never treats such a
document as absent and never overwrites one it did not write through a
conditional write. Changing another field moves the document's update time, so
a compare-and-swap from an earlier version fails, and the read-and-commit loops
can end in `ErrConflict` under a busy writer of other fields. Readers outside
this library do not judge expiry: a lapsed key's document stays readable to
them until a TTL policy on `e` removes it, so they compare `e` with their own
clock.

**One collection, one encoding.** A raw key such as `kAB` and the encoded ID of
another key can name the same document. Every write records its key encoding in
`w`, in every mode. A store that reads a document written under another encoding
reports it as corrupt. `Open` refuses a collection whose first document was
written under another encoding, which catches a configuration switched on an
existing collection, but not every mix. Documents written by the driver as
first committed, whose `w` was the eight-byte nonce with no encoding byte, read
as corrupt in every mode, and `Open` under an encoded key refuses a collection
whose first document is one; copy such a collection into a new one with that
build, or delete its documents.

**Moving an existing collection to raw IDs.** Open the old collection with its
encoding and a new collection with `keys=raw`, and copy each key whose bytes are
a valid raw key. Rename or drop the others, which `ErrInvalidKey` names by rule.
Then move readers and writers over. Changing `KeyEncoding` on a collection that
already holds documents is refused at `Open` when its first document shows it,
and reported as corruption otherwise.

**Scans and wrappers.** Scan bounds are never refused: `Prefix`, `Start` and
`End` may be any bytes and mean what they mean in key order. A bound that is
not a valid ID is sent as the least valid ID above it, which selects the same
keys. A bound whose least valid ID is longer than any key is widened on the
server and every entry is held to the range here: a lower bound is sent as its
longest prefix that is a valid ID, so a walk reads, and drops, the documents
between that prefix and the bound, all of which begin with the prefix; an
upper bound is not sent at all, so a reverse walk reads, and drops, the
documents above it. Either walk ends at the first document past the range in
its direction. `namespace.Prefix` puts its prefix and separator in every key,
so both must be valid in a raw ID: the default separator `:` is, and `/` is
not. A prefix that begins with `__` also turns every key that ends with `__`
into the reserved form `__x__`, which the store then refuses although the bare
store accepts it and the wrapper's descriptor does not say so; choose a prefix
that does not begin with `_`.

Neither mode hides keys: an encoded ID is reversible, and a raw one is the key.
The driver's errors and logs never carry either.

## Conditions, versions and transactions

`Set` is a whole-document replace, or under a raw key an update of the driver's
three fields. `Create` is a commit on the precondition that
the document does not exist. Firestore cannot test whether a document has
lapsed, so a lapsed one, and every `Replace`, `CompareAndSwapValue`, `Swap`,
`Increment`, `Touch` and `Persist`, is a read and a commit on the update time
the read saw, repeated up to `CASAttempts` times when another writer got there
first.

A version is the document's update time, its expiry and two tags naming the
store and the key; `CompareAndSwap` and `CompareAndDelete` are one commit on
that update time. Firestore keeps a document's update time across a write that
changes nothing, so every write sets the nonce `w` anew: every write, an
identical rewrite included, moves the version, as a store that bumps a revision
on every write does. Counters are decimal text in `v`, checked for overflow;
Firestore's own increment transform is not used, because it saturates silently
and overwrites a value that is not a number.

`GetMany` is `BatchGetDocuments`. `SetMany` and `DeleteMany` are `BatchWrite`,
which is not atomic and may apply its writes in any order, with each write's
status at its position. `AtomicSetMany` and `AtomicDeleteMany` are one commit,
held to this driver's bound of 500 writes per commit, which neither the emulator
nor production enforces, and to 10 MiB of serialized request, inside
the service's request limit, and refused before anything is sent beyond either.

`Txn` is a Firestore read-write transaction, serializable, with the function's
writes buffered so that it reads them back. An aborted commit runs the function
again, up to `TxnAttempts` times. Firestore bounds a transaction's lifetime, at
270 seconds, and its idle time, which Google documents as 60 seconds.
Keep transaction callbacks short and handle deadline and conflict errors.
A production timing bound cannot be inferred from emulator tests.

Nothing is retried behind the caller's back. Every request carries an option
that turns the client library's retries off and every connection the driver
dials has gRPC's own retries off, so a write that failed with `Unavailable`, a
deadline or a cancellation is reported as ambiguous rather than re-sent.

## Expiry

Expiry is judged against `Config.Clock` on every read, condition, scan and
count, so a lapsed key is absent at once, as in the DynamoDB driver. Writers
whose clocks disagree disagree about when a key lapses by the skew.

A Firestore **TTL policy** on the field `e`, for the collection group, reclaims
lapsed documents some time after they lapse: typically within a day, as Google
documents it. The emulator does not implement TTL-policy reclamation. The driver does not need one for
correctness and does not create one: it is backend configuration that only
reclaims space. Without it, lapsed documents stay in the collection, invisible
to every operation of this driver and billed as storage, until something writes
over them.

## Consistency and scans

Reads are linearizable, writes are replicated by Firestore before they return,
and a scan pages through a query ordered by document name, every page at the
read time of the first, so a scan is a consistent view. A held snapshot is not
offered: Firestore keeps a read time readable for an hour, as a production
database confirmed, refusing an older one `FAILED_PRECONDITION`, and a view that
outlived it would fail rather than degrade. A scan whose read time ages past the
hour ends with a timeout.

A reverse scan is a descending query where the database serves one, which on
production takes a `__name__` descending index on the collection group. Where it
does not, as on the emulator and on a production database without that index, it is a count and an ascending read with an
offset at one read time, and Firestore reads every document an offset skips, so
a long reverse walk costs more the further it goes. `ReverseScan` fixes the
choice: `native`, `offset`, or `refuse`, which drops ordered scans from the
descriptor.

`Len` is a `COUNT` aggregation over the store's key space, less the documents
whose expiry has passed, which makes it exact only while `e` is indexed. A
production database serves both counts from its automatic single-field indexes,
and refuses the second, `FAILED_PRECONDITION`, once `e` is exempted, which is
what `Open`'s probe looks for; the emulator ignores index configuration.

## Backend configuration the descriptor depends on

`Open` makes three read-only checks of the database, bounded by `OpenTimeout`,
and the descriptor follows two of them:

| What the database is configured with | What the descriptor says |
|---|---|
| a descending key scan served | `ordered_scan` is native; otherwise it is composed, through the offset walk |
| the field `e` indexed (the default for a new field) | `exact_len` is claimed; with `e` exempted from indexing it is not, and `Len` counts lapsed documents not yet reclaimed |
| a TTL policy on `e` | nothing: it reclaims space only |

The driver recommends exempting `v` and `w` from single-field indexing, which
otherwise indexes and bills the start of every value and every nonce, and keeping
`e` indexed if `Len` should be exact. Both are index settings of the database, which the driver
never changes.

## What it does not do

No watch: Firestore's listeners coalesce changes and reconnect silently, which
is best-effort at most, and a whole-collection listener holds its result set in
memory, so it is deferred to a record of its own. No held snapshot, for the
reason above. No image, which is a database export rather than a store
operation. No `Clear`, prefix delete or prefix count, because Firestore has no
range delete. No `Flush`, which a durable write does not need, and no zero-copy
view of a value. `Bytes` is offered and returns -1, because Firestore reports
no size for a collection. A scan is not resumable from a cursor.

## The fields worth knowing

| Field | What it does |
|---|---|
| `ProjectID`, `DatabaseID`, `Collection` | the collection that is the whole keyspace; `DatabaseID` empty means `(default)` |
| `KeyEncoding` | `sortedbase64` unless set, `hex`, or `raw` for the key itself as the document ID |
| `ReverseScan` | `auto` unless set, `native`, `offset` or `refuse` |
| `ClientOptions` | credentials, endpoint, quota project or connection, passed to the client library |
| `Client` | a client you lend, which the store never closes |
| `Emulator` | an emulator's address, with authentication and TLS off; on this machine unless `InsecurePlaintext` |
| `InsecurePlaintext` | permit an emulator on another machine, in cleartext and unauthenticated |
| `ScanPage`, `GetChunk`, `WriteChunk` | documents per scan page, names per batch read, writes per batch write |
| `CASAttempts`, `TxnAttempts` | how often a read-and-commit loop and a transaction's function are tried |
| `MaxValueBytes` | narrow the largest value accepted |
| `OpenTimeout` | bound the checks `Open` makes |
| `Clock` | the time expiry is judged against |

## The escape hatch

`Store.Client` returns the generated `*apiv1.Client` from
`cloud.google.com/go/firestore/apiv1`, and `Unwrap` the same client typed as
`any`. `CollectionName` and `DocumentName` give the resource names a key's
document has, so native code can address the same documents. A client the store
built is the store's, and closing the store closes it and its connection.

A client you lend in `Config.Client` is yours and is never closed by the store.
Its call options, its connection's gRPC retry policy, its library logging and
its OpenTelemetry instrumentation are yours to configure: a retry policy on a
lent connection can re-send a transaction's commit, the library's debug logging
writes whole requests, keys and values with them, and the library's default
telemetry records a span per call whose status is the server's message, which
names the document. A client the store builds has the logging and the telemetry
off.

A connection you lend in `Config.ClientOptions` with `option.WithGRPCConn` is
yours as well. The store builds its client over it, and neither `Close` nor a
failed `Open` closes it; its transport security, retry policy and interceptors
are yours.

## A production configuration

The package's `Example`, in
[`driver/firestore/example_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/firestore/example_test.go), is the
configuration the driver report's ninth item asks a driver to publish. It names no
`Emulator` and passes no `ClientOptions`, so the client library dials
Firestore's own endpoint over TLS, verified against the host's authorities, and
authenticates with the credentials the environment supplies. It leaves
`FIRESTORE_EMULATOR_HOST` alone, neither reading nor changing it, because `Open`
itself refuses to start when the variable is set with no `Emulator`, and a
program that reads it is one step from passing it to `Emulator`. `OpenTimeout` bounds the
checks `Open` makes and `iqkvs.WithTimeout` bounds every operation after it. A
strict `iqkvs.Require` states what the program needs, its enumeration
carries a limit and counts keys rather than printing them, and its lock skips
the work when `iqkvs.IsAmbiguous` says the `Create` may have landed.

`go test` compiles it and does not run it, because running it needs a database.
`TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source and fails
the build when one of those clauses leaves it.

## Security updates

The driver follows the repository's [security policy](https://github.com/iqhive/iqkvs/blob/main/SECURITY.md),
which its mapping names as its security plan. Its dependencies are the Google
client library, `google.golang.org/api`, gRPC and protobuf.

## Running it against a real database

The emulator does not show everything a production database does, so the
conformance suite can also run against a real one. The run is opt-in and never
part of `make verify` or `make integration`: it needs all three variables
below, and asked for with either of the other two empty it fails rather than
skips.

| Variable | Value |
|---|---|
| `IQKVS_FIRESTORE_LIVE` | `1` |
| `IQKVS_FIRESTORE_LIVE_PROJECT` | the Google Cloud project, also used as the calls' quota project |
| `IQKVS_FIRESTORE_LIVE_DATABASE` | an existing Native-mode database in that project |

```
cd driver/firestore
IQKVS_FIRESTORE_LIVE=1 IQKVS_FIRESTORE_LIVE_PROJECT=<project> IQKVS_FIRESTORE_LIVE_DATABASE=<database> \
  go test -race -count=1 -run TestLiveConformance -timeout 120m -v .
```

The `-timeout` matters: a whole run has taken about a quarter of an hour, past
`go test`'s default of ten minutes, and when that timeout fires the test binary
exits without deleting what it wrote. The run fails before writing anything
when less than an hour is left.

Credentials are the environment's application-default ones: they need to read
and write documents in the database and to bill the project's quota.
`TestLiveConformance` runs the conformance suite under the sorted base64,
hexadecimal and raw key encodings, the raw one through the same key-mapping
wrapper the emulator run uses, and holds `MAPPING.md` to a store there. It
creates nothing but documents: every store is a collection nested under one
top-level collection named `iqkvs-live-` and a random suffix, unique to the
run. When the test ends it deletes every document under that collection, at
any depth, and fails if the collection still lists anything. It does not
create indexes or TTL policies, so it sees the database as configured, and on
a database with the default indexes it exercises the offset reverse walk and
the exact `Len`.

## Where the detail is

[`driver/firestore/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/firestore/MAPPING.md).
Its conformance suite, its driver report and its mapping check run under
`IQKVS_IT` against the Firestore emulator from the integration stack; `make
verify` runs only the tests that need no backend, among them a scripted gRPC
server that checks the requests the driver sends. Its raw-client-versus-adapter
cells are defined in `dev/bench/drivers/firestore`. No completed benchmark
run is retained, so these cells establish no measured overhead result.
