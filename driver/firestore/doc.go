// Package firestore is a Google Cloud Firestore driver: one collection of one
// database in Native mode, a document per key, Tier 2, maturity experimental.
//
//	store, err := firestore.Open(ctx, firestore.Config{
//		ProjectID: "my-project", Collection: "sessions",
//		OpenTimeout: 5 * time.Second,
//	})
//
// The definition of done it is held to is the driver report of the design,
// docs/writing-a-driver.md in this repository; the section of that name below
// says where each item is met.
//
// # The model
//
// A key is a document. Its ID is "k" followed by the key's encoding, sorted
// base64 by default or lowercase hexadecimal, both of which keep the keys'
// byte order in the IDs' order, so any byte string is a key, the empty one
// included, and a scan is in key order. The value is the bytes field v, the
// expiry the timestamp field e, absent for a persistent key, and the bytes
// field w a byte naming the key encoding and a nonce, both set by every write;
// an encoded key's document has no other fields.
//
// With KeyEncodingRaw the ID is the key itself, so that other software
// addresses a document by its natural key. A key is then valid UTF-8 of 1 to
// 1500 bytes without '/', not "." or ".." and not of the form __x__ at five
// bytes or more; any other key is refused before a request, and the empty and
// binary keys are not offered. A write updates only v, e and w, so other
// fields a document carries survive. Every string ID is in the key space, and
// a document not in this layout is reported as corrupt, never as a miss and
// never overwritten by a conditional write. The order is still the keys' byte
// order, which is the order Firestore keeps string IDs in. A collection keeps
// one encoding for its life: a store reads a document written under another
// as corrupt, and Open refuses a collection whose first document shows one.
//
// The driver speaks the Firestore v1 API through the generated client
// (cloud.google.com/go/firestore/apiv1) and not through the library's
// high-level client, which retries commits and reads an environment variable.
// Every request carries an option turning the generated client's retries off,
// and every connection the driver dials has gRPC's own retries off, so nothing
// is ever re-sent behind the caller's back.
//
// Set is a whole-document replace, or under a raw key an update of v, e and
// w, which clears an expiry by leaving e out.
// Create is a commit on the precondition that the document does not exist;
// Firestore cannot test whether a document has lapsed, so a lapsed one is read
// and then overwritten on its update time. Replace, CompareAndSwapValue, Swap,
// Increment, Touch and Persist are a read and a commit on the update time the
// read saw, repeated up to CASAttempts times when another writer got there
// first. A version is the document's update time, its expiry, and two tags
// naming the store and the key; CompareAndSwap and CompareAndDelete are one
// commit on that update time. Firestore keeps a document's update time across
// a write that leaves it unchanged, so every write carries a fresh nonce in w,
// which makes every write change the document and move its version, as the
// reference model's one revision per write does. Counters are decimal text in
// v.
//
// Expiry is judged against Config.Clock on every read, condition, scan and
// count, so a lapsed key is absent at once; a Firestore TTL policy on e, which
// this driver does not create, only reclaims space. GetMany is
// BatchGetDocuments, SetMany and DeleteMany are BatchWrite, which is not atomic
// and may apply out of order, and AtomicSetMany and AtomicDeleteMany are one
// commit. A scan pages through a query ordered by document name, every page
// at the read time of the first; a reverse scan is a descending query where
// the database serves one and a count and an offset where it does not. Len is
// a COUNT aggregation. Txn is a Firestore read-write transaction, serializable,
// with the function's writes buffered so that it reads them back.
//
// # Supported backend versions
//
// Any Native-mode database the Firestore v1 API serves, through the
// cloud.google.com/go/firestore version this module's go.mod requires,
// recorded for each release in compatibility.json; and the gcloud Firestore
// emulator, which the integration tests target. The optional
// conformance suite runs against a real database too, under every key
// encoding, when IQKVS_FIRESTORE_LIVE=1 and IQKVS_FIRESTORE_LIVE_PROJECT and
// IQKVS_FIRESTORE_LIVE_DATABASE name one (live_test.go); it never runs by
// default.
//
// # What this driver refuses
//
// No watch: Firestore's listeners coalesce changes and reconnect silently,
// which is best-effort at most, and that is a project of its own. No snapshot
// handle: a held view outlives Firestore's one-hour read window and fails
// rather than degrades. No image, no Clear, no prefix delete and no prefix
// count, no Flush, which a durable write does not need, and no zero-copy view.
// Bytes is offered and returns -1, because Firestore reports no size for a
// collection. A scan is not resumable from a cursor. MAPPING.md says what each
// refusal is and why.
//
// # Backend configuration the descriptor depends on
//
// Open probes two things and the descriptor follows: whether the database
// serves a descending key scan, which decides whether a reverse scan is native
// or a count and an offset (Config.ReverseScan can fix the answer), and which
// a production database does only once a __name__ descending index exists for
// the collection group, refusing it with the emulator's code until then; and whether
// the expiry field e is queryable, which decides whether Len can leave lapsed
// documents out and so whether it is exact. A TTL policy on e reclaims space
// and changes nothing the descriptor says. The driver creates nothing: not the
// database, not an index, not a policy. It recommends exempting v and w from
// single-field indexing, which otherwise indexes and bills the start of every
// value and every nonce, and keeping e indexed if Len should be exact.
//
// # Transport security
//
// A store reaches Firestore over TLS, verified and authenticated by the client
// library with the environment's default credentials or those in
// Config.ClientOptions. Config.Emulator turns both off and sends the
// emulator's owner credential, so it is accepted on this machine's loopback
// interface and refused elsewhere unless Config.InsecurePlaintext is set in Go;
// the startup log record says emulator=true, and insecure_plaintext=true when
// the permission is in use. A connection string can name an emulator, as
// emulator=, which is the one way a connection string turns transport security
// off, and only on loopback, because it cannot carry InsecurePlaintext.
//
// FIRESTORE_EMULATOR_HOST never configures this driver: the generated client
// does not read it, and this driver never connects to the address it holds.
// Open refuses, with ErrInvalidArgument and before any request, when the
// variable is set and Emulator is empty, because a program that exports it
// expects an emulator and would otherwise reach production with its default
// credentials. The refusal names the variable and not its value. It covers a
// client lent in Config.Client and a connection lent with option.WithGRPCConn
// too, which go wherever their lender dialled them and beside which Emulator
// cannot be set, so with those the only way to open a store is to unset the
// variable, which is what the refusal then says. Reading the variable only to
// refuse is the one named exception to the design's rule that a
// constructor reads no environment variable (section 2, the Firestore driver).
//
// # Reaching the native client (escape hatch)
//
// Client returns the generated *apiv1.Client and Unwrap the same client typed
// as any; CollectionName and DocumentName give the resource names a key's
// document has, so native code can address the same documents. A client the
// store built is the store's, and closing it closes the store's connection. A
// client lent in Config.Client is the caller's and is never closed by the
// store; its own call options, its connection's gRPC retry policy, its
// library logging, which writes requests whole, keys and values with them, and
// its OpenTelemetry instrumentation, whose spans carry the server's messages
// and so document names, are the lender's to configure. A connection lent in
// Config.ClientOptions with option.WithGRPCConn is the caller's too: the store
// builds its client over it, quiet and without telemetry, and neither Close
// nor a failed Open closes it, and its transport security, retry policy and
// interceptors are the lender's.
//
// # Definition of done
//
// the driver report, item by item: (1) Open validates, returns no nil pair, creates
// nothing, makes one bounded set of read-only checks, and Config.String
// redacts credentials (config.go, firestore.go, printing_test.go); (2) every
// operation checks its context first, and scans between pages; (3) Close is
// idempotent and closes only a client the store built (Subject.Borrowed in
// driverreport_test.go); (4) the conformance suite runs plain and nested under
// Prefix, Typed, emulate and Faulty against the emulator, over each key
// encoding (firestore_test.go, raw_test.go, driverreport_test.go); (5) misses are (nil, false, nil) and never errors; (6)
// the descriptor is built once from the configuration and the probes; (7) keys
// and values are held to the published limits before any request, and, with
// KeyEncodingRaw, keys to the raw key rules (raw_stub_test.go); (8) is met
// with a named deviation: a server's error is reduced to its gRPC code under
// fixed text, reachable through status.FromError and errors.As with a
// GRPCStatus method, and the native status and its details are not preserved,
// because Firestore's messages name the document and so the key; a transport
// or context error is preserved, a context that ends in flight still matches
// its own error, writes that may have landed are ambiguous, and nothing is
// retried; (9) example_test.go is a secure production configuration, checked
// by example_gate_test.go, and Open itself refuses FIRESTORE_EMULATOR_HOST set
// with no Emulator; (10) the integration tests use a project per process and a
// collection per test, and wipe the project; (11) has benchmark cells in
// dev/bench/drivers/firestore, but no retained run establishes their
// overhead; (12) fuzz_test.go covers the configuration
// and connection string, both key codecs, the raw key rules and the version
// token; (13) deps.allow lists every direct requirement; (14) this comment;
// (15) the Firestore driver, accepted, names the maintainer, and MAPPING.md names the
// maintainer and the security plan, which driverreport_test.go checks.
//
// # Connection strings
//
// firestore://project/database/collection[/document/collection...] with the
// parameters below, as in firestore://my-proj/(default)/kv,
// firestore://my-proj/orders-db/tenants/acme/kv?keys=hex or
// firestore://my-proj/(default)/kv?keys=raw. The database is
// always written out, (default) for the default one. A connection string never
// carries a credential, a user, a password or a port.
//
// dsngen:grammar begin (generated from the Config tags; edit those, not this)
//
//	firestore://[?casattempts=&emulator=&getchunk=&keys=&maxvalue=&name=&opentimeout=&reverse=&scanpage=&txnattempts=&writechunk=]
//
//	casattempts  integer                        — CASAttempts bounds every loop that reads a document and writes it on the condition that it has not changed
//	emulator     string                         — Emulator is the address of a Firestore emulator, and setting it turns off transport security and authentication and sends the emulator's owner credential, so that security rules are skipped
//	getchunk     integer                        — GetChunk is how many document names one batch read carries
//	keys         sortedbase64|hex|raw           — KeyEncoding is how a key becomes a document ID: sortedbase64 unless set, hex, or raw
//	maxvalue     size, such as 64KiB or 2MB     — MaxValueBytes narrows the largest value accepted, and can never raise it above what a document holds
//	name         string                         — Name is an optional label for the descriptor, so that two stores in one process can be told apart
//	opentimeout  duration, such as 100ms or 5s  — OpenTimeout bounds the checks Open makes of the database
//	reverse      auto|native|offset|refuse      — ReverseScan is how a reverse enumeration is served: auto unless set, native, offset, or refuse
//	scanpage     integer                        — ScanPage is how many documents one query of a scan asks for
//	txnattempts  integer                        — TxnAttempts bounds how many times a transaction's function is run when Firestore aborts it
//	writechunk   integer                        — WriteChunk is how many writes one non-atomic batch write carries
//
// dsngen:grammar end
package firestore
