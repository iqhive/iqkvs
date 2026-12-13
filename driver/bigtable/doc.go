// Package bigtable is a Google Cloud Bigtable driver: one table, a key per
// row, Tier 2.
//
// It exists because the incumbent, IQ Hive's earlier internal key-value
// package, has production Bigtable data, and the first thing it must do is read
// that data. Its layout is
// therefore the incumbent's by default: the value is the latest cell of
// column family cfn, qualifier cn.
//
//	store, err := bigtable.Open(ctx, bigtable.Config{
//		Project: "my-project", Instance: "my-instance", Table: "sessions",
//	})
//
// The definition of done it is held to is the driver report of the design,
// docs/writing-a-driver.md in this repository.
//
// # The model
//
// A key is a row key. Set replaces every cell of the value column with one
// written at the server's timestamp, in one row mutation, which Bigtable
// applies atomically; Get reads the latest cell. Create, Replace and
// CompareAndSwapValue are CheckAndMutate, so the server compares and writes in
// one step. GetMany is ReadRows over a row list, and SetMany and DeleteMany are
// ApplyBulk, atomic per row and not per batch. No write is sent twice, so one
// that may have been applied is reported as ambiguous and left to the caller.
//
// Increment is Bigtable's ReadModifyWrite, a big-endian signed 64-bit integer
// in a counter column of its own, cfn:ctr unless configured. That differs from
// the incumbent, which incremented its value column; IncumbentCounters
// restores that layout to read and continue the incumbent's counters, and
// the Bigtable counter layout records why it is not the default.
//
// # Backend version window
//
// Any Bigtable instance the Cloud Bigtable data API v2 serves, and the gcloud
// emulator and bttest, which its conformance suite runs against in every
// build. The client library is the cloud.google.com/go/bigtable version this
// module's go.mod requires, recorded for each release in compatibility.json.
//
// # Unsupported capabilities
//
// No expiry: a column family's garbage-collection policy is not a per-key
// expiry and is never presented as one. No versions: a cell's timestamp can be
// set by any client, so it is not monotonic, and a compare-and-swap is on the
// value instead. No consistent scan or snapshot, no watch, no transaction, no
// atomic batch across rows, no Len, Clear or Flush, and no empty key, which
// Bigtable does not have. MAPPING.md says what each refusal is and why.
//
// # Backend configuration the descriptor depends on
//
// Whether the app profile routes to one cluster or several decides whether
// reads are linearizable or eventual, and the data API cannot report it, so
// Config.MultiCluster says it and the descriptor follows. The table's
// garbage-collection policies are not read, because that needs the admin API
// and this driver holds no admin client; a policy that removes the latest cell
// of a column removes the key, and the descriptor's retention says the backend
// decides. Construction creates nothing: examples/bigtable-admin provisions a
// table and closes its admin client.
//
// # Transport security
//
// A store reaches Bigtable over TLS, verified and authenticated by the client
// library with the credentials in Config.ClientOptions. Config.Emulator turns
// both off, so it is accepted on this machine's loopback interface and refused
// elsewhere unless Config.InsecurePlaintext is set in Go; the startup log
// record says emulator=true, and insecure_plaintext=true when the permission
// is in use. BIGTABLE_EMULATOR_HOST is read by the client library itself when
// Emulator is empty, and this driver, which reads no environment variable,
// cannot see it.
//
// # The native escape hatch
//
// Client returns the *bigtable.Client and Table the *bigtable.Table. Both are
// the store's: closing the client closes the store's connection.
package bigtable
