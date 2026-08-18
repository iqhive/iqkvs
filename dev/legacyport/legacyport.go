// Package legacyport holds the Bigtable arm of the incumbent's own test suite,
// ported against bttest.
//
// The incumbent, IQ Hive's earlier internal key-value package, ran its
// interface test twice: against its memory backend and against a live shared
// pre-production Bigtable instance.
// legacy/ported_interface_test.go ports the first and records why the second
// could not be ported as it stood. This package is the second, against bttest,
// the in-memory Bigtable the client library ships.
//
// It is here rather than in the legacy module because the legacy module is
// standard-library only, which is the reason it redeclares the incumbent's
// interface rather than importing it, and the Bigtable arm needs the Bigtable
// client. The development module is never published, so a dependency here is a
// dependency nobody inherits.
//
// It runs the incumbent's test, unchanged, three ways: against a
// reimplementation of the incumbent's KVSBigTable derived line by line from its
// source, against legacy.Adapt over driver/bigtable, which is a call site
// migrated in one line, and, through legacy.Import and back, as a migration in
// progress.
package legacyport
