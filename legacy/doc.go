// Package legacy migrates call sites between the incumbent key-value interface,
// IQ Hive's earlier internal key-value package, and this repository's, in
// either direction, one call site at a time.
//
// [Adapt] puts a new store behind the old interface, so a call site that holds
// a GenericKVStore keeps compiling while what is underneath becomes an
// [iqkvs.Store]. [Import] puts an old store behind the new interface, so code
// written against [iqkvs.Store] can run over a backend the migration has not
// reached yet. Between them a migration proceeds without a flag day.
//
// # Why the interface is redeclared
//
// [GenericKVStore] is the incumbent's interface, written out here rather than
// imported. Importing it would put apierror, iqlog, go-cache, redigo and the
// Bigtable client into a module of this repository, two of them private
// modules CI cannot fetch and all of them things the dependency allowlist
// would have to be told to permit. Go satisfies interfaces
// structurally, so the incumbent's own *KVSMemory, *KVSRedis and *KVSBigTable
// satisfy this declaration with the identical method set and neither side
// imports the other. The duplication is the mechanism, not an oversight. If
// the incumbent's interface ever changes, this one does not follow silently:
// the call site that passes a value stops compiling, which is the outcome a
// migration wants.
//
// # What this package preserves and what it does not
//
// The adapter preserves the incumbent's observable behaviour rather than
// correcting it, because a silent behaviour change during a migration is the
// worst possible time for one. Every preserved behaviour carries a
// "// Compat:" marker naming the register row that documents it, and the
// register at docs/migration/quirks.md names, for each one, the incumbent file
// and line it was read from, the test that would fail if the marker's code
// were removed, and the anchor in the migration guide that explains what to do
// about it.
//
// Some of the incumbent's behaviour is not preserved, and each of those is a
// register row too, with the reason and, where one exists, the option that
// restores it. The largest is the miss: the incumbent has three miss
// representations behind one interface, and this package cannot have three
// defaults. See [WithMissError] and [WithRedisMissSemantics].
//
// One defect is corrected with no option to restore it, because it is one no
// migration should inherit: the incumbent could dial a "tls://" location
// without TLS. [ParseRedisLocation] sets UseTLS for every such location, and
// refuses a location with no host rather than returning an address Go would
// dial on this machine.
//
// # Credentials
//
// The incumbent's Redis location format puts the password in the path, which
// [iqkvs/dsn.Redact] does not recognise: run over
// "tls://redis.example.com:6379/s3cr3t" it returns the string unchanged, and
// over "tls://host:6379/pa@ss" it returns "tls://host:***@ss", which leaks the
// tail of the password while looking redacted. So this package does its own
// redaction, in [RedisLocation.String] and everywhere an error or a log line
// could reach a location string, and kvtest.CheckPrintedSecrets runs over the
// module to hold it to that.
//
// # Deprecation
//
// This module exists for the duration of a migration and is deprecated when
// the migration completes. Nothing new should be written against
// [GenericKVStore].
package legacy
