// Package sqlkv is the engine-independent core of the SQL drivers: one
// semantic implementation of the iqkvs contract over a table of keys, run
// from constant statements each engine writes in its own dialect.
//
// There are three SQL driver modules in this repository, driver/sqlite,
// driver/postgres and driver/mysql (MySQL and MariaDB), and they are one store
// over three engines only if what a version token means, when a key has
// lapsed, which error is ambiguous and which statement a write may be
// retried on are decided once. A rule written twice is a rule that drifts:
// one copy gains a fix, the other keeps the defect, and every test in every
// module passes. So the rules live here, and an engine module supplies only
// what is genuinely its own: the statement text, the bind and quote style,
// how its errors classify and how it executes.
//
// This package is part of the root module, which has no third-party
// dependencies and never will, so it imports the standard library and the
// root's own packages and nothing else, the way internal/rediswire does for
// the two Redis drivers. It reaches an engine only through the [Executor]
// seam, and there are three executors behind it: the database/sql executor of
// [NewSQLDB], which MySQL's driver and PostgreSQL's New run on; SQLite's
// native executor over ncruces' API, in driver/sqlite; and pgx's native
// executor over pgxpool and pgconn, in driver/postgres, which PostgreSQL's
// Open runs on. The core reads an executor's [Traits] and never its type.
//
// # The layout every engine shares
//
// A store is one table of five columns and a one-row meta table beside it:
//
//	k    the key, bytes, the primary key; bytewise order
//	v    the value, bytes, never NULL: an empty value is stored as empty
//	life a random, non-zero number drawn when the key is created, or when a
//	     lapsed row is overwritten
//	ver  1 when the key is (re)created, plus one on every write
//	exp  the deadline in Unix milliseconds, rounded up; NULL means none
//
// The version token is 0x01, the first eight bytes of the meta table's
// store_id, life and ver, so a token from another store, another driver or
// another life of the key is refused rather than matched (see [ParseToken]).
//
// # Statements
//
// The core owns what each statement means: its [StmtID], its name, whether it
// writes and whether it returns rows, in the catalogue [Catalog]. An engine
// owns only the text, written in slot SQL ({t}, {meta}, {exp_index} and
// @name parameters, {rows}...{/rows} for a multi-row statement on an engine
// with no arrays, and MySQL's session variable {lapsed}) and rendered once at
// construction by [Render] in the engine's [Dialect]: $n, ?n or MySQL's bare
// ? for each appearance, double quotes or backticks. It refuses comments
// (MySQL's # among them), statement separators, dollar quoting, escape
// strings, backslashes in literals, a backtick anywhere, a double-quoted
// string under backticks, more placeholders than the engine allows, and
// anything it does not know. A statement an engine does not supply withdraws
// the operation that needs it.
//
// # Transport
//
// The two networked engines share one TLS ladder (transport.go): the
// sslmode vocabulary, the verification one handshake records or enforces,
// the decision each outcome leads to and the floor a pool may not fall
// below. Each engine's module attaches it to its own client library.
//
// # Retries
//
// Nothing here re-sends a statement behind the caller's back except Txn,
// bounded by its attempts and jittered, and the named emulated-strong loops,
// bounded by their own attempts. A write whose outcome cannot be known is
// reported Ambiguous by the rules in classify.go and is never re-run.
package sqlkv
