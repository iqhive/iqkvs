// Command iqkvsctl reads and writes a store from a terminal.
//
// Usage:
//
//	iqkvsctl [flags] <verb> [arguments]
//
// The verbs are the API contract's: get, set, delete, exists, scan, ping, describe
// and bench-smoke. There is no conformance verb and there will not be one; see
// "What it will not do" below.
//
// # The connection string does not come from the command line
//
// By default it is read from the IQKVS_DSN environment variable, or from a file
// named by -dsn-file. A string on a command line is in the shell history, in the
// process table for every user on the machine for as long as the process runs,
// and in whatever ps output a monitoring agent collects; Go cannot portably
// rewrite its own argv, so by the time this program's first line runs the
// password has already left. Redaction is about text once it is inside the
// process and does not touch that.
//
//	export IQKVS_DSN='rediss://user:pass@cache:6379/0'
//	iqkvsctl get session:1
//
// -dsn accepts one on the command line and requires -dsn-on-command-line
// beside it, which is the explicit acknowledgement that the paragraph above
// applies.
//
// # describe is the reason this exists
//
// It prints the whole descriptor — the profile, the guarantees, the expiry
// model, the enumeration and subscription records, the published limits, whether
// the store was probed, and the support level of every capability — for the
// deployment in front of you.
//
// Nothing else in this repository can answer that. The capability matrix in the
// README is generated from committed snapshots taken against the pinned
// integration stack, so it says what a named backend answered on a named day
// and cannot say what your cluster answers under your configuration, which is
// exactly what a backend-configured retention or an unknown durability depends
// on.
//
// # What it will not do
//
// It never empties a store. No clear, no flush, no drop: a verb that empties a
// shared cache from a command line is not a verb this tool offers, whatever
// flags guard it. The four remote drivers each require an AllowFlush
// configuration field before they will do it at all, and this tool does not set
// it.
//
// It provisions nothing, which is the driver report's first rule for a driver and is
// no weaker for an operator tool.
//
// It does not expose the native escape hatch. Client() and NativeClientOf exist
// so that a program can send a command this library does not model; a
// command-line tool that surfaced them would be a second redis-cli with none of
// redis-cli's care.
//
// It refuses a write or a delete against an address that is not on this machine
// unless -allow-nonlocal is given. A loopback address is provably nobody else's;
// anything else may be a colleague's development server or, on a bad day,
// something real. That is the argument dev/integration/address.go already makes
// for IQKVS_IT_ALLOW_NONLOCAL, applied here.
//
// And it runs no conformance suite. the API contract's verb list has none, the
// design asks for none from this tool anywhere else, and the suite's
// entry point takes a *testing.T that nothing outside package testing can
// satisfy. The three honest shapes for such a check are recorded in checkpoint
// 4.12 of the phase plan so that the question is settled rather than reopened;
// none of them is owed here.
package main
