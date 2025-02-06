// Package sqlkvtest exercises SQL-specific hazards alongside portable
// kvtest conformance. Each engine supplies its store and hooks through Subject;
// CheckInvariants can inspect raw metadata when that access is available.
//
// Cases cover transaction, replay, expiry and ownership behavior under the
// default configuration. Unsupported capabilities and absent hooks are named
// when a case skips.
//
// suite.go defines the local item numbers used in test output.
package sqlkvtest
