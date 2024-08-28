// Package driverutil holds what every driver needs and none should reimplement.
//
// Drivers differ in the commands they send. They do not differ in how a key is
// validated, how an expiry is rounded, how a counter is encoded, how a backend
// error becomes a portable one, or how a health check is bounded. Putting those
// here once means a new driver inherits them, and means a fix reaches every
// driver rather than the one whose bug was noticed.
//
// It is importable from the nested driver modules: Go's internal rule is about
// import paths, and every module in this repository shares the prefix.
//
// Redaction of a connection string is deliberately not here. There is one
// implementation of it, in package dsn, because two implementations of
// credential redaction means fixing one and leaving the other leaking. What is
// here is the different job dsn cannot do: [Render] prints a configuration
// struct for a startup log, and rather than finding a secret in text that has
// already been written it decides, field by field, what may be written at
// all.
package driverutil
