package kvtest

import (
	"log/slog"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// Construction is how a driver's constructor is reached, which item 1 is about.
//
// A constructor cannot be checked through the [Store] interface, because by the
// time there is a store the constructor has already returned. So a driver hands
// over the few closures the item needs and the check drives them, rather than
// every driver writing the same four cases by hand and each getting one of them
// slightly wrong.
type Construction struct {
	// Valid builds a store from a configuration that is expected to work.
	Valid func(tb testing.TB) (iqkvs.Store, error)

	// Invalid lists configurations that must be refused before any avoidable
	// input or output happens.
	Invalid []InvalidConfig

	// Render is Config.String() for a configuration carrying every value named
	// in Secrets, so that the redaction can be checked on the rendering a
	// caller would actually log.
	Render func() string

	// Secrets are the values that must appear in no rendering and in no error.
	// They are the credentials the configuration was given, not a pattern.
	Secrets []string

	// Printed is every value this driver builds from a configuration carrying
	// those secrets that a program could hand to a printer: the configuration
	// itself, the store built from it, and anything else of the driver's that
	// keeps one.
	//
	// It exists because Render alone decides too little. Config.String is a
	// method, and a method is exactly what package fmt refuses to call on a
	// value it reached through an unexported field, so a store keeping its
	// configuration by value prints every character of it whatever String
	// says. The check drives the four verbs and log/slog over each of these
	// rather than over the rendering, because those are what a program writes.
	//
	// Every driver supplies it. A driver that leaves it out fails the check
	// rather than skipping it, because the one thing worse than a credential
	// in a log is a report saying nothing put one there.
	Printed func(tb testing.TB) []Printable

	// PrintsASecret is every value this driver hands a caller that prints a
	// credential and that nothing in this repository can stop.
	//
	// So a driver names such a value here and the check drives it the opposite
	// way round: it requires the leak to still be there. A run that finds the
	// credential gone fails, which is how the day the library stops keeping it
	// in the open becomes a day somebody notices, and the fix is then to delete
	// the declaration and move the value into Printed. The report prints every
	// entry beside item 1 as a clause nothing decided, with the reason the
	// entry gives, so a reader of the report meets the leak rather than
	// inferring it from a list they cannot see.
	//
	// It is not an escape from the check. A value goes here only when the
	// credential is in a type this repository does not own; a value of the
	// driver's own that leaks is a defect in the driver.
	PrintsASecret []KnownLeak

	// Unreachable builds a store against an address that cannot answer, so
	// that the bound on the health check can be measured rather than trusted.
	// It needs a network, so the check that uses it declares a backend.
	Unreachable func(tb testing.TB) (iqkvs.Store, error)

	// Bound is how long the constructor's one health check is allowed to take.
	// Zero means the check that measures it does not run.
	Bound time.Duration

	// Logged builds a store from a configuration carrying every value in
	// Secrets, with logger as its lifecycle logger, and closes it before
	// returning where it can.
	//
	// A nil logger means the store is built with none, which is the half of the
	// check that decides the telemetry contract's defaults clause: a driver that fell back
	// to slog.Default when it was given no logger would emit records a program
	// never asked for, and the only way to see that is to install a handler as
	// the default and find nothing in it.
	//
	// It exists because nothing else in this file sees the attribute list a
	// driver passes to Logger.Info. Render, Printed and PrintsASecret between
	// them cover what a program hands a printer, and a lifecycle log is what
	// the driver hands one on the program's behalf. Today those attributes are
	// counts, booleans and probe outcomes, so nothing leaks, and nothing
	// mechanically keeps it that way: the day somebody adds an address or a
	// user name to that line is the day it stops being true.
	Logged func(tb testing.TB, logger *slog.Logger) error
}

// Printable is one value a driver builds that somebody may print.
type Printable struct {
	// Name says what the value is, and names the subtest. It is what a failure
	// reports, because the failure must not quote the text it is about.
	Name string

	// Value is the value itself, handed to the printer as it stands. A store
	// is passed as the pointer a caller holds, not dereferenced, because the
	// pointer is what a caller has and what they would print.
	Value any
}

// KnownLeak is one value a driver hands a caller that prints a credential and
// that this repository cannot stop.
//
// Name and Why are here rather than worked out from the value because they are
// what the report prints. A reader of a driver's acceptance has no way to run
// the check and no way to see the list, so the two sentences that tell them
// which value it is and what keeps the credential in the open have to travel
// with the declaration.
type KnownLeak struct {
	// Name says which value it is, and names the subtest. It is what a failure
	// reports, because the failure must not quote the credential it is about.
	Name string

	// Why says what keeps the credential where a printer reaches it, in one
	// sentence and naming the type that owns the field. It is printed in the
	// report beside item 1, which is where a reader meets it.
	Why string

	// Build returns the value, built from a configuration carrying every
	// credential named in Secrets. It is a closure for the reason Printed is:
	// building it may need a backend and a test to fail against.
	Build func(tb testing.TB) any
}

// InvalidConfig is one configuration the constructor must refuse.
type InvalidConfig struct {
	// Name says what is wrong with it, and names the subtest.
	Name string

	// Open attempts the construction. It must return no store and an error.
	Open func(tb testing.TB) (iqkvs.Store, error)

	// Sentinel is the error the refusal must wrap. Nil means
	// [iqkvs.ErrInvalidArgument], which is what a validation failure is.
	Sentinel error
}
