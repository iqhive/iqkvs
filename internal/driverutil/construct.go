package driverutil

import (
	"fmt"

	"github.com/iqhive/iqkvs"
)

// Ownership records who must close the native client a store issues its
// commands through.
//
// the portable API contract item 7 gives the two constructors different jobs: Open builds
// the client and owns it, New borrows the caller's and must leave it alone.
// The same item prohibits an OwnClient bool option, and this is the reason the
// rule is a value the store carries rather than a flag a caller passes:
// ownership follows from which constructor ran, so it is not something anybody
// outside the driver is entitled to choose.
type Ownership uint8

// The two ways a store comes to have a client.
const (
	// Borrowed is a client the caller created and still owns.
	//
	// It is the zero value because of which mistake it turns into. A driver
	// that forgets to record ownership and leaves a client open has leaked
	// one, which the caller can see and close; a driver that closes a client
	// it was lent has broken whatever else in the program was using it, which
	// the caller cannot see and cannot undo.
	Borrowed Ownership = iota
	// Owned is a client the driver built in Open and must close in Close.
	Owned
)

// OwnsClient reports whether Close must release the client.
func (o Ownership) OwnsClient() bool { return o == Owned }

// String names the ownership for a descriptor, a report or a log line.
func (o Ownership) String() string {
	if o == Owned {
		return "owned"
	}
	return "borrowed"
}

// Release closes the client when the store owns it and does nothing when it
// does not.
//
// It is the driver report item 3's last clause as one call. The condition is easy to
// write and easy to write once too often, and a driver that spells it out in
// its own Close writes it correctly on the day it is written rather than on
// the day a second constructor is added.
func (o Ownership) Release(closeClient func() error) error {
	if !o.OwnsClient() || closeClient == nil {
		return nil
	}
	return closeClient()
}

// EscapeHatch is a store that hands back the native client it issues its
// commands through.
//
// the driver contract requires the hatch and names it Client and Unwrap. A driver
// writes both, each returning the client library's own type, which is what a
// caller reaching for the hatch wants and is also why no interface can match
// them: the return types differ per driver. This declares a third method whose
// type is erased, so that a check can find the hatch by asserting an interface
// instead of by searching for a method name. The name matters here more than
// usual, because Unwrap already means two other things in this repository, the
// error chain's method and the wrapper stack's, and a check that looked for
// the name alone would report a hatch on stores that have none.
type EscapeHatch interface {
	// NativeClient returns the same client the driver's own Client method
	// returns, with its type erased.
	NativeClient() any
}

// NativeClientOf returns a store's native client when the store declares the
// escape hatch, and reports false when it does not.
//
// A store that declares the hatch and returns nothing from it is treated as
// having none, because a caller cannot use a client that is not there and a
// report should not claim the hatch exists.
func NativeClientOf(store any) (client any, ok bool) {
	hatch, ok := store.(EscapeHatch)
	if !ok {
		return nil, false
	}
	c := hatch.NativeClient()
	return c, c != nil
}

// InvalidConfig reports a configuration the driver refuses to open.
//
// It is the structured error the driver report item 1 asks for, so that a caller can
// tell a configuration mistake from a backend that is down by inspecting the
// error rather than by reading its text, and it is returned before the
// constructor dials anything, so that the mistake is not reported as a dial
// failure.
//
// It names the field and the reason and has nowhere to put a value. That is
// deliberate: the wrapper contract requires Open to redact secrets in its errors, and
// an error with no channel for a value cannot carry a password. The reason is
// a fixed sentence about the field rather than a rendering of what was in it.
func InvalidConfig(driver, field, reason string) error {
	return Invalid(iqkvs.OpOpen, driver,
		fmt.Errorf("%w: %s %s", iqkvs.ErrInvalidArgument, field, reason))
}
