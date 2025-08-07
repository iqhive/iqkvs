package integration

import (
	"errors"
	"runtime"
	"syscall"
)

// The Winsock error numbers the wire rows are told apart by, written out
// because package syscall names only some of them, and those only when it is
// built for Windows.
//
// They are what a socket call returns on Windows, and Go hands them up as they
// are, an *os.SyscallError inside a *net.OpError: a reset is WSAECONNRESET and
// a refused connect is WSAECONNREFUSED, where Linux and macOS say ECONNRESET
// and ECONNREFUSED. Package syscall defines ECONNRESET and ECONNREFUSED on
// Windows too, but as numbers of Go's own that no socket call returns, and
// syscall.Errno.Is does not equate them with Winsock's, so
// errors.Is(err, syscall.ECONNRESET) is false for every reset Windows reports.
// The values are the ones the Windows Sockets error code list gives, and the
// Windows build of this package's tests checks them against the system's.
const (
	// wsaECONNABORTED is a connection Windows' own stack aborted, which is how
	// the handshake listener's reset arrived on windows-latest. It is not read
	// as a reset of an established exchange, and nothing here needs it to be.
	wsaECONNABORTED = syscall.Errno(10053)
	// wsaECONNRESET is a connection the peer reset.
	wsaECONNRESET = syscall.Errno(10054)
	// wsaECONNREFUSED is a connect that nothing was listening for.
	wsaECONNREFUSED = syscall.Errno(10061)
)

// connectionReset reports whether err is this platform's report of a peer that
// reset an established connection.
func connectionReset(err error) bool { return resetOn(runtime.GOOS, err) }

// connectionRefused reports whether err is this platform's report of a connect
// that nothing was listening for.
func connectionRefused(err error) bool { return refusedOn(runtime.GOOS, err) }

// resetOn is [connectionReset] for a named platform, so that what Windows
// reports can be read on a machine that is not running it.
//
// Elsewhere it is exactly the check the rows made before Windows was taught.
func resetOn(goos string, err error) bool {
	if goos == "windows" {
		return errors.Is(err, wsaECONNRESET)
	}
	return errors.Is(err, syscall.ECONNRESET)
}

// refusedOn is [connectionRefused] for a named platform, for the same reason.
func refusedOn(goos string, err error) bool {
	if goos == "windows" {
		return errors.Is(err, wsaECONNREFUSED)
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}
