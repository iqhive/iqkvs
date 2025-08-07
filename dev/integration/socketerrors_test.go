package integration

import (
	"io"
	"net"
	"os"
	"syscall"
	"testing"
)

// Each platform's report of a reset and of a refused connect is read as what it
// is, and Winsock's numbers are read only on Windows.
//
// The Windows errors are built the way Go hands them up there, an
// *os.SyscallError inside a *net.OpError, with the numbers the windows-latest
// runs printed: WSAECONNRESET for the forwarder's reset ("An existing
// connection was forcibly closed by the remote host") and WSAECONNABORTED for
// the handshake listener's ("An established connection was aborted by the
// software in your host machine"). The first is the reset the forwarder's test
// requires and the second is not a reset of an established exchange at all,
// which is why it is not read as one.
//
// The other rows hold the rest of the platforms to exactly what the checks
// were before Windows was taught: their own ECONNRESET and ECONNREFUSED, and
// nothing of Winsock's.
func TestEachPlatformsSocketErrorsAreReadAsWhatTheyAre(t *testing.T) {
	read := func(syscallName string, errno syscall.Errno) error {
		return &net.OpError{Op: "read", Net: "tcp", Err: &os.SyscallError{Syscall: syscallName, Err: errno}}
	}
	dial := func(syscallName string, errno syscall.Errno) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: syscallName, Err: errno}}
	}

	cases := []struct {
		name    string
		goos    string
		err     error
		reset   bool
		refused bool
	}{
		{"a reset on Windows", "windows", read("wsarecv", wsaECONNRESET), true, false},
		{"an abort on Windows", "windows", read("wsarecv", wsaECONNABORTED), false, false},
		{"a refused connect on Windows", "windows", dial("connectex", wsaECONNREFUSED), false, true},
		{"ECONNRESET on Windows, where no socket call returns it", "windows", read("wsarecv", syscall.ECONNRESET), false, false},
		{"an orderly end on Windows", "windows", io.EOF, false, false},
		{"a reset elsewhere", "linux", read("read", syscall.ECONNRESET), true, false},
		{"a refused connect elsewhere", "linux", dial("connect", syscall.ECONNREFUSED), false, true},
		{"Winsock's reset elsewhere", "linux", read("read", wsaECONNRESET), false, false},
		{"Winsock's refusal elsewhere", "darwin", dial("connect", wsaECONNREFUSED), false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := resetOn(c.goos, c.err); got != c.reset {
				t.Errorf("read as a reset: %v, and it is %v", got, c.reset)
			}
			if got := refusedOn(c.goos, c.err); got != c.refused {
				t.Errorf("read as a refused connect: %v, and it is %v", got, c.refused)
			}
		})
	}
}
