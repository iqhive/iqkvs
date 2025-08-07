//go:build windows

package integration

import (
	"net"
	"syscall"
	"testing"
)

// The Winsock numbers socketerrors.go writes out are the system's own: the two
// package syscall names on Windows are compared with its names, and the one it
// does not name is compared with what a refused connect returns here.
func TestTheWinsockNumbersAreTheSystemsOwn(t *testing.T) {
	if wsaECONNRESET != syscall.WSAECONNRESET {
		t.Errorf("the reset is written as %d and Windows numbers it %d", uintptr(wsaECONNRESET), uintptr(syscall.WSAECONNRESET))
	}
	if wsaECONNABORTED != syscall.WSAECONNABORTED {
		t.Errorf("the abort is written as %d and Windows numbers it %d", uintptr(wsaECONNABORTED), uintptr(syscall.WSAECONNABORTED))
	}

	conn, err := net.DialTimeout("tcp", RefusedAddress(t), dialTimeout)
	if err == nil {
		_ = conn.Close()
		t.Fatal("a connect to an address nothing listens on succeeded")
	}
	if !connectionRefused(err) {
		t.Errorf("a refused connect failed with %v, which is not the refusal this package reads on Windows", err)
	}
}
