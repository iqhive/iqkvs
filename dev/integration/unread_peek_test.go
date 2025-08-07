//go:build linux || darwin

package integration

import (
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

// waitUntilUnread blocks until the socket under conn holds at least n bytes
// that nothing in this process has read.
//
// It peeks rather than reads, because what a caller arranges with it is a
// socket that is closed with those bytes still in it, and reading them would
// arrange the opposite. The wait is the runtime's own wait for the socket to
// become readable, so nothing here sleeps, and the read deadline bounds it.
func waitUntilUnread(tb testing.TB, conn net.Conn, n int) {
	tb.Helper()

	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		tb.Fatalf("waiting for unread bytes needs a TCP connection, and this is a %T", conn)
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		tb.Fatalf("reaching the socket under the connection: %v", err)
	}
	if err := tcp.SetReadDeadline(time.Now().Add(dialTimeout)); err != nil {
		tb.Fatalf("%v", err)
	}
	defer func() { _ = tcp.SetReadDeadline(time.Time{}) }()

	peek := make([]byte, n)
	var (
		got     int
		peekErr error
	)
	err = raw.Read(func(fd uintptr) bool {
		got, _, peekErr = syscall.Recvfrom(int(fd), peek, syscall.MSG_PEEK)
		switch {
		case errors.Is(peekErr, syscall.EAGAIN):
			// Nothing yet, so wait until the socket is readable.
			return false
		case peekErr != nil, got == 0, got >= n:
			return true
		default:
			// Some of it, so wait for the rest.
			return false
		}
	})
	switch {
	case err != nil:
		tb.Fatalf("waiting for the client's bytes to arrive: %v", err)
	case peekErr != nil:
		tb.Fatalf("looking at the client's bytes: %v", peekErr)
	case got < n:
		tb.Fatalf("the client hung up after %d of the %d bytes it was to send", got, n)
	}
}
