//go:build !(linux || darwin)

package integration

import (
	"net"
	"testing"
)

// waitUntilUnread cannot look into a socket without reading it on this
// platform, so it returns at once and leaves the order of the client's bytes
// and the listener's answer to the race between them.
//
// That still tests something here. The race is the one the windows-latest runs
// of the handshake rows lost, and a listener that depends on winning it fails
// the test that calls this whenever it loses.
func waitUntilUnread(testing.TB, net.Conn, int) {}
