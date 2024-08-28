package driverutil_test

import (
	"testing"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// TestIsLoopbackHost holds the check a driver makes before it dials a
// plaintext endpoint to the hosts it must let through and the ones it must not.
//
// The second list is the one that matters: each of them is a host a plaintext
// connection would reach over a network, and a name that only looks local is
// among them, because what a name resolves to is not in the configuration.
func TestIsLoopbackHost(t *testing.T) {
	for _, host := range []string{
		"localhost", "LOCALHOST", "localhost.", "service.localhost",
		"127.0.0.1", "127.1.2.3", "::1", "[::1]", "[::1%lo]", "0:0:0:0:0:0:0:1",
	} {
		if !driverutil.IsLoopbackHost(host) {
			t.Errorf("%q is a loopback host and was not recognised as one", host)
		}
	}
	for _, host := range []string{
		"", "service.internal", "localhost.example.com", "mylocalhost", "10.0.0.1",
		"192.168.1.10", "0.0.0.0", "::", "[::ffff:10.0.0.1]", "128.0.0.1", "service-local",
	} {
		if driverutil.IsLoopbackHost(host) {
			t.Errorf("%q was taken for a loopback host, and a plaintext connection to it leaves the machine", host)
		}
	}
}

// TestHostOf reads the host out of the address shapes the drivers are given.
func TestHostOf(t *testing.T) {
	for address, want := range map[string]string{
		"127.0.0.1:8500":       "127.0.0.1",
		"[::1]:8086":           "::1",
		"service.internal:443": "service.internal",
		"localhost":            "localhost",
		"local-emulator":       "local-emulator",
	} {
		if got := driverutil.HostOf(address); got != want {
			t.Errorf("the host of %q is %q, not %q", address, got, want)
		}
	}
}
