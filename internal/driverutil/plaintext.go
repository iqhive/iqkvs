package driverutil

import (
	"net"
	"strings"
)

// IsLoopbackHost reports whether a host names this machine's loopback
// interface, which is the one place a plaintext connection carries nothing
// past the machine it started on.
//
// The answer is read from the text and nothing is resolved. "localhost" and a
// name under the .localhost domain are loopback names by definition (RFC 6761),
// and an address is loopback when it is in 127.0.0.0/8 or is ::1, with or
// without the brackets and zone an IPv6 literal may carry. A name that merely
// resolves to a loopback address is not accepted, because resolving it is input
// and output this check does not do, and because what it resolves to is decided
// by whoever controls the resolver rather than by the configuration a reviewer
// reads.
func IsLoopbackHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	if zone := strings.IndexByte(host, '%'); zone >= 0 {
		host = host[:zone]
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// HostOf returns the host of an address written as host:port, or the whole
// address when it carries no port, which is how an address with the port left
// to its default is written.
func HostOf(address string) string {
	if host, _, err := net.SplitHostPort(address); err == nil {
		return host
	}
	return address
}
