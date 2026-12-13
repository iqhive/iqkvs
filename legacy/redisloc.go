package legacy

import (
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// DefaultRedisPort is the port NewKVSRedis appended to a location with no
// colon in it, and the port [ParseRedisLocation] appends to one.
const DefaultRedisPort = "6379"

// RedisLocation is the incumbent's Redis location, parsed.
//
// An adapter-specific configuration would pull a client dependency into every
// migrating call site. A connection string would also place the password in
// text likely to be logged. This representation keeps transport selection
// with the caller and permits redacting the containing value.
type RedisLocation struct {
	// Address is the host:port to dial, with [DefaultRedisPort] appended if
	// the location had no port.
	Address string
	// Password is the password to send with AUTH: whatever followed the last
	// slash, as the incumbent read it. It is empty when the location carried
	// none.
	Password string
	// UseTLS is whether to dial with TLS, which is whether the location began
	// with "tls://". The incumbent did not always agree; see
	// [ParseRedisLocation].
	UseTLS bool
}

// String renders the location without its password.
func (l RedisLocation) String() string {
	scheme := ""
	if l.UseTLS {
		scheme = "tls://"
	}
	if l.Password == "" {
		return scheme + l.Address
	}
	return scheme + l.Address + "/***"
}

// GoString renders the location without its password, so that %#v and a
// %v of a struct containing one are safe too.
func (l RedisLocation) GoString() string {
	return fmt.Sprintf("legacy.RedisLocation{Address:%q, Password:%q, UseTLS:%v}",
		l.Address, redactedMark(l.Password), l.UseTLS)
}

// Format renders the location without its password under every verb.
//
// String and GoString answer only the verbs package fmt asks them for; any
// other verb, %d for one, makes it print the fields, the password among them.
// A Formatter is asked first and for every verb, so this is where that is
// closed: %#v is GoString's text and every other verb is String's.
func (l RedisLocation) Format(f fmt.State, verb rune) {
	if verb == 'v' && f.Flag('#') {
		_, _ = io.WriteString(f, l.GoString())
		return
	}
	driverutil.FormatRedacted(f, verb, l.String())
}

// LogValue renders the location without its password for log/slog, whose JSON
// handler would otherwise marshal the fields.
func (l RedisLocation) LogValue() slog.Value { return slog.StringValue(l.String()) }

// MarshalJSON renders the location without its password for encoding/json,
// which reaches none of the printing methods and would otherwise write every
// exported field. What is given up is a JSON round trip through this type,
// which nothing needs: the location is re-parsed from the incumbent's format.
func (l RedisLocation) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(l.String()) }

// redactedMark returns a fixed marker for a non-empty secret and the empty
// string for an absent one, so that a rendering says whether there is a
// password without saying anything about it. The marker is fixed rather than
// derived from the value: a length, a prefix or a hash is a fact about the
// password, and a fact about a password is a smaller secret rather than none.
func redactedMark(secret string) string {
	if secret == "" {
		return ""
	}
	return "***"
}

// ParseRedisLocation converts the incumbent's Redis location format.
//
// The format is what NewKVSRedis accepted: an optional "tls://" prefix, a host
// with an optional port, and an optional password after the last "/". It is
// not a connection string this repository's dsn package parses and never will
// be: a password is whatever follows the last slash, so a password containing
// one cannot be written in it.
//
// The steps are the incumbent's, from storage_redis.go lines 28 to 43, with the
// last of them moved to the front:
//
//  1. If the location begins with "tls://", the prefix is removed and TLS is
//     used.
//  2. If what is left contains a "/", everything after the last one is the
//     password and everything before it is the location.
//  3. If what is left contains no ":", ":6379" is appended.
//
// The incumbent removed the prefix last, and that order is a defect this does
// not reproduce (Q-13 in docs/migration/quirks.md). On "tls://host", with no
// password, the incumbent's last "/" was the second slash of the prefix, so it
// took "host" as the password and dialled "tls:/" without TLS; and on
// "tls://host/pw" the colon of "tls:" satisfied step 3, so it dialled "host"
// with no port. Here a location that begins with "tls://" always has UseTLS
// set, and what follows the prefix is read exactly as a location without one
// would be. Every location the incumbent read as a host, a port and the
// transport security its scheme asked for gives the incumbent's values.
//
// A location whose host comes out empty, such as "", ":6379" or "/password",
// returns the zero RedisLocation and [ErrNoHost] rather than an address to dial
// (Q-24). The incumbent did not take a leading slash as a separator, so it
// dialled, and this would have printed, "/password:6379" as the address.
// Every other input returns a nil error.
func ParseRedisLocation(s string) (RedisLocation, error) {
	// storage_redis.go:40 removes the prefix after :29 has taken the
	// password. Removing it first is what keeps the prefix's own slashes and
	// colon out of the two steps below.
	location, useTLS := strings.CutPrefix(s, "tls://")

	password := ""
	if i := strings.LastIndex(location, "/"); i >= 0 {
		password = location[i+1:]
		location = location[:i]
	}

	// Compat: Q-14 docs/migration/incumbent.md#a-location-with-no-colon-gets-6379
	// -- storage_redis.go:34 appends the port when what is left has no colon.
	if !strings.Contains(location, ":") {
		location += ":" + DefaultRedisPort
	}

	// Go's dialler reads an empty host as this machine, so an unset variable
	// would reach whatever Redis listens there. It is refused instead. So is a
	// location that still begins with a slash: its host is as empty, and what
	// follows the slash is the front of a password that has a slash in it, which
	// an Address would print.
	if strings.HasPrefix(location, ":") || strings.HasPrefix(location, "/") {
		return RedisLocation{}, ErrNoHost
	}

	return RedisLocation{Address: location, Password: password, UseTLS: useTLS}, nil
}
