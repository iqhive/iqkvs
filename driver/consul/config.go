package consul

import (
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"time"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Consul's own limits: a value of 512 kilobytes and sixty-four operations to a
// transaction. The key limit is this driver's, well inside the request line an
// agent accepts, because a key travels in a URL path.
const (
	maxKeyBytes   = 1024
	maxValueBytes = 512 * 1024
	maxTxnOps     = 64
)

// TLS is the transport security configuration [Config.TLS] carries, under a
// name a caller can write.
//
// It is an alias of the configuration every remote driver in this repository
// shares, so that an operator configures it once and a reviewer reads one
// thing. Verification is on in the zero value and there is one way to turn it
// off, named InsecureSkipVerify, which is a field of Go source rather than
// anything a connection string can reach.
type TLS = driverutil.TLS

// Config describes a store over a Consul agent's key-value store.
//
// A store that builds its own client builds it from this configuration alone.
// The Consul client library's default configuration reads the CONSUL_*
// environment, and ReadEnvironment is how a program asks for that; without it
// no variable changes what the store sends, which is section 2's rule that a
// constructor reads no environment variable.
//
//dsn:generate scheme=consul
type Config struct {
	// Address is the agent's host:port, or unix:// and the name of the unix
	// socket the agent listens on: a path, or on Linux an @ and the name of a
	// socket in the abstract namespace. A socket is on this machine, so the
	// plain-HTTP rule HTTPS describes accepts it as it accepts localhost.
	Address string `dsn:"@host"`
	// Token is the ACL token, which travels in a header and never in a URL.
	Token string `dsn:"@password,secret"`
	// Prefix scopes the store: every key is stored under it, and Clear and
	// the enumerations reach nothing outside it. It ends in a slash if it is
	// not empty; one is added when it does not.
	Prefix string `dsn:"@path"`
	// Datacenter selects a datacenter other than the agent's own.
	Datacenter string `dsn:"dc"`
	// HTTPS dials the agent over TLS, with the certificate verified against
	// the host's authorities or the one TLS names. TLS.Enabled means the same.
	//
	// Without either the agent is reached over plain HTTP, which Open accepts
	// for an agent on this machine, at localhost, 127.0.0.1 or ::1, and
	// refuses for any other unless InsecurePlaintext is set, because the ACL
	// token travels in a header and every key and value in the request.
	HTTPS bool `dsn:"https"`
	// TLS is the transport security's material: a private certificate
	// authority, a client certificate, the name the agent's certificate must
	// carry. HTTPS, or TLS.Enabled, turns it on, and material set while it is
	// off is refused, because it describes a connection that is plaintext.
	// TLS.InsecureSkipVerify is the one way to turn verification off.
	TLS driverutil.TLS `dsn:"-"`
	// ReadEnvironment builds the client from the Consul client library's
	// default configuration, which reads the environment the consul command
	// reads, rather than from this Config alone.
	//
	// With it, CONSUL_HTTP_TOKEN_FILE and CONSUL_HTTP_TOKEN supply the ACL
	// token when Token is empty; CONSUL_HTTP_AUTH adds HTTP basic
	// authentication to every request; CONSUL_HTTP_SSL=true turns TLS on;
	// CONSUL_CACERT, CONSUL_CAPATH, CONSUL_CLIENT_CERT, CONSUL_CLIENT_KEY and
	// CONSUL_TLS_SERVER_NAME configure it when TLS names no material of its
	// own; and CONSUL_NAMESPACE and CONSUL_PARTITION select the Enterprise
	// namespace and partition the keys are in. CONSUL_HTTP_ADDR is replaced
	// by Address, and CONSUL_HTTP_SSL_VERIFY=false does not turn verification
	// off. Without it none of these has any effect. The startup log record
	// says read_environment, and where the token came from.
	ReadEnvironment bool `dsn:"-"`
	// InsecurePlaintext permits plain HTTP to an agent on another machine.
	//
	// Everything the store sends then crosses the network in cleartext: the
	// ACL token, any basic-auth credential ReadEnvironment supplies, and every
	// key and value. It is named for what it costs, as InsecureSkipVerify is
	// in the other drivers, and it is a field of Go source rather than a
	// connection-string parameter, so that it is set where a reviewer reads
	// it. The startup log record says insecure_plaintext=true when it is in
	// use.
	InsecurePlaintext bool `dsn:"-"`
	// Consistent makes every read go through the leader with a quorum check,
	// which the descriptor follows: without it a read during a leader change
	// may be stale.
	Consistent bool `dsn:"consistent"`
	// WatchWait bounds each blocking query a watch makes.
	WatchWait time.Duration `dsn:"watchwait"`
	// CASAttempts bounds the read-and-compare-and-swap loops.
	CASAttempts int `dsn:"casattempts"`
	// Name is an optional label for the descriptor.
	Name string `dsn:"name"`

	// Client is a client to lend the store instead; Address, Token,
	// Datacenter, HTTPS and InsecurePlaintext are then not read, and TLS and
	// ReadEnvironment are refused beside it, because they describe a client
	// the store builds.
	Client *api.Client `dsn:"-"`
	// Logger receives the store's lifecycle events. Nil logs nothing.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its token redacted, which is
// what section 6 requires of a remote driver and what a program logs at
// startup.
//
// The redaction is by field rather than by searching the text: the Token field
// carries the tag the connection-string parser is generated from, and the tag
// is what marks it as a secret. An empty token renders as empty, because "no
// token is configured" is a fact an operator needs and is not itself a secret.
func (c Config) String() string { return driverutil.Render(c) }

// GoString renders the same text for %#v.
//
// The verb prints a value as Go source and there is no Go source for this value
// that is safe to print, so what it prints is the rendering instead. It is kept
// beside [Config.Format] because a caller may hold this type behind a
// fmt.GoStringer and ask it directly, and because the two must not disagree
// about what a safe rendering is.
func (c Config) GoString() string { return driverutil.Render(c) }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string: the text handler formats
// it with a verb, which String covers, and the JSON handler marshals it, which
// String does not. Resolving to text before either of them runs is what closes
// the second, and every handler resolves.
func (c Config) LogValue() slog.Value { return slog.StringValue(driverutil.Render(c)) }

// Format renders the same text under every verb a printer has.
//
// It is the method that decides this type. Package fmt consults a Stringer for
// %v, %s, %q, %x and %X and a GoStringer for %#v, and answers every other verb
// by reporting the value the verb did not suit, which restarts the walk with
// every method turned off and reaches the Token field itself. A Formatter is
// consulted first and for every verb; [driverutil.FormatRedacted] says what
// each verb then prints.
func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json.
//
// A program that dumps its whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json writes of a struct is
// its exported fields, the token among them. What is given up is a JSON round
// trip through this type, which nothing needs: a configuration is written down
// as a connection string, and [Config.ApplyDSN] is what reads one back with the
// token in it.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }

// Validate reports a configuration that cannot be used.
func (c Config) Validate() error {
	if c.Client == nil {
		socket, overUnix := unixSocket(c.Address)
		switch {
		case c.Address == "":
			return fmt.Errorf("%w: consul: name the agent's address, or lend a client", iqkvs.ErrInvalidArgument)
		case overUnix:
			// The client library reads a scheme in the address itself, so a
			// socket's name that carries one would be read as an address.
			if socket == "" || strings.Contains(socket, "://") {
				return fmt.Errorf("%w: consul: a unix:// address names no socket", iqkvs.ErrInvalidArgument)
			}
		default:
			if _, _, err := net.SplitHostPort(c.Address); err != nil {
				return fmt.Errorf("%w: consul: the address is not host:port", iqkvs.ErrInvalidArgument)
			}
		}
	}
	p := strings.TrimSuffix(strings.TrimPrefix(c.Prefix, "/"), "/")
	if p != "" && !pathSafe(p) {
		return fmt.Errorf("%w: consul: the prefix has an empty, '.' or '..' segment, which an HTTP path would not keep",
			iqkvs.ErrInvalidArgument)
	}
	if c.WatchWait < 0 || c.CASAttempts < 0 || c.CASAttempts > 10000 {
		return fmt.Errorf("%w: consul: WatchWait is negative or CASAttempts is outside 1 to 10000", iqkvs.ErrInvalidArgument)
	}
	if c.Client != nil {
		switch {
		case !reflect.ValueOf(c.TLS).IsZero():
			return driverutil.InvalidConfig(driverName, "TLS",
				"is set beside Client; a lent client was secured, or not, by whoever built it, and this store would not read it")
		case c.ReadEnvironment:
			return driverutil.InvalidConfig(driverName, "ReadEnvironment",
				"is set beside Client; a lent client was built by whoever lent it, and this store builds nothing")
		}
		return nil
	}
	return c.transportTLS().Validate(driverName)
}

// transportTLS is the TLS configuration with Enabled set whenever HTTPS asks
// for transport security, which is what the material in it is checked and
// used against.
func (c Config) transportTLS() driverutil.TLS {
	t := c.TLS
	t.Enabled = t.Enabled || c.HTTPS
	return t
}

func (c Config) normalise() Config {
	p := strings.TrimSuffix(strings.TrimPrefix(c.Prefix, "/"), "/")
	if p != "" {
		p += "/"
	}
	c.Prefix = p
	if c.WatchWait == 0 {
		c.WatchWait = 30 * time.Second
	}
	if c.CASAttempts == 0 {
		c.CASAttempts = 64
	}
	return c
}

// pathSafe reports whether key survives being a URL path unchanged: no empty
// segment, which a leading, trailing or doubled slash makes and an HTTP server
// merges, and no "." or ".." segment, which it resolves. Either would make two
// keys name one entry.
func pathSafe(key string) bool {
	for seg := range strings.SplitSeq(key, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}
