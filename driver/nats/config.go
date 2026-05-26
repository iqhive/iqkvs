package nats

import (
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Limits this driver publishes of its own. NATS subjects have no hard length,
// but a key travels in a subject on every publish and every read, and a
// thousand bytes is well inside every server's control-line limit.
const (
	maxKeyBytes        = 1024
	defaultOpTimeout   = 5 * time.Second
	defaultCASAttempts = 64
)

// TLS is the transport security configuration [Config.TLS] carries, under a
// name a caller can write.
//
// It is an alias rather than a type of its own, because the configuration is
// shared with every other remote driver in this repository so that an operator
// configures it once and a reviewer reads one thing. What the alias adds is the
// ability to name it: the shared type lives in an internal package, which a
// program outside this repository may not import.
//
// Verification is on in the zero value and there is one way to turn it off,
// named InsecureSkipVerify, which is a field of Go source rather than anything
// a connection string can reach.
type TLS = driverutil.TLS

// Config describes a store over one JetStream key-value bucket.
//
//dsn:generate scheme=nats,natss
type Config struct {
	// Servers are the server addresses, host:port each. An address may carry
	// the client library's own scheme: nats:// is plaintext, and tls:// secures
	// the connection to every server in the list, which is how the client
	// library reads it; transport security is then configured by TLS as if
	// TLS.Enabled were set.
	Servers []string `dsn:"@host"`
	// Bucket is the key-value bucket. Construction opens it and creates
	// nothing: a bucket is provisioned with its history, replicas and
	// limits by whoever owns the deployment.
	Bucket string `dsn:"@path"`
	// Username and Password authenticate, when the server asks.
	Username string `dsn:"@user"`
	Password string `dsn:"@password,secret"`
	// Token authenticates with a token, for a server configured with one,
	// instead of a user and a password; setting both is refused. A
	// connection string carries a token as a userinfo with no password,
	// nats://token@host, which is how the client library reads it too, and
	// the one consequence is that a user with an empty password cannot be
	// written in a connection string. It is never printed: every rendering
	// of this configuration and of the store shows a marker, and the startup
	// log record says auth=token.
	Token string `dsn:"-"`

	// TLS is the transport security, shared with every other remote driver so
	// that an operator configures it once. The natss scheme turns it on, as
	// does a server written as tls://host:port. A private certificate
	// authority and a client certificate are set here, and verification is on
	// unless InsecureSkipVerify says otherwise, which no connection string can,
	// because a parameter that turned verification off would be one somebody
	// pastes into a deployment to make an error go away.
	TLS driverutil.TLS `dsn:"-"`

	// Conn is a connection to lend the store, which it does not close. When
	// it is set Servers and the credentials are not read, and TLS must be
	// left unset: a lent connection was secured, or not, by whoever dialled
	// it.
	Conn *natsgo.Conn `dsn:"-"`

	// Name is an optional label, given to the connection this store dials and
	// to the descriptor.
	Name string `dsn:"name"`
	// ConnectTimeout bounds dialling a server.
	ConnectTimeout time.Duration `dsn:"connecttimeout"`
	// CASAttempts bounds the read-and-conditional-write loop that
	// Replace, CompareAndSwapValue, Increment, Swap, Touch and Persist are
	// built on, so that a key written continuously by others ends in
	// ErrConflict rather than a loop that never finishes.
	CASAttempts int `dsn:"casattempts"`

	// KeyEncoding is how a key becomes a subject token. The default sends
	// keys as they are and refuses, before anything is sent, a key a subject
	// cannot carry; base64url encodes every key, which accepts any bytes and
	// makes the bucket's keys unreadable to other clients.
	KeyEncoding KeyEncoding `dsn:"keys,enum=raw|base64url"`

	// Logger receives the store's lifecycle events. Nil logs nothing.
	Logger *slog.Logger `dsn:"-"`
}

// KeyEncoding names how keys are written into subjects.
type KeyEncoding string

// The key encodings.
const (
	// KeyEncodingRaw sends keys as they are. It is the default, because it
	// is the one other clients of the bucket can read.
	KeyEncodingRaw KeyEncoding = "raw"
	// KeyEncodingBase64URL encodes keys with unpadded URL-safe base64, whose
	// alphabet is inside the subject-token one.
	KeyEncodingBase64URL KeyEncoding = "base64url"
)

// String renders the effective configuration with its credentials redacted,
// which is what section 6 requires of a remote driver and what a program
// logs at startup.
//
// The password and the token are redacted by field. The server list is
// redacted by dsn.Redact, because the client library also takes a credential
// there: nats://user:password@host keeps the user and loses the password, and
// nats://token@host, which the library reads as a token rather than a user,
// loses the whole of what precedes the at sign. A lent connection is named rather than walked, because its
// options hold the URL it was dialled with and whatever credential that
// carried.
func (c Config) String() string { return c.render() }

// GoString renders the same text for %#v.
//
// The verb prints a value as Go source and there is no Go source for this value
// that is safe to print, so what it prints is the rendering instead. It is kept
// beside [Config.Format] because a caller may hold this type behind a
// fmt.GoStringer and ask it directly, and because the two must not disagree
// about what a safe rendering is.
func (c Config) GoString() string { return c.render() }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string: the text handler formats
// it with a verb, which String covers, and the JSON handler marshals it, which
// String does not. Resolving to text before either of them runs is what closes
// the second, and every handler resolves.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.render()) }

// Format renders the same text under every verb a printer has.
//
// It is the method that decides this type. Package fmt consults a Stringer for
// %v, %s, %q, %x and %X and a GoStringer for %#v, and answers every other verb
// by reporting the value the verb did not suit, which restarts the walk with
// every method turned off and reaches the password field itself. A Formatter is
// consulted first and for every verb; [driverutil.FormatRedacted] says what
// each verb then prints.
func (c Config) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, c.render()) }

// MarshalJSON renders the same text for encoding/json.
//
// A program that dumps its whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json writes of a struct is
// its exported fields, the password among them. What is given up is a JSON
// round trip through this type, which nothing needs: a configuration is written
// down as a connection string, and [Config.ApplyDSN] is what reads one back
// with the credential in it.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(c.render()) }

// render is the text every printing method returns.
func (c Config) render() string {
	lent := c.Conn != nil
	c.Conn = nil
	// A server address can carry a credential too, as
	// nats://user:password@host or as nats://token@host, which the client
	// library reads as a token; dsn.Redact removes both.
	servers := make([]string, len(c.Servers))
	for i, server := range c.Servers {
		servers[i] = dsn.Redact(server)
	}
	c.Servers = servers
	text := driverutil.Render(c)
	if lent {
		// The renderer is handed no connection, so that it walks nothing of
		// the client library's, and the line then says that one was lent.
		text = strings.Replace(text, "Conn: nil", "Conn: <*nats.Conn>", 1)
	}
	return text
}

// Validate reports a configuration that cannot be used.
func (c Config) Validate() error {
	if c.Conn == nil && len(c.Servers) == 0 {
		return fmt.Errorf("%w: nats: name at least one server, or lend a connection", iqkvs.ErrInvalidArgument)
	}
	if !bucketName(c.Bucket) {
		return fmt.Errorf("%w: nats: the bucket name must be letters, digits, '-' and '_'", iqkvs.ErrInvalidArgument)
	}
	if c.ConnectTimeout < 0 {
		return fmt.Errorf("%w: nats: ConnectTimeout is negative", iqkvs.ErrInvalidArgument)
	}
	if c.CASAttempts < 0 || c.CASAttempts > 10000 {
		return fmt.Errorf("%w: nats: CASAttempts is %d; it must be between 1 and 10000",
			iqkvs.ErrInvalidArgument, c.CASAttempts)
	}
	if c.Token != "" && (c.Username != "" || c.Password != "") {
		return driverutil.InvalidConfig(driverName, "Token",
			"is set beside Username or Password; a token and a user are two ways to authenticate, and the server is sent one")
	}
	switch c.KeyEncoding {
	case "", KeyEncodingRaw, KeyEncodingBase64URL:
	default:
		return fmt.Errorf("%w: nats: KeyEncoding is neither raw nor base64url", iqkvs.ErrInvalidArgument)
	}
	for _, s := range c.Servers {
		if s == "" || strings.ContainsAny(s, " ,") {
			return fmt.Errorf("%w: nats: a server address is empty or holds a separator", iqkvs.ErrInvalidArgument)
		}
	}
	if c.Conn != nil && !reflect.ValueOf(c.TLS).IsZero() {
		return driverutil.InvalidConfig(driverName, "TLS",
			"is set beside Conn; a lent connection was secured, or not, by whoever dialled it, and this store would not read it")
	}
	return c.withServerTLS().TLS.Validate(driverName)
}

// authentication names how a store dialled from this configuration
// authenticates, for the startup log record, which carries the kind and never
// the credential. A credential written into a server address is the client
// library's to send and is not counted here.
func (c Config) authentication() string {
	switch {
	case c.Conn != nil:
		return "lent"
	case c.Token != "":
		return "token"
	case c.Username != "":
		return "user"
	default:
		return "none"
	}
}

// withServerTLS returns a copy with transport security on when a server
// address asks for it.
//
// The client library reads tls:// on any address as an instruction to secure
// the connection to every server in the list, so a configuration naming one
// is a configuration with transport security on whatever TLS.Enabled says.
// Treating it as one is what makes a private authority in TLS apply to it
// rather than be refused as material configured for a plaintext connection,
// and what makes the store's rendering say what the connection is.
func (c Config) withServerTLS() Config {
	for _, s := range c.Servers {
		scheme, _, ok := strings.Cut(s, "://")
		if ok && (strings.EqualFold(scheme, "tls") || strings.EqualFold(scheme, "wss")) {
			c.TLS.Enabled = true
			break
		}
	}
	return c
}

func (c Config) normalise() Config {
	c = c.withServerTLS()
	if c.ConnectTimeout == 0 {
		c.ConnectTimeout = 2 * time.Second
	}
	if c.CASAttempts == 0 {
		c.CASAttempts = defaultCASAttempts
	}
	if c.KeyEncoding == "" {
		c.KeyEncoding = KeyEncodingRaw
	}
	return c
}

// url joins the servers into the list the client dials.
func (c Config) url() string {
	urls := make([]string, len(c.Servers))
	for i, s := range c.Servers {
		switch {
		case strings.Contains(s, "://"):
			urls[i] = s
		default:
			urls[i] = "nats://" + s
		}
	}
	return strings.Join(urls, ",")
}

// bucketName is JetStream's rule for a bucket, [a-zA-Z0-9_-]+.
func bucketName(s string) bool {
	if s == "" || len(s) > 255 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// ValidKey reports whether key is one a JetStream bucket can hold: letters,
// digits and -/_=. only, with no empty token, so no leading or trailing dot
// and no two dots together. A key is part of a subject, and those are the
// characters a subject token may carry without being read as a wildcard or a
// separator.
func ValidKey(key string) bool {
	if key == "" || len(key) > maxKeyBytes || key[0] == '.' || key[len(key)-1] == '.' || strings.Contains(key, "..") {
		return false
	}
	for i := range len(key) {
		c := key[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '-', c == '/', c == '_', c == '=', c == '.':
		default:
			return false
		}
	}
	return true
}
