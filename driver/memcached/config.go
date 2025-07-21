package memcached

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The schemes this driver answers to.
//
// Two rather than one, because whether the transport is secured is part of the
// address rather than a query parameter: a parameter that could turn
// verification off is a parameter somebody pastes into a deployment to make an
// error go away, and a scheme is the part of a connection string a reader
// already reads for this.
const (
	// Scheme is a plaintext connection to one or more servers.
	Scheme = "memcached"
	// SchemeTLS is the same with transport security on, which memcached
	// answers only when it was built and started for it.
	SchemeTLS = "memcacheds"
)

// Protocol selects which of the four wire implementations a store uses.
//
// They are four because criterion 35 is a comparison whose losers ship:
// a caller who already owns the maintained client has a reason to keep it, a
// deployment behind a proxy that speaks only the classic text protocol has a
// reason to ask for that one, and the binary protocol is deprecated upstream
// and still deployed. The capability set follows the protocol, which is why
// this is a configuration field rather than an implementation detail: the
// descriptor a store publishes is not the same for all four.
type Protocol string

// The protocols.
const (
	// ProtocolDefault leaves the choice to this driver, which takes the meta
	// protocol.
	//
	// It is a separate value from [ProtocolMeta] so that a reader of a
	// configuration can tell a caller who chose from one who did not. What it
	// resolves to is this driver's decision and is recorded in the memcached protocol choice, and
	// memcached protocol comparison is the measurement that would change it.
	ProtocolDefault Protocol = ""
	// ProtocolMeta is the meta text protocol, mg, ms, md, ma and mn.
	//
	// It is the protocol memcached recommends for new clients and the only one
	// of the four that can read a remaining expiry or ask whether a key exists
	// without fetching it, which is why its descriptor claims more than the
	// others.
	ProtocolMeta Protocol = "meta"
	// ProtocolText is the classic text protocol, get, gets, set, add and the
	// rest.
	ProtocolText Protocol = "text"
	// ProtocolBinary is the binary protocol.
	//
	// It is deprecated upstream, which was verified rather than assumed before
	// this variant was built; [Store.Descriptor] says so in its notes and
	// MAPPING.md records the source and the date. It ships because a
	// deprecated protocol is not a removed one and deployments still speak it.
	ProtocolBinary Protocol = "binary"
	// ProtocolAdapter is the maintained third-party text client,
	// github.com/bradfitz/gomemcache.
	//
	// It is the one variant a caller can hand their own client to, through
	// [New], and the only one that adds a requirement to this module.
	ProtocolAdapter Protocol = "adapter"
)

// String returns the protocol's name, which is what a connection string
// spells and what the descriptor prints.
func (p Protocol) String() string {
	if p == ProtocolDefault {
		return string(defaultProtocol) + " (by default)"
	}
	return string(p)
}

// defaultProtocol is what [ProtocolDefault] resolves to.
//
// The meta protocol, because it is the one memcached recommends and the one
// that can answer the most questions. There is no fallback: a server that
// cannot speak it fails [Open] with an error naming the protocol, rather than
// quietly opening a store with fewer capabilities than the caller's code was
// written against.
const defaultProtocol = ProtocolMeta

// resolve returns the protocol a store actually uses.
func (p Protocol) resolve() Protocol {
	if p == ProtocolDefault {
		return defaultProtocol
	}
	return p
}

// Protocols returns every value [Config.Protocol] accepts, in the order the
// documentation and the mapping document list them.
//
// It is a function rather than a table because the restriction on mutable package state forbids
// package-level state, and every caller is on a cold path: validation, a
// grammar, a test and a benchmark that sweeps the four.
//
// It is exported because the four variants are what distinguishes this driver,
// and anything that ranges over them outside this package would otherwise write
// the list again: the comparison benchmark of criterion 35 does exactly
// that, and a list written twice is a variant that stops being measured on the
// day a fifth arrives. [ProtocolDefault] is not in it, because it is a request
// for this driver's choice rather than a variant of its own, and what it
// resolves to is one of these.
func Protocols() []Protocol {
	return []Protocol{ProtocolAdapter, ProtocolText, ProtocolBinary, ProtocolMeta}
}

// KeyEncoding names the transformation applied to a key before it is sent.
//
// memcached's keys are the strictest in this repository: at most two hundred
// and fifty bytes, no whitespace and no control characters. A caller whose keys
// are none of those things needs no encoding and pays nothing; a caller whose
// keys are arbitrary bytes needs one, and which one costs them enumeration is a
// decision they make rather than one this driver makes for them.
type KeyEncoding string

// The key encodings.
const (
	// KeyEncodingNone sends keys as they are and refuses any key memcached
	// would refuse. It is the default, because an encoding applied without
	// being asked for would make this store's keys unreadable to every other
	// client of the same server.
	KeyEncodingNone KeyEncoding = ""
	// KeyEncodingBase64URL encodes keys with URL-safe base64, which accepts
	// arbitrary bytes and is reversible. It costs a third of the key length,
	// so the published key limit falls with it.
	KeyEncodingBase64URL KeyEncoding = "base64url"
	// KeyEncodingSHA256 hashes keys, which makes any key fit and cannot be
	// undone. A store using it can never enumerate, which costs this driver
	// nothing because it never could.
	KeyEncodingSHA256 KeyEncoding = "sha256"
)

// The defaults, chosen so that a Config carrying only an address opens a store
// that is safe to leave running.
const (
	// DefaultPort is appended to an address that names a host and no port.
	DefaultPort = "11211"
	// DefaultMaxIdleConns is how many idle connections one server keeps. It is
	// per server rather than in total, because a connection to one server does
	// not help a request routed to another.
	DefaultMaxIdleConns = 2
	// DefaultTimeout bounds one request and its reply when the caller's
	// context carries no deadline. memcached is a cache: a request that has
	// not been answered in this long is one the caller would rather fail than
	// wait for.
	DefaultTimeout = 500 * time.Millisecond
	// DefaultMaxKeysPerRequest is how many keys one pipelined batch carries
	// before it is split. It bounds the memory one reply can occupy in this
	// process rather than obeying a server rule, because memcached publishes
	// no limit on the number of keys in a get.
	DefaultMaxKeysPerRequest = 256
	// DefaultMaxValueBytes is memcached's own default item size limit, the one
	// a server started without -I has. The probe replaces it with what the
	// server reports, and a store whose probe did not run publishes this with
	// the limits marked as depending on a configuration nobody read.
	DefaultMaxValueBytes = 1024 * 1024
)

// MaxKeyBytes is the longest key memcached accepts, which is a property of the
// protocol rather than of a deployment.
const MaxKeyBytes = 250

// TLS is the transport security configuration [Config.TLS] carries.
//
// It is an alias rather than a type of its own, because the configuration is
// shared with every other remote driver in this repository so that an operator
// configures it once and a reviewer reads one thing. What the alias adds is the
// ability to name it: the shared type lives in an internal package, which a
// program outside this repository may not import, so without a name here a
// caller could set the field one line at a time and could never write it in the
// same composite literal as the rest of their configuration. The example in
// this package is written the way a caller would write it, which is how the
// difference was noticed.
//
// Verification is on in the zero value and there is one way to turn it off,
// named InsecureSkipVerify, which is a field of Go source rather than anything
// a connection string can reach.
type TLS = driverutil.TLS

// Config describes a memcached store.
//
// The zero value is not usable: a store needs an address, and there is no
// default address, because a library that connected to localhost when nobody
// asked it to is a library that writes somebody's data into a development
// server.
//
//dsn:generate scheme=memcached,memcacheds
type Config struct {
	// Addrs are the servers, as host:port. Several of them are a pool of
	// independent servers rather than a cluster: memcached servers do not know
	// about each other, so which server holds a key is entirely the client's
	// decision, and two clients that disagree see two different caches.
	//
	// They are required by [New] as well as by [Open], because the maintained
	// client does not disclose the servers it was built with and this driver's
	// stats read has nowhere else to go. [New] does not dial them for the
	// store's own traffic.
	Addrs []string `dsn:"@host"`

	// Protocol selects the wire implementation. The default is the meta
	// protocol; [Protocol] says what each of them costs.
	Protocol Protocol `dsn:"protocol,enum=meta|text|binary|adapter"`

	// KeyEncoding transforms keys so that a caller whose keys are not legal
	// memcached keys can use this store. The default sends keys as they are
	// and refuses the ones memcached would refuse.
	KeyEncoding KeyEncoding `dsn:"keys,enum=base64url|sha256"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// TLS is the transport security, shared with every other remote driver so
	// that an operator configures it once. The memcacheds scheme turns it on.
	// It needs a server built with --enable-ssl, which the stock image is not.
	TLS driverutil.TLS `dsn:"-"`

	// Username and Password are the SASL credentials.
	//
	// They are accepted, validated and never sent: no variant of this driver
	// authenticates yet, and [Config.Validate] refuses a configuration that
	// carries them rather than opening a store that would send its requests
	// unauthenticated. Carrying the fields and refusing them is deliberate: a
	// connection string that named a user and was silently ignored is how an
	// operator comes to believe a cache is authenticated.
	Username string `dsn:"@user"`
	Password string `dsn:"@password,secret"`

	// DialTimeout bounds establishing one connection. Zero selects
	// [DefaultTimeout].
	DialTimeout time.Duration `dsn:"dialtimeout"`

	// Timeout bounds one request and its reply, and is the deadline a call
	// whose context carries none is given. Zero selects [DefaultTimeout].
	//
	// Its connection-string name is requesttimeout rather than timeout,
	// because timeout is the registry's own parameter: it wraps any store in
	// [iqkvs.WithTimeout] and means the same thing for every backend, so a
	// driver that claimed the name would have two different bounds spelled the
	// same way.
	Timeout time.Duration `dsn:"requesttimeout"`

	// KeepAlive is how often an idle connection is probed by the operating
	// system, which is what detects a connection the other end has silently
	// stopped answering on. Zero leaves the dialler's default.
	KeepAlive time.Duration `dsn:"keepalive"`

	// HealthTimeout bounds the one check Open performs, which is the ping and
	// the probe together. Zero selects [driverutil.DefaultHealthTimeout].
	HealthTimeout time.Duration `dsn:"healthtimeout"`

	// DisableHealthCheck opens without reaching a server at all, for a program
	// that must start when its cache is down and has its own way of coping. It
	// also disables the probe, so every server-dependent field is reported as
	// unknown.
	DisableHealthCheck bool `dsn:"disablehealthcheck"`

	// ProbeServer decides whether Open asks the server about its own
	// configuration. Unset probes when this driver built the connections and
	// does not when it borrowed a client, which is section 4's default and
	// is why the field is a pointer: a plain bool cannot tell a caller who
	// said nothing from one who said no.
	ProbeServer *bool `dsn:"probe"`

	// MaxIdleConns is how many idle connections this driver keeps per server.
	// Zero selects [DefaultMaxIdleConns].
	MaxIdleConns int `dsn:"idleconns"`

	// MaxKeysPerRequest is how many keys one batch carries before it is split
	// into several. Zero selects [DefaultMaxKeysPerRequest].
	MaxKeysPerRequest int `dsn:"maxperrequest"`

	// MaxValueBytes is the item size limit this store publishes and validates
	// against before the probe reads the server's own. Zero selects
	// [DefaultMaxValueBytes], which is what a server started without -I has.
	MaxValueBytes int64 `dsn:"maxvalue,size"`

	// AllowFlush permits [Store.FlushAll], which empties every server this
	// store is connected to, including the keys of every other program sharing
	// them.
	//
	// It is the only way this driver removes a key it was not told the name
	// of, and there is no Clear for the same reason: this store's scope is a
	// server it shares, so a clear of the scope is a flush by another route.
	// Emptying somebody else's cache belongs in a line a reviewer can see.
	AllowFlush bool `dsn:"allowflush"`

	// Logger receives the lifecycle events: opening, what the probe found, and
	// closing. It never receives a key, a value or a credential.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its secrets redacted, which
// is what section 6 requires of a remote driver and what a program logs at
// startup.
//
// The redaction is by field rather than by searching the text, so a password
// that happened to look like a host name is still removed.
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
// every method turned off and reaches the password field itself. A Formatter is
// consulted first and for every verb, so this is where the rule that a
// credential reaches no log is kept; [driverutil.FormatRedacted] says what each
// verb then prints.
func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json.
//
// A program that dumps its whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json writes of a struct is
// its exported fields, the password among them. What is given up is a JSON
// round trip through this type, which nothing needs: a configuration is written
// down as a connection string, and [Config.ApplyDSN] is what reads one back
// with the credential in it.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }

// Validate reports a configuration that cannot be used, before anything is
// dialled.
//
// It is exported because a caller assembling a Config from its own settings
// deserves the error before the store is opened rather than a dial failure that
// says nothing about which field was wrong.
func (c Config) Validate() error {
	if err := c.validateShared(); err != nil {
		return err
	}
	switch {
	case c.DialTimeout < 0:
		return driverutil.InvalidConfig(driverName, "DialTimeout", "is negative")
	case c.KeepAlive < 0:
		return driverutil.InvalidConfig(driverName, "KeepAlive", "is negative")
	}
	return c.TLS.Validate(driverName)
}

// validateShared applies the checks that mean the same thing whether this
// driver dialled the servers or borrowed a client that had.
func (c Config) validateShared() error {
	if len(c.Addrs) == 0 {
		return driverutil.InvalidConfig(driverName, "Addrs",
			"is empty; a memcached store has no default address, because connecting to localhost unasked writes somebody's data into a development server")
	}
	if slices.Contains(c.Addrs, "") {
		return driverutil.InvalidConfig(driverName, "Addrs", "contains an empty address")
	}
	if !slices.Contains(Protocols(), c.Protocol.resolve()) {
		return driverutil.InvalidConfig(driverName, "Protocol",
			"is not one this driver has; the protocols are adapter, text, binary and meta")
	}
	switch c.KeyEncoding {
	case KeyEncodingNone, KeyEncodingBase64URL, KeyEncodingSHA256:
	default:
		return driverutil.InvalidConfig(driverName, "KeyEncoding",
			"is not one this driver has; the encodings are base64url and sha256, or none at all")
	}

	// Authentication is refused rather than ignored. A configuration that
	// names a user and is not sent is how an operator comes to believe a cache
	// is authenticated when every request on it is anonymous.
	switch {
	case c.Username != "":
		return driverutil.InvalidConfig(driverName, "Username",
			"is set and no variant of this driver authenticates yet, so it would be sent nowhere; see MAPPING.md")
	case c.Password != "":
		return driverutil.InvalidConfig(driverName, "Password",
			"is set and no variant of this driver authenticates yet, so it would be sent nowhere; see MAPPING.md")
	}

	switch {
	case c.Timeout < 0:
		return driverutil.InvalidConfig(driverName, "Timeout", "is negative")
	case c.HealthTimeout < 0:
		return driverutil.InvalidConfig(driverName, "HealthTimeout", "is negative")
	case c.MaxIdleConns < 0:
		return driverutil.InvalidConfig(driverName, "MaxIdleConns", "is negative")
	case c.MaxKeysPerRequest < 0:
		return driverutil.InvalidConfig(driverName, "MaxKeysPerRequest", "is negative")
	case c.MaxValueBytes < 0:
		return driverutil.InvalidConfig(driverName, "MaxValueBytes", "is negative")
	case c.MaxValueBytes > maxRepresentableValueBytes:
		return driverutil.InvalidConfig(driverName, "MaxValueBytes",
			"is larger than any memcached item can be; the protocol carries a length this driver keeps in an int")
	}
	return nil
}

// maxRepresentableValueBytes bounds the published item size limit.
//
// memcached itself refuses a -I above a gibibyte, and this driver keeps a
// value's length in an int, so a configured limit above this would be a limit
// no reply could satisfy and a number the parsers would have to defend against
// for no purpose.
const maxRepresentableValueBytes = 1024 * 1024 * 1024

// validateBorrowed applies the checks that still mean something over a client
// the caller built.
//
// It refuses less than its Redis sibling does, and the reason is that this
// driver still dials something of its own over a borrowed client. The
// maintained client cannot express a stats command and cannot read an expiry,
// so [Store.Len], the probe and PreserveTTL go over one small connection this
// driver opens, and the addresses and the dial settings are how that connection
// is configured. They are read rather than ignored, and what they do not do is
// change how the borrowed client dials: the descriptor of a borrowed store says
// its transport security is the caller's for exactly that reason.
//
// What is still refused is a protocol, because New takes the maintained
// client's type and there is nothing else it could be.
func (c Config) validateBorrowed() error {
	if err := c.validateShared(); err != nil {
		return err
	}
	if c.Protocol.resolve() != ProtocolAdapter {
		return driverutil.InvalidConfig(driverName, "Protocol",
			"names a protocol this driver implements itself, and New borrows the maintained client; open the other protocols with Open")
	}
	// Transport security is refused rather than read, for the reason the user
	// name is refused above. A borrowed client dials for itself and does not
	// disclose how, so a store built here secures nothing a caller's requests
	// travel over whatever this field says. The one connection this driver
	// opens for itself would be secured and the store's own traffic would not,
	// which is an operator believing in a transport they do not have.
	//
	// Refusing this one field refuses the whole struct, which is why there is no
	// list of field names here to fall behind the type: every other field of it
	// is material, and material configured with this field off is already
	// refused where the dialler is built.
	if c.TLS.Enabled {
		return driverutil.InvalidConfig(driverName, "TLS.Enabled",
			"is on and New borrows a client that dials for itself, so this driver cannot secure the store's traffic; build the secured connection with Open")
	}
	return nil
}

// normalise fills in the defaults. It is applied to a copy, so a caller's
// Config is never modified.
func (c Config) normalise() Config {
	c.Protocol = c.Protocol.resolve()
	if c.MaxIdleConns == 0 {
		c.MaxIdleConns = DefaultMaxIdleConns
	}
	if c.MaxKeysPerRequest == 0 {
		c.MaxKeysPerRequest = DefaultMaxKeysPerRequest
	}
	if c.MaxValueBytes == 0 {
		c.MaxValueBytes = DefaultMaxValueBytes
	}
	if c.Timeout == 0 {
		c.Timeout = DefaultTimeout
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = c.Timeout
	}
	addrs := make([]string, len(c.Addrs))
	for i, addr := range c.Addrs {
		addrs[i] = withDefaultPort(addr)
	}
	c.Addrs = addrs
	return c
}

// withDefaultPort appends the standard port to an address that names only a
// host.
//
// An address in brackets is an IPv6 literal, whose own colons are not a port,
// so the port is looked for after the closing bracket rather than anywhere in
// the string.
func withDefaultPort(addr string) string {
	if addr == "" {
		return addr
	}
	if addr[0] == '[' {
		if end := strings.IndexByte(addr, ']'); end >= 0 && end == len(addr)-1 {
			return addr + ":" + DefaultPort
		}
		return addr
	}
	if strings.IndexByte(addr, ':') >= 0 {
		return addr
	}
	return addr + ":" + DefaultPort
}

// encoder returns the key encoder this configuration selects, or nil for none.
func (c Config) encoder() driverutil.KeyEncoder {
	switch c.KeyEncoding {
	case KeyEncodingBase64URL:
		return driverutil.Base64URLKeys()
	case KeyEncodingSHA256:
		// The readable prefix is empty on purpose. It exists so that a person
		// looking at the server can tell what a key was for, and it is stored
		// in the clear, so a driver that switched it on for everybody would
		// have decided that every caller's key prefixes are safe to disclose.
		return driverutil.SHA256Keys(0)
	case KeyEncodingNone:
		return nil
	default:
		return nil
	}
}

// limits are the sizes this store publishes before the probe runs.
func (c Config) limits() iqkvs.Limits {
	return iqkvs.Limits{
		MaxKeyBytes:   c.maxKeyBytes(),
		MaxValueBytes: int(c.MaxValueBytes),
		// A batch larger than MaxKeysPerRequest is split rather than refused,
		// so there is no size a caller may not ask for, which is what a zero
		// says here.
		MaxBatchOps: 0,
	}
}

// maxKeyBytes is the longest key a caller may pass, which is the protocol's
// limit undone by whatever the encoder does to a key on the way out.
//
// It is the caller's key that is validated rather than the encoded one,
// because a caller cannot act on a limit expressed in a form they never see.
func (c Config) maxKeyBytes() int {
	switch c.KeyEncoding {
	case KeyEncodingBase64URL:
		// Base64 without padding turns n bytes into ceil(n*4/3), so the
		// largest n whose encoding still fits is the limit times three over
		// four, rounded down.
		return MaxKeyBytes * 3 / 4
	case KeyEncodingSHA256:
		// Every key becomes the same sixty-four characters, so no key is too
		// long. The limit published is the protocol's, because a limit of zero
		// would mean no limit at all and a caller handing this store a
		// gigabyte-long key should still be refused before it is hashed.
		return MaxKeyBytes
	case KeyEncodingNone:
		return MaxKeyBytes
	default:
		return MaxKeyBytes
	}
}

// Option sets one field of a Config by name.
//
// The fields are the configuration and these are the named way to set them, so
// that a caller who builds a Config in Go writes the same thing a connection
// string says. An option never reads a field it does not set, so the order they
// are applied in cannot matter.
type Option func(*Config)

// WithProtocol selects the wire implementation.
func WithProtocol(p Protocol) Option { return func(c *Config) { c.Protocol = p } }

// WithKeyEncoding transforms keys so that keys memcached would refuse become
// keys it accepts.
func WithKeyEncoding(e KeyEncoding) Option { return func(c *Config) { c.KeyEncoding = e } }

// WithAllowFlush permits [Store.FlushAll], which empties every server this
// store is connected to.
func WithAllowFlush() Option { return func(c *Config) { c.AllowFlush = true } }

// WithProbe decides whether Open asks the server about its own configuration,
// overriding the default that follows from which constructor was used.
func WithProbe(probe bool) Option {
	return func(c *Config) { c.ProbeServer = &probe }
}

// WithTimeout bounds one request and its reply.
func WithTimeout(d time.Duration) Option { return func(c *Config) { c.Timeout = d } }

// WithLogger sends the lifecycle events somewhere. Nothing else in this driver
// writes anything anywhere.
func WithLogger(l *slog.Logger) Option { return func(c *Config) { c.Logger = l } }

// apply returns a copy of the configuration with the options applied.
func (c Config) apply(opts []Option) Config {
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	return c
}
