package etcd

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The schemes this driver answers to.
//
// Two rather than one, because whether the connection is secured is the part of
// an address a reader already reads that way, and a query parameter that could
// turn transport security off is a query parameter somebody pastes into a
// deployment to make an error go away.
const (
	// Scheme is a plaintext connection to one or more members.
	Scheme = "etcd"
	// SchemeTLS is the same with transport security on.
	SchemeTLS = "etcds"
)

// The defaults, chosen so that a Config carrying only an endpoint opens a store
// that is safe to leave running.
const (
	// DefaultScanBatchSize is how many entries one page of an enumeration asks
	// the server for. etcd answers a range request in one message, so the page
	// size bounds the size of that message rather than hinting at how much work
	// the server may do, and a page that is too large is refused by the
	// server's request limit rather than being split for us.
	DefaultScanBatchSize = 256

	// DefaultMaxKeysPerRequest is how many keys one request carries before a
	// batch is split into several. It is deliberately the same number as
	// DefaultMaxTxnOps, because the batch forms that are transactions are bound
	// by the transaction limit and a second number would only be the smaller of
	// the two in disguise.
	DefaultMaxKeysPerRequest = 128

	// DefaultMaxTxnOps is etcd's own default for --max-txn-ops, which bounds
	// how many comparisons and operations one transaction may carry.
	//
	// It is configuration rather than something the client can read: no field
	// of Status, MemberList or any other read-only call reports it, so a driver
	// that published a transaction limit it had verified would be publishing a
	// guess. A store that did not have it stated marks its limits as depending
	// on a configuration nobody read.
	DefaultMaxTxnOps = 128

	// DefaultMaxRequestBytes is etcd's own default for --max-request-bytes,
	// which is what actually bounds a value, a batch and a transaction.
	//
	// It is the same kind of fact as DefaultMaxTxnOps and is unreadable for the
	// same reason.
	DefaultMaxRequestBytes = 1536 * 1024

	// DefaultMinLeaseTTL is the shortest life etcd will keep a lease for.
	//
	// Two seconds rather than one. The server derives its minimum from its
	// election timeout rather than publishing it, and a grant asking for less
	// is raised to it silently, so a driver that assumed a second would report
	// an expiry the cluster had not agreed to. It is not readable through the
	// client API, which is why it is configuration; what is here is what a
	// default-configured cluster enforces, verified against the pinned server
	// by TestCompatibilityFactsAreWhatTheDesignSays rather than read out of
	// the documentation.
	DefaultMinLeaseTTL = 2 * time.Second

	// DefaultCASAttempts bounds the compare-and-swap loops: Increment, Touch,
	// Persist, GetAndTouch and the optimistic transaction's own retry.
	//
	// Bounded rather than unbounded because an unbounded optimistic retry under
	// contention is an infinite loop that looks like a hang, and because a
	// caller who wanted to wait has a context that says for how long.
	DefaultCASAttempts = 8

	// DefaultBatchConcurrency is how many individual reads the concurrent batch
	// form has in flight at once. It bounds the goroutines one call starts and
	// the requests one caller can put on one connection.
	DefaultBatchConcurrency = 8

	// DefaultPort is appended to an endpoint that names a host and no port.
	DefaultPort = "2379"
)

// LeaseStrategy selects how an expiry becomes an etcd lease.
//
// It is a seam rather than a setting because etcd has no per-key expiry: a key
// expires when the lease it is attached to does, and the choice of which lease
// to attach is the whole of criterion 41. Every strategy here satisfies
// the same invariant, which [LeaseInvariant] states and [lease.go] proves; they
// differ in how many leases a keyspace carries and in how much of the requested
// expiry a caller actually gets.
type LeaseStrategy string

// The lease strategies.
const (
	// LeaseDedicated grants one lease per write and attaches it to that key
	// alone.
	//
	// It is the default because it is the only strategy whose expiry is exactly
	// what the caller asked for, and criterion 41 keeps it unless a pooled
	// strategy is both markedly quicker and provably never shortens a requested
	// life. It costs the server one lease per expiring key and this process one
	// grant per write.
	LeaseDedicated LeaseStrategy = "dedicated"

	// LeaseReuseExact reuses a lease that has the life this write needs left and
	// no more than a second beyond it, and grants a lease of exactly that life
	// when none has.
	//
	// The expiry a caller gets is never shorter than the one they asked for,
	// because a candidate whose remaining life has fallen below the request is
	// not reused. It can be longer by the resolution this strategy publishes,
	// and while the cluster accepts each write within the margin by no more
	// than that, because a candidate holding more life than that is not reused
	// either: a key attached to a lease granted for some other write's much
	// longer expiry would outlive what its own caller was told. A write the
	// cluster accepts later than the margin renews the lease it attached to,
	// which restarts the life that lease was granted for; under this strategy
	// that can be an earlier write's longer expiry, and a key on a renewed
	// lease lives that long from the renewal. The renewal takes the lease out
	// of the pool, so only writes that had already found it there can attach
	// to it and renew it again, once each.
	//
	// That resolution is a second wider than [LeaseDedicated]'s, and the second
	// is the cluster's rather than this driver's. A candidate is accepted on
	// the life the cluster reports for it, a report is truncated to a whole
	// second, so a lease may hold up to a second more than the comparison saw
	// and the key attached to it lives that second too. The descriptor carries
	// it rather than a bound a caller could watch being exceeded.
	//
	// Where that window falls is what a caller has to know before choosing this
	// strategy, because it is narrow and it is not where the obvious reading
	// puts it. The same truncation decides it: the only report that satisfies
	// both ends at once is the life this write needs and one second more, since
	// a report equal to what the write needs is under it by the time the lease
	// would be attached and a report two seconds above it is over the ceiling.
	// Three things follow.
	//
	// A workload whose expiries are all the same length takes a lease per write,
	// much as [LeaseDedicated] does, because a lease granted for exactly what
	// one request needed reports less than that by the time the next request of
	// the same length reads it. It makes the requests [LeaseDedicated] makes
	// and no others, because a pool holding nothing that could be accepted
	// offers nothing and no lease is read.
	//
	// A shorter expiry following a longer one reuses the longer one's lease when
	// it is two seconds shorter and the write arrives within a second of the
	// grant. Two seconds rather than one: a lease granted for one second more
	// than this write needs has already reported that second away. A caller who
	// wants this strategy to do anything therefore writes expiries two seconds
	// apart and writes them close together, and a caller whose expiries are a
	// minute apart gets a lease per write unless a write happens to arrive in
	// the one second that lease has run down to.
	//
	// A lease granted for a longer expiry still becomes reusable later, once it
	// has run down to a second above what a write needs, which is a second of
	// its life rather than a property of it.
	//
	// A caller who wants keys to share leases whatever their expiries wants
	// [LeaseBucketed], which is what rounding up to a bucket is for and what
	// pays for a wider window with a wider published resolution. etcd lease allocation reports
	// the leases each strategy leaves behind, and its cells write the two-second
	// step so that this strategy's row is this strategy rather than the
	// dedicated row under another name.
	LeaseReuseExact LeaseStrategy = "reuse"

	// LeaseBucketed rounds the requested expiry up to a bucket boundary and
	// shares one lease per bucket.
	//
	// Rounding up rather than to the nearest, because a key that disappears
	// before the caller asked is data loss and one that lingers is untidiness.
	// The expiry is then approximate by construction and the descriptor says so
	// by publishing ApproximateExpiration.
	LeaseBucketed LeaseStrategy = "bucketed"

	// LeaseProvided attaches the lease the application granted and named in
	// Config.LeaseID, for a caller that manages lease life itself.
	//
	// It is implemented behind the seam and [Config.Validate] refuses it, which
	// is this checkpoint's answer to criterion 41's rule that a strategy which cannot
	// pass the conformance suite is not shipped. The reason is not a defect in
	// the implementation and cannot be fixed by one. A key on an
	// application-provided lease lives until that lease goes, so a store asked
	// for a one minute expiry against a lease with ten minutes left must either
	// report ten minutes, which is an expiry ten times longer than the caller
	// asked for and which the portable contract's expiry reporting refuses, or
	// report one minute, which is a lie about when the key will go. Neither is
	// a store a caller can rely on, and the choice function refuses a write
	// whose expiry the lease cannot honour precisely so that the third
	// possibility, a silently shortened expiry, cannot happen either.
	//
	// What an application-provided lease actually expresses is "these keys die
	// when my session does", which the portable model has no way to say. Until
	// it has one, this strategy is exercised by the property test and the fuzz
	// target and refused at Open.
	LeaseProvided LeaseStrategy = "provided"

	// LeaseHybrid is dedicated for a long expiry and bucketed for a short one.
	//
	// The short expiries are where the lease count comes from, and they are
	// also where rounding up costs a caller least in absolute time.
	LeaseHybrid LeaseStrategy = "hybrid"
)

// String returns the strategy's name, which is the spelling a connection string
// uses.
func (s LeaseStrategy) String() string { return string(s) }

// BatchReadMode selects how a multi-key read reaches the server, which is
// criterion 42.
type BatchReadMode string

// The batch read modes.
const (
	// BatchReadTransaction reads every key in one transaction per chunk, with
	// every chunk after the first pinned to the revision the first returned.
	//
	// It is the default because it is the form whose answer is a single point
	// in time: every key comes back as it was at one revision, whatever the
	// batch's size, which is a property the concurrent form cannot offer at any
	// speed.
	BatchReadTransaction BatchReadMode = "transaction"

	// BatchReadConcurrent issues one range request per key, with a bounded
	// number in flight.
	//
	// Each key is read at whatever revision its own request reached, so a batch
	// can observe a write that happened halfway through it. A caller who needs
	// the keys to agree with each other uses the transaction form.
	BatchReadConcurrent BatchReadMode = "concurrent"
)

// String returns the mode's name, which is the spelling a connection string
// uses.
func (m BatchReadMode) String() string { return string(m) }

// TLS is the transport security configuration [Config.TLS] carries, under a
// name a caller can write.
//
// It is an alias rather than a type of its own, because the configuration is
// shared with every other remote driver in this repository so that an operator
// configures it once and a reviewer reads one thing. What the alias adds is the
// ability to name it: the shared type lives in an internal package, which a
// program outside this repository may not import, so without a name here a
// caller could set the field one line at a time and could never write it in
// the same composite literal as the rest of their configuration. ExampleTLS is
// written the way such a caller writes it, which is what fails to compile if
// the name goes.
//
// Verification is on in the zero value and there is one way to turn it off,
// named InsecureSkipVerify, which is a field of Go source rather than anything
// a connection string can reach.
type TLS = driverutil.TLS

// Config describes an etcd store.
//
// The zero value is not usable: a store needs an endpoint, and there is no
// default endpoint because a library that connected to localhost when nobody
// asked it to is a library that writes somebody's data into a development
// cluster.
//
//dsn:generate scheme=etcd,etcds
type Config struct {
	// Endpoints are the cluster's members, as host:port. Several are members of
	// one cluster rather than several clusters, and the client balances across
	// them. Validate refuses an http:// endpoint while TLS is enabled, and
	// http:// beside https://, because the client library would dial every
	// endpoint without TLS.
	Endpoints []string `dsn:"@host"`

	// Username is the etcd user, when authentication is on. Empty opens an
	// unauthenticated session, which is what a cluster without authentication
	// has.
	Username string `dsn:"@user"`

	// Password is the credential. It is never printed: [Config.String] renders
	// it as a marker and no error in this driver carries it.
	Password string `dsn:"@password,secret"`

	// Prefix is the keyspace this store owns, taken from the connection
	// string's path, so that etcd://localhost:2379/myapp scopes the store to
	// keys under myapp.
	//
	// It is a scope rather than a decoration. Everything this store enumerates,
	// counts, watches and clears is inside it, and a store with no prefix has
	// the whole cluster's keyspace as its scope, which is why [Store.Clear]
	// refuses to run there without Config.AllowFlush.
	//
	// A prefix that does not end in a separator gets one. Without that a store
	// scoped to "/app" would also own "/application", and its Clear would
	// remove somebody else's keyspace.
	Prefix string `dsn:"@path"`

	// TLS is the transport security, shared with every other remote driver so
	// that an operator configures it once. The etcds scheme turns it on; a
	// private certificate authority and a client certificate are set here,
	// because a connection string that could turn verification off would be a
	// connection string somebody pastes into a deployment to make an error go
	// away.
	TLS driverutil.TLS `dsn:"-"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// Serializable serves reads from whichever member answers, without the
	// quorum round trip a linearizable read costs.
	//
	// It is faster and it is weaker: a member that is behind the leader answers
	// with what it has, so a read can miss a write this same process made a
	// moment ago. The descriptor reports eventual consistency for as long as
	// the flag is set, so a caller who cannot have that states a stronger model
	// in Require and is refused rather than being told in a note.
	Serializable bool `dsn:"serializable"`

	// Leases selects how an expiry becomes a lease, which is criterion 41. Empty
	// selects [LeaseDedicated].
	Leases LeaseStrategy `dsn:"leases,enum=dedicated|reuse|bucketed|provided|hybrid"`

	// LeaseBucket is the width of one bucket under [LeaseBucketed] and
	// [LeaseHybrid]. Zero selects one second, which is the finest bucket a
	// backend whose lease life is whole seconds can have.
	LeaseBucket time.Duration `dsn:"leasebucket"`

	// LeaseHybridThreshold is the expiry at and above which [LeaseHybrid] takes
	// a dedicated lease. Zero selects one minute.
	LeaseHybridThreshold time.Duration `dsn:"leasehybrid"`

	// LeaseID is the lease [LeaseProvided] attaches, granted and kept alive by
	// the application. Nothing reads it while that strategy is refused, and it
	// is here because the strategy behind the seam takes it.
	//
	// It is not a connection-string parameter: a lease identifier is a value
	// the server produced at run time for one session, and a configuration file
	// carrying one would name a lease that no longer exists.
	LeaseID int64 `dsn:"-"`

	// MinLeaseTTL is the shortest life this cluster will keep a lease for, and
	// is the number every expiry is rounded up to at least. Zero selects
	// [DefaultMinLeaseTTL].
	//
	// It is configuration because the client API does not report it. A store
	// that did not have it stated marks its limits as depending on something
	// nobody read.
	MinLeaseTTL time.Duration `dsn:"minleasettl"`

	// ClockSkewBound is how far this process's clock may be from the cluster's.
	//
	// It is what makes the lease invariant hold across the two clocks: the life
	// a lease is claimed to have is computed from what the server reported
	// remaining, and every requested expiry is rounded up by at least this
	// much before it is compared against that number. Zero means the driver
	// reads the candidate lease's remaining life from the server immediately
	// before attaching and states no bound.
	ClockSkewBound time.Duration `dsn:"clockskew"`

	// DialTimeout bounds establishing one connection. Zero leaves the client
	// library's own default.
	DialTimeout time.Duration `dsn:"dialtimeout"`

	// KeepAlive is how often an idle connection is probed, which is what
	// detects a connection the other end has silently stopped answering on.
	// Zero leaves the client library's own default.
	KeepAlive time.Duration `dsn:"keepalive"`

	// KeepAliveTimeout is how long such a probe waits for its answer before the
	// connection is treated as dead. Zero leaves the client library's default.
	KeepAliveTimeout time.Duration `dsn:"keepalivetimeout"`

	// AutoSyncInterval is how often the client re-reads the member list, so
	// that a cluster which gained or lost a member is followed. Zero leaves it
	// off, which is the client library's default.
	AutoSyncInterval time.Duration `dsn:"autosync"`

	// RejectOldCluster refuses to open against a cluster whose members do not
	// agree on their version, which is a cluster in the middle of an upgrade.
	RejectOldCluster bool `dsn:"rejectoldcluster"`

	// HealthTimeout bounds the one check Open performs, which is the liveness
	// call and the probe together. Zero selects
	// [driverutil.DefaultHealthTimeout].
	HealthTimeout time.Duration `dsn:"healthtimeout"`

	// DisableHealthCheck opens without reaching the cluster at all, for a
	// program that must start when its backend is down and has its own way of
	// coping. It also disables the probe, so every server-dependent field is
	// reported as unknown.
	DisableHealthCheck bool `dsn:"disablehealthcheck"`

	// ProbeServer decides whether Open asks the cluster about itself. Unset
	// probes when this driver built the connection and does not when it
	// borrowed one, which is section 4's default and is why the field is a
	// pointer: a plain bool cannot tell a caller who said nothing from one who
	// said no.
	ProbeServer *bool `dsn:"probe"`

	// AllowFlush permits [Store.Clear] on a store whose scope is the whole
	// cluster's keyspace, which is a store with no Prefix.
	//
	// Section 16 says a Clear removes everything in the store's scope, and
	// with no prefix that scope is somebody else's data as well. The opt-in is
	// what puts the decision in a line a reviewer can see. With a Prefix set it
	// is unnecessary and unread: the scope is then the store's own.
	AllowFlush bool `dsn:"allowflush"`

	// BatchReads selects which of criterion 42's two forms a multi-key read takes.
	// Empty selects [BatchReadTransaction].
	BatchReads BatchReadMode `dsn:"batchreads,enum=transaction|concurrent"`

	// BatchConcurrency is how many reads [BatchReadConcurrent] has in flight at
	// once. Zero selects [DefaultBatchConcurrency]; it is unread by the
	// transaction form.
	BatchConcurrency int `dsn:"batchconcurrency"`

	// ScanBatchSize is how many entries one page of an enumeration asks for
	// when the caller names no batch size. Zero selects
	// [DefaultScanBatchSize].
	ScanBatchSize int `dsn:"scanbatch"`

	// MaxKeysPerRequest is how many keys one request carries before a
	// divisible batch is split into several. Zero selects
	// [DefaultMaxKeysPerRequest].
	//
	// It does not apply to [Store.AtomicSetMany] or [Store.AtomicDeleteMany]:
	// splitting an indivisible batch produces two batches that are each
	// indivisible and together are not, so those two refuse a batch beyond the
	// transaction limit rather than splitting it.
	MaxKeysPerRequest int `dsn:"maxperrequest"`

	// MaxTxnOps is the cluster's --max-txn-ops. Zero selects
	// [DefaultMaxTxnOps].
	//
	// Stating it is how a caller makes the published transaction limit a fact
	// rather than a default: a store that took the default marks its limits as
	// depending on a configuration nobody read, and a strict Require then
	// refuses it.
	MaxTxnOps int `dsn:"maxtxnops"`

	// MaxRequestBytes is the cluster's --max-request-bytes, which is what
	// really bounds a value, a batch and a transaction. Zero selects
	// [DefaultMaxRequestBytes] and is unverified in the same way as MaxTxnOps.
	MaxRequestBytes int64 `dsn:"maxrequestbytes,size"`

	// CASAttempts bounds the compare-and-swap loops this driver runs.
	// Zero selects [DefaultCASAttempts].
	CASAttempts int `dsn:"casattempts"`

	// Logger receives the lifecycle events: opening, what the probe found, and
	// closing. It never receives a key, a value or a credential.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its secrets redacted, which
// is what section 6 requires of a remote driver and what a program logs at
// startup.
//
// The redaction is by field rather than by searching the text, so a password
// that happened to look like an endpoint is still removed. What decides it is
// the same struct tag the connection-string parser is generated from.
func (c Config) String() string { return driverutil.Render(c.withEndpointsRedacted()) }

// GoString renders the same text for %#v.
//
// The verb prints a value as Go source and there is no Go source for this value
// that is safe to print, so what it prints is the rendering instead. It is kept
// beside [Config.Format] because a caller may hold this type behind a
// fmt.GoStringer and ask it directly, and because the two must not disagree
// about what a safe rendering is.
func (c Config) GoString() string { return driverutil.Render(c.withEndpointsRedacted()) }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string: the text handler formats
// it with a verb, which String covers, and the JSON handler marshals it, which
// String does not. Resolving to text before either of them runs is what closes
// the second, and every handler resolves.
func (c Config) LogValue() slog.Value {
	return slog.StringValue(driverutil.Render(c.withEndpointsRedacted()))
}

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
	driverutil.FormatRedacted(f, verb, driverutil.Render(c.withEndpointsRedacted()))
}

// MarshalJSON renders the same text for encoding/json.
//
// A program that dumps its whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json writes of a struct is
// its exported fields, the password among them. What is given up is a JSON
// round trip through this type, which nothing needs: a configuration is written
// down as a connection string, and [Config.ApplyDSN] is what reads one back
// with the credential in it.
func (c Config) MarshalJSON() ([]byte, error) {
	return driverutil.RedactedJSON(driverutil.Render(c.withEndpointsRedacted()))
}

// withEndpointsRedacted returns a copy whose endpoints carry no credential.
//
// The renderer decides what is a secret from the field's name and its type, and
// an endpoint list is neither: it is a list of addresses, and an address is
// exactly what a reader of a startup log wants to see. What it cannot see is
// that the client library also accepts an endpoint written as a URL, and a URL
// can carry a user and a password in its own text. That is a credential in a
// field nothing thinks of as one, which is where every leak this tree has had
// was found, so it is removed here rather than left to the renderer.
//
// What removes it is [dsn.Redact] rather than a rule of this driver's own. The
// private one this replaced cut the userinfo at the first at sign of the rest
// of the string, and a password may contain one, so an endpoint written as
// https://user:pa@ss@host:2379 rendered with the tail of its password still in
// the host. Package dsn took the last at sign of the authority for exactly that
// reason, and one redaction with one fix is the point of it being there.
func (c Config) withEndpointsRedacted() Config {
	redacted := make([]string, len(c.Endpoints))
	for i, endpoint := range c.Endpoints {
		redacted[i] = dsn.Redact(endpoint)
	}
	c.Endpoints = redacted
	return c
}

// validateEndpointSchemes refuses the endpoint schemes that would quietly
// dial without TLS.
//
// The client library reads a scheme on an endpoint as an instruction about
// transport security, and reads it from the first endpoint for all of them:
// http:// drops the TLS configuration, whatever TLS says, and an https://
// endpoint after an http:// one is dialled in plaintext too. Either way a
// configuration that asked for TLS would connect without it, and say nothing.
func (c Config) validateEndpointSchemes() error {
	var plain, secure bool
	for _, endpoint := range c.Endpoints {
		scheme, _, ok := strings.Cut(endpoint, "://")
		if !ok {
			continue
		}
		switch strings.ToLower(scheme) {
		case "http":
			plain = true
		case "https":
			secure = true
		}
	}
	switch {
	case plain && c.TLS.Enabled:
		return driverutil.InvalidConfig(driverName, "Endpoints",
			"names an http:// endpoint while TLS.Enabled is set, and the client library would dial every endpoint without TLS; write the endpoint without a scheme or with https://")
	case plain && secure:
		return driverutil.InvalidConfig(driverName, "Endpoints",
			"mixes http:// and https:// endpoints, and the client library dials every endpoint with the scheme of the first; use one scheme, or none and set TLS")
	}
	return nil
}

// Validate reports a configuration that cannot be used, before anything is
// dialled.
//
// It is exported because a caller assembling a Config from its own settings
// deserves the error before the store is opened rather than a dial failure that
// says nothing about which field was wrong.
func (c Config) Validate() error {
	if len(c.Endpoints) == 0 {
		return driverutil.InvalidConfig(driverName, "Endpoints",
			"is empty; an etcd store has no default endpoint, because connecting to localhost unasked writes somebody's data into a development cluster")
	}
	if slices.Contains(c.Endpoints, "") {
		return driverutil.InvalidConfig(driverName, "Endpoints", "contains an empty endpoint")
	}
	for _, endpoint := range c.Endpoints {
		if _, carries := endpointCredential(endpoint); carries {
			// A credential in an address is a credential in a field nothing
			// treats as one: it reaches every log line that prints the
			// endpoint list and every error that names the address it could
			// not reach. The client library does not read it either, so a
			// caller who put it there is authenticating with Username and
			// Password or not at all.
			return driverutil.InvalidConfig(driverName, "Endpoints",
				"carries a credential in an address; set Username and Password instead, because an address is printed in logs and in errors and a credential in one travels with it")
		}
	}
	if err := c.validateEndpointSchemes(); err != nil {
		return err
	}
	if err := c.validateShared(); err != nil {
		return err
	}

	switch {
	case c.DialTimeout < 0:
		return driverutil.InvalidConfig(driverName, "DialTimeout", "is negative")
	case c.KeepAlive < 0:
		return driverutil.InvalidConfig(driverName, "KeepAlive", "is negative")
	case c.KeepAliveTimeout < 0:
		return driverutil.InvalidConfig(driverName, "KeepAliveTimeout", "is negative")
	case c.AutoSyncInterval < 0:
		return driverutil.InvalidConfig(driverName, "AutoSyncInterval", "is negative")
	}

	return c.TLS.Validate(driverName)
}

// validateShared holds the checks that mean the same thing over a client this
// driver built and over one it borrowed.
//
// It is separate from the dialling checks because [New] must refuse every field
// that describes how to dial rather than validate it: a field that reaches
// nothing is how an operator comes to believe transport security is on when it
// is the caller's client that decides.
func (c Config) validateShared() error {
	switch c.Leases {
	case "", LeaseDedicated, LeaseReuseExact, LeaseBucketed, LeaseHybrid:
	case LeaseProvided:
		return driverutil.InvalidConfig(driverName, "Leases",
			"asks for an application-provided lease, which this driver implements and does not ship: a key on such a lease lives until the lease goes, so its expiry is the lease's rather than the one the caller asked for, and a store cannot report both. [LeaseProvided] says what would have to change")
	default:
		return driverutil.InvalidConfig(driverName, "Leases",
			"is not a strategy this driver has; they are dedicated, reuse, bucketed, provided and hybrid")
	}
	if c.Leases != LeaseProvided && c.LeaseID != 0 {
		return driverutil.InvalidConfig(driverName, "LeaseID",
			"names a lease while Leases asks for a strategy that grants its own; set Leases to provided or clear it")
	}

	switch c.BatchReads {
	case "", BatchReadTransaction, BatchReadConcurrent:
	default:
		return driverutil.InvalidConfig(driverName, "BatchReads",
			"is not a form this driver has; they are transaction and concurrent")
	}

	switch {
	case c.LeaseBucket < 0:
		return driverutil.InvalidConfig(driverName, "LeaseBucket", "is negative")
	case c.LeaseHybridThreshold < 0:
		return driverutil.InvalidConfig(driverName, "LeaseHybridThreshold", "is negative")
	case c.MinLeaseTTL < 0:
		return driverutil.InvalidConfig(driverName, "MinLeaseTTL", "is negative")
	case c.ClockSkewBound < 0:
		return driverutil.InvalidConfig(driverName, "ClockSkewBound", "is negative")
	case c.HealthTimeout < 0:
		return driverutil.InvalidConfig(driverName, "HealthTimeout", "is negative")
	case c.ScanBatchSize < 0:
		return driverutil.InvalidConfig(driverName, "ScanBatchSize", "is negative")
	case c.MaxKeysPerRequest < 0:
		return driverutil.InvalidConfig(driverName, "MaxKeysPerRequest", "is negative")
	case c.MaxTxnOps < 0:
		return driverutil.InvalidConfig(driverName, "MaxTxnOps", "is negative")
	case c.MaxRequestBytes < 0:
		return driverutil.InvalidConfig(driverName, "MaxRequestBytes", "is negative")
	case c.CASAttempts < 0:
		return driverutil.InvalidConfig(driverName, "CASAttempts", "is negative")
	case c.BatchConcurrency < 0:
		return driverutil.InvalidConfig(driverName, "BatchConcurrency", "is negative")
	}

	// The refusal criterion 41's proof obligation asks for. The margin is compared
	// against a lease's remaining life, and the cluster reports that life in
	// whole seconds, so a bound finer than a second claims a precision the
	// cluster's own answer does not carry and the invariant it is supposed to
	// establish would rest on a number nobody measured. A bound of zero is not
	// a claim at all: it means the driver uses the resolution itself.
	if c.ClockSkewBound > 0 && c.ClockSkewBound < LeaseResolution {
		return driverutil.InvalidConfig(driverName, "ClockSkewBound",
			"is finer than the whole second a lease's remaining life is reported in, so it claims a precision the cluster's own answer does not carry")
	}
	return nil
}

// normalise fills in the defaults. It is applied to a copy, so a caller's
// Config is never modified.
func (c Config) normalise() Config {
	if c.Leases == "" {
		c.Leases = LeaseDedicated
	}
	if c.BatchReads == "" {
		c.BatchReads = BatchReadTransaction
	}
	if c.ScanBatchSize == 0 {
		c.ScanBatchSize = DefaultScanBatchSize
	}
	if c.MaxKeysPerRequest == 0 {
		c.MaxKeysPerRequest = DefaultMaxKeysPerRequest
	}
	if c.CASAttempts == 0 {
		c.CASAttempts = DefaultCASAttempts
	}
	if c.BatchConcurrency == 0 {
		c.BatchConcurrency = DefaultBatchConcurrency
	}
	// A bucket is a duration a caller chose and a lease is granted in whole
	// seconds, so a bucket that is not a whole number of them would produce a
	// life the cluster rounds however it pleases. Rounding it up here is what
	// keeps the descriptor's expiration model and the strategy describing the
	// same thing.
	c.LeaseBucket = driverutil.RoundUpTTL(c.LeaseBucket, LeaseResolution)
	c.Prefix = normalisePrefix(c.Prefix)

	endpoints := make([]string, len(c.Endpoints))
	for i, endpoint := range c.Endpoints {
		endpoints[i] = withDefaultPort(endpoint)
	}
	c.Endpoints = endpoints
	return c
}

// PrefixSeparator ends every non-empty scope, so that a store scoped to "/app"
// does not also own "/application".
const PrefixSeparator = "/"

// normalisePrefix gives a non-empty prefix its separator.
//
// A byte prefix without one is not a scope: every operation that takes a range,
// which is the enumeration, the count, the watch and the clear, would reach
// whatever else in the cluster happened to begin with the same bytes, and the
// clear would remove it.
func normalisePrefix(prefix string) string {
	if prefix == "" || strings.HasSuffix(prefix, PrefixSeparator) {
		return prefix
	}
	return prefix + PrefixSeparator
}

// withDefaultPort appends etcd's client port to an endpoint that names only a
// host.
//
// An address in brackets is an IPv6 literal, whose own colons are not a port,
// so the port is looked for after the closing bracket rather than anywhere in
// the string. A scheme-bearing endpoint, which the client library also accepts,
// is left exactly as it was.
func withDefaultPort(endpoint string) string {
	if endpoint == "" || strings.Contains(endpoint, "://") {
		return endpoint
	}
	if endpoint[0] == '[' {
		if end := strings.IndexByte(endpoint, ']'); end >= 0 && end == len(endpoint)-1 {
			return endpoint + ":" + DefaultPort
		}
		return endpoint
	}
	if strings.IndexByte(endpoint, ':') >= 0 {
		return endpoint
	}
	return endpoint + ":" + DefaultPort
}

// minLeaseTTL is the shortest lease life this cluster is configured to keep.
func (c Config) minLeaseTTL() time.Duration {
	if c.MinLeaseTTL > 0 {
		return c.MinLeaseTTL
	}
	return DefaultMinLeaseTTL
}

// maxTxnOps is how many comparisons and operations one transaction may carry.
func (c Config) maxTxnOps() int {
	if c.MaxTxnOps > 0 {
		return c.MaxTxnOps
	}
	return DefaultMaxTxnOps
}

// maxRequestBytes is how large one request may be.
func (c Config) maxRequestBytes() int64 {
	if c.MaxRequestBytes > 0 {
		return c.MaxRequestBytes
	}
	return DefaultMaxRequestBytes
}

// leaseBucket is the width of one pooled lease's bucket.
func (c Config) leaseBucket() time.Duration {
	if c.LeaseBucket > 0 {
		return c.LeaseBucket
	}
	return time.Second
}

// leaseMargin is what covers the disagreement between this process's clock and
// the cluster's, and the interval between reading a lease's life and attaching
// to it.
//
// It is never finer than the second a lease's remaining life is reported in,
// because a margin finer than the answer it is compared against would claim a
// precision nobody measured.
func (c Config) leaseMargin() time.Duration {
	return max(c.ClockSkewBound, LeaseResolution)
}

// hybridThreshold is the expiry at and above which the hybrid strategy takes a
// dedicated lease.
func (c Config) hybridThreshold() time.Duration {
	if c.LeaseHybridThreshold > 0 {
		return c.LeaseHybridThreshold
	}
	return time.Minute
}

// statedLimits reports whether the caller stated the three facts the client API
// cannot read.
//
// It is what decides Limits.ConfigDependent: a store whose caller stated all
// three publishes numbers that came from the deployment, and one that took any
// of the defaults publishes a guess and says so.
//
// The minimum lease life is the third of them and is easy to leave out, because
// it is not a size and does not appear in Limits. What it does appear in is
// TTL.Min, which is part of the same description of the store, and a descriptor
// whose expiry floor was a guess while its sizes were facts is still one a
// caller should not take on trust.
func (c Config) statedLimits() bool {
	return c.MaxTxnOps > 0 && c.MaxRequestBytes > 0 && c.MinLeaseTTL > 0
}

// limits are the sizes this driver publishes.
//
// The value limit is the request limit less the room a request's own framing,
// the key and the protocol overhead take. Being under rather than at the limit
// is deliberate: a value accepted here and refused by the server is a round
// trip spent to learn something the driver could have known.
func (c Config) limits() iqkvs.Limits {
	maxRequest := c.maxRequestBytes()
	return iqkvs.Limits{
		// etcd imposes no key limit of its own beyond the request limit, and a
		// key of a megabyte is accepted and ruins every range request that
		// touches it. Refusing one here costs a caller nothing they wanted.
		MaxKeyBytes:   maxKeyBytes,
		MaxValueBytes: int(maxRequest - requestOverheadBytes),
		// One transaction's worth, which is what the indivisible batch forms
		// are and what the divisible ones are split into.
		MaxBatchOps:   c.maxTxnOps(),
		MaxBatchBytes: int(maxRequest - requestOverheadBytes),
		MaxTxnOps:     c.maxTxnOps(),
		// Set here, whenever any of the three facts the client API cannot read
		// was left to its default rather than stated, so that a strict Require
		// refuses a store publishing a guess. The probe does not touch it:
		// there is no call that would answer.
		ConfigDependent: !c.statedLimits(),
	}
}

// Option sets one field of a Config by name.
//
// The fields are the configuration and these are the named way to set them, so
// that a caller who builds a Config in Go writes the same thing a connection
// string says. An option never reads a field it does not set, so the order they
// are applied in cannot matter.
type Option func(*Config)

// WithPrefix scopes the store to a keyspace.
func WithPrefix(prefix string) Option { return func(c *Config) { c.Prefix = prefix } }

// WithSerializableReads serves reads from whichever member answers, without the
// quorum round trip, which the descriptor reports as eventual consistency.
func WithSerializableReads() Option { return func(c *Config) { c.Serializable = true } }

// WithLeases selects how an expiry becomes a lease, which is criterion 41.
func WithLeases(strategy LeaseStrategy) Option {
	return func(c *Config) { c.Leases = strategy }
}

// WithProvidedLease selects [LeaseProvided] with the application's own lease.
//
// Open refuses the configuration it produces. It is here so that the strategy
// behind the seam has a name a caller can write and a reason they are told,
// rather than a strategy nobody can reach and nobody can ask about.
func WithProvidedLease(id int64) Option {
	return func(c *Config) { c.Leases, c.LeaseID = LeaseProvided, id }
}

// WithBatchReads selects which of criterion 42's two forms a multi-key read takes.
func WithBatchReads(mode BatchReadMode) Option {
	return func(c *Config) { c.BatchReads = mode }
}

// WithAllowFlush permits [Store.Clear] on a store whose scope is the whole
// cluster's keyspace.
func WithAllowFlush() Option { return func(c *Config) { c.AllowFlush = true } }

// WithProbe decides whether Open asks the cluster about itself, overriding the
// default that follows from which constructor was used.
func WithProbe(probe bool) Option {
	return func(c *Config) { c.ProbeServer = &probe }
}

// WithServerLimits states the two size limits the client API cannot read, which
// is what turns the published sizes from a default into a fact.
//
// It is not the whole of what Limits.ConfigDependent asks for: the minimum
// lease life is the third such fact and [WithMinLeaseTTL] states it. A store
// that stated these two and not that one still publishes a descriptor that
// depends on a configuration nobody read, and still says so.
func WithServerLimits(maxTxnOps int, maxRequestBytes int64) Option {
	return func(c *Config) { c.MaxTxnOps, c.MaxRequestBytes = maxTxnOps, maxRequestBytes }
}

// WithMinLeaseTTL states the shortest life this cluster will keep a lease for,
// which is the third fact the client API cannot report and the one TTL.Min
// publishes.
func WithMinLeaseTTL(d time.Duration) Option {
	return func(c *Config) { c.MinLeaseTTL = d }
}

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
