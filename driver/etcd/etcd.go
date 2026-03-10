package etcd

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
)

// driverName is what appears in errors, in descriptors, in version tokens and
// in the mapping document.
const driverName = "etcd"

// The sizes this driver publishes as limits.
const (
	// maxKeyBytes is what this driver accepts as a key. etcd imposes no key
	// limit of its own beyond the request limit, so this is a rule of the
	// driver's rather than of the backend's: a key of a megabyte is accepted by
	// the cluster and ruins every range request that touches it, and refusing
	// one here costs a caller nothing they wanted.
	maxKeyBytes = 4096

	// requestOverheadBytes is the room one request's key, framing and protocol
	// headers take beside the value, subtracted from the request limit to give
	// the published value limit.
	//
	// Under rather than at the limit, because a value accepted here and refused
	// by the cluster is a round trip spent learning something the driver could
	// have known.
	requestOverheadBytes = 16 * 1024
)

// Store is an etcd-backed key-value store.
//
// It is the adapter between this repository's portable model and a cluster it
// does not own. etcd is the one backend in this tree whose semantics are
// stronger than the portable model rather than weaker: a read is linearizable,
// a conditional write is a transaction rather than a command with a flag, and a
// watch carries a revision that a later subscription can resume from. Where
// that is so, the mapping's job is to publish the strength honestly rather than
// to hide it, which is what the descriptor does.
type Store struct {
	// cfg is held behind a pointer rather than by value, and that is the whole
	// of what keeps this store's credentials out of a log.
	//
	// Package fmt walks a struct by reflection and will not call String,
	// GoString, Format or LogValue on anything it reached through an
	// unexported field, because such a value cannot be turned back into an
	// interface. So a store keeping its configuration by value prints every
	// character of it, credential included, the first time anybody writes %v
	// of the store, and no method on Config and no method on the password's
	// own type can prevent it. A pointer below the top level is printed as an
	// address, so there is nothing here to render.
	// [driverutil.KeepConfig] is where the rule is written down, and the
	// driver report printing check is what fails if this becomes a value again.
	cfg    *Config
	client *clientv3.Client
	desc   iqkvs.Descriptor

	// own records whether Close must release the client. It follows from which
	// constructor ran rather than from an option, because the caller of New
	// still owns what they lent.
	own driverutil.Ownership

	// check is kept so that [Store.Reprobe] can issue the same diagnostics Open
	// did, under the same bound.
	check driverutil.OpenCheck

	// probe is what Open's probe found, for a caller that wants to know why a
	// capability is unknown.
	probe driverutil.ProbeReport

	// conns counts the connections this store's client holds, for a store that
	// built its own client. A store over a borrowed one leaves it nil, because
	// the caller dialled and this driver cannot see their seam.
	conns *connections

	// leases is the lease seam of criterion 41. Every strategy goes through it,
	// including the one that grants a lease per write, so that the invariant is
	// stated and checked in one place.
	leases *leaseSeam

	// features is what this store advertises to a caller asking through
	// [iqkvs.FeaturesOf], narrowed to the capabilities the descriptor claims.
	//
	// It matters for exactly one method. Clear exists on this type always and
	// is permitted only where the store's scope is its own, so on a store whose
	// scope is the whole cluster's keyspace the descriptor withholds the
	// capability, this set withholds the interface and the method returns
	// ErrUnsupported: three views that agree, rather than a method a caller can
	// reach and a descriptor that denies it.
	features iqkvs.FeatureSet

	closed atomic.Bool
	// closing serialises Close with itself, so that a second call neither
	// closes a borrowed client nor releases an owned one twice.
	closing sync.Mutex
}

// Descriptor returns the store's honest description of itself.
//
// It performs no input or output and returns the same value for the store's
// lifetime, including after Close: everything cluster-dependent in it was
// settled by the probe at Open, and nothing here reads the cluster again.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// String describes the store without the part of its configuration a log must
// not carry.
//
// It exists because of one path through package fmt. A verb that means nothing
// for a pointer is reported by printing the value the verb did not suit, and
// that report starts the walk again from the top, where a pointer is followed
// rather than shown as an address. So holding the configuration behind a
// pointer is not on its own enough: Store has to be able to answer for itself.
//
// It is the text rather than the whole of the answer. Package fmt asks a
// Stringer for %v, %s, %q, %x and %X and nothing else, so [Store.Format] is what
// carries this text to the verbs that took the path above.
//
// It reports the effective configuration and who owns the client, which is what
// somebody printing a store is looking for.
func (s *Store) String() string {
	return driverutil.RenderStore(driverName, s.cfg.String(), s.own)
}

// GoString renders the same text for %#v.
//
// The verb asks for Go source and there is no Go source for a live store, so
// what it prints is the description. It is kept beside [Store.Format] because a
// caller may hold this store behind a fmt.GoStringer and ask it directly, and
// because the two must not disagree about what a safe description is.
func (s *Store) GoString() string { return s.String() }

// LogValue renders the same text for log/slog.
//
// A handler is handed the store itself rather than a string, and the JSON
// handler marshals what it was handed rather than formatting it, so String
// alone leaves that handler walking the struct.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Format renders the same description under every verb a printer has.
//
// It is the method that decides this type. String answers five verbs and
// GoString one, and every verb outside those six took the path String describes
// and printed the configuration behind the pointer in full, the password with
// it. Package fmt consults a Formatter before either of the others and for
// every verb, so this is where the rule that a credential reaches no log is
// kept; [driverutil.FormatRedacted] says what each verb then prints.
func (s *Store) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, s.String())
}

// Features returns the optional interfaces this store offers.
//
// It is built from this type's own method set and then narrowed to what the
// descriptor advertises, which is the rule [iqkvs.FeatureSetOf] states for a
// wrapper and which applies here for the same reason: this store has a method
// whose availability depends on its configuration, and a caller who obtained
// the interface anyway would be holding one that refuses to work.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Client returns the etcd client this store issues its requests through.
//
// It is the escape hatch section 6 requires, and it is how a caller reaches
// what this driver deliberately does not wrap: the member API, authentication,
// maintenance, elections and locks. What comes back is the client itself, so a
// caller who closes it has closed this store's connection too.
//
// Do not print what this returns. *clientv3.Client keeps the user name and the
// password it authenticated with in its exported Username and Password fields,
// and keeps the configuration it was built from, credential and all, by value
// in an unexported one, which package fmt prints just as readily. So a printer
// walking it writes the credential in full under every verb and through
// log/slog, and nothing in this repository can prevent that: the type belongs
// to go.etcd.io and a Format method answers only for a type its own package
// declares. The store itself, [Store.ProbeReport] and [Config.String] all
// render redacted and are what a caller logs instead. doc.go's escape hatch
// section says why the alternatives are worse, and
// TestTheEscapeHatchStillPrintsItsCredential fails if this ever stops being
// true.
func (s *Store) Client() *clientv3.Client { return s.client }

// Unwrap returns the same client, under the name the design uses for a
// driver's escape hatch.
//
// It is not the error chain's Unwrap and not the wrapper stack's: a store is
// neither an error nor a wrapper. The two spellings exist because callers reach
// for both, and a check that wants to find the hatch asserts
// [driverutil.EscapeHatch] rather than looking for either name.
//
// The warning on [Store.Client] applies here unchanged, because this is the
// same client.
func (s *Store) Unwrap() *clientv3.Client { return s.client }

// NativeClient returns the client with its type erased, so that a check can
// find the escape hatch by asserting an interface.
//
// The warning on [Store.Client] applies here too, and applies hardest: a value
// in an any is what somebody prints with %v while working out what it is.
func (s *Store) NativeClient() any { return s.client }

// ProbeReport returns what the probe at Open found and what it could not.
//
// A caller reading a descriptor field as unknown looks here to learn whether
// the call was refused, failed or never ran, which is the difference between a
// locked-down deployment and a broken one.
func (s *Store) ProbeReport() driverutil.ProbeReport { return s.probe }

// OpenConnections returns how many connections this store's client holds.
//
// It is counted at the seam this driver owns, which is the statistics handler
// it gave the client library, and it is what section 10 asks of a remote
// driver and no Store surface can answer. A store built over a client the
// caller lent returns minus one, because the caller dialled and their pool is
// theirs.
func (s *Store) OpenConnections() int {
	if s.conns == nil {
		return -1
	}
	return s.conns.count()
}

// Prefix returns the keyspace this store owns, as the store normalised it.
//
// A caller who gave a prefix without its separator gets one back with it, which
// is what every range this store takes is built from and what a person reading
// the cluster's keys needs in order to find them.
func (s *Store) Prefix() string { return s.cfg.Prefix }

// Close releases the store.
//
// It is idempotent and safe to call concurrently, it closes only a client this
// store built, and a client lent to [New] is still usable afterwards. Every
// operation after it returns [iqkvs.ErrClosed].
//
// It revokes no lease. A lease this store granted may carry keys this store no
// longer knows about, and under a pooled strategy it certainly carries keys
// other writes attached, so revoking one at Close would delete data whose
// expiry had not arrived. The leases expire on their own, which is what they
// are for.
func (s *Store) Close() error {
	s.closing.Lock()
	defer s.closing.Unlock()
	if s.closed.Swap(true) {
		return nil
	}
	// the instrumentation attachment's fourth lifecycle event. See driver/redis's for why it arrived
	// two phases after the other three.
	if s.cfg.Logger != nil {
		s.cfg.Logger.Info("closed an etcd store",
			"driver", driverName,
			"endpoints", len(s.cfg.Endpoints),
			"prefix_set", s.cfg.Prefix != "",
			"client", s.own.String())
	}

	// The flag is set before the client is closed, so that an operation
	// arriving while this runs is refused rather than issued into a connection
	// that is going away.
	s.leases.forget()
	return s.own.Release(s.client.Close)
}

// Ping verifies that a member answers and re-issues the probe's diagnostics.
//
// It never changes the descriptor. Section 4 makes a descriptor constant for
// the store's lifetime, so what a re-probe learns reaches the caller through
// [Store.Reprobe] rather than by mutating what other goroutines are reading.
func (s *Store) Ping(ctx context.Context) error {
	if s.closed.Load() {
		return driverutil.Closed(iqkvs.OpPing, driverName)
	}
	if err := s.ping(ctx); err != nil {
		return s.wrap(iqkvs.OpPing, err, false, true)
	}
	return nil
}

// Reprobe issues the section 4 diagnostics again and reports what answered.
//
// It is how an operator finds out that the cluster's membership or version has
// changed under a running store. The descriptor does not change, because a
// caller reading one must be able to rely on it for the store's lifetime; what
// changed is in the report.
func (s *Store) Reprobe(ctx context.Context) driverutil.ProbeReport {
	if s.closed.Load() {
		return driverutil.ProbeReport{}
	}
	return s.check.Reprobe(ctx, s.desc)
}

// ping issues the liveness call, without the closed check, so that Open can use
// it before there is a store to close.
//
// It is a count-only read of one key rather than Status, because Status answers
// from whichever member the client is talking to and a read goes through the
// cluster's own request path, which is what a caller wants to know is working.
// One key rather than the store's whole range, because a range over a keyspace
// with a million keys in it is a million keys of work for a health check.
//
// It transfers no value, creates nothing, and is serialisable whatever the
// store's configuration: a liveness check that took the quorum round trip would
// fail while the cluster was electing, which is exactly when a caller most
// wants their store to open.
func (s *Store) ping(ctx context.Context) error {
	_, err := s.client.Get(ctx, s.healthKey(), clientv3.WithCountOnly(), clientv3.WithSerializable())
	return err
}

// healthKey is the one key the liveness check reads.
//
// It is the store's own prefix, which is a key inside its scope and is almost
// never a key anybody wrote, and for a store with no prefix it is the smallest
// key there is. etcd refuses an empty key, so the substitution is necessary
// rather than tidy.
func (s *Store) healthKey() string {
	if s.cfg.Prefix != "" {
		return s.cfg.Prefix
	}
	return "\x00"
}

// guard refuses an operation on a closed store, and one whose context is
// already done.
//
// The order is deliberate and is the driver report item 2's last clause: a call whose
// context was cancelled before it started must send nothing, and the only way
// to be sure of that is to look at the context before building the request
// rather than to let the client library notice while writing it.
func (s *Store) guard(ctx context.Context, op iqkvs.Operation) error {
	if s.closed.Load() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

// validateKey applies the published key limits before anything is sent.
//
// etcd refuses the empty key, so there is no configuration that accepts one and
// the descriptor never claims the capability.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	return driverutil.ValidateKey(op, driverName, key, s.desc.Limits, false)
}

// validateValue applies the published value limit before anything is sent.
func (s *Store) validateValue(op iqkvs.Operation, value []byte) error {
	return driverutil.ValidateValue(op, driverName, value, s.desc.Limits)
}

// validate applies both, which is what a write does.
func (s *Store) validate(op iqkvs.Operation, key string, value []byte) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	return s.validateValue(op, value)
}

// readOptions are the options every read carries: the consistency the caller
// configured, and nothing else.
func (s *Store) readOptions(extra ...clientv3.OpOption) []clientv3.OpOption {
	if !s.cfg.Serializable {
		return extra
	}
	return append([]clientv3.OpOption{clientv3.WithSerializable()}, extra...)
}

// Ensure the store satisfies the interfaces it claims, at compile time rather
// than at the first call. The list is also the shortest statement of what this
// driver implements: an interface that is absent from it is one a caller's type
// assertion fails, which is the explicit-capability rule and is why an unimplemented operation
// is not a method that always returns an error.
var (
	_ iqkvs.ManagedStore      = (*Store)(nil)
	_ iqkvs.AppendReader      = (*Store)(nil)
	_ iqkvs.TTLWriter         = (*Store)(nil)
	_ iqkvs.Toucher           = (*Store)(nil)
	_ iqkvs.Persister         = (*Store)(nil)
	_ iqkvs.GetToucher        = (*Store)(nil)
	_ iqkvs.ExpirationReader  = (*Store)(nil)
	_ iqkvs.ConditionalWriter = (*Store)(nil)
	_ iqkvs.VersionedReader   = (*Store)(nil)
	_ iqkvs.CompareAndSwapper = (*Store)(nil)
	_ iqkvs.NumericVersion    = (*Store)(nil)
	_ iqkvs.Exister           = (*Store)(nil)
	_ iqkvs.Counter           = (*Store)(nil)
	_ iqkvs.Swapper           = (*Store)(nil)
	_ iqkvs.BatchReader       = (*Store)(nil)
	_ iqkvs.BatchWriter       = (*Store)(nil)
	_ iqkvs.AtomicBatcher     = (*Store)(nil)
	_ iqkvs.Scanner           = (*Store)(nil)
	_ iqkvs.IteratorScanner   = (*Store)(nil)
	_ iqkvs.Watcher           = (*Store)(nil)
	_ iqkvs.Transactor        = (*Store)(nil)
	_ iqkvs.Sizer             = (*Store)(nil)
	_ iqkvs.Clearer           = (*Store)(nil)
	_ iqkvs.PrefixDeleter     = (*Store)(nil)
	_ iqkvs.PrefixCounter     = (*Store)(nil)
	_ iqkvs.Pinger            = (*Store)(nil)
	_ iqkvs.Inspector         = (*Store)(nil)
	_ iqkvs.FeatureProvider   = (*Store)(nil)
	_ driverutil.EscapeHatch  = (*Store)(nil)
)

// Open connects to etcd and returns a store that owns its connection.
//
// It returns a usable store or an error and never both nothing. The
// configuration is validated before anything is dialled, so a mistake in it
// arrives as a structured error naming the field rather than as a dial failure,
// and the one bounded check section 2 item 8 allows is the liveness call and
// the probe together under a single deadline.
//
// The store owns the client it built and closes it in Close. A caller who
// already has a client uses [New] instead, and keeps the ownership.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Store, error) {
	cfg = cfg.apply(opts)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	clientCfg, err := cfg.clientConfig()
	if err != nil {
		return nil, err
	}
	// The counter is installed before the client is built, so that every
	// connection it opens is counted from the first one.
	tracked := &connections{}
	clientCfg.DialOptions = append(clientCfg.DialOptions, grpc.WithStatsHandler(tracked))

	client, err := clientv3.New(clientCfg)
	if err != nil {
		// A dial failure is not a configuration failure, and the classifier is
		// what tells a caller which of the two this is. The text is taken from
		// the scrub because the client library reports the endpoint it could
		// not reach, and an endpoint a caller wrote as a URL can carry a
		// password in its own text.
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, cfg.scrub(err), classify(err, false, false))
	}

	store, err := newStore(ctx, cfg, client, driverutil.Owned)
	if store != nil {
		store.conns = tracked
	}
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return store, nil
}

// New builds a store over a client the caller created and still owns.
//
// Close releases nothing here: the client was lent, and closing it would break
// whatever else in the caller's program is using it. Everything in the
// configuration that describes how to dial is refused rather than ignored,
// because a configuration field that is read by nothing is how an operator
// comes to believe that transport security is on when it is the caller's client
// that decides.
//
// Probing is off by default over a borrowed client, for the reason section 4
// gives: the credentials are the caller's and the diagnostics are
// administrative calls they may not have asked for. [WithProbe] asks for it
// anyway.
func New(ctx context.Context, client *clientv3.Client, cfg Config, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, driverutil.InvalidConfig(driverName, "client", "is nil; New borrows a client and there is nothing to borrow")
	}
	cfg = cfg.apply(opts)
	if err := cfg.validateBorrowed(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	return newStore(ctx, cfg, client, driverutil.Borrowed)
}

// newStore assembles the store, describes it, and performs the one bounded
// check both constructors are allowed.
func newStore(ctx context.Context, cfg Config, client *clientv3.Client, own driverutil.Ownership) (*Store, error) {
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, own: own, leases: newLeaseSeam(cfg, client)}
	s.desc = s.describe()
	s.check = driverutil.OpenCheck{
		Driver: driverName,
		Health: driverutil.HealthConfig{
			Timeout:  cfg.HealthTimeout,
			Disabled: cfg.DisableHealthCheck,
		},
		Ownership:   own,
		Mode:        driverutil.ProbeServerMode(cfg.ProbeServer),
		Ping:        s.ping,
		Diagnostics: s.diagnostics(),
	}

	report, err := s.check.Run(ctx, &s.desc)
	if err != nil {
		return nil, err
	}
	s.probe = report
	s.settleSupport()
	// The feature set is built last, because it is the descriptor narrowed and
	// the descriptor is not finished until the probe has run.
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)

	if cfg.Logger != nil {
		cfg.Logger.Info("opened an etcd store",
			"driver", driverName,
			"endpoints", len(cfg.Endpoints),
			"prefix_set", cfg.Prefix != "",
			"leases", cfg.Leases.String(),
			"client", own.String(),
			"probed", s.desc.Probed,
			"probe_answered", report.Answered,
			"probe_denied", report.Denied)
	}
	return s, nil
}

// clientConfig turns the configuration into the client library's own.
//
// Everything that can fail here fails before a connection is attempted, which
// is what keeps a certificate that cannot be read from arriving as a handshake
// error on somebody's first write.
func (c Config) clientConfig() (clientv3.Config, error) {
	tlsConfig, err := c.TLS.ClientConfig(driverName)
	if err != nil {
		return clientv3.Config{}, err
	}

	cfg := clientv3.Config{
		Endpoints: c.Endpoints,
		Username:  c.Username,
		Password:  c.Password,
		TLS:       tlsConfig,
		// The client library builds its own logger and writes to standard
		// error when it is given none, which the application-owned configuration rule forbids a library this
		// one links to from doing on a caller's behalf. Config.Logger is where
		// this driver's own lifecycle events go, and nothing else here writes
		// anything anywhere.
		Logger: zap.NewNop(),
		// The client library retries a range request whose connection was
		// never established and never retries a write, which is the rule this
		// repository would have written anyway: a write that may have been
		// applied must not be repeated, and a read that certainly was not sent
		// costs a round trip to repeat. Nothing here changes either half, and
		// the mapping document says so, because a driver that silently retried
		// a write would make the retry class in its errors describe something
		// that had already happened twice.
		//
		// The send limit is the cluster's own request limit, so that a request
		// too large for the cluster fails here rather than after being written
		// to the wire.
		MaxCallSendMsgSize: int(c.maxRequestBytes()),
		RejectOldCluster:   c.RejectOldCluster,
		AutoSyncInterval:   c.AutoSyncInterval,
	}
	if c.DialTimeout > 0 {
		cfg.DialTimeout = c.DialTimeout
	}
	if c.KeepAlive > 0 {
		cfg.DialKeepAliveTime = c.KeepAlive
	}
	if c.KeepAliveTimeout > 0 {
		cfg.DialKeepAliveTimeout = c.KeepAliveTimeout
	}
	return cfg, nil
}

// borrowedFields names the configuration a store over a borrowed client still
// reads.
//
// It is a list of what is read rather than a list of what is refused, and that
// is the whole of its value. A list of fields to refuse has to be added to by
// hand every time the configuration grows, the field somebody forgets is
// accepted and then ignored, and an operator who set it believes a setting is
// in force that nothing reads. That is how the whole of the transport security
// struct came to be accepted here while only its Enabled field was refused: an
// operator could name a private certificate authority on a borrowed client and
// nothing would read the field. Listing what is read leaves every other field
// refused by default, including one added long after this was written, so a new
// field does nothing at all until whoever adds it says here that it is read.
//
// What is absent is therefore the endpoints, the credentials, every dial and
// keep-alive setting, the cluster checks and the whole of TLS: the client was
// dialled before this driver saw it.
func borrowedFields() []string {
	return []string{
		"Prefix",
		"Name",
		"Serializable",
		"Leases",
		"LeaseBucket",
		"LeaseHybridThreshold",
		"LeaseID",
		"MinLeaseTTL",
		"ClockSkewBound",
		"HealthTimeout",
		"DisableHealthCheck",
		"ProbeServer",
		"AllowFlush",
		"BatchReads",
		"BatchConcurrency",
		"ScanBatchSize",
		"MaxKeysPerRequest",
		"MaxTxnOps",
		"MaxRequestBytes",
		"CASAttempts",
		"Logger",
	}
}

// validateBorrowed applies the checks that still mean something over a client
// the caller built, and refuses the fields that do not.
func (c Config) validateBorrowed() error {
	if err := driverutil.RefuseUnreadFields(driverName, c, borrowedFields()); err != nil {
		return err
	}
	return c.validateShared()
}

// OpenDSN creates a store from a connection string.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	store, err := Open(ctx, cfg)
	if err != nil {
		// Open returns a *Store, and returning its nil one as it stands would
		// put a nil pointer inside an iqkvs.Store that is not itself nil,
		// which a caller's `if store != nil` on a failure path reads as a
		// store to close.
		return nil, err
	}
	return store, nil
}

// ConfigFromDSN builds a configuration from a connection string.
//
// It is exported so that a caller can read a string, adjust the result and then
// open the store, without the parsing and the opening being one step they
// cannot get between.
//
// The scheme carries whether the transport is secured, because that is the part
// of a connection string a reader already reads that way, and the path carries
// the keyspace this store owns. Nothing in the query string can turn transport
// security off; that is a decision made in Go, where a reviewer sees it.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}

	switch u.Scheme {
	case Scheme:
	case SchemeTLS:
		cfg.TLS.Enabled = true
	default:
		return Config{}, driverutil.InvalidConfig(driverName, "scheme",
			"is not one this driver answers to; the schemes are etcd and etcds")
	}
	return cfg, nil
}

// Register adds this driver to a registry.
//
// Drivers do not register themselves at initialisation: a program that imports
// a driver has not thereby asked for it to be reachable by string, and a
// package whose import has an effect is a package that cannot be removed
// safely. A program that does want that calls this.
func Register(r *dsn.Registry) error {
	for _, scheme := range []string{Scheme, SchemeTLS} {
		if err := r.Register(scheme, OpenDSN); err != nil {
			return err
		}
	}
	return nil
}

// diagnostics are the read-only calls of section 4 this driver issues inside
// Open's one bounded check.
//
// Two of them, and what they cannot learn matters as much as what they can.
// Neither --max-txn-ops, nor the minimum lease life, nor --max-request-bytes is
// readable through the client API, and those three are what actually bound a
// value, a batch and a transaction. So each is configuration, the published
// limits are marked as depending on a configuration nobody read whenever the
// caller did not state them, and a strict Require fails on that flag directly
// rather than on a number this driver invented.
func (s *Store) diagnostics() []driverutil.Diagnostic {
	return []driverutil.Diagnostic{
		{
			Name: "Status",
			// A cluster that answered Status is a cluster this driver has
			// spoken to and read a version from. One that refused it leaves
			// the claim that the data outlives the process unverified, which
			// is the honest reading: nothing else here has seen the cluster's
			// own account of itself.
			Capabilities: iqkvs.CapPersistent,
			Run:          s.probeStatus,
		},
		{
			Name: "MemberList",
			// It decides the durability rather than a capability: a cluster of
			// one member writes to one disk, and calling that replicated would
			// be a claim nobody checked.
			Run: s.probeMembers,
		},
	}
}

// probeStatus reads the cluster's own account of the member this client is
// talking to.
//
// It names one endpoint rather than asking every member, because Open is
// allowed one bounded check and a call per member would make the bound depend
// on the size of somebody's cluster.
func (s *Store) probeStatus(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	endpoint, ok := s.anEndpoint()
	if !ok {
		return nil, driverutil.Denied("Status", errNoEndpoint)
	}

	status, err := s.client.Status(ctx, endpoint)
	if err != nil {
		if permissionDenied(err) {
			return nil, driverutil.Denied("Status", s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}

	if status.Version != "" {
		d.Implementation += ", cluster " + status.Version
	}
	fields := map[string]string{
		"cluster_version": status.Version,
		"leader":          leaderState(status.Leader != 0),
		// The backend's size, which is the whole cluster's rather than this
		// store's scope, and is why Bytes reports unknown rather than this
		// number.
		"backend_bytes": strconv.FormatInt(status.DbSize, 10),
	}
	return fields, nil
}

// probeMembers counts the members that share this keyspace, which is what
// decides whether a write is replicated or merely written to one disk.
func (s *Store) probeMembers(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	members, err := s.client.MemberList(ctx)
	if err != nil {
		if permissionDenied(err) {
			return nil, driverutil.Denied("MemberList", s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}

	voting := 0
	for _, member := range members.Members {
		if !member.IsLearner {
			voting++
		}
	}
	switch {
	case voting > 1:
		// A quorum of members has the write on disk before the cluster answers.
		d.Durability = iqkvs.Replicated
	default:
		// One member is one disk. The write is still fsynced before it is
		// acknowledged, which is the stronger of the two things Fsynced says
		// and the most this deployment can claim.
		d.Durability = iqkvs.Fsynced
	}
	return map[string]string{"voting_members": strconv.Itoa(voting)}, nil
}

// anEndpoint returns an endpoint to ask Status of.
//
// It asks the client rather than the configuration, because a borrowed client's
// endpoints are the caller's and this driver's configuration was forbidden to
// carry them.
func (s *Store) anEndpoint() (string, bool) {
	endpoints := s.client.Endpoints()
	if len(endpoints) == 0 {
		return "", false
	}
	return endpoints[0], true
}

// leaderState renders whether the member this client asked has a leader, in a
// word rather than a boolean, because the probe's fields are text a person
// reads.
func leaderState(present bool) string {
	if present {
		return "present"
	}
	return "absent"
}

// errNoEndpoint reports a client with no endpoints at all, which is a client
// that cannot be asked anything and is reported as a refusal rather than as a
// failure of the store.
var errNoEndpoint = errors.New("iqkvs/etcd: the client reports no endpoints, so there is nothing to ask for a status")
