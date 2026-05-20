package consul

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/hashicorp/consul/api"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/ownedhttp"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const driverName = "consul"

// Store is a store over a Consul agent's key-value store, scoped to a prefix.
//
// A key's version is its modify index, which Consul raises on every write to
// the key and never reuses, so versions, Create and compare-and-swap are the
// agent's: a write can be conditioned on the index, and index zero means the
// key must not exist.
type Store struct {
	// cfg is held behind a pointer rather than by value, which is what keeps
	// the ACL token out of a log: package fmt will not ask anything it reached
	// through an unexported field to describe itself, and prints a pointer
	// below the top level as an address. [driverutil.KeepConfig] is where the
	// rule is written down.
	cfg    *Config
	desc   iqkvs.Descriptor
	client *api.Client
	kv     *api.KV

	// owned is the HTTP transport of a client this store built, whose
	// connections are the store's to close; it is nil when the caller lent
	// the client, whose connections are the caller's.
	owned *ownedhttp.Transport

	closed sync.Once
	done   chan struct{}
}

// Open connects to an agent and reads nothing but its leader, which is how a
// store that cannot reach a quorum is refused at Open rather than at its
// first write.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	client := cfg.Client
	var owned *ownedhttp.Transport
	var reached transport
	if client == nil {
		built, err := buildClient(cfg)
		if err != nil {
			return nil, err
		}
		client, owned, reached = built.client, built.owned, built.reached
	}
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, kv: client.KV(), owned: owned, done: make(chan struct{})}
	if _, err := client.Status().LeaderWithQueryOptions((&api.QueryOptions{}).WithContext(ctx)); err != nil {
		if owned != nil {
			owned.Close()
		}
		return nil, s.wrap(iqkvs.OpOpen, err, false)
	}
	s.desc = s.descriptor()
	if cfg.Logger != nil {
		switch {
		case owned != nil:
			cfg.Logger.Info("opened a consul store", "driver", driverName, "consistent", cfg.Consistent,
				"client", driverutil.Owned.String(),
				"https", !reached.plaintext,
				"insecure_plaintext", reached.plaintext && !reached.loopback,
				"read_environment", cfg.ReadEnvironment,
				"acl_token", reached.token,
				"http_auth_from_environment", reached.basicAuth)
		default:
			cfg.Logger.Info("opened a consul store", "driver", driverName, "consistent", cfg.Consistent,
				"client", driverutil.Borrowed.String())
		}
	}
	return s, nil
}

// transport is how a client this store builds reaches the agent, as far as a
// startup log record may say.
type transport struct {
	// plaintext is plain HTTP, and loopback is an agent on this machine.
	plaintext, loopback bool
	// token says where the ACL token came from: config, environment or none.
	token string
	// basicAuth is HTTP basic authentication CONSUL_HTTP_AUTH supplied, which
	// only a store with ReadEnvironment reads.
	basicAuth bool
}

// built is a client this store built, the transport it owns and what the
// startup record says about how it reaches the agent.
type built struct {
	client  *api.Client
	owned   *ownedhttp.Transport
	reached transport
}

// noToken stands in for an absent ACL token in the client library's
// configuration, so that the library does not go looking for one.
//
// The library's constructor consults its own default configuration whatever it
// is given, and fills an empty token from CONSUL_HTTP_TOKEN, reading the file
// CONSUL_HTTP_TOKEN_FILE names on the way, which fails Open when that file is
// missing. A token that is set and differs from the environment's is left
// alone, and [configOnly] removes this one from every request before it is
// sent, so it never reaches an agent.
const noToken = "iqkvs-sends-no-acl-token" //nolint:gosec // a placeholder that is never sent, not a credential

// buildClient builds the client a store owns, from the configuration alone
// unless it asks for the environment.
//
// Everything that decides where a request goes and what it carries is set here
// rather than left to the library's default configuration: the address, the
// scheme, the datacenter, the token, and a transport with this driver's own TLS
// configuration. The library's constructor still reads the environment itself,
// and what it could change from there, the token and the Enterprise namespace
// and partition, [configOnly] takes out of each request. The plain-HTTP rule is
// decided before anything is built, on the scheme the client will really use.
func buildClient(cfg Config) (built, error) {
	var ac *api.Config
	switch {
	case cfg.ReadEnvironment:
		// The opt-in: the library's default configuration, with the CONSUL_*
		// environment in it. CONSUL_HTTP_SSL_VERIFY=false there turns
		// certificate verification off with nothing in Config to say so, and
		// that is refused even here; a caller who needs it off says so in
		// TLS.InsecureSkipVerify, where a reviewer reads it.
		ac = api.DefaultConfig()
		ac.TLSConfig.InsecureSkipVerify = false
	default:
		ac = &api.Config{Scheme: "http"}
	}

	tlsOn := cfg.HTTPS || cfg.TLS.Enabled || ac.Scheme == "https"
	socket, overUnix := unixSocket(cfg.Address)
	reached := transport{
		plaintext: !tlsOn,
		// A unix socket is on this machine whatever it is called.
		loopback:  overUnix || driverutil.IsLoopbackHost(driverutil.HostOf(cfg.Address)),
		token:     "none",
		basicAuth: ac.HttpAuth != nil,
	}
	switch {
	case cfg.Token != "":
		reached.token = "config"
	case ac.Token != "" || ac.TokenFile != "":
		reached.token = "environment"
	}
	if reached.plaintext && !reached.loopback && !cfg.InsecurePlaintext {
		return built{}, driverutil.InvalidConfig(driverName, "HTTPS",
			"is off for an agent on another machine, so the ACL token and every key and value would cross the network in cleartext; set HTTPS, or InsecurePlaintext to accept that")
	}

	ac.Address = cfg.Address
	if overUnix {
		// The library's constructor reads a unix:// address itself, and for
		// one it builds an HTTP client of its own and puts it in place of the
		// one it was handed, which would take every request past the
		// transport below and past configOnly with it. Given the socket's
		// name instead, it builds request URLs as it would have, and the
		// transport below dials the socket.
		ac.Address = socket
	}
	ac.Datacenter = cfg.Datacenter
	ac.Token = cfg.Token
	if tlsOn {
		ac.Scheme = "https"
	}

	// The pooled transport the library's default configuration would have
	// built, so that a store keeps its connections between calls rather than
	// dialling one per request; it is the store's own, wrapped so that Close
	// can release it.
	base := pooledTransport()
	if overUnix {
		dialSocket(base, socket)
	}
	if tlsOn {
		tlsConfig, err := clientTLS(cfg, ac)
		if err != nil {
			return built{}, err
		}
		base.TLSClientConfig = tlsConfig
	}
	owned := ownedhttp.New(base)
	var roundTripper http.RoundTripper = owned
	if !cfg.ReadEnvironment {
		roundTripper = configOnly{next: owned, token: cfg.Token}
		if ac.Token == "" {
			ac.Token = noToken
		}
	}
	// The library is handed the transport inside HttpClient, which is all it
	// sends with, and not as Config.Transport, which it reads only to build an
	// HttpClient when it is given none. The client keeps its configuration by
	// value, and package fmt, given a verb that does not suit a pointer, such
	// as %s, walks what a pointer in it points at: through Config.Transport
	// that was this transport's locks and connection maps, which the
	// goroutines serving a pooled connection write while the printer reads
	// them. Left to the library, the field holds a transport of its own that
	// never carries a request.
	handed := &http.Client{Transport: roundTripper}
	ac.HttpClient = handed

	client, err := api.NewClient(ac)
	if err != nil {
		owned.Close()
		return built{}, driverutil.Wrap(iqkvs.OpOpen, driverName, errors.New("consul: the client could not be built"),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	// The constructor writes back into the configuration it is given, and
	// the client sends with whatever HTTP client is there when it returns.
	// It replaced the one it was handed for a unix:// address, which is how
	// every request once went past configOnly; the address is no longer one
	// it does that for, and a library that finds another reason is refused
	// here rather than trusted with requests nothing here has seen.
	if ac.HttpClient != handed {
		owned.Close()
		return built{}, driverutil.Wrap(iqkvs.OpOpen, driverName,
			errors.New("consul: the client library replaced the HTTP client this store sends through"),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return built{client: client, owned: owned, reached: reached}, nil
}

// clientTLS is the TLS configuration a client this store builds dials with.
//
// It is Config.TLS's whenever that names any material, so that what a
// reviewer reads in the configuration is what the connection uses. Otherwise
// a store with ReadEnvironment takes the material the CONSUL_* environment
// names, and any other store verifies against the host's authorities.
func clientTLS(cfg Config, ac *api.Config) (*tls.Config, error) {
	t := cfg.transportTLS()
	material := t
	material.Enabled = false
	if cfg.ReadEnvironment && reflect.ValueOf(material).IsZero() {
		tlsConfig, err := api.SetupTLSConfig(&ac.TLSConfig)
		if err != nil {
			return nil, driverutil.Wrap(iqkvs.OpOpen, driverName,
				errors.New("consul: the TLS configuration the CONSUL_* environment names could not be built"),
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		tlsConfig.InsecureSkipVerify = false
		if tlsConfig.MinVersion < driverutil.DefaultTLSMinVersion {
			tlsConfig.MinVersion = driverutil.DefaultTLSMinVersion
		}
		return tlsConfig, nil
	}
	t.Enabled = true
	return t.ClientConfig(driverName)
}

// pooledTransport is the transport the Consul client library's pooled default
// configuration builds, without reading anything of the library's.
//
// The proxy is the standard library's, read from the process's proxy
// variables when a request is made, as it was when this transport came from
// the library and as it is for every HTTP client a program builds.
func pooledTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
		MaxIdleConnsPerHost:   runtime.GOMAXPROCS(0) + 1,
	}
}

// unixSocket returns the socket a unix:// address names, and reports whether
// the address is one.
func unixSocket(address string) (socket string, ok bool) {
	return strings.CutPrefix(address, unixScheme)
}

// unixScheme begins an address that names the agent's unix socket rather than
// a host and port.
const unixScheme = "unix://"

// dialSocket makes t reach the agent through a unix socket, whatever host a
// request names, and through no proxy, which could not reach a socket on this
// machine.
func dialSocket(t *http.Transport, socket string) {
	dialer := &net.Dialer{Timeout: 30 * time.Second}
	t.Proxy = nil
	t.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, "unix", socket)
	}
}

// configOnly makes every request of a client built without ReadEnvironment
// carry what the configuration names and nothing the environment does.
//
// The client library's constructor reads its own default configuration
// whatever it is given, and fills an empty token and an empty Enterprise
// namespace and partition from CONSUL_HTTP_TOKEN, CONSUL_NAMESPACE and
// CONSUL_PARTITION. Nothing in this repository can stop the constructor
// reading them, so this is where they stop having an effect: the ACL token
// header is the configuration's or absent, and the namespace and partition
// parameters are removed, which leaves the agent's default namespace and
// partition. A program that needs another lends a client or sets
// ReadEnvironment.
type configOnly struct {
	next  http.RoundTripper
	token string
}

// RoundTrip rewrites a copy of the request where it differs from the
// configuration, and leaves one that already agrees alone.
func (c configOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	query := r.URL.Query()
	scoped := query.Has("ns") || query.Has("partition")
	if r.Header.Get("X-Consul-Token") == c.token && !scoped {
		return c.next.RoundTrip(r)
	}
	r = r.Clone(r.Context())
	switch c.token {
	case "":
		r.Header.Del("X-Consul-Token")
	default:
		r.Header.Set("X-Consul-Token", c.token)
	}
	if scoped {
		query.Del("ns")
		query.Del("partition")
		r.URL.RawQuery = query.Encode()
	}
	return c.next.RoundTrip(r)
}

// New opens a store and returns it as an [iqkvs.ManagedStore].
func New(ctx context.Context, cfg Config) (iqkvs.ManagedStore, error) {
	store, err := Open(ctx, cfg)
	if err != nil {
		// A nil *Store inside the interface would not be a nil interface.
		return nil, err
	}
	return store, nil
}

// Close ends the store. A watch still running ends with [iqkvs.ErrClosed], and
// the blocking query it had in flight is interrupted. When the store built its
// client, the client's idle connections are closed now, and every other
// connection the client holds is closed once none of its requests is in
// flight: at once if none is, or when the last of them finishes. A lent
// client's connections are the caller's: Close closes none of them, except
// that interrupting a watch's query over HTTP/1.1 closes the connection the
// query was on, as cancelling any request does; over HTTP/2 it resets only
// that query's stream.
func (s *Store) Close() error {
	s.closed.Do(func() {
		close(s.done)
		if s.owned != nil {
			s.owned.Close()
		}
	})
	return nil
}

func (s *Store) isClosed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Descriptor returns the store's description of itself.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// String describes the store without the part of its configuration a log must
// not carry: the effective configuration as [Config.String] renders it, and
// who owns the client.
//
// It exists because a Store keeps its configuration by value in an unexported
// field, and package fmt walks such a field without asking it anything, so a
// store printed with %v used to print the ACL token.
func (s *Store) String() string {
	own := driverutil.Borrowed
	if s.owned != nil {
		own = driverutil.Owned
	}
	return driverutil.RenderStore(driverName, s.cfg.String(), own)
}

// GoString renders the same text for %#v, for the reason [Config.GoString]
// gives.
func (s *Store) GoString() string { return s.String() }

// LogValue renders the same text for log/slog, whose JSON handler would
// otherwise marshal the store rather than format it.
func (s *Store) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Format renders the same description under every verb a printer has.
//
// String answers five verbs and GoString one, and every other verb took the
// path String describes and printed the configuration behind the pointer, the
// token with it. A Formatter is consulted first and for every verb;
// [driverutil.FormatRedacted] says what each verb then prints.
func (s *Store) Format(f fmt.State, verb rune) { driverutil.FormatRedacted(f, verb, s.String()) }

// Ping asks the agent for its leader.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	if _, err := s.client.Status().LeaderWithQueryOptions((&api.QueryOptions{}).WithContext(ctx)); err != nil {
		return s.wrap(iqkvs.OpPing, err, false)
	}
	return nil
}

// Client returns the Consul client, the escape hatch.
func (s *Store) Client() *api.Client { return s.client }

// Unwrap returns the client, typed as any.
func (s *Store) Unwrap() any { return s.client }

func (s *Store) check(ctx context.Context, op iqkvs.Operation) error {
	if s.isClosed() {
		return driverutil.Closed(op, driverName)
	}
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, driverName, err, driverutil.Classify(err, false, false))
	}
	return nil
}

func (s *Store) limits() iqkvs.Limits {
	return iqkvs.Limits{MaxKeyBytes: maxKeyBytes, MaxValueBytes: maxValueBytes, MaxBatchOps: maxTxnOps}
}

// validateKey refuses, before any request, a key that a URL path would change
// or that Consul would not keep: an empty one, one with an empty, '.' or '..'
// segment, and one that is not UTF-8.
func (s *Store) validateKey(op iqkvs.Operation, key string) error {
	if err := driverutil.ValidateKey(op, driverName, key, s.limits(), false); err != nil {
		return err
	}
	if !pathSafe(key) || !utf8.ValidString(key) {
		return driverutil.Invalid(op, driverName, fmt.Errorf(
			"%w: consul: a key is UTF-8 with no empty, '.' or '..' segment between slashes", iqkvs.ErrInvalidKey))
	}
	return nil
}

func (s *Store) validateWrite(op iqkvs.Operation, key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.validateKey(op, key); err != nil {
		return err
	}
	if err := driverutil.ValidateValue(op, driverName, value, s.limits()); err != nil {
		return err
	}
	return refuseTTL(op, o.TTL)
}

// refuseTTL refuses an expiry. A session's TTL deletes keys only through a lock
// the key holds, which is not a store expiry.
func refuseTTL(op iqkvs.Operation, ttl time.Duration) error {
	switch {
	case ttl == 0:
		return nil
	case ttl < 0:
		return driverutil.Invalid(op, driverName, fmt.Errorf("%w: consul: the expiry is negative", iqkvs.ErrInvalidTTL))
	default:
		return driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: consul: Consul has no per-key expiry; a session's TTL releases locks and is not one", iqkvs.ErrUnsupported),
			driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
	}
}

func (s *Store) read(ctx context.Context) *api.QueryOptions {
	return (&api.QueryOptions{RequireConsistent: s.cfg.Consistent}).WithContext(ctx)
}

func write(ctx context.Context) *api.WriteOptions { return (&api.WriteOptions{}).WithContext(ctx) }

// path is where key is stored.
func (s *Store) path(key string) string { return s.cfg.Prefix + key }

func versionOf(index uint64) iqkvs.Version {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	return iqkvs.Version{Driver: driverName, Token: b[:]}
}

func indexOf(op iqkvs.Operation, v iqkvs.Version) (uint64, error) {
	if v.Driver != driverName || len(v.Token) != 8 {
		return 0, driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: consul: the version was produced by %q", iqkvs.ErrInvalidVersion, v.Driver),
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}
	return binary.BigEndian.Uint64(v.Token), nil
}

// classify turns what the client returned into a portable classification.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	ambiguous := isWrite && sent
	retry := iqkvs.RetryBackoff
	if ambiguous {
		retry = iqkvs.RetryUnsafe
	}
	if errors.Is(err, errTxnRefused) {
		// The agent answered, so the request was sent, and its status is
		// not known: a write it refused with a 500 may have reached the log.
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: ambiguous}
	}
	var status api.StatusError
	if errors.As(err, &status) {
		switch {
		case status.Code == 403 || status.Code == 401:
			return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
		case status.Code == 413:
			return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
		case status.Code == 429:
			return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
		case status.Code >= 400 && status.Code < 500:
			return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
		default:
			// A 500 is what an agent answers when it has no leader, and a
			// write it refused that way may or may not have reached the log.
			return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retry, Ambiguous: ambiguous}
		}
	}
	return driverutil.Classify(err, isWrite, sent)
}

// wrap turns a client error into the portable one. A status error is reduced
// to its code: its body is the agent's message, which can quote the key.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite bool) error {
	const sent = true // every call site has sent the request by the time it wraps
	if err == nil {
		return nil
	}
	class := classify(err, isWrite, sent)
	var status api.StatusError
	if errors.As(err, &status) {
		err = fmt.Errorf("consul: the agent answered %d", status.Code)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// conflict reports a loop that never got its write in.
func (s *Store) conflict(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: consul: the key changed under every one of %d attempts", iqkvs.ErrConflict, s.cfg.CASAttempts),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// errShortTxn is a transaction the agent rolled back or answered with fewer
// results than it was sent, neither of which a transaction of plain gets and
// sets should do.
var errShortTxn = errors.New("consul: the transaction was rolled back")

// errTxnRefused is a transaction the agent answered with a status other than
// 200 or 409. The client reports that answer as an error whose text is the
// agent's response body, not as the StatusError it reports any other
// request's refusal with, so the status code is not known here, and the body,
// which can quote a key, must not reach the error text.
var errTxnRefused = errors.New("consul: the agent refused the transaction")

// txn runs one transaction. It reports the agent's refusal of the transaction
// as errTxnRefused, without the agent's message.
func (s *Store) txn(ops api.KVTxnOps, q *api.QueryOptions) (bool, *api.KVTxnResponse, error) {
	ok, resp, _, err := s.kv.Txn(ops, q)
	if err != nil && strings.HasPrefix(err.Error(), "Failed request: ") {
		return false, nil, errTxnRefused
	}
	return ok, resp, err
}

// errTooMany is a transaction over the agent's sixty-four operations.
var errTooMany = fmt.Errorf("%w: consul: a transaction holds at most %d operations", iqkvs.ErrBatchTooLarge, maxTxnOps)

func unsupportedWatch(reason string) error {
	return driverutil.Wrap(iqkvs.OpWatch, driverName, fmt.Errorf("%w: consul: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// Scheme is the connection-string scheme this driver answers to.
const Scheme = "consul"

// OpenDSN creates a store from a connection string such as
// consul://:token@agent:8500/app/cache?consistent=true.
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
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}
	if cfg.Address == "" {
		return Config{}, fmt.Errorf("%w: consul: the connection string names no agent", iqkvs.ErrInvalidArgument)
	}
	return cfg, nil
}

// Register adds this driver to a registry.
func Register(r *dsn.Registry) error { return r.RegisterGrammar(OpenDSN, DSNGrammar()) }
